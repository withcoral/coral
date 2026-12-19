//! Transaction-compatible execution-history retention facets, not a cleanup scheduler.
//! Retention holds and deletes terminal Runs only; a nonterminal Run's rows are its
//! writers': its loop, the receiver of an outside request, and the sweeper.
use crate::types::HeldRunId;
use crate::{Error, RunId, RunState, run_repository};
use coral_db::{Transaction, UnixNanos};
use coral_workspace::{Principal, WorkspaceId};

/// One terminal Run row at or before a retention cutoff, carrying its raw
/// keyset cursor even when its stored identifiers do not decode.
pub struct TerminalRunCandidate {
    terminal_at: UnixNanos,
    cursor_id: String,
    telemetry_id: Option<HeldRunId>,
    run: Result<(WorkspaceId, RunId), Error>,
}

impl TerminalRunCandidate {
    /// When the Run became terminal.
    #[must_use]
    pub const fn terminal_at(&self) -> UnixNanos {
        self.terminal_at
    }

    /// Raw stored Run identifier, used only to advance the keyset cursor past
    /// this row (including when decoding failed).
    #[must_use]
    pub fn cursor_id(&self) -> &str {
        &self.cursor_id
    }

    /// The stored Run ID as a telemetry identifier when `id` itself decoded.
    #[must_use]
    pub const fn telemetry_id(&self) -> Option<&HeldRunId> {
        self.telemetry_id.as_ref()
    }

    /// Borrowed `(WorkspaceId, RunId)` when both decoded cleanly.
    ///
    /// # Errors
    ///
    /// Returns [`Error::CorruptData`] when stored identity text is invalid.
    pub fn run(&self) -> Result<(&WorkspaceId, &RunId), &Error> {
        self.run.as_ref().map(|(workspace, run)| (workspace, run))
    }

    /// Consumes the candidate into its decoded `(WorkspaceId, RunId)` and
    /// telemetry identifier.
    ///
    /// # Errors
    ///
    /// Returns [`Error::CorruptData`] alongside any decoded [`HeldRunId`] when
    /// stored identity text is invalid.
    pub fn into_parts(self) -> (Option<HeldRunId>, Result<(WorkspaceId, RunId), Error>) {
        (self.telemetry_id, self.run)
    }
}

/// Lists terminal Runs with `terminal_at_unix_nanos <= cutoff`, oldest first
/// across Workspaces, after an optional `(terminal_at, id)` keyset cursor.
///
/// This is a selection filter only: callers still hold and recheck each unit
/// before deletion. Each row decodes on its own so one corrupt row does not
/// block later Runs.
///
/// # Errors
///
/// Returns persistence failure.
pub async fn terminal_before_in_transaction(
    transaction: &mut Transaction<'_>,
    cutoff: UnixNanos,
    after: Option<(UnixNanos, &str)>,
    limit: u32,
) -> Result<Vec<TerminalRunCandidate>, Error> {
    let rows = run_repository::terminal_before(transaction, cutoff, after, limit).await?;
    Ok(rows
        .into_iter()
        .map(
            |run_repository::RawTerminalRun {
                 workspace_id,
                 id,
                 terminal_at,
             }| {
                let parsed_id = RunId::parse(&id).ok();
                let telemetry_id = parsed_id.clone().map(HeldRunId::of_held_row);
                let run = match (WorkspaceId::parse(&workspace_id), parsed_id) {
                    (Ok(workspace), Some(run)) => Ok((workspace, run)),
                    (Err(_), _) => Err(Error::CorruptData(
                        "Run has invalid Workspace identity".into(),
                    )),
                    (_, None) => Err(Error::CorruptData("Run has invalid identity".into())),
                };
                TerminalRunCandidate {
                    terminal_at,
                    cursor_id: id,
                    telemetry_id,
                    run,
                }
            },
        )
        .collect())
}

/// Scope-bound retained Run evidence: a terminal Run's read while holding its
/// row, a nonterminal Run's read without a hold.
pub struct RunRetentionEvidence {
    principal: Principal,
    state: RunState,
    last_activity_at_unix_nanos: i64,
    terminal_at_unix_nanos: Option<i64>,
}
impl RunRetentionEvidence {
    /// Returns the Invoking Principal, for exact association validation.
    #[must_use]
    pub const fn principal(&self) -> &Principal {
        &self.principal
    }
    /// Nonterminal Runs protect their complete retention unit.
    #[must_use]
    pub const fn is_terminal(&self) -> bool {
        self.state.is_terminal()
    }
    /// Qualifying execution and human-action activity, never observation or worker heartbeats.
    #[must_use]
    pub const fn last_activity_at_unix_nanos(&self) -> i64 {
        self.last_activity_at_unix_nanos
    }
    /// Standalone history uses terminal completion, not Task inactivity.
    #[must_use]
    pub const fn terminal_at_unix_nanos(&self) -> Option<i64> {
        self.terminal_at_unix_nanos
    }
}

/// Returns owning evidence for retention eligibility, holding the Run only
/// when it is terminal. A nonterminal Run is read without a hold, since its
/// row is its writers' and never retention's, and protects its retention
/// unit.
/// # Errors
/// Returns persistence failure; absence remains explicitly unavailable.
pub async fn hold_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    run: &RunId,
) -> Result<Option<RunRetentionEvidence>, Error> {
    let held = run_repository::hold_terminal_run(transaction, workspace, run).await?;
    let row = match held {
        Some(held) => held,
        None => match run_repository::find_exact_in_transaction(transaction, workspace, run).await?
        {
            // It ended between the hold and the read, for good: hold it now.
            Some(ended) if ended.state.is_terminal() => {
                let Some(held) =
                    run_repository::hold_terminal_run(transaction, workspace, run).await?
                else {
                    return Ok(None);
                };
                held
            }
            Some(nonterminal) => nonterminal,
            None => return Ok(None),
        },
    };
    let activity = run_repository::retention_activity(transaction, workspace, run).await?;
    Ok(Some(RunRetentionEvidence {
        principal: row.principal,
        state: row.state,
        last_activity_at_unix_nanos: activity
            .max(row.accepted_at_unix_nanos)
            .max(row.execution_started_at_unix_nanos.unwrap_or(i64::MIN))
            .max(row.terminal_at_unix_nanos.unwrap_or(i64::MIN)),
        terminal_at_unix_nanos: row.terminal_at_unix_nanos,
    }))
}

/// Deletes terminal execution-dependent history in the caller's transaction.
/// The coordinator must select and hold the complete retention unit first. This
/// facet applies no independent expiry clock and never removes shared Account connection
/// workflows, current configuration, or Administrative Lifecycle Events.
/// # Errors
/// Rejects an active Run or mismatched attribution; persistence failure requires rollback.
pub async fn delete_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    run: &RunId,
    principal: &Principal,
) -> Result<(), Error> {
    let evidence = hold_in_transaction(transaction, workspace, run)
        .await?
        .ok_or(Error::RunNotFound)?;
    if !evidence.is_terminal() || evidence.principal() != principal {
        return Err(Error::RunNotFound);
    }
    run_repository::delete_retained_history(transaction, workspace, run).await
}

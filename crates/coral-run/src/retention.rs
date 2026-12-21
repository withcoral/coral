//! Transaction-compatible execution-history retention facets, not a cleanup scheduler.
//! Retention holds and deletes terminal Runs only; a nonterminal Run's rows are its
//! writers': its loop, the receiver of an outside request, and the sweeper.
use crate::types::HeldRunId;
use crate::{RunId, RunState, run_repository};
use coral_db::{DatabaseSystem, Transaction, UnixNanos};
use coral_workspace::{Principal, WorkspaceId};

/// Failure while selecting, holding, or deleting retained Run history.
#[derive(Debug, thiserror::Error)]
pub enum RetentionError {
    /// The Run is absent, active, or attributed to another Principal.
    #[error("Run was not found")]
    RunNotFound,
    /// A persisted Run row does not decode to the domain model.
    #[error("database contains corrupt Run data: {0}")]
    CorruptData(String),
    /// The persistence Adapter rejected the operation.
    #[error(transparent)]
    Database(#[from] coral_db::Error),
}

impl RetentionError {
    /// The database error behind this one, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Database(error) => Some(error),
            Self::RunNotFound | Self::CorruptData(_) => None,
        }
    }

    /// The database error behind this one, by value, or this error back.
    ///
    /// # Errors
    ///
    /// Returns the error itself when no database error is behind it.
    pub fn into_database_error(self) -> Result<coral_db::Error, Self> {
        match self {
            Self::Database(error) => Ok(error),
            Self::RunNotFound | Self::CorruptData(_) => Err(self),
        }
    }

    pub(crate) fn from_row_error(error: crate::Error) -> Self {
        match error {
            crate::Error::CorruptData(reason) => Self::CorruptData(reason),
            crate::Error::Database(error) => Self::Database(error),
            other => Self::CorruptData(other.to_string()),
        }
    }
}

/// Bounded projection of `(workspace_id, id, due_at)` for terminal Runs with
/// `terminal_at_unix_nanos <= cutoff`, ordered oldest first by `(due_at, id)`
/// in bytewise ID order, for composition with Task-owned candidate selection.
#[must_use]
pub fn due_terminal_runs(
    system: DatabaseSystem,
    cutoff: UnixNanos,
    after: Option<(UnixNanos, Option<&str>)>,
    limit: u64,
) -> sea_query::SelectStatement {
    run_repository::due_terminal_runs(system, cutoff, after, limit)
}

/// Safe telemetry identifier for a persisted Run row whose `RunId` parsed.
#[must_use]
pub fn telemetry_run_id(id: RunId) -> HeldRunId {
    HeldRunId::of_held_row(id)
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
) -> Result<Option<RunRetentionEvidence>, RetentionError> {
    let held = run_repository::hold_terminal_run(transaction, workspace, run).await?;
    let row = match held {
        Some(held) => held,
        None => match run_repository::find_exact_in_transaction(transaction, workspace, run)
            .await
            .map_err(RetentionError::from_row_error)?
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
) -> Result<(), RetentionError> {
    let evidence = hold_in_transaction(transaction, workspace, run)
        .await?
        .ok_or(RetentionError::RunNotFound)?;
    if !evidence.is_terminal() || evidence.principal() != principal {
        return Err(RetentionError::RunNotFound);
    }
    run_repository::delete_retained_history(transaction, workspace, run).await
}

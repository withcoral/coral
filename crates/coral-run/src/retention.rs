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
    #[error("database contains corrupt Run data: {reason}")]
    CorruptData {
        /// Safe telemetry identifier of the persisted Run row, when resolved.
        run_id: Option<HeldRunId>,
        /// Why the row could not be decoded.
        reason: String,
    },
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
            Self::RunNotFound | Self::CorruptData { .. } => None,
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
            Self::RunNotFound | Self::CorruptData { .. } => Err(self),
        }
    }

    pub(crate) fn from_row_error(run_id: HeldRunId, error: crate::Error) -> Self {
        match error.into_database_error() {
            Ok(error) => Self::Database(error),
            Err(crate::Error::CorruptData(reason)) => Self::CorruptData {
                run_id: Some(run_id),
                reason,
            },
            Err(other) => Self::CorruptData {
                run_id: Some(run_id),
                reason: other.to_string(),
            },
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
        None => {
            match run_repository::find_for_retention_in_transaction(transaction, workspace, run)
                .await?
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
            }
        }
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

#[cfg(test)]
mod tests {
    use super::RetentionError;
    use crate::RunId;
    use crate::types::HeldRunId;

    // Catches: `from_row_error` matching `Error::Database` directly and
    // misclassifying wrapped database failures as `CorruptData`.
    #[test]
    fn from_row_error_preserves_wrapped_database_errors_and_held_run_ids() {
        let held = HeldRunId::of_held_row(RunId::parse("height-word-database-library").unwrap());
        let wrapped_db = crate::Error::Workspace(coral_workspace::Error::Database(
            coral_db::Error::WriterBusy,
        ));
        assert!(matches!(
            RetentionError::from_row_error(held.clone(), wrapped_db).database_error(),
            Some(coral_db::Error::WriterBusy)
        ));

        let corrupt =
            RetentionError::from_row_error(held.clone(), crate::Error::CorruptData("bad".into()));
        assert!(matches!(
            corrupt,
            RetentionError::CorruptData {
                run_id: Some(ref id),
                ref reason,
            } if id == &held && reason == "bad"
        ));
    }
}

//! History Expiry pass and exact-unit retention facets.
use std::sync::PoisonError;
use std::time::Duration;

use crate::{Error, FoundTaskId, TaskId, TaskModule, interaction_repository, repository};
use coral_db::{PageRequest, PageSize, UnixNanos};
use coral_telemetry::{
    metric::{self, HistoryUnitKind},
    safe,
};
use coral_workspace::WorkspaceId;

/// Fixed v1 history retention: thirty days.
pub const HISTORY_RETENTION: Duration = Duration::from_hours(30 * 24);

/// Hourly cadence of the History Expiry pass.
pub const HISTORY_EXPIRY_INTERVAL: Duration = Duration::from_hours(1);

/// Delay before the first History Expiry pass after boot, once listeners serve.
pub const HISTORY_EXPIRY_FIRST_DELAY: Duration = Duration::from_mins(5);

/// Short wait before the next pass when a pass stopped at its unit bound.
pub const HISTORY_EXPIRY_SOON: Duration = Duration::from_mins(1);

/// Maximum number of units one History Expiry pass inspects before yielding.
pub const HISTORY_EXPIRY_PASS_LIMIT: usize = 500;

/// Maximum rows fetched per candidate selection page inside a pass.
const SELECTION_PAGE_LIMIT: u32 = 256;

/// Maximum total candidate rows (including filtered Task-associated Runs) one
/// pass scans per requested unit before yielding.
const SCAN_LIMIT_PER_UNIT: usize = 4;

/// Saved keyset position when a bounded History Expiry pass stops with more
/// candidates remaining.
#[derive(Clone, Debug)]
pub(crate) struct ExpiryResume {
    cutoff: UnixNanos,
    after: repository::CandidateKey,
}

fn warn_corrupt_task_group(task_id: Option<&TaskId>) {
    let telemetry_id = task_id.map(FoundTaskId::of_stored_row);
    tracing::warn!(
        coral.task.id = telemetry_id.as_ref().map(safe::id),
        error.type = safe::kind("corrupt_data"),
        "History Expiry skipped a corrupt Task group"
    );
}

fn warn_corrupt_standalone_run(telemetry_id: Option<&coral_run::HeldRunId>) {
    tracing::warn!(
        coral.run.id = telemetry_id.map(safe::id),
        error.type = safe::kind("corrupt_data"),
        "History Expiry skipped a corrupt standalone Run"
    );
}

/// Typed Sub-agent Turn retention evidence for one Task group, supplied by the
/// Sub-agent crate in the caller's transaction so `coral-task` never queries
/// `sub_agent_*` tables directly (ADR 0040).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SubAgentTurnEvidence {
    /// Highest `lease_expires_at` among `running` Turns of this Task, if any.
    pub latest_running_lease_expires_at: Option<UnixNanos>,
    /// Highest qualifying Turn start or active end timestamp across all Turns
    /// of this Task, if any.
    pub latest_turn_timestamp: Option<UnixNanos>,
}

/// Joins a Task group's retention transaction to hold its active Sub-agent
/// Turns and report their latest qualifying activity timestamps.
pub trait SubAgentRetention: Send + Sync {
    /// Validates persisted Turn state, holds `running` Turns exclusively, and
    /// summarizes Turn timestamps for `(workspace, task)`.
    fn hold_turn_evidence<'a, 'tx>(
        &'a self,
        transaction: &'a mut coral_db::Transaction<'tx>,
        workspace: &'a WorkspaceId,
        task: &'a TaskId,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<SubAgentTurnEvidence, Error>> + Send + 'a>,
    >;
}

enum StandaloneExpiry {
    Outcome(bool),
    Corrupt(Option<coral_run::HeldRunId>, String),
}

/// What one History Expiry pass deleted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExpiredHistory {
    /// Task groups deleted, with their attempts, feedback and associated Runs.
    pub groups: usize,
    /// Standalone Runs deleted, with their execution history.
    pub standalone_runs: usize,
    /// Whether the pass stopped at its `bound`, so more due units may wait.
    pub reached_bound: bool,
}

impl ExpiredHistory {
    /// Total units deleted in this pass.
    #[must_use]
    pub const fn total(self) -> usize {
        self.groups + self.standalone_runs
    }
}

impl TaskModule {
    /// Finds due Task groups and standalone Runs across Workspaces, oldest
    /// first, and inspects up to `bound` units, expiring each due unit in its
    /// own transaction.
    ///
    /// One unified keyset stream orders Task groups and terminal Runs by
    /// `(due_at, kind, id)`. Every Task group or standalone Run (deleted,
    /// refused, or corrupt) counts against `bound`, while total rows scanned
    /// (including filtered Task-associated Runs) are capped at
    /// `bound * SCAN_LIMIT_PER_UNIT` and advance the single resume cursor so
    /// consecutive short-wait passes preserve oldest-first order without
    /// re-scanning skipped rows.
    ///
    /// A unit whose persisted rows fail domain decoding (`CorruptData`) is
    /// logged and skipped so later history still expires. A database failure
    /// ends the pass immediately.
    ///
    /// # Errors
    ///
    /// Returns persistence failure.
    pub async fn expire_history(
        &self,
        now: UnixNanos,
        bound: usize,
    ) -> Result<ExpiredHistory, Error> {
        let Some(cutoff) = now.checked_sub(HISTORY_RETENTION) else {
            return Ok(ExpiredHistory::default());
        };
        if bound == 0 {
            return Ok(ExpiredHistory::default());
        }

        let mut cursor = self
            .expiry_resume
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .filter(|resume| cutoff >= resume.cutoff)
            .map(|resume| resume.after);

        let scan_bound = bound.saturating_mul(SCAN_LIMIT_PER_UNIT);
        let mut expired = ExpiredHistory::default();
        let mut units = 0_usize;
        let mut scanned = 0_usize;
        let mut exhausted = false;

        while units < bound && scanned < scan_bound {
            let remaining_scan = scan_bound - scanned;
            let clamped =
                u32::try_from(remaining_scan.min(SELECTION_PAGE_LIMIT as usize)).unwrap_or(1);
            let Some(size) = PageSize::new(clamped) else {
                break;
            };
            let page = repository::due_candidates(
                &self.database,
                cutoff,
                &PageRequest {
                    after: cursor.clone(),
                    size,
                },
            )
            .await?;
            if page.items.is_empty() {
                exhausted = true;
                break;
            }
            let has_more_pages = page.next_after.is_some();
            let total_items = page.items.len();
            let mut consumed = 0_usize;
            for candidate in page.items {
                consumed += 1;
                scanned += 1;
                cursor = Some(candidate.key());
                match candidate.unit {
                    repository::DueUnit::AssociatedRun => {}
                    repository::DueUnit::Task { parsed_id, task } => {
                        units += 1;
                        if self.expire_task_candidate(parsed_id, task, now).await? {
                            expired.groups += 1;
                            metric::history_expired(HistoryUnitKind::TaskGroup);
                        }
                    }
                    repository::DueUnit::StandaloneRun { run } => {
                        units += 1;
                        if self.expire_standalone_candidate(run, now).await? {
                            expired.standalone_runs += 1;
                            metric::history_expired(HistoryUnitKind::StandaloneRun);
                        }
                    }
                }
                if units >= bound || scanned >= scan_bound {
                    break;
                }
            }
            if consumed == total_items && !has_more_pages {
                exhausted = true;
                break;
            }
        }

        if !exhausted && let Some(after) = cursor {
            expired.reached_bound = true;
            *self
                .expiry_resume
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(ExpiryResume { cutoff, after });
        }
        Ok(expired)
    }

    async fn expire_task_candidate(
        &self,
        parsed_id: Option<TaskId>,
        decoded: Result<(WorkspaceId, TaskId), Error>,
        now: UnixNanos,
    ) -> Result<bool, Error> {
        let Ok((workspace, task_id)) = decoded else {
            warn_corrupt_task_group(parsed_id.as_ref());
            return Ok(false);
        };
        match self.expire_group(&workspace, &task_id, now).await {
            Ok(deleted) => Ok(deleted),
            Err(Error::TaskNotFound) => Ok(false),
            Err(Error::CorruptData(_)) => {
                warn_corrupt_task_group(Some(&task_id));
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    async fn expire_standalone_candidate(
        &self,
        decoded: Result<(WorkspaceId, coral_run::RunId), Error>,
        now: UnixNanos,
    ) -> Result<bool, Error> {
        let Ok((workspace, run_id)) = decoded else {
            warn_corrupt_standalone_run(None);
            return Ok(false);
        };
        match self
            .expire_standalone_with_telemetry(&workspace, &run_id, now)
            .await?
        {
            StandaloneExpiry::Outcome(deleted) => Ok(deleted),
            StandaloneExpiry::Corrupt(telemetry_id, _reason) => {
                warn_corrupt_standalone_run(telemetry_id.as_ref());
                Ok(false)
            }
        }
    }

    /// Rechecks and atomically removes one inactive group, including associated work.
    /// An open or unknown goal does not protect history; any nonterminal Run or
    /// running Sub-agent Turn does. The Task lock serializes begin, completion,
    /// ending, and cleanup. Run locks preserve current lifecycle evidence without
    /// reverse Task callbacks.
    /// # Errors
    /// Returns persistence or attribution corruption; the complete deletion rolls back.
    pub async fn expire_group(
        &self,
        workspace: &WorkspaceId,
        task_id: &TaskId,
        now: UnixNanos,
    ) -> Result<bool, Error> {
        let Some(cutoff) = now.checked_sub(HISTORY_RETENTION) else {
            return Ok(false);
        };
        #[cfg(test)]
        self.retention_control
            .pause(crate::command_tests::Checkpoint::CleanupSelected)
            .await;
        let mut transaction = self.database.begin().await?;
        if !repository::hold(&mut transaction, workspace, task_id).await? {
            return Ok(false);
        }
        #[cfg(test)]
        self.retention_control
            .pause(crate::command_tests::Checkpoint::CleanupLocked)
            .await;
        let (task, activity) = repository::retention_group(&mut transaction, workspace, task_id)
            .await?
            .ok_or(Error::TaskNotFound)?;
        if activity > cutoff {
            return Ok(false);
        }
        if let Some(sub_agents) = self.sub_agent_retention.get() {
            let turn_evidence = sub_agents
                .hold_turn_evidence(&mut transaction, workspace, task_id)
                .await?;
            if turn_evidence
                .latest_running_lease_expires_at
                .is_some_and(|lease_end| lease_end > now)
                || turn_evidence
                    .latest_running_lease_expires_at
                    .into_iter()
                    .chain(turn_evidence.latest_turn_timestamp)
                    .any(|at| at > cutoff)
            {
                return Ok(false);
            }
        }
        let runs =
            interaction_repository::associated_work(&mut transaction, workspace, task_id).await?;
        let mut retained_runs = Vec::new();
        for run in runs {
            if let Some(evidence) =
                coral_run::retention::hold_in_transaction(&mut transaction, workspace, &run).await?
            {
                if evidence.principal() != task.principal() {
                    return Err(Error::CorruptData(
                        "Run association has mismatched attribution".into(),
                    ));
                }
                if !evidence.is_terminal() || evidence.last_activity_at_unix_nanos() > cutoff.get()
                {
                    return Ok(false);
                }
                retained_runs.push(run);
            }
        }
        for run in retained_runs {
            coral_run::retention::delete_in_transaction(
                &mut transaction,
                workspace,
                &run,
                task.principal(),
            )
            .await?;
        }
        repository::delete_group(&mut transaction, workspace, task_id).await?;
        transaction.commit().await?;
        Ok(true)
    }

    /// Applies the standalone Run clock without bypassing a retained Task association.
    /// # Errors
    /// Returns persistence failure. Active or associated Runs are never independently removed.
    pub async fn expire_standalone_run(
        &self,
        workspace: &WorkspaceId,
        run: &coral_run::RunId,
        now: UnixNanos,
    ) -> Result<bool, Error> {
        match self
            .expire_standalone_with_telemetry(workspace, run, now)
            .await?
        {
            StandaloneExpiry::Outcome(deleted) => Ok(deleted),
            StandaloneExpiry::Corrupt(_telemetry_id, reason) => Err(Error::CorruptData(reason)),
        }
    }

    async fn expire_standalone_with_telemetry(
        &self,
        workspace: &WorkspaceId,
        run: &coral_run::RunId,
        now: UnixNanos,
    ) -> Result<StandaloneExpiry, Error> {
        use coral_run::retention::RetentionError;
        let Some(cutoff) = now.checked_sub(HISTORY_RETENTION) else {
            return Ok(StandaloneExpiry::Outcome(false));
        };
        let mut transaction = self.database.begin().await?;
        let evidence =
            match coral_run::retention::hold_in_transaction(&mut transaction, workspace, run).await
            {
                Ok(Some(evidence)) => evidence,
                Ok(None) => return Ok(StandaloneExpiry::Outcome(false)),
                Err(RetentionError::CorruptData { run_id, reason }) => {
                    return Ok(StandaloneExpiry::Corrupt(run_id, reason));
                }
                Err(other) => return Err(Error::from(other)),
            };
        if evidence
            .terminal_at_unix_nanos()
            .is_none_or(|ended| ended > cutoff.get())
            || interaction_repository::run_task(&mut transaction, workspace, run)
                .await?
                .is_some()
        {
            return Ok(StandaloneExpiry::Outcome(false));
        }
        match coral_run::retention::delete_in_transaction(
            &mut transaction,
            workspace,
            run,
            evidence.principal(),
        )
        .await
        {
            Ok(()) => {}
            Err(RetentionError::CorruptData { run_id, reason }) => {
                return Ok(StandaloneExpiry::Corrupt(run_id, reason));
            }
            Err(other) => return Err(Error::from(other)),
        }
        transaction.commit().await?;
        Ok(StandaloneExpiry::Outcome(true))
    }
}

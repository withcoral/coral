//! History Expiry pass and exact-unit retention facets.
use std::collections::VecDeque;
use std::time::Duration;

use crate::{Error, FoundTaskId, TaskId, TaskModule, interaction_repository, repository};
use coral_db::UnixNanos;
use coral_run::retention::TerminalRunCandidate;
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

/// Maximum number of units one History Expiry pass deletes before yielding.
pub const HISTORY_EXPIRY_PASS_LIMIT: usize = 500;

/// Rows fetched per candidate selection page inside a pass.
const SELECTION_PAGE_LIMIT: u32 = 256;

enum NextUnit {
    Task(repository::TaskCandidate),
    StandaloneRun(TerminalRunCandidate),
}

/// Paged keyset selection state for one stream of due history candidates.
struct CandidateWindow<T> {
    queue: VecDeque<T>,
    cursor: Option<(UnixNanos, String)>,
    exhausted: bool,
}

impl<T> Default for CandidateWindow<T> {
    fn default() -> Self {
        Self {
            queue: VecDeque::new(),
            cursor: None,
            exhausted: false,
        }
    }
}

impl<T> CandidateWindow<T> {
    fn after(&self) -> Option<(UnixNanos, &str)> {
        self.cursor.as_ref().map(|(at, id)| (*at, id.as_str()))
    }

    fn advance(&mut self, page_len: usize, last_cursor: Option<(UnixNanos, String)>) {
        if page_len < SELECTION_PAGE_LIMIT as usize {
            self.exhausted = true;
        }
        if let Some(cursor) = last_cursor {
            self.cursor = Some(cursor);
        }
    }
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
    /// first, and deletes up to `bound` units, each in its own transaction.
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
        let mut expired = ExpiredHistory::default();
        let mut tasks = CandidateWindow::default();
        let mut runs = CandidateWindow::default();

        while expired.total() < bound {
            self.refill_due_tasks(cutoff, &mut tasks).await?;
            self.refill_due_standalone_runs(cutoff, &mut runs).await?;

            let next = match (tasks.queue.front(), runs.queue.front()) {
                (Some(task), Some(run)) if task.last_activity_at <= run.terminal_at() => {
                    tasks.queue.pop_front().map(NextUnit::Task)
                }
                (Some(_) | None, Some(_)) => runs.queue.pop_front().map(NextUnit::StandaloneRun),
                (Some(_), None) => tasks.queue.pop_front().map(NextUnit::Task),
                (None, None) => None,
            };
            let Some(next) = next else {
                break;
            };
            match next {
                NextUnit::Task(candidate) => {
                    if self.expire_task_candidate(candidate, now).await? {
                        expired.groups += 1;
                        metric::history_expired(HistoryUnitKind::TaskGroup);
                    }
                }
                NextUnit::StandaloneRun(candidate) => {
                    if self.expire_standalone_candidate(candidate, now).await? {
                        expired.standalone_runs += 1;
                        metric::history_expired(HistoryUnitKind::StandaloneRun);
                    }
                }
            }
        }
        expired.reached_bound = expired.total() == bound;
        Ok(expired)
    }

    async fn refill_due_tasks(
        &self,
        cutoff: UnixNanos,
        window: &mut CandidateWindow<repository::TaskCandidate>,
    ) -> Result<(), Error> {
        if !window.queue.is_empty() || window.exhausted {
            return Ok(());
        }
        let batch = repository::due_groups(
            &*self.database,
            cutoff,
            window.after(),
            SELECTION_PAGE_LIMIT,
        )
        .await?;
        let last = batch
            .last()
            .map(|row| (row.last_activity_at, row.cursor_id.clone()));
        window.advance(batch.len(), last);
        window.queue.extend(batch);
        Ok(())
    }

    async fn refill_due_standalone_runs(
        &self,
        cutoff: UnixNanos,
        window: &mut CandidateWindow<TerminalRunCandidate>,
    ) -> Result<(), Error> {
        while window.queue.is_empty() && !window.exhausted {
            let mut snapshot = self.database.begin_read_snapshot().await?;
            let batch = coral_run::retention::terminal_before_in_transaction(
                &mut snapshot,
                cutoff,
                window.after(),
                SELECTION_PAGE_LIMIT,
            )
            .await?;
            let last = batch
                .last()
                .map(|row| (row.terminal_at(), row.cursor_id().to_owned()));
            window.advance(batch.len(), last);
            let decoded: Vec<(WorkspaceId, coral_run::RunId)> = batch
                .iter()
                .filter_map(|candidate| {
                    candidate
                        .run()
                        .ok()
                        .map(|(workspace, run)| (workspace.clone(), run.clone()))
                })
                .collect();
            let associated =
                interaction_repository::associated_runs_in_batch(&mut snapshot, &decoded).await?;
            snapshot.commit().await?;
            for candidate in batch {
                let is_associated = candidate.run().is_ok_and(|(workspace, run)| {
                    associated.contains(&(workspace.clone(), run.clone()))
                });
                if !is_associated {
                    window.queue.push_back(candidate);
                }
            }
        }
        Ok(())
    }

    async fn expire_task_candidate(
        &self,
        candidate: repository::TaskCandidate,
        now: UnixNanos,
    ) -> Result<bool, Error> {
        let parsed_id = candidate.parsed_id;
        let Ok((workspace, task_id)) = candidate.task else {
            warn_corrupt_task_group(parsed_id.as_ref());
            return Ok(false);
        };
        match self.expire_group(&workspace, &task_id, now).await {
            Ok(deleted) => Ok(deleted),
            Err(Error::TaskNotFound) => Ok(false),
            Err(error) if error.is_corrupt() => {
                warn_corrupt_task_group(Some(&task_id));
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    async fn expire_standalone_candidate(
        &self,
        candidate: TerminalRunCandidate,
        now: UnixNanos,
    ) -> Result<bool, Error> {
        let (telemetry_id, decoded) = candidate.into_parts();
        let Ok((workspace, run_id)) = decoded else {
            warn_corrupt_standalone_run(telemetry_id.as_ref());
            return Ok(false);
        };
        match self.expire_standalone_run(&workspace, &run_id, now).await {
            Ok(deleted) => Ok(deleted),
            Err(error) if error.is_corrupt() => {
                warn_corrupt_standalone_run(telemetry_id.as_ref());
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// Rechecks and atomically removes one inactive group, including associated work.
    /// An open or unknown goal does not protect history; any nonterminal Run does.
    /// The Task lock serializes begin, completion, ending, and cleanup. Run locks
    /// preserve current lifecycle evidence without reverse Task callbacks.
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
        let Some(cutoff) = now.checked_sub(HISTORY_RETENTION) else {
            return Ok(false);
        };
        let mut transaction = self.database.begin().await?;
        let Some(evidence) =
            coral_run::retention::hold_in_transaction(&mut transaction, workspace, run).await?
        else {
            return Ok(false);
        };
        if evidence
            .terminal_at_unix_nanos()
            .is_none_or(|ended| ended > cutoff.get())
            || interaction_repository::run_task(&mut transaction, workspace, run)
                .await?
                .is_some()
        {
            return Ok(false);
        }
        coral_run::retention::delete_in_transaction(
            &mut transaction,
            workspace,
            run,
            evidence.principal(),
        )
        .await?;
        transaction.commit().await?;
        Ok(true)
    }
}

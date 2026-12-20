//! History Expiry pass and exact-unit retention facets.
use std::collections::VecDeque;
use std::sync::PoisonError;
use std::time::Duration;

use crate::{Error, FoundTaskId, TaskId, TaskModule, interaction_repository, repository};
use coral_db::{Page, PageRequest, PageSize, UnixNanos};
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

/// Maximum number of units one History Expiry pass inspects before yielding.
pub const HISTORY_EXPIRY_PASS_LIMIT: usize = 500;

/// Maximum rows fetched per candidate selection page inside a pass.
const SELECTION_PAGE_LIMIT: u32 = 256;

type CursorKey = (UnixNanos, String);

/// Saved keyset positions when a bounded History Expiry pass stops with more
/// candidates remaining.
#[derive(Clone, Debug)]
pub(crate) struct ExpiryResume {
    cutoff: UnixNanos,
    task_after: Option<CursorKey>,
    run_after: Option<CursorKey>,
}

enum NextUnit {
    Task(repository::TaskCandidate),
    StandaloneRun(TerminalRunCandidate),
}

enum QueuedRun {
    Associated { key: CursorKey },
    Standalone(TerminalRunCandidate),
}

/// Paged keyset selection state for one stream of due history candidates.
struct CandidateWindow<T> {
    queue: VecDeque<T>,
    /// Keyset cursor for the next database page read in this pass.
    page_after: Option<CursorKey>,
    /// Keyset cursor after the last candidate already processed or filtered.
    resume_after: Option<CursorKey>,
    exhausted: bool,
}

impl<T> CandidateWindow<T> {
    fn starting_after(after: Option<CursorKey>) -> Self {
        Self {
            queue: VecDeque::new(),
            page_after: after.clone(),
            resume_after: after,
            exhausted: false,
        }
    }

    fn absorb_page<R>(&mut self, page: Page<R, CursorKey>, mut map: impl FnMut(R) -> T) {
        if let Some(next_after) = page.next_after {
            self.page_after = Some(next_after);
        } else {
            self.exhausted = true;
        }
        self.queue.extend(page.items.into_iter().map(&mut map));
    }

    fn has_remaining(&self) -> bool {
        !self.queue.is_empty() || !self.exhausted
    }
}

fn drain_leading_associated(
    window: &mut CandidateWindow<QueuedRun>,
    associated_skipped: &mut usize,
) {
    while matches!(window.queue.front(), Some(QueuedRun::Associated { .. })) {
        let Some(QueuedRun::Associated { key }) = window.queue.pop_front() else {
            break;
        };
        window.resume_after = Some(key);
        *associated_skipped += 1;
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
    /// first, and inspects up to `bound` units, expiring each due unit in its
    /// own transaction.
    ///
    /// Both candidate rechecks (deleted, refused, or corrupt units) and
    /// filtered Task-associated Run scans are budgeted by `bound`. When more
    /// candidates remain, `reached_bound` is `true` and the Module records a
    /// resume cursor so the next pass continues past already-skipped rows.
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
        let clamped = u32::try_from(bound.min(SELECTION_PAGE_LIMIT as usize)).unwrap_or(0);
        let Some(page_size) = PageSize::new(clamped) else {
            return Ok(ExpiredHistory::default());
        };

        let (initial_task_after, initial_run_after) = self
            .expiry_resume
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .filter(|resume| cutoff >= resume.cutoff)
            .map_or((None, None), |resume| (resume.task_after, resume.run_after));

        let mut expired = ExpiredHistory::default();
        let mut tasks = CandidateWindow::starting_after(initial_task_after);
        let mut runs = CandidateWindow::starting_after(initial_run_after);
        let mut rechecks_used = 0_usize;
        let mut associated_skipped = 0_usize;

        while rechecks_used < bound {
            self.refill_due_tasks(cutoff, page_size, &mut tasks).await?;
            self.refill_due_standalone_runs(
                cutoff,
                page_size,
                bound,
                &mut associated_skipped,
                &mut runs,
            )
            .await?;

            let next = match (tasks.queue.front(), runs.queue.front()) {
                (Some(task), Some(QueuedRun::Standalone(run)))
                    if task.last_activity_at <= run.terminal_at() =>
                {
                    tasks.queue.pop_front().map(NextUnit::Task)
                }
                (Some(_) | None, Some(QueuedRun::Standalone(_))) => match runs.queue.pop_front() {
                    Some(QueuedRun::Standalone(run)) => Some(NextUnit::StandaloneRun(run)),
                    Some(QueuedRun::Associated { .. }) | None => None,
                },
                (Some(_), None) => tasks.queue.pop_front().map(NextUnit::Task),
                (None, None) | (_, Some(QueuedRun::Associated { .. })) => None,
            };
            let Some(next) = next else {
                break;
            };
            rechecks_used += 1;
            match next {
                NextUnit::Task(candidate) => {
                    let key = (candidate.last_activity_at, candidate.cursor_id.clone());
                    if self.expire_task_candidate(candidate, now).await? {
                        expired.groups += 1;
                        metric::history_expired(HistoryUnitKind::TaskGroup);
                    }
                    tasks.resume_after = Some(key);
                }
                NextUnit::StandaloneRun(candidate) => {
                    let key = (candidate.terminal_at(), candidate.cursor_id().to_owned());
                    if self.expire_standalone_candidate(candidate, now).await? {
                        expired.standalone_runs += 1;
                        metric::history_expired(HistoryUnitKind::StandaloneRun);
                    }
                    runs.resume_after = Some(key);
                    drain_leading_associated(&mut runs, &mut associated_skipped);
                }
            }
        }

        if tasks.has_remaining() || runs.has_remaining() {
            expired.reached_bound = true;
            *self
                .expiry_resume
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(ExpiryResume {
                cutoff,
                task_after: tasks.resume_after,
                run_after: runs.resume_after,
            });
        }
        Ok(expired)
    }

    async fn refill_due_tasks(
        &self,
        cutoff: UnixNanos,
        size: PageSize,
        window: &mut CandidateWindow<repository::TaskCandidate>,
    ) -> Result<(), Error> {
        if !window.queue.is_empty() || window.exhausted {
            return Ok(());
        }
        let request = PageRequest {
            after: window.page_after.clone(),
            size,
        };
        let page = repository::due_groups(&self.database, cutoff, &request).await?;
        window.absorb_page(page, std::convert::identity);
        Ok(())
    }

    async fn refill_due_standalone_runs(
        &self,
        cutoff: UnixNanos,
        page_size: PageSize,
        bound: usize,
        associated_skipped: &mut usize,
        window: &mut CandidateWindow<QueuedRun>,
    ) -> Result<(), Error> {
        drain_leading_associated(window, associated_skipped);
        while window.queue.is_empty() && !window.exhausted && *associated_skipped < bound {
            let remaining_scan = bound.saturating_sub(*associated_skipped);
            let max_page = usize::try_from(page_size.get()).unwrap_or(1);
            let raw_size = u32::try_from(remaining_scan.min(max_page)).unwrap_or(1);
            let Some(size) = PageSize::new(raw_size) else {
                break;
            };
            let request = PageRequest {
                after: window.page_after.clone(),
                size,
            };
            let mut snapshot = self.database.begin_read_snapshot().await?;
            let page = coral_run::retention::terminal_before_in_transaction(
                &mut snapshot,
                cutoff,
                &request,
            )
            .await?;
            let decoded: Vec<(WorkspaceId, coral_run::RunId)> = page
                .items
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
            window.absorb_page(page, |candidate| {
                let is_associated = candidate.run().is_ok_and(|(workspace, run)| {
                    associated.contains(&(workspace.clone(), run.clone()))
                });
                if is_associated {
                    QueuedRun::Associated {
                        key: (candidate.terminal_at(), candidate.cursor_id().to_owned()),
                    }
                } else {
                    QueuedRun::Standalone(candidate)
                }
            });
            drain_leading_associated(window, associated_skipped);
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
        match repository::sub_agent_retention(&mut transaction, workspace, task_id, now).await? {
            repository::SubAgentRetention::Active => return Ok(false),
            repository::SubAgentRetention::Inactive {
                last_activity_at: Some(at),
            } if at > cutoff => return Ok(false),
            repository::SubAgentRetention::Inactive { .. } => {}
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

//! Durable Task lifecycle and Principal-specific visibility for Coral.
//!
//! This private domain Module is the transport-neutral Interface for starting,
//! ending, and inspecting Tasks and orchestrating attributed Run submissions
//! above the Task-free Run module. It generates every Task identity, preserves
//! Workspace and Principal attribution, bounds declared intent, and owns the
//! one-way transition to a terminal success or failure outcome.
//!
//! # Interface
//!
//! - [`TaskModule::start`] generates and durably starts one attributed Task.
//! - [`TaskCommands::submit_new_task`] starts a Task with its first Run, so a
//!   refused Program starts none.
//! - [`TaskModule::end`] records the first terminal outcome and returns the
//!   durable winner of a concurrent terminal race.
//! - [`TaskModule::hold_open_in_transaction`] keeps the caller's open Task from
//!   ending before the caller's transaction commits.
//! - [`TaskModule::check_open`] checks the same on a read snapshot, holding
//!   nothing.
//! - [`TaskModule::get`] and [`TaskModule::list`] apply Principal-specific
//!   confidentiality through the same Interface used by callers.
//! - [`TaskCommands`] begins a submission attempt before admission and commits
//!   Run acceptance, Task association, and attempt completion in one transaction.
//! - [`TaskModule::activity_roots`] and [`TaskModule::activity_interactions`] read bounded
//!   summary-only hierarchy pages. Exact scope checks do not browse or count neighbors.
//!   Context impact sums all retained discovery response bytes and accepted Run totals,
//!   independent of child paging. Authoring attempts are not applicable
//!   to this metric and do not suppress the parent total. No participating attempts
//!   measures zero; missing discovery or execution measurements remain unavailable.
//! - [`TaskModule::inspect_run`], [`TaskModule::inspect_run_event`],
//!   [`TaskModule::inspect_invocation`] and [`TaskModule::activity_run_entries`] compose
//!   Run-owned evidence with independently authorized Task submission metadata in one
//!   read snapshot. Standalone Runs have no synthetic association.
//! - [`TaskModule::interactions`] and [`TaskModule::interaction`] separate bounded
//!   summaries from exact private evidence.
//! - [`TaskModule::expire_history`] deletes due Task groups and standalone Runs in
//!   bounded oldest-first passes; [`TaskModule::expire_group`] and
//!   [`TaskModule::expire_standalone_run`] recheck one exact unit.
//!
//! # Invariants
//!
//! Callers cannot supply Task identifiers. Every externally influenced read or
//! write matches both Workspace and Task identity. A User sees that User's
//! Tasks; Workspace Owners additionally see Workspace-owned Agent
//! Tasks but never another User's Tasks. Agents can start and end their own
//! identified Tasks but cannot inspect Task history. Ending a Task cannot
//! change its Workspace, Principal, intent, or start evidence. Closure rejects new
//! attempts, but begun attempts may complete and accepted Runs continue.
//! Incomplete attempts never authorize replay. Task-group inactivity expires open
//! goals too; associated nonterminal Runs protect the whole group.
//!
//! The Module reads no process environment. Adapters supply current
//! authenticated Principal and time evidence explicitly. For a reading the
//! Module takes itself, such as the recheck after transaction work or an
//! Attempt's time, it holds the clock bootstrap gives it
//! ([`TaskModule::with_clock`]). Persistence rows and transport envelopes do
//! not cross the Interface.

mod activity;
pub use activity::{
    ActivityIdentity, ActivityInteraction, ActivityInteractions, ActivityRoot, ActivityRoots,
    ActivityWindow, ActivityWindowPage, InteractionWindow, TaskIdentity,
};
mod execution_history;
pub use execution_history::{
    ActionRun, ActivityRunEntries, ExecutionHistory, RequiredActions, SettledApproval,
    SettledApprovals, TaskSubmission,
};
mod commands;
mod error;
mod interaction;
mod interaction_repository;
mod repository;
mod retention;
mod types;
pub mod usage;
#[cfg(any(test, feature = "test-fixtures"))]
pub use commands::RetainedChange;
pub use commands::TaskCommands;
pub use interaction::{
    AttemptEvidence, AttemptFailure, AttemptKind, AttemptOutcome, AttributedCommand,
    DiscoveryContext, InteractionDetail, InteractionId, InteractionSummary, NewTaskCommand,
    SubAgentOrigin,
};
pub use retention::{
    ExpiredHistory, HISTORY_EXPIRY_FIRST_DELAY, HISTORY_EXPIRY_INTERVAL, HISTORY_EXPIRY_PASS_LIMIT,
    HISTORY_EXPIRY_SOON, HISTORY_RETENTION, SubAgentRetention, SubAgentTurnEvidence,
};

use std::sync::Arc;

use coral_db::{Database, UnixNanos};
use coral_telemetry::safe;
use coral_workspace::{
    AuthenticatedPrincipal, PrincipalWorkspaceEvidence, WorkspaceAction, WorkspaceId,
    WorkspaceModule, WorkspaceRole,
};

pub use error::Error;
pub use types::{
    FoundTaskId, INTENT_QUERY_MAX_CHARS, INTENT_QUERY_MIN_CHARS, IntentQuery, MatchingRuns,
    TASK_FEEDBACK_MAX_CHARS, TASK_INTENT_MAX_CHARS, Task, TaskId, TaskIntent, TaskOutcome,
};

/// Durable Task lifecycle and visibility Module.
#[derive(Clone)]
pub struct TaskModule {
    database: Arc<Database>,
    workspaces: WorkspaceModule,
    /// Dates what the Module and its commands record, and what they recheck
    /// a caller's authority by after transaction work.
    clock: Arc<dyn coral_db::Clock>,
    /// Optional Sub-agent retention facet registered by `coral-agent` at
    /// startup so `coral-task` never queries `sub_agent_*` tables directly.
    pub(crate) sub_agent_retention: Arc<std::sync::OnceLock<Arc<dyn SubAgentRetention>>>,
    /// Where a bounded History Expiry pass resumes on its next short-wait run
    /// so skipped or refused candidates at the head of an index cannot starve
    /// later due units.
    pub(crate) expiry_resume: Arc<std::sync::Mutex<Option<retention::ExpiryResume>>>,
    #[cfg(test)]
    pub(crate) retention_control: Arc<crate::command_tests::Control>,
}

impl TaskModule {
    /// Builds the Module from initialized persistence and Workspace authority.
    /// It reads the host's clock until [`Self::with_clock`] replaces it.
    #[must_use]
    pub fn new(database: Arc<Database>, workspaces: WorkspaceModule) -> Self {
        Self {
            database,
            workspaces,
            clock: Arc::new(coral_db::SystemClock),
            sub_agent_retention: Arc::default(),
            expiry_resume: Arc::default(),
            #[cfg(test)]
            retention_control: Arc::default(),
        }
    }

    /// Registers the Sub-agent retention facet across every clone of this
    /// Module. Only the first call sets it.
    pub fn set_sub_agent_retention(&self, retention: Arc<dyn SubAgentRetention>) {
        let _already_set = self.sub_agent_retention.set(retention);
    }

    /// Replaces the system clock, so that bootstrap gives the Module the
    /// Coral Instance's one clock and a test drives time. A
    /// [`TaskCommands`] built over this Module reads the same clock.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn coral_db::Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Reads the Module's clock.
    pub(crate) fn now(&self) -> UnixNanos {
        self.clock.now()
    }

    /// Generates an identity and durably starts one Task.
    ///
    /// # Errors
    ///
    /// Returns an authority or persistence error. Failure creates no Task.
    pub async fn start(
        &self,
        actor: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        intent: TaskIntent,
        started_at: UnixNanos,
    ) -> Result<Task, Error> {
        let mut transaction = self.database.begin().await?;
        let task = self
            .start_in_transaction(&mut transaction, actor, workspace_id, intent, started_at)
            .await?;
        transaction.commit().await?;
        Ok(task)
    }

    /// Starts one Task in the caller's transaction, so its first attempt can
    /// commit with it.
    pub(crate) async fn start_in_transaction(
        &self,
        transaction: &mut coral_db::Transaction<'_>,
        actor: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        intent: TaskIntent,
        started_at: UnixNanos,
    ) -> Result<Task, Error> {
        self.workspaces
            .check_principal_inspection_in_transaction(transaction, actor, workspace_id, started_at)
            .await?
            .require_current_at(self.now())?;
        // The primary key proves the identifier unused: a conflict writes
        // nothing, and the next attempt draws fresh words.
        let mut attempts = 0;
        loop {
            let task = Task::new(
                TaskId::generate()?,
                workspace_id.clone(),
                actor.principal().clone(),
                intent.clone(),
                None,
                None,
                started_at,
                None,
            );
            if repository::insert(transaction, &task).await? {
                return Ok(task);
            }
            attempts += 1;
            if attempts == coral_identifier::ISSUE_ATTEMPTS {
                return Err(Error::IdentifierIssuance(format!(
                    "{attempts} identifiers in a row were already in use"
                )));
            }
        }
    }

    /// Holds the open Task that `actor` started until the caller's write
    /// transaction ends, so the Task cannot end before the caller commits.
    /// Call it first in the transaction: it locks the Task, then the caller's
    /// Workspace authority, in the order [`Self::end`] does. Check the
    /// returned authority again (`require_current_at`) before committing.
    ///
    /// # Errors
    ///
    /// [`Error::TaskNotFound`] for an absent Task, another Principal's Task
    /// or an inaccessible Workspace. [`Error::TaskClosed`] for an ended Task.
    pub async fn hold_open_in_transaction(
        &self,
        transaction: &mut coral_db::Transaction<'_>,
        actor: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        task_id: &TaskId,
    ) -> Result<(Task, PrincipalWorkspaceEvidence), Error> {
        self.hold_open(transaction, actor, workspace_id, task_id, concealed)
            .await
    }

    /// Holds the open Task that `actor` started, reads `clock` after acquiring
    /// the locks, verifies that `actor`'s Workspace authority is still current
    /// at that instant, and advances the Task's qualifying activity timestamp
    /// to at least that instant.
    ///
    /// # Errors
    ///
    /// Returns the refusals of [`Self::hold_open_in_transaction`] or
    /// persistence failure.
    pub async fn record_open_activity_in_transaction(
        &self,
        transaction: &mut coral_db::Transaction<'_>,
        actor: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        task_id: &TaskId,
        clock: &dyn coral_db::Clock,
    ) -> Result<(Task, UnixNanos), Error> {
        let (task, authority) = self
            .hold_open_in_transaction(transaction, actor, workspace_id, task_id)
            .await?;
        #[cfg(test)]
        self.retention_control
            .pause(crate::command_tests::Checkpoint::OpenActivityLocked)
            .await;
        let now = clock.now();
        authority.require_current_at(now)?;
        repository::touch(transaction, workspace_id, task_id, now).await?;
        Ok((task, now))
    }

    /// Checks that `actor` can still use the open Task it started, as
    /// [`Self::hold_open_in_transaction`] does, on a read snapshot that holds
    /// nothing.
    ///
    /// # Errors
    ///
    /// The refusals of [`Self::hold_open_in_transaction`].
    pub async fn check_open(
        &self,
        actor: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        task_id: &TaskId,
    ) -> Result<(), Error> {
        let mut transaction = self.database.begin_read_snapshot().await?;
        self.workspaces
            .check_principal_inspection_in_snapshot(
                &mut transaction,
                actor,
                workspace_id,
                self.now(),
            )
            .await
            .map_err(concealed)?;
        let task =
            repository::find_attributed(&mut transaction, workspace_id, task_id, actor.principal())
                .await?
                .ok_or(Error::TaskNotFound)?;
        transaction.commit().await?;
        if task.outcome().is_some() {
            return Err(Error::TaskClosed);
        }
        Ok(())
    }

    /// The Task that the Run was submitted in, if it was submitted in one.
    /// It checks no Principal: the caller already acts as the Run's.
    /// # Errors
    /// Returns a persistence failure.
    pub async fn run_task(
        &self,
        workspace_id: &WorkspaceId,
        run_id: &coral_run::RunId,
    ) -> Result<Option<TaskId>, Error> {
        let mut transaction = self.database.begin_read_snapshot().await?;
        let task = interaction_repository::run_task(&mut transaction, workspace_id, run_id).await?;
        transaction.commit().await?;
        Ok(task)
    }

    /// Whether the Run was submitted by a Sub-agent in this Workspace.
    /// The caller already acts as the Run's Principal.
    /// # Errors
    /// Returns a persistence failure.
    pub async fn run_started_by_sub_agent(
        &self,
        workspace_id: &WorkspaceId,
        run_id: &coral_run::RunId,
    ) -> Result<bool, Error> {
        let mut transaction = self.database.begin_read_snapshot().await?;
        let started = interaction_repository::run_started_by_sub_agent(
            &mut transaction,
            workspace_id,
            run_id,
        )
        .await?;
        transaction.commit().await?;
        Ok(started)
    }

    /// [`Self::hold_open_in_transaction`], with `refused` deciding what a
    /// Workspace refusal becomes.
    pub(crate) async fn hold_open(
        &self,
        transaction: &mut coral_db::Transaction<'_>,
        actor: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        task_id: &TaskId,
        refused: fn(coral_workspace::Error) -> Error,
    ) -> Result<(Task, PrincipalWorkspaceEvidence), Error> {
        if !repository::hold(transaction, workspace_id, task_id).await? {
            return Err(Error::TaskNotFound);
        }
        let authority = self
            .workspaces
            .check_principal_inspection_in_transaction(transaction, actor, workspace_id, self.now())
            .await
            .map_err(refused)?;
        let task = repository::find_attributed(
            &mut *transaction,
            workspace_id,
            task_id,
            actor.principal(),
        )
        .await?
        .ok_or(Error::TaskNotFound)?;
        // The caller runs in its own caller's span, such as an MCP tool call's.
        tracing::Span::current().record("coral.task.id", safe::id(&task.telemetry_id()));
        if task.outcome().is_some() {
            return Err(Error::TaskClosed);
        }
        Ok((task, authority))
    }

    /// Returns one Task when it is visible to the current Principal.
    ///
    /// # Errors
    ///
    /// An absent Task, inaccessible Workspace, and concealed Task all return
    /// [`Error::TaskNotFound`].
    pub async fn get(
        &self,
        actor: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        task_id: &TaskId,
    ) -> Result<Task, Error> {
        let mut transaction = self.database.begin_read_snapshot().await?;
        let task = self
            .visible_in_transaction(&mut transaction, actor, workspace_id, task_id)
            .await?;
        transaction.commit().await?;
        Ok(task)
    }

    /// Lists current Tasks visible to one Principal in one Workspace.
    ///
    /// # Errors
    ///
    /// Returns an authority or persistence error. Agents cannot list Task
    /// history.
    pub async fn list(
        &self,
        actor: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
    ) -> Result<Vec<Task>, Error> {
        let include_workspace_agents = self.inspection_scope(actor, workspace_id, false).await?;
        repository::list_visible(
            &self.database,
            workspace_id,
            actor.principal(),
            include_workspace_agents,
        )
        .await
    }

    async fn inspection_scope(
        &self,
        actor: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        conceal_resource: bool,
    ) -> Result<bool, Error> {
        let Some(user) = actor.authenticated_user() else {
            return if conceal_resource {
                Err(Error::TaskNotFound)
            } else {
                Err(Error::PermissionDenied(
                    "Agents cannot inspect Task history",
                ))
            };
        };
        match self
            .workspaces
            .check(user, workspace_id, WorkspaceAction::Inspect)
            .await
        {
            Ok(evidence) => Ok(evidence.effective_role() == WorkspaceRole::Owner),
            Err(error) if conceal_resource && error.denies_access() => Err(Error::TaskNotFound),
            Err(error) => Err(error.into()),
        }
    }

    /// Records outcome, optional feedback, and terminal time atomically.
    ///
    /// Concurrent callers receive the first durable completion, including absent feedback.
    /// Repeated ending cannot change feedback or renew retention.
    ///
    /// # Errors
    ///
    /// An absent or concealed Task returns [`Error::TaskNotFound`].
    pub async fn end(
        &self,
        actor: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        task_id: &TaskId,
        outcome: TaskOutcome,
        feedback: Option<&str>,
        ended_at: UnixNanos,
    ) -> Result<Task, Error> {
        if let Some(value) = feedback {
            types::validate_feedback(value)?;
        }
        let mut transaction = self.database.begin().await?;
        if !repository::hold(&mut transaction, workspace_id, task_id).await? {
            return Err(Error::TaskNotFound);
        }
        self.workspaces
            .check_principal_inspection_in_transaction(
                &mut transaction,
                actor,
                workspace_id,
                ended_at,
            )
            .await
            .map_err(|error| {
                if error.denies_access() {
                    Error::TaskNotFound
                } else {
                    error.into()
                }
            })?
            .require_current_at(self.now())?;
        let task = repository::complete_for_principal(
            &mut transaction,
            workspace_id,
            task_id,
            actor.principal(),
            outcome,
            feedback,
            ended_at,
        )
        .await?
        .ok_or(Error::TaskNotFound)?;
        transaction.commit().await?;
        Ok(task)
    }

    async fn visible_in_transaction(
        &self,
        transaction: &mut coral_db::Transaction<'_>,
        actor: &AuthenticatedPrincipal,
        workspace: &WorkspaceId,
        task: &TaskId,
    ) -> Result<Task, Error> {
        let user = actor.authenticated_user().ok_or(Error::TaskNotFound)?;
        let authority = self
            .workspaces
            .check_in_transaction(transaction, user, workspace, WorkspaceAction::Inspect)
            .await
            .map_err(|error| {
                if error.denies_access() {
                    Error::TaskNotFound
                } else {
                    error.into()
                }
            })?;
        repository::find_visible(
            transaction,
            workspace,
            task,
            actor.principal(),
            authority.effective_role() == WorkspaceRole::Owner,
        )
        .await?
        .ok_or(Error::TaskNotFound)
    }

    /// Lists a bounded chronological page without loading private exact evidence.
    /// # Errors
    /// Reauthorizes Task visibility; rejects invalid bounds and concealed cursors.
    pub async fn interactions(
        &self,
        actor: &AuthenticatedPrincipal,
        workspace: &WorkspaceId,
        task: &TaskId,
        after: Option<&InteractionId>,
        limit: u16,
    ) -> Result<Vec<InteractionSummary>, Error> {
        if !(1..=100).contains(&limit) {
            return Err(Error::InvalidInput(
                "interaction limit must be between 1 and 100".into(),
            ));
        }
        let mut transaction = self.database.begin_read_snapshot().await?;
        self.visible_in_transaction(&mut transaction, actor, workspace, task)
            .await?;
        let page =
            interaction_repository::list(&mut transaction, workspace, task, after, limit).await?;
        transaction.commit().await?;
        Ok(page)
    }

    /// Reads exact retained evidence without consulting today's catalog.
    /// # Errors
    /// Conceals inaccessible goals and unavailable interactions.
    pub async fn interaction(
        &self,
        actor: &AuthenticatedPrincipal,
        workspace: &WorkspaceId,
        task: &TaskId,
        id: &InteractionId,
    ) -> Result<InteractionDetail, Error> {
        let mut transaction = self.database.begin_read_snapshot().await?;
        self.visible_in_transaction(&mut transaction, actor, workspace, task)
            .await?;
        let detail = interaction_repository::detail(&mut transaction, workspace, task, id).await?;
        transaction.commit().await?;
        Ok(detail)
    }
}

/// A Workspace refusal as a caller of a Task reads it: one that denies access
/// does not say that the Task exists.
fn concealed(refusal: coral_workspace::Error) -> Error {
    if refusal.denies_access() {
        Error::TaskNotFound
    } else {
        refusal.into()
    }
}

#[cfg(test)]
mod command_tests;
#[cfg(test)]
mod tests;

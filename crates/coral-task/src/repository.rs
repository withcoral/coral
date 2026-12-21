pub(crate) mod activity;
use sea_query::{Condition, Expr, ExprTrait as _, Iden, OnConflict, Order, Query};
use sqlx::FromRow;

use coral_db::{
    Database, Page, PageRequest, QueryExecutor, UnixNanos, keyset_after, text_key_order,
};
use coral_workspace::{Principal, PrincipalId, PrincipalKind, WorkspaceId};

use crate::{Error, Task, TaskId, TaskIntent, TaskOutcome};

#[derive(Iden)]
enum TaskRecords {
    Table,
    Id,
    WorkspaceId,
    PrincipalId,
    PrincipalKind,
    Intent,
    Outcome,
    Feedback,
    StartedAtUnixNanos,
    EndedAtUnixNanos,
    LastActivityAtUnixNanos,
}

#[derive(Iden)]
enum SubAgentRecords {
    Table,
    Id,
    WorkspaceId,
    TaskId,
}

#[derive(Iden)]
enum SubAgentTurns {
    Table,
    WorkspaceId,
    SubAgentId,
    State,
    Answer,
    Failure,
    LeaseExpiresAtUnixNanos,
    StartedAtUnixNanos,
    EndedAtUnixNanos,
}

#[derive(Debug, FromRow)]
struct TaskRow {
    id: String,
    workspace_id: String,
    principal_id: String,
    principal_kind: String,
    intent: String,
    outcome: Option<String>,
    feedback: Option<String>,
    started_at_unix_nanos: UnixNanos,
    ended_at_unix_nanos: Option<UnixNanos>,
}

impl TaskRow {
    fn decode(self) -> Result<Task, Error> {
        let id = TaskId::parse(&self.id)
            .map_err(|_parse_error| Error::CorruptData("Task has invalid identity".to_string()))?;
        let workspace_id = WorkspaceId::parse(&self.workspace_id).map_err(|_parse_error| {
            Error::CorruptData("Task has invalid Workspace identity".to_string())
        })?;
        let principal_id = PrincipalId::parse(&self.principal_id).map_err(|_parse_error| {
            Error::CorruptData("Task has invalid Principal identity".to_string())
        })?;
        let principal_kind = PrincipalKind::from_storage_str(&self.principal_kind)?;
        let intent = TaskIntent::parse(&self.intent)
            .map_err(|_parse_error| Error::CorruptData("Task has invalid intent".to_string()))?;
        let outcome = self
            .outcome
            .as_deref()
            .map(TaskOutcome::from_storage_str)
            .transpose()?;
        if let Some(value) = &self.feedback {
            crate::types::validate_feedback(value)
                .map_err(|_invalid| Error::CorruptData("Task has invalid feedback".into()))?;
        }
        if (outcome.is_none() && self.feedback.is_some())
            || outcome.is_some() != self.ended_at_unix_nanos.is_some()
            || self
                .ended_at_unix_nanos
                .is_some_and(|ended| ended < self.started_at_unix_nanos)
        {
            return Err(Error::CorruptData(
                "Task has inconsistent terminal evidence".to_string(),
            ));
        }
        Ok(Task::new(
            id,
            workspace_id,
            Principal::from_parts(principal_id, principal_kind),
            intent,
            outcome,
            self.feedback,
            self.started_at_unix_nanos,
            self.ended_at_unix_nanos,
        ))
    }
}

/// Inserts the Task row. `false` means a Task with this identifier already
/// exists and nothing was written: the caller draws a new identifier.
pub(super) async fn insert(
    database: &mut coral_db::Transaction<'_>,
    task: &Task,
) -> Result<bool, Error> {
    let statement = Query::insert()
        .into_table(TaskRecords::Table)
        .columns([
            TaskRecords::Id,
            TaskRecords::WorkspaceId,
            TaskRecords::PrincipalId,
            TaskRecords::PrincipalKind,
            TaskRecords::Intent,
            TaskRecords::Outcome,
            TaskRecords::StartedAtUnixNanos,
            TaskRecords::EndedAtUnixNanos,
            TaskRecords::LastActivityAtUnixNanos,
        ])
        .values_panic([
            Expr::val(task.id().to_string()),
            Expr::val(task.workspace_id().to_string()),
            Expr::val(task.principal().id().as_str()),
            Expr::val(task.principal().kind().as_storage_str()),
            Expr::val(task.intent().as_str()),
            Expr::val(Option::<String>::None),
            Expr::val(task.started_at()),
            Expr::val(Option::<UnixNanos>::None),
            Expr::val(task.started_at()),
        ])
        .on_conflict(OnConflict::column(TaskRecords::Id).do_nothing().to_owned())
        .to_owned();
    let rows = database.execute_change(statement).await?;
    Ok(rows == 1)
}

pub(super) async fn find_visible(
    database: impl QueryExecutor,
    workspace_id: &WorkspaceId,
    task_id: &TaskId,
    principal: &Principal,
    include_workspace_agents: bool,
) -> Result<Option<Task>, Error> {
    let statement = base_select()
        .and_where(Expr::col(TaskRecords::WorkspaceId).eq(workspace_id.to_string()))
        .and_where(Expr::col(TaskRecords::Id).eq(task_id.to_string()))
        .cond_where(visibility_condition(principal, include_workspace_agents))
        .to_owned();
    let row: Option<TaskRow> = database.fetch_optional(statement).await?;
    row.map(TaskRow::decode).transpose()
}

pub(super) async fn find_attributed(
    executor: impl QueryExecutor,
    workspace_id: &WorkspaceId,
    task_id: &TaskId,
    principal: &Principal,
) -> Result<Option<Task>, Error> {
    let row: Option<TaskRow> = executor
        .fetch_optional(find_statement(workspace_id, task_id, principal))
        .await?;
    row.map(TaskRow::decode).transpose()
}

pub(super) async fn complete_for_principal(
    transaction: &mut coral_db::Transaction<'_>,
    workspace_id: &WorkspaceId,
    task_id: &TaskId,
    principal: &Principal,
    outcome: TaskOutcome,
    feedback: Option<&str>,
    ended_at: UnixNanos,
) -> Result<Option<Task>, Error> {
    let statement = Query::update()
        .table(TaskRecords::Table)
        .values([
            (TaskRecords::Outcome, Expr::val(outcome.as_storage_str())),
            (TaskRecords::Feedback, Expr::val(feedback)),
            (TaskRecords::EndedAtUnixNanos, Expr::val(ended_at)),
        ])
        .and_where(Expr::col(TaskRecords::WorkspaceId).eq(workspace_id.to_string()))
        .and_where(Expr::col(TaskRecords::Id).eq(task_id.to_string()))
        .and_where(Expr::col(TaskRecords::PrincipalId).eq(principal.id().as_str()))
        .and_where(Expr::col(TaskRecords::PrincipalKind).eq(principal.kind().as_storage_str()))
        .and_where(Expr::col(TaskRecords::Outcome).is_null())
        .and_where(Expr::col(TaskRecords::StartedAtUnixNanos).lte(ended_at))
        .to_owned();
    let changed = transaction.execute_change(statement).await? == 1;
    let task = find_attributed(&mut *transaction, workspace_id, task_id, principal).await?;
    if !changed && task.as_ref().is_some_and(|task| task.outcome().is_none()) {
        return Err(Error::InvalidInput(
            "Task end time cannot precede its start time".to_string(),
        ));
    }
    if changed {
        touch(transaction, workspace_id, task_id, ended_at).await?;
    }
    Ok(task)
}

fn find_statement(
    workspace_id: &WorkspaceId,
    task_id: &TaskId,
    principal: &Principal,
) -> sea_query::SelectStatement {
    base_select()
        .and_where(Expr::col(TaskRecords::WorkspaceId).eq(workspace_id.to_string()))
        .and_where(Expr::col(TaskRecords::Id).eq(task_id.to_string()))
        .and_where(Expr::col(TaskRecords::PrincipalId).eq(principal.id().as_str()))
        .and_where(Expr::col(TaskRecords::PrincipalKind).eq(principal.kind().as_storage_str()))
        .to_owned()
}

pub(super) async fn list_visible(
    database: &Database,
    workspace_id: &WorkspaceId,
    principal: &Principal,
    include_workspace_agents: bool,
) -> Result<Vec<Task>, Error> {
    let statement = base_select()
        .and_where(Expr::col(TaskRecords::WorkspaceId).eq(workspace_id.to_string()))
        .cond_where(visibility_condition(principal, include_workspace_agents))
        .order_by(TaskRecords::StartedAtUnixNanos, Order::Asc)
        .order_by(TaskRecords::Id, Order::Asc)
        .to_owned();
    let rows: Vec<TaskRow> = database.fetch_all(statement).await?;
    rows.into_iter().map(TaskRow::decode).collect()
}

fn visibility_condition(principal: &Principal, include_workspace_agents: bool) -> Condition {
    let own_tasks = Condition::all()
        .add(Expr::col(TaskRecords::PrincipalId).eq(principal.id().as_str()))
        .add(Expr::col(TaskRecords::PrincipalKind).eq(principal.kind().as_storage_str()));
    let condition = Condition::any().add(own_tasks);
    if include_workspace_agents {
        condition
            .add(Expr::col(TaskRecords::PrincipalKind).eq(PrincipalKind::Agent.as_storage_str()))
    } else {
        condition
    }
}

pub(super) type CandidateKey = (UnixNanos, i32, String);

const CANDIDATE_KIND_TASK: i32 = 0;
const CANDIDATE_KIND_RUN: i32 = 1;

pub(super) enum DueUnit {
    Task {
        parsed_id: Option<TaskId>,
        task: Result<(WorkspaceId, TaskId), Error>,
    },
    StandaloneRun {
        telemetry_id: Option<coral_run::HeldRunId>,
        run: Result<(WorkspaceId, coral_run::RunId), Error>,
    },
    AssociatedRun,
}

pub(super) struct DueCandidate {
    pub(super) due_at: UnixNanos,
    pub(super) kind: i32,
    pub(super) cursor_id: String,
    pub(super) unit: DueUnit,
}

impl DueCandidate {
    pub(super) fn key(&self) -> CandidateKey {
        (self.due_at, self.kind, self.cursor_id.clone())
    }
}

/// Lists one forward page of due history units (`task_records` with
/// `last_activity_at_unix_nanos <= cutoff` and `program_run_records` with
#[derive(FromRow)]
struct DueCandidateRow {
    workspace_id: String,
    id: String,
    due_at: UnixNanos,
    kind: i32,
    associated: i32,
}

impl DueCandidateRow {
    fn decode(self) -> DueCandidate {
        let unit = if self.kind == CANDIDATE_KIND_TASK {
            let parsed_id = TaskId::parse(&self.id).ok();
            let task = match (WorkspaceId::parse(&self.workspace_id), parsed_id.clone()) {
                (Ok(workspace), Some(task)) => Ok((workspace, task)),
                (Err(_), _) => Err(Error::CorruptData(
                    "Task has invalid Workspace identity".into(),
                )),
                (_, None) => Err(Error::CorruptData("Task has invalid identity".into())),
            };
            DueUnit::Task { parsed_id, task }
        } else if self.associated != 0 {
            DueUnit::AssociatedRun
        } else {
            let parsed_id = coral_run::RunId::parse(&self.id).ok();
            let telemetry_id = parsed_id
                .clone()
                .map(coral_run::retention::telemetry_run_id);
            let run = match (WorkspaceId::parse(&self.workspace_id), parsed_id) {
                (Ok(workspace), Some(run)) => Ok((workspace, run)),
                (Err(_), _) => Err(Error::CorruptData(
                    "Run has invalid Workspace identity".into(),
                )),
                (_, None) => Err(Error::CorruptData("Run has invalid identity".into())),
            };
            DueUnit::StandaloneRun { telemetry_id, run }
        };
        DueCandidate {
            due_at: self.due_at,
            kind: self.kind,
            cursor_id: self.id,
            unit,
        }
    }
}

fn due_tasks_branch(
    system: coral_db::DatabaseSystem,
    cutoff: UnixNanos,
    after: Option<&CandidateKey>,
    lookahead: u64,
) -> sea_query::SelectStatement {
    use sea_query::Alias;

    let task_id_order = text_key_order(system, TaskRecords::Id);
    let mut inner = Query::select();
    inner
        .column(TaskRecords::WorkspaceId)
        .column(TaskRecords::Id)
        .expr_as(
            Expr::col(TaskRecords::LastActivityAtUnixNanos),
            Alias::new("due_at"),
        )
        .from(TaskRecords::Table)
        .and_where(Expr::col(TaskRecords::LastActivityAtUnixNanos).lte(cutoff));
    if let Some((after_at, after_kind, after_id)) = after {
        if *after_kind <= CANDIDATE_KIND_TASK {
            inner
                .and_where(Expr::col(TaskRecords::LastActivityAtUnixNanos).gte(*after_at))
                .and_where(keyset_after(&[
                    (
                        Expr::col(TaskRecords::LastActivityAtUnixNanos),
                        (*after_at).into(),
                        Order::Asc,
                    ),
                    (task_id_order.clone(), after_id.as_str().into(), Order::Asc),
                ]));
        } else {
            inner.and_where(Expr::col(TaskRecords::LastActivityAtUnixNanos).gt(*after_at));
        }
    }
    inner
        .order_by(TaskRecords::LastActivityAtUnixNanos, Order::Asc)
        .order_by_expr(task_id_order, Order::Asc)
        .limit(lookahead);

    let mut branch = Query::select();
    branch
        .columns([
            Alias::new("workspace_id"),
            Alias::new("id"),
            Alias::new("due_at"),
        ])
        .expr_as(Expr::val(CANDIDATE_KIND_TASK), Alias::new("kind"))
        .from_subquery(inner, Alias::new("due_tasks"));
    branch
}

/// Lists one forward page of due history units (`task_records` with
/// `last_activity_at_unix_nanos <= cutoff` and `program_run_records` with
/// `terminal_at_unix_nanos <= cutoff`), ordered oldest first by
/// `(due_at, kind, id)` with bytewise ID order on both databases. Task
/// associations are checked only on the bounded selection.
pub(super) async fn due_candidates(
    database: &Database,
    cutoff: UnixNanos,
    page: &PageRequest<CandidateKey>,
) -> Result<Page<DueCandidate, CandidateKey>, Error> {
    use crate::interaction_repository::TaskInteractions;
    use sea_query::{Alias, CaseStatement, UnionType};

    let system = database.system();
    let lookahead = page.size.lookahead_limit();
    let mut due_tasks = due_tasks_branch(system, cutoff, page.after.as_ref(), lookahead);

    let run_after = page.after.as_ref().map(|(after_at, after_kind, after_id)| {
        let id = (*after_kind >= CANDIDATE_KIND_RUN).then_some(after_id.as_str());
        (*after_at, id)
    });
    let due_runs_inner =
        coral_run::retention::due_terminal_runs(system, cutoff, run_after, lookahead);
    let mut due_runs = Query::select();
    due_runs
        .columns([
            Alias::new("workspace_id"),
            Alias::new("id"),
            Alias::new("due_at"),
        ])
        .expr_as(Expr::val(CANDIDATE_KIND_RUN), Alias::new("kind"))
        .from_subquery(due_runs_inner, Alias::new("due_runs"));
    due_tasks.union(UnionType::All, due_runs);

    let unioned = Alias::new("unioned");
    let unioned_id_order = text_key_order(system, (unioned.clone(), Alias::new("id")));
    let mut bounded_inner = Query::select();
    bounded_inner
        .columns([
            Alias::new("workspace_id"),
            Alias::new("id"),
            Alias::new("due_at"),
            Alias::new("kind"),
        ])
        .from_subquery(due_tasks, unioned)
        .order_by(Alias::new("due_at"), Order::Asc)
        .order_by(Alias::new("kind"), Order::Asc)
        .order_by_expr(unioned_id_order, Order::Asc)
        .limit(lookahead);

    let bounded = Alias::new("bounded");
    let bounded_id_order = text_key_order(system, (bounded.clone(), Alias::new("id")));
    let associated_exists = Expr::exists(
        Query::select()
            .expr(Expr::val(1_i32))
            .from(TaskInteractions::Table)
            .and_where(
                Expr::col((TaskInteractions::Table, TaskInteractions::WorkspaceId))
                    .equals((bounded.clone(), Alias::new("workspace_id"))),
            )
            .and_where(
                Expr::col((TaskInteractions::Table, TaskInteractions::RunId))
                    .equals((bounded.clone(), Alias::new("id"))),
            )
            .to_owned(),
    );
    let associated_expr = CaseStatement::new()
        .case(
            Expr::col((bounded.clone(), Alias::new("kind")))
                .eq(CANDIDATE_KIND_RUN)
                .and(associated_exists),
            Expr::val(1_i32),
        )
        .finally(Expr::val(0_i32));

    let mut outer = Query::select();
    outer
        .columns([
            (bounded.clone(), Alias::new("workspace_id")),
            (bounded.clone(), Alias::new("id")),
            (bounded.clone(), Alias::new("due_at")),
            (bounded.clone(), Alias::new("kind")),
        ])
        .expr_as(associated_expr, Alias::new("associated"))
        .from_subquery(bounded_inner, bounded)
        .order_by(Alias::new("due_at"), Order::Asc)
        .order_by(Alias::new("kind"), Order::Asc)
        .order_by_expr(bounded_id_order, Order::Asc);

    let rows: Vec<DueCandidateRow> = database.fetch_all(outer).await?;
    let candidates = rows.into_iter().map(DueCandidateRow::decode).collect();
    Ok(Page::from_lookahead(
        candidates,
        page.size,
        DueCandidate::key,
    ))
}

pub(super) async fn retention_group(
    transaction: &mut coral_db::Transaction<'_>,
    workspace: &WorkspaceId,
    task: &TaskId,
) -> Result<Option<(Task, UnixNanos)>, Error> {
    #[derive(FromRow)]
    struct RetentionGroupRow {
        #[sqlx(flatten)]
        task: TaskRow,
        last_activity_at_unix_nanos: UnixNanos,
    }
    let row: Option<RetentionGroupRow> = transaction
        .fetch_optional(
            base_select()
                .column(TaskRecords::LastActivityAtUnixNanos)
                .and_where(Expr::col(TaskRecords::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(TaskRecords::Id).eq(task.to_string()))
                .to_owned(),
        )
        .await?;
    row.map(|row| Ok((row.task.decode()?, row.last_activity_at_unix_nanos)))
        .transpose()
}

pub(super) struct SubAgentTurnEvidence {
    /// Highest `lease_expires_at` among `running` Turns of this Task, if any.
    pub(super) latest_running_lease_expires_at: Option<UnixNanos>,
    /// Highest `started_at` or `ended_at` across all Turns of this Task.
    pub(super) latest_turn_timestamp: Option<UnixNanos>,
}

fn sub_agent_turns_join() -> sea_query::SimpleExpr {
    Expr::col((SubAgentTurns::Table, SubAgentTurns::WorkspaceId))
        .equals((SubAgentRecords::Table, SubAgentRecords::WorkspaceId))
        .and(
            Expr::col((SubAgentTurns::Table, SubAgentTurns::SubAgentId))
                .equals((SubAgentRecords::Table, SubAgentRecords::Id)),
        )
}

async fn reject_corrupt_sub_agent_turns(
    transaction: &mut coral_db::Transaction<'_>,
    workspace: &WorkspaceId,
    task: &TaskId,
) -> Result<(), Error> {
    let state = Expr::col((SubAgentTurns::Table, SubAgentTurns::State));
    let answer = Expr::col((SubAgentTurns::Table, SubAgentTurns::Answer));
    let failure = Expr::col((SubAgentTurns::Table, SubAgentTurns::Failure));
    let valid_turn_state = Condition::any()
        .add(
            state
                .clone()
                .is_in(["running", "canceled", "interrupted"])
                .and(answer.clone().is_null())
                .and(failure.clone().is_null()),
        )
        .add(
            state
                .clone()
                .eq("completed")
                .and(answer.clone().is_not_null())
                .and(failure.clone().is_null()),
        )
        .add(
            state
                .eq("failed")
                .and(answer.is_null())
                .and(failure.is_not_null()),
        );
    let corrupt: Option<(i32,)> = transaction
        .fetch_optional(
            Query::select()
                .expr(Expr::val(1_i32))
                .from(SubAgentTurns::Table)
                .inner_join(SubAgentRecords::Table, sub_agent_turns_join())
                .and_where(
                    Expr::col((SubAgentRecords::Table, SubAgentRecords::WorkspaceId))
                        .eq(workspace.to_string()),
                )
                .and_where(
                    Expr::col((SubAgentRecords::Table, SubAgentRecords::TaskId))
                        .eq(task.to_string()),
                )
                .cond_where(valid_turn_state.not())
                .limit(1)
                .to_owned(),
        )
        .await?;
    if corrupt.is_some() {
        return Err(Error::CorruptData(
            "Sub-agent Turn has invalid persisted state".into(),
        ));
    }
    Ok(())
}

/// Validates persisted Turn state encoding for `task`, holds its `running`
/// Turn rows (at most one per Sub-agent) exclusively, and summarizes its
/// historical Turn timestamps in bounded SQL without loading ended Turn rows.
pub(super) async fn hold_sub_agent_turn_evidence(
    transaction: &mut coral_db::Transaction<'_>,
    workspace: &WorkspaceId,
    task: &TaskId,
) -> Result<SubAgentTurnEvidence, Error> {
    reject_corrupt_sub_agent_turns(transaction, workspace, task).await?;

    let running: Vec<(Option<UnixNanos>, UnixNanos)> = transaction
        .fetch_all_locked(
            Query::select()
                .column((SubAgentTurns::Table, SubAgentTurns::StartedAtUnixNanos))
                .column((SubAgentTurns::Table, SubAgentTurns::LeaseExpiresAtUnixNanos))
                .from(SubAgentTurns::Table)
                .inner_join(SubAgentRecords::Table, sub_agent_turns_join())
                .and_where(
                    Expr::col((SubAgentRecords::Table, SubAgentRecords::WorkspaceId))
                        .eq(workspace.to_string()),
                )
                .and_where(
                    Expr::col((SubAgentRecords::Table, SubAgentRecords::TaskId))
                        .eq(task.to_string()),
                )
                .and_where(Expr::col((SubAgentTurns::Table, SubAgentTurns::State)).eq("running"))
                .to_owned(),
            coral_db::RowLock::Exclusive,
        )
        .await?;

    // A passive poll that notices a lapsed Turn marks it `interrupted` at poll
    // time (`ended_at > lease_expires_at`), whereas active endings happen while
    // the Turn holds its lease. Cap passive interruptions at `lease_expires_at`
    // so history reads cannot extend Task retention.
    let ended_at_col = Expr::col((SubAgentTurns::Table, SubAgentTurns::EndedAtUnixNanos));
    let lease_col = Expr::col((SubAgentTurns::Table, SubAgentTurns::LeaseExpiresAtUnixNanos));
    let active_ended_at: Expr = Expr::case(
        Expr::col((SubAgentTurns::Table, SubAgentTurns::State))
            .eq("interrupted")
            .and(ended_at_col.clone().gt(lease_col.clone())),
        lease_col,
    )
    .finally(ended_at_col)
    .into();
    let ended: Option<(Option<UnixNanos>, Option<UnixNanos>)> = transaction
        .fetch_optional(
            Query::select()
                .expr(Expr::col((SubAgentTurns::Table, SubAgentTurns::StartedAtUnixNanos)).max())
                .expr(active_ended_at.max())
                .from(SubAgentTurns::Table)
                .inner_join(SubAgentRecords::Table, sub_agent_turns_join())
                .and_where(
                    Expr::col((SubAgentRecords::Table, SubAgentRecords::WorkspaceId))
                        .eq(workspace.to_string()),
                )
                .and_where(
                    Expr::col((SubAgentRecords::Table, SubAgentRecords::TaskId))
                        .eq(task.to_string()),
                )
                .and_where(Expr::col((SubAgentTurns::Table, SubAgentTurns::State)).ne("running"))
                .to_owned(),
        )
        .await?;

    let mut latest_running_lease_expires_at: Option<UnixNanos> = None;
    let mut latest_turn_timestamp: Option<UnixNanos> = None;
    let observe = |slot: &mut Option<UnixNanos>, instant: Option<UnixNanos>| {
        if let Some(instant) = instant {
            *slot = Some(slot.map_or(instant, |prev| Ord::max(prev, instant)));
        }
    };
    for (started_at, lease_expires_at) in running {
        observe(&mut latest_running_lease_expires_at, Some(lease_expires_at));
        observe(&mut latest_turn_timestamp, started_at);
    }
    if let Some((max_started, max_ended)) = ended {
        observe(&mut latest_turn_timestamp, max_started);
        observe(&mut latest_turn_timestamp, max_ended);
    }
    Ok(SubAgentTurnEvidence {
        latest_running_lease_expires_at,
        latest_turn_timestamp,
    })
}

pub(super) async fn delete_group(
    transaction: &mut coral_db::Transaction<'_>,
    workspace: &WorkspaceId,
    task: &TaskId,
) -> Result<(), Error> {
    transaction
        .execute_change(
            Query::delete()
                .from_table(TaskRecords::Table)
                .and_where(Expr::col(TaskRecords::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(TaskRecords::Id).eq(task.to_string()))
                .to_owned(),
        )
        .await?;
    Ok(())
}

/// Holds the Task's row exclusively for the rest of the transaction, as
/// begin, completion, ending, and cleanup all do; reports whether it exists.
pub(super) async fn hold(
    transaction: &mut coral_db::Transaction<'_>,
    workspace: &WorkspaceId,
    task: &TaskId,
) -> Result<bool, Error> {
    let held: Option<(i64,)> = transaction
        .fetch_optional_locked(
            Query::select()
                .column(TaskRecords::LastActivityAtUnixNanos)
                .from(TaskRecords::Table)
                .and_where(Expr::col(TaskRecords::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(TaskRecords::Id).eq(task.to_string()))
                .to_owned(),
            coral_db::RowLock::Exclusive,
        )
        .await?;
    Ok(held.is_some())
}

pub(super) async fn touch(
    transaction: &mut coral_db::Transaction<'_>,
    workspace: &WorkspaceId,
    task: &TaskId,
    now: UnixNanos,
) -> Result<(), Error> {
    transaction
        .execute_change(
            Query::update()
                .table(TaskRecords::Table)
                .value(TaskRecords::LastActivityAtUnixNanos, now)
                .and_where(Expr::col(TaskRecords::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(TaskRecords::Id).eq(task.to_string()))
                .and_where(Expr::col(TaskRecords::LastActivityAtUnixNanos).lt(now))
                .to_owned(),
        )
        .await?;
    Ok(())
}

fn base_select() -> sea_query::SelectStatement {
    Query::select()
        .columns([
            TaskRecords::Id,
            TaskRecords::WorkspaceId,
            TaskRecords::PrincipalId,
            TaskRecords::PrincipalKind,
            TaskRecords::Intent,
            TaskRecords::Outcome,
            TaskRecords::StartedAtUnixNanos,
            TaskRecords::EndedAtUnixNanos,
            TaskRecords::Feedback,
        ])
        .from(TaskRecords::Table)
        .to_owned()
}

/// Counts the Tasks started in `[start, end)`, across every Workspace. The caller authorizes the read.
///
/// # Errors
///
/// Returns a database failure.
pub async fn tasks_started(
    tx: &mut coral_db::Transaction<'_>,
    start: UnixNanos,
    end: UnixNanos,
) -> Result<u64, Error> {
    let tasks: Option<(i64,)> = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(TaskRecords::Id).count())
                .from(TaskRecords::Table)
                .and_where(Expr::col(TaskRecords::StartedAtUnixNanos).gte(start))
                .and_where(Expr::col(TaskRecords::StartedAtUnixNanos).lt(end))
                .to_owned(),
        )
        .await?;
    Ok(tasks.map_or(0, |(tasks,)| u64::try_from(tasks).unwrap_or_default()))
}

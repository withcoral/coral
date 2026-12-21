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

pub(super) struct TaskCandidate {
    pub(super) last_activity_at: UnixNanos,
    pub(super) cursor_id: String,
    pub(super) parsed_id: Option<TaskId>,
    pub(super) task: Result<(WorkspaceId, TaskId), Error>,
}

/// Lists one forward page of Tasks with `last_activity_at_unix_nanos <= cutoff`,
/// oldest first across Workspaces, ordered by `(last_activity_at, id)` in
/// bytewise ID order on both databases. Each row decodes on its own so a corrupt
/// row does not block later units.
pub(super) async fn due_groups(
    database: &Database,
    cutoff: UnixNanos,
    page: &PageRequest<(UnixNanos, String)>,
) -> Result<Page<TaskCandidate, (UnixNanos, String)>, Error> {
    #[derive(FromRow)]
    struct DueTaskRow {
        workspace_id: String,
        id: String,
        last_activity_at_unix_nanos: UnixNanos,
    }

    let id_order = text_key_order(database.system(), TaskRecords::Id);
    let mut query = Query::select();
    query
        .columns([
            TaskRecords::WorkspaceId,
            TaskRecords::Id,
            TaskRecords::LastActivityAtUnixNanos,
        ])
        .from(TaskRecords::Table)
        .and_where(Expr::col(TaskRecords::LastActivityAtUnixNanos).lte(cutoff));
    if let Some((after_at, after_id)) = &page.after {
        query.and_where(keyset_after(&[
            (
                Expr::col(TaskRecords::LastActivityAtUnixNanos),
                (*after_at).into(),
                Order::Asc,
            ),
            (id_order.clone(), after_id.as_str().into(), Order::Asc),
        ]));
    }
    query
        .order_by(TaskRecords::LastActivityAtUnixNanos, Order::Asc)
        .order_by_expr(id_order, Order::Asc)
        .limit(page.size.lookahead_limit());
    let rows: Vec<DueTaskRow> = database.fetch_all(query).await?;
    let candidates = rows
        .into_iter()
        .map(
            |DueTaskRow {
                 workspace_id,
                 id,
                 last_activity_at_unix_nanos,
             }| {
                let parsed_id = TaskId::parse(&id).ok();
                let task = match (WorkspaceId::parse(&workspace_id), parsed_id.clone()) {
                    (Ok(workspace), Some(task)) => Ok((workspace, task)),
                    (Err(_), _) => Err(Error::CorruptData(
                        "Task has invalid Workspace identity".into(),
                    )),
                    (_, None) => Err(Error::CorruptData("Task has invalid identity".into())),
                };
                TaskCandidate {
                    last_activity_at: last_activity_at_unix_nanos,
                    cursor_id: id,
                    parsed_id,
                    task,
                }
            },
        )
        .collect();
    Ok(Page::from_lookahead(candidates, page.size, |candidate| {
        (candidate.last_activity_at, candidate.cursor_id.clone())
    }))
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

pub(super) enum SubAgentRetention {
    /// At least one Turn of a Sub-agent in this Task is running under an
    /// unexpired lease.
    Active,
    /// Every Turn has ended or its lease has lapsed at or before `now`.
    Inactive { last_activity_at: Option<UnixNanos> },
}

pub(super) async fn sub_agent_retention(
    transaction: &mut coral_db::Transaction<'_>,
    workspace: &WorkspaceId,
    task: &TaskId,
    now: UnixNanos,
) -> Result<SubAgentRetention, Error> {
    #[derive(FromRow)]
    struct SubAgentTurnRetentionRow {
        state: String,
        started_at_unix_nanos: Option<UnixNanos>,
        ended_at_unix_nanos: Option<UnixNanos>,
        lease_expires_at_unix_nanos: UnixNanos,
    }

    let join = Expr::col((SubAgentTurns::Table, SubAgentTurns::WorkspaceId))
        .equals((SubAgentRecords::Table, SubAgentRecords::WorkspaceId))
        .and(
            Expr::col((SubAgentTurns::Table, SubAgentTurns::SubAgentId))
                .equals((SubAgentRecords::Table, SubAgentRecords::Id)),
        );
    let statement = Query::select()
        .column((SubAgentTurns::Table, SubAgentTurns::State))
        .column((SubAgentTurns::Table, SubAgentTurns::StartedAtUnixNanos))
        .column((SubAgentTurns::Table, SubAgentTurns::EndedAtUnixNanos))
        .column((SubAgentTurns::Table, SubAgentTurns::LeaseExpiresAtUnixNanos))
        .from(SubAgentTurns::Table)
        .inner_join(SubAgentRecords::Table, join)
        .and_where(
            Expr::col((SubAgentRecords::Table, SubAgentRecords::WorkspaceId))
                .eq(workspace.to_string()),
        )
        .and_where(
            Expr::col((SubAgentRecords::Table, SubAgentRecords::TaskId)).eq(task.to_string()),
        )
        .to_owned();
    let rows: Vec<SubAgentTurnRetentionRow> = transaction
        .fetch_all_locked(statement, coral_db::RowLock::Exclusive)
        .await?;
    let mut latest: Option<UnixNanos> = None;
    let mut observe = |instant: Option<UnixNanos>| {
        if let Some(instant) = instant {
            latest = Some(latest.map_or(instant, |prev| Ord::max(prev, instant)));
        }
    };
    for row in rows {
        if row.state == "running" {
            if row.lease_expires_at_unix_nanos > now {
                return Ok(SubAgentRetention::Active);
            }
            observe(Some(row.lease_expires_at_unix_nanos));
        }
        observe(row.started_at_unix_nanos);
        observe(row.ended_at_unix_nanos);
    }
    Ok(SubAgentRetention::Inactive {
        last_activity_at: latest,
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

use super::TaskRecords;
use crate::interaction_repository::TaskInteractions;
use crate::{
    ActivityIdentity, ActivityWindow, Error, IntentQuery, MatchingRuns, TaskId, TaskIdentity,
};
use coral_db::{DatabaseSystem, Transaction, UnixNanos};
use coral_workspace::{HistoryAuthority, WorkspaceId};
mod window;
use sea_query::{Alias, Expr, ExprTrait as _, IntoColumnRef as _, Order, Query, UnionType};
use std::collections::BTreeMap;
use window::{PositionIdentity, PositionWindow, select_window};

fn selected_tasks(
    workspace_column: &sea_query::SimpleExpr,
    task_column: &sea_query::SimpleExpr,
    tasks: &[TaskIdentity],
) -> Option<sea_query::Condition> {
    let mut by_workspace = BTreeMap::<&WorkspaceId, Vec<String>>::new();
    for TaskIdentity { workspace, task } in tasks {
        let ids = by_workspace.entry(workspace).or_default();
        let id = task.to_string();
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    if by_workspace.is_empty() {
        return None;
    }
    Some(by_workspace.into_iter().fold(
        sea_query::Condition::any(),
        |selected, (workspace, ids)| {
            selected.add(
                workspace_column
                    .clone()
                    .eq(workspace.to_string())
                    .and(task_column.clone().is_in(ids)),
            )
        },
    ))
}

/// Exact scoped Task selection: no count, ordering, or neighboring history query.
pub(crate) async fn task_in_scope(
    tx: &mut Transaction<'_>,
    authority: &HistoryAuthority,
    identity: &TaskIdentity,
) -> Result<crate::Task, Error> {
    let mut query = super::base_select();
    coral_workspace::history_repository::restrict(
        &mut query,
        authority,
        TaskRecords::WorkspaceId.into_column_ref(),
        TaskRecords::PrincipalId.into_column_ref(),
        TaskRecords::PrincipalKind.into_column_ref(),
    );
    query
        .and_where(Expr::col(TaskRecords::WorkspaceId).eq(identity.workspace.to_string()))
        .and_where(Expr::col(TaskRecords::Id).eq(identity.task.to_string()));
    let row: super::TaskRow = tx.fetch_optional(query).await?.ok_or(Error::TaskNotFound)?;
    row.decode()
}

/// Scoped selection of one page's Tasks in one statement: each Task matches its
/// own Workspace and identity under `authority`.
pub(crate) async fn tasks_in_scope(
    tx: &mut Transaction<'_>,
    authority: &HistoryAuthority,
    tasks: &[TaskIdentity],
) -> Result<BTreeMap<TaskIdentity, crate::Task>, Error> {
    let Some(selected) = selected_tasks(
        &Expr::col(TaskRecords::WorkspaceId),
        &Expr::col(TaskRecords::Id),
        tasks,
    ) else {
        return Ok(BTreeMap::new());
    };
    let mut query = super::base_select();
    coral_workspace::history_repository::restrict(
        &mut query,
        authority,
        TaskRecords::WorkspaceId.into_column_ref(),
        TaskRecords::PrincipalId.into_column_ref(),
        TaskRecords::PrincipalKind.into_column_ref(),
    );
    query.cond_where(selected);
    let rows: Vec<super::TaskRow> = tx.fetch_all(query).await?;
    rows.into_iter()
        .map(|row| {
            let task = row.decode()?;
            Ok((
                TaskIdentity {
                    workspace: task.workspace_id().clone(),
                    task: task.id().clone(),
                },
                task,
            ))
        })
        .collect()
}

/// Scalar byte evidence for the domain's participating attempts across the whole Task.
#[derive(Clone, Copy, Default)]
pub(crate) struct ContextTotals {
    /// Sum of the measured children.
    pub bytes: i64,
    /// Children without bytes because their Run is still running.
    pub running: i64,
}

/// Sums the Task's measured participating children, across the whole Task.
/// A child without bytes adds nothing, including a Run hidden from `authority`.
/// Only a child with a Run measures it, so the cost follows the Task's children.
pub(crate) async fn context_totals(
    tx: &mut Transaction<'_>,
    authority: &HistoryAuthority,
    identity: &TaskIdentity,
) -> Result<ContextTotals, Error> {
    Ok(
        task_context_totals(tx, authority, std::slice::from_ref(identity))
            .await?
            .remove(identity)
            .unwrap_or_default(),
    )
}

/// Sums each Task's measured participating children, across the whole Task, in
/// one statement. A Task with no participating children has no entry and
/// measures zero.
pub(crate) async fn task_context_totals(
    tx: &mut Transaction<'_>,
    authority: &HistoryAuthority,
    tasks: &[TaskIdentity],
) -> Result<BTreeMap<TaskIdentity, ContextTotals>, Error> {
    use sea_query::{Func, JoinType};
    let interaction = Alias::new("interaction");
    let Some(selected) = selected_tasks(
        &Expr::col((interaction.clone(), TaskInteractions::WorkspaceId)),
        &Expr::col((interaction.clone(), TaskInteractions::TaskId)),
        tasks,
    ) else {
        return Ok(BTreeMap::new());
    };
    let kinds: Vec<_> = crate::activity::CONTEXT_IMPACT_ATTEMPTS
        .into_iter()
        .map(crate::interaction_repository::encode_kind)
        .collect();
    let target_runs = Query::select()
        .column((interaction.clone(), TaskInteractions::WorkspaceId))
        .column((interaction.clone(), TaskInteractions::RunId))
        .from_as(TaskInteractions::Table, interaction.clone())
        .cond_where(selected.clone())
        .and_where(Expr::col((interaction.clone(), TaskInteractions::Kind)).is_in(kinds.clone()))
        .and_where(Expr::col((interaction.clone(), TaskInteractions::RunId)).is_not_null())
        .to_owned();
    let (with_clause, measurements) =
        coral_run::history_repository::context_measurements(authority, target_runs);
    let rm = Alias::new("rm");
    let bytes = Expr::case(
        Expr::col((interaction.clone(), TaskInteractions::RunId)).is_null(),
        Expr::col((interaction.clone(), TaskInteractions::ResponseBytes)),
    )
    .finally(Expr::col((rm.clone(), Alias::new("bytes"))));
    let running_child = Expr::case(
        Expr::col((rm.clone(), Alias::new("running"))).eq(1_i64),
        Expr::val(1_i64),
    );
    let query = Query::select()
        .column((interaction.clone(), TaskInteractions::WorkspaceId))
        .column((interaction.clone(), TaskInteractions::TaskId))
        .expr(Func::cast_as(
            Func::coalesce([Expr::expr(bytes).sum(), Expr::val(0_i64)]),
            Alias::new("bigint"),
        ))
        .expr(Expr::expr(running_child).count())
        .from_as(TaskInteractions::Table, interaction.clone())
        .join_as(
            JoinType::LeftJoin,
            measurements,
            rm.clone(),
            Expr::col((rm.clone(), Alias::new("workspace_id")))
                .eq(Expr::col((
                    interaction.clone(),
                    TaskInteractions::WorkspaceId,
                )))
                .and(
                    Expr::col((rm, Alias::new("run_id")))
                        .eq(Expr::col((interaction.clone(), TaskInteractions::RunId))),
                ),
        )
        .cond_where(selected)
        .and_where(Expr::col((interaction.clone(), TaskInteractions::Kind)).is_in(kinds))
        .group_by_columns([
            (interaction.clone(), TaskInteractions::WorkspaceId),
            (interaction, TaskInteractions::TaskId),
        ])
        .take()
        .with(with_clause);
    let rows: Vec<(String, String, i64, i64)> = tx.fetch_all_with(query).await?;
    rows.into_iter()
        .map(|(workspace, task, bytes, running)| {
            Ok((
                TaskIdentity {
                    workspace: WorkspaceId::parse(&workspace)?,
                    task: TaskId::parse(&task)?,
                },
                ContextTotals { bytes, running },
            ))
        })
        .collect()
}

/// Net response bytes of context-impact attempts without a Run that completed at
/// or after `since`, per invoking Principal. A Run's bytes belong to the Run.
pub(crate) async fn discovery_context(
    tx: &mut Transaction<'_>,
    authority: &HistoryAuthority,
    since: UnixNanos,
) -> Result<Vec<coral_run::ActorContext>, Error> {
    use sea_query::Func;
    let i = Alias::new("i");
    let fields = [
        TaskInteractions::WorkspaceId,
        TaskInteractions::PrincipalId,
        TaskInteractions::PrincipalKind,
    ];
    let mut select = Query::select();
    select
        .from_as(TaskInteractions::Table, i.clone())
        .columns(fields.map(|field| (i.clone(), field)))
        .expr(coral_workspace::history_repository::agent_label(
            (i.clone(), TaskInteractions::WorkspaceId).into_column_ref(),
            (i.clone(), TaskInteractions::PrincipalId).into_column_ref(),
        ))
        .expr(Func::cast_as(
            Expr::col((i.clone(), TaskInteractions::ResponseBytes)).sum(),
            Alias::new("bigint"),
        ))
        .and_where(
            Expr::col((i.clone(), TaskInteractions::Kind)).is_in(
                crate::activity::CONTEXT_IMPACT_ATTEMPTS
                    .into_iter()
                    .map(crate::interaction_repository::encode_kind),
            ),
        )
        .and_where(Expr::col((i.clone(), TaskInteractions::RunId)).is_null())
        .and_where(Expr::col((i.clone(), TaskInteractions::ResponseBytes)).is_not_null())
        .and_where(Expr::col((i.clone(), TaskInteractions::CompletedAtUnixNanos)).gte(since))
        .group_by_columns(fields.map(|field| (i.clone(), field)));
    coral_workspace::history_repository::restrict(
        &mut select,
        authority,
        (i.clone(), TaskInteractions::WorkspaceId).into_column_ref(),
        (i.clone(), TaskInteractions::PrincipalId).into_column_ref(),
        (i, TaskInteractions::PrincipalKind).into_column_ref(),
    );
    let rows: Vec<(String, String, String, Option<String>, i64)> = tx.fetch_all(select).await?;
    rows.into_iter()
        .map(|(_, id, kind, agent_label, bytes)| {
            Ok(coral_run::ActorContext {
                principal: coral_workspace::Principal::from_parts(
                    coral_workspace::PrincipalId::parse(&id)?,
                    coral_workspace::PrincipalKind::from_storage_str(&kind)?,
                ),
                agent_label,
                bytes,
            })
        })
        .collect()
}

/// `column` contains the query, ignoring case. One pattern serves Postgres's `~`
/// and `SQLite`'s `REGEXP` alike, and its explicit classes need neither
/// backend's locale, case folding or character classes.
fn intent_contains(
    system: DatabaseSystem,
    column: impl sea_query::IntoColumnRef,
    query: &IntentQuery,
) -> Expr {
    let operator = match system {
        DatabaseSystem::Postgres => "~",
        DatabaseSystem::Sqlite => "REGEXP",
    };
    Expr::col(column).binary(
        sea_query::BinOper::Custom(operator),
        Expr::val(intent_pattern(query)),
    )
}

/// One class per query character, so every character stands for itself. Both
/// regular expression dialects read a backslash inside a class as an escape.
fn intent_pattern(query: &IntentQuery) -> String {
    let mut pattern = String::new();
    for variants in query.variants() {
        pattern.push('[');
        for &character in variants {
            if matches!(character, '\\' | '[' | ']' | '^' | '-') {
                pattern.push('\\');
            }
            pattern.push(character);
        }
        pattern.push(']');
    }
    pattern
}

/// `"submission"` is a Run submission whose intent contains the query.
fn matching_submission(system: DatabaseSystem, query: &IntentQuery) -> sea_query::Condition {
    let submission = Alias::new("submission");
    sea_query::Condition::all()
        .add(Expr::col((submission.clone(), TaskInteractions::RunId)).is_not_null())
        .add(intent_contains(
            system,
            (submission, TaskInteractions::Intent),
            query,
        ))
}

/// The matching Run submissions of the Tasks on one page, read by one statement
/// whatever the page holds. A Task without a match has no entry.
pub(crate) async fn matching_runs(
    tx: &mut Transaction<'_>,
    tasks: &[TaskIdentity],
    query: &IntentQuery,
) -> Result<BTreeMap<TaskIdentity, MatchingRuns>, Error> {
    use sea_query::{Func, OverStatement as _, WindowStatement};
    let submission = Alias::new("submission");
    let Some(selected) = selected_tasks(
        &Expr::col((submission.clone(), TaskInteractions::WorkspaceId)),
        &Expr::col((submission.clone(), TaskInteractions::TaskId)),
        tasks,
    ) else {
        return Ok(BTreeMap::new());
    };
    let per_task = || {
        let mut window = WindowStatement::new();
        window.partition_by_columns([
            (submission.clone(), TaskInteractions::WorkspaceId),
            (submission.clone(), TaskInteractions::TaskId),
        ]);
        window
    };
    let mut earliest_first = per_task();
    earliest_first
        .order_by(
            (submission.clone(), TaskInteractions::StartedAtUnixNanos),
            Order::Asc,
        )
        .order_by((submission.clone(), TaskInteractions::Id), Order::Asc);
    let fields = [
        TaskInteractions::WorkspaceId,
        TaskInteractions::TaskId,
        TaskInteractions::Intent,
    ];
    let ranked = Query::select()
        .columns(fields.map(|field| (submission.clone(), field)))
        .expr_window_as(
            Func::cust(Alias::new("ROW_NUMBER")),
            earliest_first,
            Alias::new("place"),
        )
        .expr_window_as(
            Expr::col(sea_query::Asterisk).count(),
            per_task(),
            Alias::new("matches"),
        )
        .from_as(TaskInteractions::Table, submission)
        .cond_where(selected)
        .cond_where(matching_submission(tx.system(), query))
        .to_owned();
    let select = Query::select()
        .columns(fields)
        .column(Alias::new("matches"))
        .from_subquery(ranked, Alias::new("ranked"))
        .and_where(Expr::col(Alias::new("place")).eq(1_i64))
        .to_owned();
    let rows: Vec<(String, String, String, i64)> = tx.fetch_all(select).await?;
    rows.into_iter()
        .map(|(workspace, task, intent, count)| {
            Ok((
                TaskIdentity {
                    workspace: WorkspaceId::parse(&workspace)?,
                    task: TaskId::parse(&task)?,
                },
                MatchingRuns {
                    intent: crate::TaskIntent::from_storage(&intent)?,
                    count: u32::try_from(count)
                        .map_err(|_overflow| Error::CorruptData("invalid match count".into()))?,
                },
            ))
        })
        .collect()
}

pub(crate) struct RootPage {
    pub identities: Vec<ActivityIdentity>,
    pub has_before: bool,
    pub has_after: bool,
    pub anchor_unavailable: bool,
}
fn identity(value: &ActivityIdentity) -> PositionIdentity {
    match value {
        ActivityIdentity::Task(w, id) => PositionIdentity {
            workspace: w.to_string(),
            id: format!("task:{id}"),
        },
        ActivityIdentity::Run(w, id) => PositionIdentity {
            workspace: w.to_string(),
            id: format!("run:{id}"),
        },
    }
}
/// The Task's intent, or the intent of one of its Run submissions, contains the query.
fn task_matches(system: DatabaseSystem, query: &IntentQuery) -> sea_query::Condition {
    let submission = Alias::new("submission");
    let has_submission = Query::select()
        .expr(Expr::val(1_i64))
        .from_as(TaskInteractions::Table, submission.clone())
        .and_where(
            Expr::col((submission.clone(), TaskInteractions::WorkspaceId))
                .eq(Expr::col((TaskRecords::Table, TaskRecords::WorkspaceId))),
        )
        .and_where(
            Expr::col((submission, TaskInteractions::TaskId))
                .eq(Expr::col((TaskRecords::Table, TaskRecords::Id))),
        )
        .cond_where(matching_submission(system, query))
        .to_owned();
    sea_query::Condition::any()
        .add(intent_contains(
            system,
            (TaskRecords::Table, TaskRecords::Intent),
            query,
        ))
        .add(Expr::exists(has_submission))
}
fn standalone_runs(authority: &HistoryAuthority) -> sea_query::SelectStatement {
    let mut runs = Query::select();
    runs.from_subquery(
        coral_run::history_repository::run_positions(authority),
        Alias::new("roots"),
    )
    .column((Alias::new("roots"), Alias::new("workspace_id")))
    .expr_as(
        Expr::val("run:").binary(
            sea_query::BinOper::Custom("||"),
            Expr::col((Alias::new("roots"), Alias::new("id"))),
        ),
        Alias::new("id"),
    )
    .column((Alias::new("roots"), Alias::new("sort_key")))
    .and_where(
        Expr::exists(
            Query::select()
                .expr(Expr::val(1_i64))
                .from(TaskInteractions::Table)
                .and_where(
                    Expr::col(TaskInteractions::WorkspaceId)
                        .eq(Expr::col((Alias::new("roots"), Alias::new("workspace_id")))),
                )
                .and_where(
                    Expr::col(TaskInteractions::RunId)
                        .eq(Expr::col((Alias::new("roots"), Alias::new("id")))),
                )
                .to_owned(),
        )
        .not(),
    );
    runs
}
pub(crate) async fn roots(
    tx: &mut Transaction<'_>,
    authority: &HistoryAuthority,
    window: &ActivityWindow,
    limit: u16,
    query: Option<&IntentQuery>,
) -> Result<RootPage, Error> {
    use super::TaskRecords as T;
    let mut tasks = Query::select();
    tasks
        .from(T::Table)
        .column(T::WorkspaceId)
        .expr_as(
            Expr::val("task:").binary(sea_query::BinOper::Custom("||"), Expr::col(T::Id)),
            Alias::new("id"),
        )
        .expr_as(Expr::col(T::StartedAtUnixNanos), Alias::new("sort_key"));
    coral_workspace::history_repository::restrict(
        &mut tasks,
        authority,
        T::WorkspaceId.into_column_ref(),
        T::PrincipalId.into_column_ref(),
        T::PrincipalKind.into_column_ref(),
    );
    if let Some(query) = query {
        tasks.cond_where(task_matches(tx.system(), query));
    }
    // Standalone Runs have no intent, so a query never keeps them.
    if query.is_none() {
        tasks.union(UnionType::All, standalone_runs(authority));
    }
    let positions = Query::select()
        .column(sea_query::Asterisk)
        .from_subquery(tasks, Alias::new("activity_roots"))
        .to_owned();
    let window = match window {
        ActivityWindow::Edge => PositionWindow::Edge,
        ActivityWindow::Before(id) => PositionWindow::Before(identity(id)),
        ActivityWindow::After(id) => PositionWindow::After(identity(id)),
        ActivityWindow::At(id) => PositionWindow::At(identity(id)),
        ActivityWindow::Records(ids) => PositionWindow::Records(ids.iter().map(identity).collect()),
    };
    let page = select_window(tx, positions.clone(), &window, limit).await?;
    let mut selected = positions;
    page.restrict(
        &mut selected,
        &Alias::new("workspace_id").into_column_ref(),
        &Alias::new("id").into_column_ref(),
    );
    selected
        .order_by(Alias::new("sort_key"), Order::Desc)
        .order_by(Alias::new("workspace_id"), Order::Desc)
        .order_by(Alias::new("id"), Order::Desc);
    let rows: Vec<(String, String, i64)> = tx.fetch_all(selected).await?;
    let identities = rows
        .into_iter()
        .map(|(workspace, id, _)| {
            let workspace = WorkspaceId::parse(&workspace)?;
            if let Some(id) = id.strip_prefix("task:") {
                Ok(ActivityIdentity::Task(workspace, TaskId::parse(id)?))
            } else if let Some(id) = id.strip_prefix("run:") {
                Ok(ActivityIdentity::Run(
                    workspace,
                    coral_run::RunId::parse(id)?,
                ))
            } else {
                Err(Error::CorruptData("invalid activity root".into()))
            }
        })
        .collect::<Result<_, Error>>()?;
    Ok(RootPage {
        identities,
        has_before: page.has_before,
        has_after: page.has_after,
        anchor_unavailable: page.anchor_unavailable,
    })
}

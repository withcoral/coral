//! Run-owned source-free projections. Only repositories compose the position facet.
use std::collections::{BTreeMap, HashMap};

use crate::{Error, InvocationStatus, InvocationSummary, RunSummaries, RunSummary};
use coral_catalog::AuthoredToolKind;
use coral_db::{Transaction, col};
use coral_workspace::{HistoryAuthority, WorkspaceId};
use sea_query::{
    Alias, CommonTableExpression, Cond, Expr, ExprTrait as _, Func, IntoColumnRef as _, JoinType,
    Query, SelectStatement, SimpleExpr, WithClause,
};

pub use crate::required_actions_repository::{
    NOTIFICATION_QUEUE, notification_recipient_column, notification_recipient_waits,
    notification_recipients,
};

/// Authorized source-free Run positions for upper-owner grouping in the same snapshot.
#[must_use]
pub fn run_positions(authority: &HistoryAuthority) -> SelectStatement {
    let mut select = Query::select();
    select
        .from_as(Alias::new("program_run_records"), Alias::new("r"))
        .expr_as(col("r", "workspace_id"), Alias::new("workspace_id"))
        .expr_as(col("r", "id"), Alias::new("id"))
        .expr_as(col("r", "accepted_at_unix_nanos"), Alias::new("sort_key"));
    restrict(&mut select, authority);
    select
}
fn run_events_cte(target: &Alias, name: &Alias) -> CommonTableExpression {
    let query = Query::select()
        .column((Alias::new("e"), Alias::new("workspace_id")))
        .column((Alias::new("e"), Alias::new("run_id")))
        .expr_as(
            Func::cast_as(
                Func::coalesce([col("e", "output_bytes").sum(), Expr::val(0_i64)]),
                Alias::new("bigint"),
            ),
            Alias::new("output_bytes"),
        )
        .from_as(target.clone(), Alias::new("t"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("program_run_events"),
            Alias::new("e"),
            col("e", "workspace_id")
                .eq(col("t", "workspace_id"))
                .and(col("e", "run_id").eq(col("t", "run_id"))),
        )
        .group_by_columns([
            (Alias::new("e"), Alias::new("workspace_id")),
            (Alias::new("e"), Alias::new("run_id")),
        ])
        .to_owned();
    CommonTableExpression::new()
        .table_name(name.clone())
        .query(query)
        .to_owned()
}

fn run_invocations_cte(target: &Alias, name: &Alias) -> CommonTableExpression {
    let incomplete = Expr::case(
        col("v", "state")
            .ne("ended")
            .or(col("v", "result_kind").eq("indeterminate")),
        Expr::val(1_i64),
    )
    .finally(Expr::val(0_i64));
    let query = Query::select()
        .column((Alias::new("v"), Alias::new("workspace_id")))
        .column((Alias::new("v"), Alias::new("run_id")))
        .expr_as(
            Func::cast_as(
                Func::coalesce([col("v", "result_bytes").sum(), Expr::val(0_i64)]),
                Alias::new("bigint"),
            ),
            Alias::new("result_bytes"),
        )
        .expr_as(Expr::expr(incomplete).max(), Alias::new("incomplete"))
        .from_as(target.clone(), Alias::new("t"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("tool_invocations"),
            Alias::new("v"),
            col("v", "workspace_id")
                .eq(col("t", "workspace_id"))
                .and(col("v", "run_id").eq(col("t", "run_id"))),
        )
        .group_by_columns([
            (Alias::new("v"), Alias::new("workspace_id")),
            (Alias::new("v"), Alias::new("run_id")),
        ])
        .to_owned();
    CommonTableExpression::new()
        .table_name(name.clone())
        .query(query)
        .to_owned()
}

/// Set-based context measurements for the `(workspace_id, run_id)` pairs yielded
/// by `target_runs`. Returns a `WITH` clause containing those CTEs and the name of
/// the measurement CTE exposing `(workspace_id, run_id, bytes, running)` for
/// authorized Runs (`running` is `1` while running and `0` otherwise). A Run in
/// another Workspace or hidden from `authority` yields no row.
///
/// Computing event totals and invocation completeness once per Run avoids the
/// per-Run correlated subqueries that stall large Tasks.
#[must_use]
pub fn context_measurements(
    authority: &HistoryAuthority,
    target_runs: SelectStatement,
) -> (WithClause, Alias) {
    let target = Alias::new("context_target_runs");
    let events = Alias::new("context_run_events");
    let invocations = Alias::new("context_run_invocations");
    let measurements = Alias::new("context_run_measurements");

    let target_cte = CommonTableExpression::new()
        .table_name(target.clone())
        .query(target_runs)
        .to_owned();
    let events_cte = run_events_cte(&target, &events);
    let invocations_cte = run_invocations_cte(&target, &invocations);

    let bytes = Expr::case(
        running()
            .or(Expr::expr(Func::coalesce([col("inv", "incomplete"), Expr::val(0_i64)])).eq(1_i64)),
        Expr::val(Option::<i64>::None),
    )
    .finally(
        Expr::expr(Func::coalesce([
            col("ev", "output_bytes"),
            Expr::val(0_i64),
        ]))
        .sub(Func::coalesce([
            col("inv", "result_bytes"),
            Expr::val(0_i64),
        ])),
    );
    let mut measurements_query = Query::select();
    measurements_query
        .expr_as(col("r", "workspace_id"), Alias::new("workspace_id"))
        .expr_as(col("r", "id"), Alias::new("run_id"))
        .expr_as(bytes, Alias::new("bytes"))
        .expr_as(
            Expr::case(running(), Expr::val(1_i64)).finally(Expr::val(0_i64)),
            Alias::new("running"),
        )
        .from_as(target, Alias::new("t"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("program_run_records"),
            Alias::new("r"),
            col("r", "id")
                .eq(col("t", "run_id"))
                .and(col("r", "workspace_id").eq(col("t", "workspace_id"))),
        )
        .join_as(
            JoinType::LeftJoin,
            events,
            Alias::new("ev"),
            col("ev", "workspace_id")
                .eq(col("r", "workspace_id"))
                .and(col("ev", "run_id").eq(col("r", "id"))),
        )
        .join_as(
            JoinType::LeftJoin,
            invocations,
            Alias::new("inv"),
            col("inv", "workspace_id")
                .eq(col("r", "workspace_id"))
                .and(col("inv", "run_id").eq(col("r", "id"))),
        );
    restrict(&mut measurements_query, authority);
    let measurements_cte = CommonTableExpression::new()
        .table_name(measurements.clone())
        .query(measurements_query)
        .to_owned();

    let with_clause = WithClause::new()
        .cte(target_cte)
        .cte(events_cte)
        .cte(invocations_cte)
        .cte(measurements_cte)
        .to_owned();
    (with_clause, measurements)
}

/// Restricts Runs aliased `r` to `authority`, resolved in the same snapshot.
pub(crate) fn restrict(select: &mut SelectStatement, authority: &HistoryAuthority) {
    coral_workspace::history_repository::restrict(
        select,
        authority,
        (Alias::new("r"), Alias::new("workspace_id")).into_column_ref(),
        (Alias::new("r"), Alias::new("principal_id")).into_column_ref(),
        (Alias::new("r"), Alias::new("principal_kind")).into_column_ref(),
    );
}
fn current_approval() -> SimpleExpr {
    Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from_as(Alias::new("invocation_approvals"), Alias::new("a"))
            .and_where(crate::approval_repository::pending_invocation())
            .to_owned(),
    )
}
/// The Invocation `i` is pending, as the literal that migration 0059's index
/// states. Given a bound state, `SQLite` would prepare the statement again on
/// every execution to compare the value with that index's predicate.
pub(crate) fn invocation_pending() -> SimpleExpr {
    col("i", "state").eq(Expr::cust("'pending'"))
}
fn invocation_action() -> SimpleExpr {
    let connection = coral_provider::account::history_repository::has_pending_connection(
        (Alias::new("i"), Alias::new("workspace_id")).into_column_ref(),
        (Alias::new("r"), Alias::new("principal_id")).into_column_ref(),
        (Alias::new("r"), Alias::new("principal_kind")).into_column_ref(),
        (Alias::new("i"), Alias::new("account_connection_request_id")).into_column_ref(),
    );
    invocation_pending().and(current_approval().or(connection))
}
fn invoking_authority(now: i64) -> SimpleExpr {
    let column = |field: &str| (Alias::new("r"), Alias::new(field)).into_column_ref();
    coral_workspace::history_repository::invoker_active(
        column("workspace_id"),
        column("principal_id"),
        column("principal_kind"),
        coral_db::UnixNanos::new(now),
    )
}
pub(super) async fn invoking_authority_current(
    tx: &mut Transaction<'_>,
    run: &crate::lifecycle::RunRecord,
    now: i64,
) -> Result<bool, Error> {
    let row: Option<(bool,)> = tx
        .fetch_optional(
            Query::select()
                .expr(invoking_authority(now))
                .from_as(Alias::new("program_run_records"), Alias::new("r"))
                .and_where(col("r", "workspace_id").eq(run.workspace_id.to_string()))
                .and_where(col("r", "id").eq(run.id.to_string()))
                .to_owned(),
        )
        .await?;
    Ok(row.is_some_and(|row| row.0))
}
pub(crate) fn running() -> SimpleExpr {
    col("r", "state").eq(crate::RunState::Running.as_storage_str())
}
/// A Run that still takes human actions, as recorded: running (its deadline
/// ends it only once the loop or sweeper records the timeout), under an
/// invoking authority current at `now`.
pub(super) fn active_run(now: i64) -> SimpleExpr {
    running().and(invoking_authority(now))
}
fn duration(table: &str, start: &str, end: &str, now: i64) -> SimpleExpr {
    Expr::expr(Func::coalesce([col(table, end), Expr::val(now)])).sub(col(table, start))
}
pub(crate) fn measured_context() -> SimpleExpr {
    Expr::case(
        running().or(incomplete_context(col("r", "workspace_id"), col("r", "id"))),
        Expr::val(Option::<i64>::None),
    )
    .finally(context_impact(&col("r", "workspace_id"), &col("r", "id")))
    .into()
}

fn context_impact(workspace: &SimpleExpr, run: &SimpleExpr) -> SimpleExpr {
    retained_bytes("program_run_events", "output_bytes", workspace, run, None).sub(retained_bytes(
        "tool_invocations",
        "result_bytes",
        workspace,
        run,
        None,
    ))
}

/// The sum of one Run's retained payload bytes in `table`, zero when it has none. `only`
/// narrows the rows summed.
pub(crate) fn retained_bytes(
    table: &str,
    field: &str,
    workspace: &SimpleExpr,
    run: &SimpleExpr,
    only: Option<SimpleExpr>,
) -> SimpleExpr {
    let mut query = Query::select();
    query
        .expr(Func::cast_as(
            Func::coalesce([Expr::col(Alias::new(field)).sum(), Expr::val(0_i64)]),
            Alias::new("bigint"),
        ))
        .from(Alias::new(table))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(workspace.clone()))
        .and_where(Expr::col(Alias::new("run_id")).eq(run.clone()));
    if let Some(only) = only {
        query.and_where(only);
    }
    Expr::SubQuery(
        None,
        Box::new(sea_query::SubQueryStatement::SelectStatement(query)),
    )
}

/// Whether retained Invocation evidence is incomplete. No payloads leave the repository.
fn incomplete_context(workspace: SimpleExpr, run: SimpleExpr) -> SimpleExpr {
    Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from_as(
                Alias::new("tool_invocations"),
                Alias::new("context_invocation"),
            )
            .and_where(col("context_invocation", "workspace_id").eq(workspace))
            .and_where(col("context_invocation", "run_id").eq(run))
            .and_where(
                col("context_invocation", "state").ne("ended").or(col(
                    "context_invocation",
                    "result_kind",
                )
                .eq("indeterminate")),
            )
            .to_owned(),
    )
}

fn run_action() -> SimpleExpr {
    Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from_as(Alias::new("tool_invocations"), Alias::new("i"))
            .and_where(col("i", "workspace_id").eq(col("r", "workspace_id")))
            .and_where(col("i", "run_id").eq(col("r", "id")))
            .and_where(invocation_action())
            .to_owned(),
    )
}
fn run_select(now: i64) -> SelectStatement {
    Query::select()
        .from_as(Alias::new("program_run_records"), Alias::new("r"))
        .columns(
            [
                "id",
                "workspace_id",
                "principal_id",
                "principal_kind",
                "state",
                "trace_parent",
            ]
            .map(|name| (Alias::new("r"), Alias::new(name))),
        )
        .expr_as(
            coral_workspace::history_repository::workspace_label(
                (Alias::new("r"), Alias::new("workspace_id")).into_column_ref(),
            ),
            Alias::new("workspace_label"),
        )
        .expr_as(
            coral_workspace::history_repository::agent_label(
                (Alias::new("r"), Alias::new("workspace_id")).into_column_ref(),
                (Alias::new("r"), Alias::new("principal_id")).into_column_ref(),
            ),
            Alias::new("agent_label"),
        )
        .expr_as(measured_context(), Alias::new("context_impact_bytes"))
        .expr_as(col("r", "accepted_at_unix_nanos"), Alias::new("started_at"))
        .expr_as(
            col("r", "execution_started_at_unix_nanos"),
            Alias::new("execution_started_at"),
        )
        .expr_as(col("r", "terminal_at_unix_nanos"), Alias::new("ended_at"))
        .expr_as(
            duration("r", "accepted_at_unix_nanos", "terminal_at_unix_nanos", now),
            Alias::new("duration"),
        )
        .expr_as(
            active_run(now).and(run_action()),
            Alias::new("requires_action"),
        )
        .to_owned()
}

#[derive(sqlx::FromRow)]
struct RunRow {
    workspace_label: String,
    agent_label: Option<String>,
    context_impact_bytes: Option<i64>,
    principal_id: String,
    principal_kind: String,
    id: String,
    workspace_id: String,
    state: String,
    trace_parent: Option<String>,
    started_at: i64,
    execution_started_at: Option<coral_db::UnixNanos>,
    ended_at: Option<i64>,
    duration: i64,
    requires_action: bool,
}
impl RunRow {
    fn decode(self) -> Result<RunSummary, Error> {
        Ok(RunSummary {
            workspace_label: self.workspace_label,
            agent_label: self.agent_label,
            action_page: None,
            context_impact_bytes: self.context_impact_bytes,
            principal: coral_workspace::Principal::from_parts(
                coral_workspace::PrincipalId::parse(&self.principal_id)?,
                coral_workspace::PrincipalKind::from_storage_str(&self.principal_kind)?,
            ),
            workspace: WorkspaceId::parse(&self.workspace_id)?,
            id: crate::RunId::parse(&self.id)?,
            state: crate::RunState::from_storage_str(&self.state)?,
            started_at: self.started_at,
            execution_started_at: self.execution_started_at,
            ended_at: self.ended_at,
            duration: self.duration,
            requires_action: self.requires_action,
            trace_id: self
                .trace_parent
                .as_deref()
                .and_then(|stored| coral_telemetry::RunTrace::parse(stored).ok())
                .map(|trace| trace.trace_id()),
        })
    }
}
pub(crate) async fn run_summary(
    tx: &mut Transaction<'_>,
    authority: &HistoryAuthority,
    workspace: &WorkspaceId,
    id: &crate::RunId,
    now: i64,
) -> Result<RunSummary, Error> {
    let mut select = run_select(now);
    select
        .and_where(col("r", "workspace_id").eq(workspace.to_string()))
        .and_where(col("r", "id").eq(id.to_string()));
    restrict(&mut select, authority);
    let row: RunRow = tx.fetch_optional(select).await?.ok_or(Error::RunNotFound)?;
    row.decode()
}

/// Reads the summary of each of `runs` that `authority` covers, as
/// [`run_summary`] reads one: a Run matches its own Workspace and identity
/// together, under the same restriction. One statement reads them all, so
/// `runs` is one page, of at most 100 Runs; a Run named twice is read once.
pub(crate) async fn run_summaries<'a>(
    tx: &mut Transaction<'_>,
    authority: &HistoryAuthority,
    runs: impl IntoIterator<Item = (&'a WorkspaceId, &'a crate::RunId)>,
    now: i64,
) -> Result<RunSummaries, Error> {
    let mut by_workspace = BTreeMap::<&WorkspaceId, Vec<String>>::new();
    for (workspace, id) in runs {
        let ids = by_workspace.entry(workspace).or_default();
        let id = id.to_string();
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    if by_workspace.is_empty() {
        return Ok(RunSummaries(HashMap::new()));
    }
    let named = by_workspace
        .into_iter()
        .fold(Cond::any(), |named, (workspace, ids)| {
            named.add(
                col("r", "workspace_id")
                    .eq(workspace.to_string())
                    .and(col("r", "id").is_in(ids)),
            )
        });
    let mut select = run_select(now);
    select.cond_where(named);
    restrict(&mut select, authority);
    let rows: Vec<RunRow> = tx.fetch_all(select).await?;
    rows.into_iter()
        .map(|row| {
            let summary = row.decode()?;
            Ok(((summary.workspace.clone(), summary.id.clone()), summary))
        })
        .collect::<Result<_, Error>>()
        .map(RunSummaries)
}

pub(crate) async fn visible_run_summary(
    tx: &mut Transaction<'_>,
    actor: &coral_workspace::Principal,
    include_agents: bool,
    workspace: &WorkspaceId,
    id: &crate::RunId,
    now: i64,
) -> Result<RunSummary, Error> {
    let mut select = run_select(now);
    select
        .and_where(col("r", "workspace_id").eq(workspace.to_string()))
        .and_where(col("r", "id").eq(id.to_string()));
    let own = col("r", "principal_id")
        .eq(actor.id().as_str())
        .and(col("r", "principal_kind").eq(actor.kind().as_storage_str()));
    select.and_where(if include_agents {
        own.or(col("r", "principal_kind").eq("agent"))
    } else {
        own
    });
    let row: RunRow = tx.fetch_optional(select).await?.ok_or(Error::RunNotFound)?;
    row.decode()
}
#[derive(sqlx::FromRow)]
struct InvocationRow {
    result_bytes: i64,
    principal_id: String,
    principal_kind: String,
    id: String,
    workspace_id: String,
    run_id: String,
    provider_id: String,
    tool_key: String,
    call_path: String,
    state: String,
    result_kind: Option<String>,
    started_at: i64,
    ended_at: Option<i64>,
    dispatched_at: Option<i64>,
    duration: i64,
    requires_action: bool,
    parent_id: Option<String>,
    parent_call_path: Option<String>,
    shared_tool_revision: Option<i64>,
    parent_shared_tool_revision: Option<i64>,
    #[sqlx(flatten)]
    source_location: crate::source_location_repository::StoredSourceLocation,
}
impl InvocationRow {
    fn decode(self) -> Result<InvocationSummary, Error> {
        Ok(InvocationSummary {
            context_impact_bytes: (self.state == "ended"
                && self.result_kind.as_deref() != Some("indeterminate"))
            .then_some(-self.result_bytes),
            principal: coral_workspace::Principal::from_parts(
                coral_workspace::PrincipalId::parse(&self.principal_id)?,
                coral_workspace::PrincipalKind::from_storage_str(&self.principal_kind)?,
            ),
            workspace: WorkspaceId::parse(&self.workspace_id)?,
            id: crate::InvocationId::parse(&self.id)?,
            run: crate::RunId::parse(&self.run_id)?,
            provider: coral_provider::ProviderId::parse(&self.provider_id)?,
            tool: self.tool_key,
            tool_kind: tool_kind(&self.call_path, self.shared_tool_revision)?,
            call_path: self.call_path,
            parent: match (self.parent_id, self.parent_call_path) {
                (Some(id), Some(call_path)) => Some(crate::InvocationParent {
                    id: crate::InvocationId::parse(&id)?,
                    tool_kind: tool_kind(&call_path, self.parent_shared_tool_revision)?,
                    call_path,
                }),
                (None, None) => None,
                _ => return Err(Error::CorruptData("incomplete parent Invocation".into())),
            },
            state: match self.state.as_str() {
                "pending" => InvocationStatus::Pending,
                "dispatching" => InvocationStatus::Dispatching,
                "ended" => InvocationStatus::Ended,
                _ => return Err(Error::CorruptData("invalid Invocation state".into())),
            },
            outcome: self
                .result_kind
                .as_deref()
                .map(crate::InvocationResultKind::from_storage_str)
                .transpose()?,
            started_at: self.started_at,
            ended_at: self.ended_at,
            dispatched_at: self.dispatched_at,
            duration: self.duration,
            requires_action: self.requires_action,
            source_location: self.source_location.decode()?,
        })
    }
}
/// The kind of Tool that a call at `call_path` called: the Private
/// Provider's Call Root holds only Private Tools, and the Shared Provider's
/// only Shared Tools. An Invocation retains the Call Path it resolved, so
/// its kind never changes after admission. `linked` is the Shared Tool
/// Revision its Run linked under its Tool Key, which a Shared Tool call ran.
fn tool_kind(call_path: &str, linked: Option<i64>) -> Result<crate::ToolKind, Error> {
    Ok(match AuthoredToolKind::of_call_path(call_path) {
        None => crate::ToolKind::Provider,
        Some(AuthoredToolKind::Private) => crate::ToolKind::Private,
        Some(AuthoredToolKind::Shared) => crate::ToolKind::Shared {
            revision: linked
                .and_then(|revision| u64::try_from(revision).ok())
                .ok_or_else(|| {
                    Error::CorruptData("a Shared Tool call has no linked revision".into())
                })?,
        },
    })
}

/// The revision of the Shared Tool that the Run of the Invocation aliased
/// `invocation` linked under that Invocation's Tool Key; null when it
/// linked none.
fn linked_shared_tool_revision(invocation: &'static str) -> SimpleExpr {
    let select = Query::select()
        .column(Alias::new("revision"))
        .from(Alias::new("program_run_shared_tool_snapshots"))
        .and_where(
            Expr::col((
                Alias::new("program_run_shared_tool_snapshots"),
                Alias::new("workspace_id"),
            ))
            .eq(col(invocation, "workspace_id")),
        )
        .and_where(
            Expr::col((
                Alias::new("program_run_shared_tool_snapshots"),
                Alias::new("run_id"),
            ))
            .eq(col(invocation, "run_id")),
        )
        .and_where(
            Expr::col((
                Alias::new("program_run_shared_tool_snapshots"),
                Alias::new("shared_tool_id"),
            ))
            .eq(col(invocation, "tool_key")),
        )
        .to_owned();
    Expr::SubQuery(
        None,
        Box::new(sea_query::SubQueryStatement::SelectStatement(select)),
    )
}

/// Summaries of the Invocations of the Run `run` in `workspace`, before a
/// caller names which.
fn invocation_select(workspace: &WorkspaceId, run: &crate::RunId, now: i64) -> SelectStatement {
    Query::select()
        .from_as(Alias::new("tool_invocations"), Alias::new("i"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("program_run_records"),
            Alias::new("r"),
            col("i", "workspace_id")
                .eq(col("r", "workspace_id"))
                .and(col("i", "run_id").eq(col("r", "id"))),
        )
        .join_as(
            JoinType::LeftJoin,
            Alias::new("tool_invocations"),
            Alias::new("p"),
            col("p", "workspace_id")
                .eq(col("i", "workspace_id"))
                .and(col("p", "run_id").eq(col("i", "run_id")))
                .and(col("p", "id").eq(col("i", "parent_invocation_id"))),
        )
        .columns(["principal_id", "principal_kind"].map(|name| (Alias::new("r"), Alias::new(name))))
        .columns(
            [
                "id",
                "workspace_id",
                "run_id",
                "provider_id",
                "tool_key",
                "call_path",
                "state",
                "result_kind",
                "result_bytes",
            ]
            .into_iter()
            .chain(crate::source_location_repository::COLUMNS)
            .map(|name| (Alias::new("i"), Alias::new(name))),
        )
        .expr_as(col("p", "id"), Alias::new("parent_id"))
        .expr_as(col("p", "call_path"), Alias::new("parent_call_path"))
        .expr_as(
            linked_shared_tool_revision("i"),
            Alias::new("shared_tool_revision"),
        )
        .expr_as(
            linked_shared_tool_revision("p"),
            Alias::new("parent_shared_tool_revision"),
        )
        .expr_as(col("i", "admitted_at_unix_nanos"), Alias::new("started_at"))
        .expr_as(col("i", "ended_at_unix_nanos"), Alias::new("ended_at"))
        .expr_as(
            col("i", "dispatch_started_at_unix_nanos"),
            Alias::new("dispatched_at"),
        )
        .expr_as(
            duration("i", "admitted_at_unix_nanos", "ended_at_unix_nanos", now),
            Alias::new("duration"),
        )
        .expr_as(
            active_run(now).and(invocation_action()),
            Alias::new("requires_action"),
        )
        .and_where(col("i", "workspace_id").eq(workspace.to_string()))
        .and_where(col("i", "run_id").eq(run.to_string()))
        .to_owned()
}

pub(crate) async fn exact_invocation(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    run: &crate::RunId,
    id: &crate::InvocationId,
    now: i64,
) -> Result<InvocationSummary, Error> {
    let mut query = invocation_select(workspace, run, now);
    query.and_where(col("i", "id").eq(id.to_string()));
    let row: InvocationRow = tx.fetch_optional(query).await?.ok_or(Error::RunNotFound)?;
    row.decode()
}

/// The summaries of one page's Invocations, read in one statement.
pub(crate) struct InvocationSummaries(HashMap<crate::InvocationId, InvocationSummary>);

impl InvocationSummaries {
    /// The summary of the Invocation `id`.
    /// # Errors
    /// [`Error::RunNotFound`] for an Invocation the read did not name or that
    /// its Run does not hold, as [`exact_invocation`] answers.
    pub(crate) fn of(&self, id: &crate::InvocationId) -> Result<InvocationSummary, Error> {
        self.0.get(id).cloned().ok_or(Error::RunNotFound)
    }
}

/// Reads the summary of each of `ids` that is an Invocation of the Run `run`
/// in `workspace`, as [`exact_invocation`] reads one. One statement reads
/// them all, so `ids` is one page, of at most 100 Invocations.
pub(crate) async fn invocation_summaries(
    tx: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    run: &crate::RunId,
    ids: &[&crate::InvocationId],
    now: i64,
) -> Result<InvocationSummaries, Error> {
    if ids.is_empty() {
        return Ok(InvocationSummaries(HashMap::new()));
    }
    let mut query = invocation_select(workspace, run, now);
    query.and_where(col("i", "id").is_in(ids.iter().map(ToString::to_string)));
    let rows: Vec<InvocationRow> = tx.fetch_all(query).await?;
    rows.into_iter()
        .map(|row| {
            let summary = row.decode()?;
            Ok((summary.id.clone(), summary))
        })
        .collect::<Result<_, Error>>()
        .map(InvocationSummaries)
}

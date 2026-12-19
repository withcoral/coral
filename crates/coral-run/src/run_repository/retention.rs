//! Retention activity and deletion across Run-owned execution history.

use coral_db::{QueryExecutor, RowLock, Transaction, UnixNanos};
use coral_workspace::WorkspaceId;
use sea_query::{Expr, ExprTrait as _, Order, Query};

use super::run_row::RunRow;
use super::{ProgramRunRecords, RUN_COLUMNS};
use crate::lifecycle::RunRecord;
use crate::retention::TerminalRunCandidate;
use crate::types::HeldRunId;
use crate::{Error, RunId, RunState};

#[derive(sqlx::FromRow)]
struct TerminalRunRow {
    workspace_id: String,
    id: String,
    terminal_at_unix_nanos: UnixNanos,
}

/// Lists terminal Runs with `terminal_at_unix_nanos <= cutoff`, oldest first,
/// after an optional `(terminal_at_unix_nanos, id)` keyset cursor. Each row
/// decodes on its own so a corrupt row does not block later Runs.
pub(crate) async fn terminal_before(
    executor: impl QueryExecutor,
    cutoff: UnixNanos,
    after: Option<(UnixNanos, &str)>,
    limit: u32,
) -> Result<Vec<TerminalRunCandidate>, Error> {
    let mut query = Query::select();
    query
        .columns([
            ProgramRunRecords::WorkspaceId,
            ProgramRunRecords::Id,
            ProgramRunRecords::TerminalAtUnixNanos,
        ])
        .from(ProgramRunRecords::Table)
        .and_where(Expr::col(ProgramRunRecords::TerminalAtUnixNanos).is_not_null())
        .and_where(Expr::col(ProgramRunRecords::TerminalAtUnixNanos).lte(cutoff));
    if let Some((after_at, after_id)) = after {
        query.and_where(
            Expr::tuple([
                Expr::col(ProgramRunRecords::TerminalAtUnixNanos),
                Expr::col(ProgramRunRecords::Id),
            ])
            .gt(Expr::tuple([Expr::val(after_at), Expr::val(after_id)])),
        );
    }
    query
        .order_by(ProgramRunRecords::TerminalAtUnixNanos, Order::Asc)
        .order_by(ProgramRunRecords::Id, Order::Asc)
        .limit(u64::from(limit));
    let rows: Vec<TerminalRunRow> = executor.fetch_all(query).await?;
    Ok(rows
        .into_iter()
        .map(
            |TerminalRunRow {
                 workspace_id,
                 id,
                 terminal_at_unix_nanos,
             }| {
                let parsed_id = RunId::parse(&id).ok();
                let telemetry_id = parsed_id.clone().map(HeldRunId::of_held_row);
                let run = match (WorkspaceId::parse(&workspace_id), parsed_id) {
                    (Ok(workspace), Some(run)) => Ok((workspace, run)),
                    (Err(_), _) => Err(Error::CorruptData(
                        "Run has invalid Workspace identity".into(),
                    )),
                    (_, None) => Err(Error::CorruptData("Run has invalid identity".into())),
                };
                TerminalRunCandidate::new(terminal_at_unix_nanos, id, telemetry_id, run)
            },
        )
        .collect())
}

/// Holds a terminal Run's row exclusively for the rest of `transaction` and
/// returns the Run as held, in one round trip; `None` when no terminal Run
/// has that identity. A nonterminal Run's row is its writers', never
/// retention's: this matches nothing for it and holds nothing.
///
/// The held Run carries no `last_event_sequence`: the statement reads no
/// Event rows.
pub(crate) async fn hold_terminal_run(
    transaction: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    run: &RunId,
) -> Result<Option<RunRecord>, Error> {
    let statement = Query::select()
        .columns(RUN_COLUMNS)
        .from(ProgramRunRecords::Table)
        .and_where(Expr::col(ProgramRunRecords::WorkspaceId).eq(workspace.to_string()))
        .and_where(Expr::col(ProgramRunRecords::Id).eq(run.to_string()))
        .and_where(Expr::col(ProgramRunRecords::State).ne(RunState::Running.as_storage_str()))
        .to_owned();
    let row: Option<RunRow> = transaction
        .fetch_optional_locked(statement, RowLock::Exclusive)
        .await?;
    row.map(RunRow::decode).transpose()
}

pub(crate) async fn retention_activity(
    transaction: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    run: &RunId,
) -> Result<i64, Error> {
    use sea_query::Alias;
    let latest = |table: &str, column: &str| {
        Query::select()
            .expr_as(Expr::col(Alias::new(column)).max(), Alias::new("at"))
            .from(Alias::new(table))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(workspace.to_string()))
            .and_where(Expr::col(Alias::new("run_id")).eq(run.to_string()))
            .to_owned()
    };
    let mut sources = latest("program_run_events", "occurred_at_unix_nanos");
    for (table, column) in [
        ("invocation_approvals", "created_at_unix_nanos"),
        ("invocation_approvals", "decided_at_unix_nanos"),
        ("tool_invocations", "dispatch_started_at_unix_nanos"),
        ("tool_invocations", "account_wait_started_at_unix_nanos"),
    ] {
        sources.union(sea_query::UnionType::All, latest(table, column));
    }
    sources.union(
        sea_query::UnionType::All,
        crate::invocation_repository::connection_activity(workspace, run),
    );
    let row: Option<(Option<i64>,)> = transaction
        .fetch_optional(
            Query::select()
                .expr(Expr::col(Alias::new("at")).max())
                .from_subquery(sources, Alias::new("activity"))
                .to_owned(),
        )
        .await?;
    Ok(row.and_then(|row| row.0).unwrap_or(i64::MIN))
}

pub(crate) async fn delete_retained_history(
    transaction: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    run: &RunId,
) -> Result<(), Error> {
    // These tables are all execution-dependent and Run-owned. Account connection requests
    // and administrative events deliberately have no place in this deletion set.
    for table in [
        "program_run_events",
        "invocation_approvals",
        "tool_invocations",
        "program_run_private_tool_snapshots",
        "program_run_shared_tool_snapshots",
        "program_run_packages",
    ] {
        transaction
            .execute(
                Query::delete()
                    .from_table(sea_query::Alias::new(table))
                    .and_where(
                        Expr::col(sea_query::Alias::new("workspace_id")).eq(workspace.to_string()),
                    )
                    .and_where(Expr::col(sea_query::Alias::new("run_id")).eq(run.to_string()))
                    .to_owned(),
            )
            .await?;
    }
    transaction
        .execute_change(
            Query::delete()
                .from_table(ProgramRunRecords::Table)
                .and_where(Expr::col(ProgramRunRecords::WorkspaceId).eq(workspace.to_string()))
                .and_where(Expr::col(ProgramRunRecords::Id).eq(run.to_string()))
                .and_where(Expr::col(ProgramRunRecords::State).ne("running"))
                .to_owned(),
        )
        .await?;
    Ok(())
}

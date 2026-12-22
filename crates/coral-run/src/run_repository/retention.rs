//! Retention activity and deletion across Run-owned execution history.

use coral_db::{DatabaseSystem, RowLock, Transaction, UnixNanos, keyset_after, text_key_order};
use coral_workspace::WorkspaceId;
use sea_query::{Alias, Expr, ExprTrait as _, Order, Query, SelectStatement};

use super::run_row::RunRow;
use super::{ProgramRunRecords, RUN_COLUMNS};
use crate::lifecycle::RunRecord;
use crate::retention::RetentionError;
use crate::types::HeldRunId;
use crate::{RunId, RunState};

/// Bounded projection of `(workspace_id, id, due_at)` for terminal Runs with
/// `terminal_at_unix_nanos <= cutoff`, oldest first, ordered by
/// `(terminal_at_unix_nanos, id)` in bytewise ID order on both databases.
pub(crate) fn due_terminal_runs(
    system: DatabaseSystem,
    cutoff: UnixNanos,
    after: Option<(UnixNanos, Option<&str>)>,
    limit: u64,
) -> SelectStatement {
    let id_order = text_key_order(system, ProgramRunRecords::Id);
    let mut query = Query::select();
    query
        .column(ProgramRunRecords::WorkspaceId)
        .column(ProgramRunRecords::Id)
        .expr_as(
            Expr::col(ProgramRunRecords::TerminalAtUnixNanos),
            Alias::new("due_at"),
        )
        .from(ProgramRunRecords::Table)
        .and_where(Expr::col(ProgramRunRecords::TerminalAtUnixNanos).is_not_null())
        .and_where(Expr::col(ProgramRunRecords::TerminalAtUnixNanos).lte(cutoff));
    match after {
        Some((after_at, None)) => {
            query.and_where(Expr::col(ProgramRunRecords::TerminalAtUnixNanos).gte(after_at));
        }
        Some((after_at, Some(after_id))) => {
            query
                .and_where(Expr::col(ProgramRunRecords::TerminalAtUnixNanos).gte(after_at))
                .and_where(keyset_after(&[
                    (
                        Expr::col(ProgramRunRecords::TerminalAtUnixNanos),
                        after_at.into(),
                        Order::Asc,
                    ),
                    (id_order.clone(), after_id.into(), Order::Asc),
                ]));
        }
        None => {}
    }
    query
        .order_by(ProgramRunRecords::TerminalAtUnixNanos, Order::Asc)
        .order_by_expr(id_order, Order::Asc)
        .limit(limit);
    query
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
) -> Result<Option<RunRecord>, RetentionError> {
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
    row.map(|row| {
        let held_id = HeldRunId::of_held_row(run.clone());
        row.decode()
            .map_err(|error| RetentionError::from_row_error(held_id, error))
    })
    .transpose()
}

pub(crate) async fn find_for_retention_in_transaction(
    transaction: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    run: &RunId,
) -> Result<Option<RunRecord>, RetentionError> {
    super::find_exact_in_transaction(transaction, workspace, run)
        .await
        .map_err(|error| RetentionError::from_row_error(HeldRunId::of_held_row(run.clone()), error))
}

pub(crate) async fn retention_activity(
    transaction: &mut Transaction<'_>,
    workspace: &WorkspaceId,
    run: &RunId,
) -> Result<i64, RetentionError> {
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
) -> Result<(), RetentionError> {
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

//! Run endings counted for anonymous usage data, decoded with the Run row's
//! own storage decoders.

use coral_db::Transaction;
use sea_query::{Asterisk, Expr, ExprTrait as _, Iden, JoinType, Order, Query};

use super::ProgramRunRecords;
use super::acceptance::{ProgramRunPrivateToolSnapshots, ProgramRunSharedToolSnapshots};
use super::run_row::decode_program_error;
use crate::usage::RunEndings;
use crate::{Error, RunFailureCode, RunState};

/// Failed Runs' Program errors read at once.
const ERROR_PAGE: u64 = 500;

/// Counts the Runs that ended in `[start, end)`, across every Workspace.
pub(crate) async fn run_endings(
    tx: &mut Transaction<'_>,
    start: i64,
    end: i64,
) -> Result<RunEndings, Error> {
    let ended = Expr::col(ProgramRunRecords::TerminalAtUnixNanos)
        .gte(start)
        .and(Expr::col(ProgramRunRecords::TerminalAtUnixNanos).lt(end));
    let groups: Vec<(String, Option<String>, i64)> = tx
        .fetch_all(
            Query::select()
                .columns([ProgramRunRecords::State, ProgramRunRecords::FailureCode])
                .expr(Expr::col(Asterisk).count())
                .from(ProgramRunRecords::Table)
                .and_where(ended.clone())
                .group_by_columns([ProgramRunRecords::State, ProgramRunRecords::FailureCode])
                .to_owned(),
        )
        .await?;
    let mut endings = RunEndings::default();
    for (state, code, runs) in groups {
        let runs = u64::try_from(runs).unwrap_or_default();
        let count = match RunState::from_storage_str(&state)? {
            // A running Run has no terminal time.
            RunState::Running => continue,
            RunState::Succeeded => &mut endings.succeeded,
            RunState::Failed => &mut endings.failed,
            RunState::Canceled => &mut endings.canceled,
            RunState::TimedOut => &mut endings.timed_out,
            RunState::Interrupted => &mut endings.interrupted,
        };
        *count += runs;
        let code = code
            .as_deref()
            .map(RunFailureCode::from_storage_str)
            .transpose()?;
        if code == Some(RunFailureCode::CpuLimitExceeded) {
            endings.cpu_budget += runs;
        }
    }
    // The Program controls an error's name and message; only the private
    // ToolError mark says Coral raised it. Errors load a page at a time, so
    // a busy day never holds them all at once.
    let mut after = String::new();
    loop {
        let page: Vec<(String, String)> = tx
            .fetch_all(
                Query::select()
                    .columns([ProgramRunRecords::Id, ProgramRunRecords::FailureErrorJson])
                    .from(ProgramRunRecords::Table)
                    .and_where(ended.clone())
                    .and_where(
                        Expr::col(ProgramRunRecords::State).eq(RunState::Failed.as_storage_str()),
                    )
                    .and_where(Expr::col(ProgramRunRecords::FailureErrorJson).is_not_null())
                    .and_where(Expr::col(ProgramRunRecords::Id).gt(after.as_str()))
                    .order_by(ProgramRunRecords::Id, Order::Asc)
                    .limit(ERROR_PAGE)
                    .to_owned(),
            )
            .await?;
        let full = page.len() == usize::try_from(ERROR_PAGE).unwrap_or(usize::MAX);
        for (id, json) in page {
            if decode_program_error(&json)?.tool.is_some() {
                endings.tool_error += 1;
            }
            after = id;
        }
        if !full {
            break;
        }
    }
    Ok(endings)
}

/// Counts the Private Tool snapshots of the Runs accepted in
/// `[start, end)`, across every Workspace: one per Private Tool a Run used.
pub(crate) async fn private_tool_calls(
    tx: &mut Transaction<'_>,
    start: i64,
    end: i64,
) -> Result<u64, Error> {
    use ProgramRunPrivateToolSnapshots::{RunId, Table, WorkspaceId};
    let snapshots = SnapshotTable {
        table: Table,
        workspace_id: WorkspaceId,
        run_id: RunId,
    };
    snapshots_of_runs_accepted_in(tx, snapshots, start, end).await
}

/// Counts the Shared Tool snapshots of the Runs accepted in `[start, end)`,
/// across every Workspace: one per Shared Tool a Run used.
pub(crate) async fn shared_tool_calls(
    tx: &mut Transaction<'_>,
    start: i64,
    end: i64,
) -> Result<u64, Error> {
    use ProgramRunSharedToolSnapshots::{RunId, Table, WorkspaceId};
    let snapshots = SnapshotTable {
        table: Table,
        workspace_id: WorkspaceId,
        run_id: RunId,
    };
    snapshots_of_runs_accepted_in(tx, snapshots, start, end).await
}

/// The identifiers of one table of Run snapshots.
struct SnapshotTable<T> {
    table: T,
    workspace_id: T,
    run_id: T,
}

/// Counts the rows of `snapshots` whose Run was accepted in `[start, end)`.
async fn snapshots_of_runs_accepted_in<T: Iden + Copy + 'static>(
    tx: &mut Transaction<'_>,
    SnapshotTable {
        table,
        workspace_id,
        run_id,
    }: SnapshotTable<T>,
    start: i64,
    end: i64,
) -> Result<u64, Error> {
    let accepted = || {
        Expr::col((
            ProgramRunRecords::Table,
            ProgramRunRecords::AcceptedAtUnixNanos,
        ))
    };
    let calls: Option<(i64,)> = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(Asterisk).count())
                .from(table)
                .join(
                    JoinType::InnerJoin,
                    ProgramRunRecords::Table,
                    Expr::col((ProgramRunRecords::Table, ProgramRunRecords::WorkspaceId))
                        .equals((table, workspace_id))
                        .and(
                            Expr::col((ProgramRunRecords::Table, ProgramRunRecords::Id))
                                .equals((table, run_id)),
                        ),
                )
                .and_where(accepted().gte(start))
                .and_where(accepted().lt(end))
                .to_owned(),
        )
        .await?;
    Ok(calls.map_or(0, |(calls,)| u64::try_from(calls).unwrap_or_default()))
}

/// When the first Run still kept succeeded, before `end`.
pub(crate) async fn first_success_before(
    tx: &mut Transaction<'_>,
    end: i64,
) -> Result<Option<i64>, Error> {
    let first: Option<(Option<i64>,)> = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(ProgramRunRecords::TerminalAtUnixNanos).min())
                .from(ProgramRunRecords::Table)
                .and_where(
                    Expr::col(ProgramRunRecords::State).eq(RunState::Succeeded.as_storage_str()),
                )
                .and_where(Expr::col(ProgramRunRecords::TerminalAtUnixNanos).lt(end))
                .to_owned(),
        )
        .await?;
    Ok(first.and_then(|(at,)| at))
}

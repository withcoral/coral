//! The relayed compile rows: `compile_requests(id, requester, call,
//! created_at, deadline, taken_by, answer, run_executor_id,
//! run_executor_kind)`. Times are Unix nanoseconds. A row's call is an
//! encoded `Compile` and its answer an encoded `Compiled`, with the Run
//! Executor that took the call when one did; a probe has no call, and its
//! answer is empty. Writes join the caller's transaction.

use coral_db::{Database, RowLock, Transaction, UnixNanos};
use prost::Message as _;
use sea_query::{Expr, ExprTrait as _, Iden, Order, Query};

use crate::Kind;
use crate::compile_trace::ServedBy;
use crate::compile_wire::ProtocolError;
use crate::wire::v1::compile::Call;
use crate::wire::v1::compiled::Answer;
use crate::wire::v1::{Compile, Compiled};

#[derive(Iden)]
enum CompileRequests {
    Table,
    Id,
    Requester,
    Call,
    CreatedAt,
    Deadline,
    TakenBy,
    Answer,
    RunExecutorId,
    RunExecutorKind,
}

/// A row a requester writes.
pub(crate) struct NewRequest<'a> {
    pub(crate) id: &'a str,
    /// The Coral Instance that waits for the answer.
    pub(crate) requester: &'a str,
    /// None for a probe.
    pub(crate) call: Option<&'a Call>,
    pub(crate) created_at: UnixNanos,
    /// The caller's deadline: the requester waits to it once a pickup took
    /// the row, and a little less while nobody has.
    pub(crate) deadline: UnixNanos,
}

/// What a row asks for.
pub(crate) enum Request {
    /// Room on any Coral Instance: a probe.
    Room,
    Call(Call),
    /// A call no message decodes.
    Unreadable,
}

/// A row a pickup took.
pub(crate) struct Taken {
    pub(crate) id: String,
    pub(crate) requester: String,
    pub(crate) request: Request,
    pub(crate) deadline: UnixNanos,
}

/// A row's answer.
pub(crate) enum Answered {
    /// A probe's: the Coral Instance that took it had room.
    Room,
    /// A call's, with the Run Executor that took it, if one did.
    Call {
        answer: Box<Answer>,
        served_by: Option<ServedBy>,
    },
}

/// Where a requester's row stands.
pub(crate) enum Status {
    /// No answer yet; `taken` while a pickup holds it. A pickup that gives
    /// it back clears it.
    Waiting { taken: bool },
    /// Answered by the Coral Instance `by`.
    Answered {
        answer: Result<Answered, ProtocolError>,
        by: Option<String>,
    },
    /// Deleted: a pickup found it left over past its deadline.
    Gone,
}

/// Writes `row`, which wakes the pickups.
pub(crate) async fn request(
    transaction: &mut Transaction<'_>,
    row: NewRequest<'_>,
) -> Result<(), coral_db::Error> {
    let call = row.call.map(|call| {
        Compile {
            number: 0,
            time_left_ms: 0,
            call: Some(call.clone()),
        }
        .encode_to_vec()
    });
    let insert = Query::insert()
        .into_table(CompileRequests::Table)
        .columns([
            CompileRequests::Id,
            CompileRequests::Requester,
            CompileRequests::Call,
            CompileRequests::CreatedAt,
            CompileRequests::Deadline,
        ])
        .values_panic([
            Expr::val(row.id),
            Expr::val(row.requester),
            Expr::val(call),
            Expr::val(row.created_at),
            Expr::val(row.deadline),
        ])
        .to_owned();
    transaction.execute_change(insert).await.map(drop)
}

/// Whether a pickup has work: a row [`take_oldest`] would take for `take`,
/// or a row left with a deadline at or before `expired` to delete. One read.
pub(crate) async fn work_for(
    database: &Database,
    take: &Take<'_>,
    expired: UnixNanos,
) -> Result<bool, coral_db::Error> {
    let work = Query::select()
        .column(CompileRequests::Id)
        .from(CompileRequests::Table)
        .cond_where(
            sea_query::Condition::any()
                .add(takeable(take))
                .add(Expr::col(CompileRequests::Deadline).lte(expired)),
        )
        .limit(1)
        .to_owned();
    Ok(database.fetch_optional::<(String,)>(work).await?.is_some())
}

/// How many rows [`take_oldest`] could take for `take`, counting at most
/// `most`. One read.
pub(crate) async fn waiting(
    database: &Database,
    take: &Take<'_>,
    most: u16,
) -> Result<usize, coral_db::Error> {
    let waiting = Query::select()
        .column(CompileRequests::Id)
        .from(CompileRequests::Table)
        .cond_where(takeable(take))
        .limit(most.into())
        .to_owned();
    Ok(database.fetch_all::<(String,)>(waiting).await?.len())
}

/// Deletes the rows whose deadline is at or before `expired`. Nobody waits
/// on them, so this wakes nobody.
pub(crate) async fn delete_past(
    transaction: &mut Transaction<'_>,
    expired: UnixNanos,
) -> Result<(), coral_db::Error> {
    let delete = Query::delete()
        .from_table(CompileRequests::Table)
        .and_where(Expr::col(CompileRequests::Deadline).lte(expired))
        .to_owned();
    transaction.execute(delete).await.map(drop)
}

/// Which row a pickup takes.
pub(crate) struct Take<'a> {
    /// The Coral Instance that takes it.
    pub(crate) taker: &'a str,
    /// The row's deadline must be after this.
    pub(crate) deadline_after: UnixNanos,
    /// Only the calls of these Coral Instances, when set.
    pub(crate) from: Option<&'a [String]>,
}

/// The rows `take` takes: untaken, with a deadline after its bound, and
/// only the calls of `from` when it is set.
fn takeable(take: &Take<'_>) -> sea_query::Condition {
    let condition = sea_query::Condition::all()
        .add(Expr::col(CompileRequests::TakenBy).is_null())
        .add(Expr::col(CompileRequests::Deadline).gt(take.deadline_after));
    match take.from {
        Some(requesters) => condition
            .add(Expr::col(CompileRequests::Call).is_not_null())
            .add(
                Expr::col(CompileRequests::Requester).is_in(requesters.iter().map(String::as_str)),
            ),
        None => condition,
    }
}

/// Takes the oldest untaken row that `take` names, passing over rows
/// another taker holds, and marks it taken.
pub(crate) async fn take_oldest(
    transaction: &mut Transaction<'_>,
    take: Take<'_>,
) -> Result<Option<Taken>, coral_db::Error> {
    let oldest = Query::select()
        .columns([
            CompileRequests::Id,
            CompileRequests::Requester,
            CompileRequests::Call,
            CompileRequests::Deadline,
        ])
        .from(CompileRequests::Table)
        .cond_where(takeable(&take))
        .order_by(CompileRequests::CreatedAt, Order::Asc)
        .order_by(CompileRequests::Id, Order::Asc)
        .limit(1)
        .to_owned();
    let Some((id, requester, call, deadline)) = transaction
        .fetch_optional_locked::<(String, String, Option<Vec<u8>>, UnixNanos)>(
            oldest,
            RowLock::SkipLocked,
        )
        .await?
    else {
        return Ok(None);
    };
    // The take mark keeps the row from other takers, and wakes the
    // requester, which waits longer once a pickup took its row.
    let mark = Query::update()
        .table(CompileRequests::Table)
        .value(CompileRequests::TakenBy, take.taker)
        .and_where(Expr::col(CompileRequests::Id).eq(id.as_str()))
        .to_owned();
    transaction.execute_change(mark).await?;
    let request = match call {
        None => Request::Room,
        Some(call) => Compile::decode(call.as_slice())
            .ok()
            .and_then(|compile| compile.call)
            .map_or(Request::Unreadable, Request::Call),
    };
    Ok(Some(Taken {
        id,
        requester,
        request,
        deadline,
    }))
}

/// Gives a taken, unanswered row back, which wakes the pickups.
pub(crate) async fn release(
    transaction: &mut Transaction<'_>,
    id: &str,
) -> Result<(), coral_db::Error> {
    let release = Query::update()
        .table(CompileRequests::Table)
        .value(CompileRequests::TakenBy, Option::<String>::None)
        .and_where(Expr::col(CompileRequests::Id).eq(id))
        .and_where(Expr::col(CompileRequests::Answer).is_null())
        .to_owned();
    transaction.execute_change(release).await.map(drop)
}

/// Writes the answer to row `id`, which wakes its requester.
pub(crate) async fn answer(
    transaction: &mut Transaction<'_>,
    id: &str,
    answered: Answered,
) -> Result<(), coral_db::Error> {
    let (answer, served) = match answered {
        Answered::Room => (Vec::new(), None),
        Answered::Call { answer, served_by } => {
            let answer = Compiled {
                number: 0,
                answer: Some(*answer),
            };
            (answer.encode_to_vec(), served_by)
        }
    };
    let (run_executor_id, kind) = served
        .map(|served| {
            (
                served.run_executor_id.to_string(),
                served.kind.as_storage_str(),
            )
        })
        .unzip();
    let write = Query::update()
        .table(CompileRequests::Table)
        .value(CompileRequests::Answer, answer)
        .value(CompileRequests::RunExecutorId, run_executor_id)
        .value(CompileRequests::RunExecutorKind, kind)
        .and_where(Expr::col(CompileRequests::Id).eq(id))
        .to_owned();
    transaction.execute_change(write).await.map(drop)
}

/// Reads where row `id` stands. One read.
pub(crate) async fn status(database: &Database, id: &str) -> Result<Status, coral_db::Error> {
    let read = Query::select()
        .columns([
            CompileRequests::Answer,
            CompileRequests::TakenBy,
            CompileRequests::RunExecutorId,
            CompileRequests::RunExecutorKind,
        ])
        .from(CompileRequests::Table)
        .and_where(Expr::col(CompileRequests::Id).eq(id))
        .to_owned();
    let row = database
        .fetch_optional::<(
            Option<Vec<u8>>,
            Option<String>,
            Option<String>,
            Option<String>,
        )>(read)
        .await?;
    Ok(match row {
        None => Status::Gone,
        Some((None, taken_by, ..)) => Status::Waiting {
            taken: taken_by.is_some(),
        },
        Some((Some(answer), by, run_executor_id, kind)) => {
            // An id or a kind no release writes leaves the Run Executor off,
            // not the answer.
            let served_by = run_executor_id
                .and_then(|id| uuid::Uuid::try_parse(&id).ok())
                .zip(kind.as_deref().and_then(Kind::from_storage_str))
                .map(|(run_executor_id, kind)| ServedBy {
                    run_executor_id,
                    kind,
                });
            Status::Answered {
                answer: if answer.is_empty() {
                    Ok(Answered::Room)
                } else {
                    Compiled::decode(answer.as_slice())
                        .ok()
                        .and_then(|compiled| compiled.answer)
                        .map(|answer| Answered::Call {
                            answer: Box::new(answer),
                            served_by,
                        })
                        .ok_or(ProtocolError)
                },
                by,
            }
        }
    })
}

/// Deletes row `id`. Nobody waits on it once its requester stops waiting.
pub(crate) async fn withdraw(
    transaction: &mut Transaction<'_>,
    id: &str,
) -> Result<(), coral_db::Error> {
    let delete = Query::delete()
        .from_table(CompileRequests::Table)
        .and_where(Expr::col(CompileRequests::Id).eq(id))
        .to_owned();
    transaction.execute(delete).await.map(drop)
}

/// The rows left, for tests that check a row is gone.
#[cfg(any(test, feature = "test-support"))]
pub(crate) async fn count(database: &Database) -> Result<i64, coral_db::Error> {
    let count = Query::select()
        .expr(Expr::col(CompileRequests::Id).count())
        .from(CompileRequests::Table)
        .to_owned();
    let row = database.fetch_optional::<(i64,)>(count).await?;
    Ok(row.map_or(0, |(count,)| count))
}

/// Each waiting row's `(created_at, deadline)`, for tests that check clock injection.
#[cfg(test)]
pub(crate) async fn stamps(
    database: &Database,
) -> Result<Vec<(UnixNanos, UnixNanos)>, coral_db::Error> {
    let query = Query::select()
        .columns([CompileRequests::CreatedAt, CompileRequests::Deadline])
        .from(CompileRequests::Table)
        .to_owned();
    database.fetch_all(query).await
}

#[cfg(test)]
mod tests;

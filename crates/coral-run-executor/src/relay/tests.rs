//! The relay through the database. On Postgres the rows cross Coral
//! Instances, each with its own connection; on SQLite they share the one
//! database handle. The requester holds no pull stream: a Coral Instance
//! that holds one waits for its own room.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use coral_db::{Database, DatabaseSystem};
use coral_telemetry::testing::{MetricCapture, process_spans};
use coral_test_support::TestDatabase;
use opentelemetry::trace::Status;
use tokio::task::JoinHandle;
use tracing::Instrument as _;

use super::CompileRelay;
use crate::compile_trace::tests::{RUN_EXECUTOR, compile_span_under, run_executor_fields, traced};
use crate::compile_trace::traced_compile;
use crate::pull::tests::{
    answer, busy_stream as open_busy, compile_42, compiled, dialed_stream as open, fill_compile,
    in_line, next_compile, up,
};
use crate::relay_repository::{Take, count, stamps, take_oldest};
use crate::{CompileError, CompilerClient, PullStreamCompiler, PullStreams, Unavailable};

/// One Coral Instance: its pull streams, its compiler client, and its
/// pickup, stopped when it drops.
struct Instance {
    streams: PullStreams,
    compiler: PullStreamCompiler,
    pickup: JoinHandle<Infallible>,
}

impl Drop for Instance {
    fn drop(&mut self) {
        self.pickup.abort();
    }
}

fn instance(database: Arc<Database>, id: &str) -> Arc<Instance> {
    relaying(database, id, super::PROMISE_KEPT, super::ANSWER_RESERVE)
}

/// A Coral Instance whose pickup holds a unit for a probe it answered for
/// another one for `kept`.
fn promising(database: Arc<Database>, id: &str, kept: Duration) -> Arc<Instance> {
    relaying(database, id, kept, super::ANSWER_RESERVE)
}

/// A Coral Instance whose pickup holds a unit for a probe it answered for
/// another one for `kept`, and ends a compile it serves `answer_reserve`
/// before the call's deadline.
fn relaying(
    database: Arc<Database>,
    id: &str,
    kept: Duration,
    answer_reserve: Duration,
) -> Arc<Instance> {
    let streams = PullStreams::default();
    let relay = CompileRelay::new(database, id)
        .with_promise_kept(kept)
        .with_answer_reserve(answer_reserve);
    let pickup = tokio::spawn(relay.clone().serve(streams.clone()));
    Arc::new(Instance {
        compiler: PullStreamCompiler::relayed(streams.clone(), None, relay),
        streams,
        pickup,
    })
}

/// The requester, and `N` Coral Instances that serve its rows: on
/// Postgres each with its own connection, on SQLite on the requester's.
async fn instances<const N: usize>(database: &TestDatabase) -> (Arc<Instance>, [Arc<Instance>; N]) {
    instances_answering(database, super::ANSWER_RESERVE).await
}

/// [`instances`], each ending a compile it serves `answer_reserve` before
/// the call's deadline.
async fn instances_answering<const N: usize>(
    database: &TestDatabase,
    answer_reserve: Duration,
) -> (Arc<Instance>, [Arc<Instance>; N]) {
    let instance = |database, id: &str| relaying(database, id, super::PROMISE_KEPT, answer_reserve);
    let requester = instance(database.database(), "requester");
    let mut others = Vec::new();
    for index in 0..N {
        others.push(match database.database().system() {
            DatabaseSystem::Postgres => {
                let peer = database.connect_peer().await.expect("a peer connection");
                instance(Arc::new(peer), &format!("server-{index}"))
            }
            DatabaseSystem::Sqlite => instance(database.database(), &format!("server-{index}")),
        });
    }
    let Ok(others) = others.try_into() else {
        unreachable!("{N} servers");
    };
    (requester, others)
}

/// Compiles `return 42;` on `compiler` within `time_left`.
fn compiling(
    compiler: &PullStreamCompiler,
    time_left: Duration,
) -> JoinHandle<Result<String, CompileError>> {
    let compiler = compiler.clone();
    tokio::spawn(async move { compile_42(&compiler, time_left).await })
}

/// [`compiling`] as one traced compile under `request`.
fn compiling_under(
    request: tracing::Span,
    compiler: &PullStreamCompiler,
    time_left: Duration,
) -> JoinHandle<Result<String, CompileError>> {
    let compiler = compiler.clone();
    let compile = async move { compile_42(&compiler, time_left).await };
    tokio::spawn(traced_compile(compile, CompileError::code).instrument(request))
}

/// Waits until `rows` rows are waiting, looking again on each change
/// signal: each row's write raises one.
async fn rows_reach(database: &Database, rows: i64) {
    let mut changes = database.subscribe_changes().expect("the change signal");
    let reached = async {
        while count(database).await.expect("the rows") != rows {
            changes.changed().await.expect("the change signal");
        }
    };
    tokio::time::timeout(Duration::from_secs(5), reached)
        .await
        .unwrap_or_else(|_elapsed| panic!("{rows} rows within 5 s"));
}

/// Waits for a compiler on `compiler`, as admission does.
fn readying(
    compiler: &PullStreamCompiler,
) -> JoinHandle<Result<Option<Arc<dyn CompilerClient>>, CompileError>> {
    let compiler = compiler.clone();
    tokio::spawn(async move { compiler.ready().await })
}

#[tokio::test]
async fn a_compile_with_no_room_here_is_served_where_there_is_room() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let (requester, [server]) = instances(&database).await;
    let (stream, mut sent) = open_busy(&server.streams);

    // Ready waits on a probe until a Coral Instance has room. Room
    // elsewhere holds nothing here.
    let ready = readying(&requester.compiler);
    rows_reach(&database.database(), 1).await;
    server.streams.let_go(stream);
    let held = ready.await.unwrap().map(|held| held.is_some());
    assert_eq!(held, Ok(false));
    assert_eq!(
        count(&database.database()).await.unwrap(),
        0,
        "the probe is gone"
    );

    fill_compile(&server.streams, stream);
    let call = compiling(&requester.compiler, Duration::from_secs(5));
    rows_reach(&database.database(), 1).await;
    server.streams.let_go(stream);
    answer(&server.streams, stream, &mut sent).await;
    assert_eq!(call.await.unwrap().as_deref(), Ok("42"));
    assert_eq!(
        count(&database.database()).await.unwrap(),
        0,
        "the requester deletes its row"
    );
}

#[tokio::test]
async fn two_coral_instances_with_room_serve_two_rows_once_each() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let (requester, servers) = instances::<2>(&database).await;
    let mut opened: Vec<_> = servers
        .iter()
        .map(|server| (server, open_busy(&server.streams)))
        .collect();
    let calls = [
        compiling(&requester.compiler, Duration::from_secs(5)),
        compiling(&requester.compiler, Duration::from_secs(5)),
    ];
    rows_reach(&database.database(), 2).await;

    // One unit each, and no answer before both are sent: a stream that
    // served a row cannot take the other.
    for (server, (stream, _)) in &opened {
        server.streams.let_go(*stream);
    }
    let mut numbers = Vec::new();
    for (_, (_, sent)) in &mut opened {
        numbers.push(next_compile(sent).await);
    }
    for ((server, (stream, _)), number) in opened.iter().zip(numbers) {
        let answer = up(compiled(number));
        server.streams.receive(*stream, answer).expect("the answer");
    }
    for call in calls {
        assert_eq!(call.await.unwrap().as_deref(), Ok("42"));
    }
    for (_, (_, sent)) in &mut opened {
        assert!(sent.try_recv().is_err(), "each row is served once");
    }
    assert_eq!(count(&database.database()).await.unwrap(), 0);
}

// Catches also: a relayed compile that nobody took left without
// `coral.compile.relayed`, or naming a Run Executor.
#[tokio::test]
async fn a_row_nobody_serves_fails_at_the_requesters_bound_and_is_gone() {
    process_spans();
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let (requester, [server]) = instances(&database).await;
    let (_stream, mut sent) = open_busy(&server.streams);

    let request = tracing::info_span!("a request whose row nobody serves");
    let call = compiling_under(request, &requester.compiler, Duration::from_secs(2));
    rows_reach(&database.database(), 1).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::time::resume();
    assert_eq!(
        call.await.unwrap(),
        Err(CompileError::Unavailable(Unavailable::NoCompiler))
    );
    assert_eq!(
        count(&database.database()).await.unwrap(),
        0,
        "the row is gone"
    );
    assert!(sent.try_recv().is_err(), "nothing was sent");
    let span = compile_span_under("a request whose row nobody serves").await;
    assert_eq!(
        run_executor_fields(&span),
        [None, None, Some("true".into())]
    );
}

// Catches also: a span that names the Run Executor of a call that the
// Coral Instance serving it timed out on, which never answered.
#[tokio::test]
async fn a_row_served_whose_compile_runs_out_of_time_fails_as_timed_out_and_is_gone() {
    process_spans();
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    // The served compile ends a second early, so its timed-out answer is
    // read well before the requester gives up on the taker.
    let (requester, [server]) = instances_answering(&database, Duration::from_secs(1)).await;
    // A Run Executor that a span could name, busy until the row waits.
    let (stream, mut sent) = server.streams.scripted(RUN_EXECUTOR, 0);
    fill_compile(&server.streams, stream);

    let request = tracing::info_span!("a request whose served row runs out of time");
    let call = compiling_under(request, &requester.compiler, Duration::from_secs(3));
    rows_reach(&database.database(), 1).await;
    server.streams.let_go(stream);
    let sent = tokio::time::timeout(Duration::from_secs(5), sent.recv()).await;
    assert!(
        matches!(sent, Ok(Some(Ok(_)))),
        "the call went down the stream"
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::time::resume();
    assert_eq!(call.await.unwrap(), Err(CompileError::TimedOut));
    assert_eq!(
        count(&database.database()).await.unwrap(),
        0,
        "the row is gone"
    );
    let span = compile_span_under("a request whose served row runs out of time").await;
    assert_eq!(
        run_executor_fields(&span),
        [None, None, Some("true".into())]
    );
}

#[tokio::test]
async fn a_row_written_while_no_run_executor_is_linked_is_served_once_one_dials_in() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let (requester, [server]) = instances(&database).await;

    let call = compiling(&requester.compiler, Duration::from_secs(5));
    rows_reach(&database.database(), 1).await;
    let (stream, mut sent) = open(&server.streams, 1);
    answer(&server.streams, stream, &mut sent).await;
    assert_eq!(call.await.unwrap().as_deref(), Ok("42"));
    assert_eq!(count(&database.database()).await.unwrap(), 0);
}

// Catches: a relayed compile whose span does not name the Run Executor
// that took it on another Coral Instance, or does not say it was relayed.
#[tokio::test]
async fn a_relayed_compile_is_one_span_that_names_the_run_executor_that_took_it() {
    process_spans();
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let (requester, [server]) = instances(&database).await;
    let (stream, mut sent) = server.streams.scripted(RUN_EXECUTOR, 0);

    let request = tracing::info_span!("a request that compiles through the relay");
    let compiling = tokio::spawn(traced(requester.compiler.clone()).instrument(request));
    answer(&server.streams, stream, &mut sent).await;
    assert_eq!(compiling.await.unwrap().as_deref(), Ok("42"));

    let span = compile_span_under("a request that compiles through the relay").await;
    assert_eq!(
        run_executor_fields(&span),
        [
            Some(RUN_EXECUTOR.into()),
            Some("dialed".into()),
            Some("true".into())
        ]
    );
    assert_eq!(span.status, Status::Unset);
}

// Catches: a relayed call left uncounted, or a probe for room counted as a
// relayed compile.
#[tokio::test]
async fn each_row_with_a_call_counts_one_relayed_compile_and_a_probe_none() {
    let metrics = MetricCapture::default();
    let _measured = tracing::subscriber::set_default(metrics.subscriber());
    let relayed = || metrics.values("coral.compile.relayed").iter().sum::<f64>();
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let (requester, [server]) = instances(&database).await;
    let (stream, mut sent) = open(&server.streams, 0);
    let before = relayed();

    let ready = readying(&requester.compiler);
    assert_eq!(ready.await.unwrap().map(|held| held.is_some()), Ok(false));
    assert_eq!(relayed() - before, 0.0, "a probe relays no compile");
    for _ in 0..2 {
        let call = compiling(&requester.compiler, Duration::from_secs(5));
        answer(&server.streams, stream, &mut sent).await;
        assert_eq!(call.await.unwrap().as_deref(), Ok("42"));
    }
    assert_eq!(relayed() - before, 2.0, "one for each row with a call");
}

/// The requester, and another Coral Instance whose pickup holds a unit for
/// a probe it answered for `kept`: on SQLite they share the one database
/// handle.
async fn requester_and_promising_server(
    database: &TestDatabase,
    kept: Duration,
) -> (Arc<Instance>, Arc<Instance>) {
    let requester = instance(database.database(), "requester");
    let server = match database.database().system() {
        DatabaseSystem::Postgres => {
            let peer = database.connect_peer().await.expect("a peer connection");
            promising(Arc::new(peer), "server", kept)
        }
        DatabaseSystem::Sqlite => promising(database.database(), "server", kept),
    };
    (requester, server)
}

#[tokio::test]
async fn one_unit_of_room_elsewhere_readies_one_waiting_caller_at_a_time() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    // A promise that outlasts the test, so only its call or new room frees
    // the unit.
    let (requester, server) =
        requester_and_promising_server(&database, Duration::from_secs(600)).await;
    let (stream, mut sent) = open_busy(&server.streams);
    let first = readying(&requester.compiler);
    rows_reach(&database.database(), 1).await;
    let second = readying(&requester.compiler);
    rows_reach(&database.database(), 2).await;

    server.streams.let_go(stream);
    let ready = first.await.unwrap().map(|held| held.is_some());
    assert_eq!(ready, Ok(false), "the oldest caller relays its calls");
    // The server holds its one unit for the first caller's call, so the
    // other's probe finds no room.
    assert_eq!(server.streams.compile_room(stream), 0, "the unit is held");
    assert!(!second.is_finished(), "the other waits for room");

    // The first caller's call spends the held unit, and its answer frees
    // it for the other.
    let call = compiling(&requester.compiler, Duration::from_secs(5));
    answer(&server.streams, stream, &mut sent).await;
    assert_eq!(call.await.unwrap().as_deref(), Ok("42"));
    let ready = second.await.unwrap().map(|held| held.is_some());
    assert_eq!(ready, Ok(false), "the freed unit readies the other");
}

#[tokio::test]
async fn a_unit_held_for_a_call_that_never_comes_readies_the_next_caller() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let (requester, server) =
        requester_and_promising_server(&database, Duration::from_millis(200)).await;
    let (stream, _sent) = open_busy(&server.streams);
    let first = readying(&requester.compiler);
    rows_reach(&database.database(), 1).await;
    let second = readying(&requester.compiler);
    rows_reach(&database.database(), 2).await;

    server.streams.let_go(stream);
    let ready = first.await.unwrap().map(|held| held.is_some());
    assert_eq!(ready, Ok(false));
    // No call comes: the promise lapses, and the unit readies the other.
    let ready = second.await.unwrap().map(|held| held.is_some());
    assert_eq!(ready, Ok(false));
}

// Catches: a Coral Instance whose Run Executors' compile room is spent
// relaying its calls through the database, which writes rows for each
// call, although its own room frees when a compile answers.
#[tokio::test]
async fn a_coral_instance_that_holds_a_stream_waits_for_its_own_room() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let streams = PullStreams::default();
    // No pickup: only a wait here can serve the call.
    let relay = CompileRelay::new(database.database(), "alone");
    let compiler = PullStreamCompiler::relayed(streams.clone(), None, relay);
    let (stream, mut sent) = open_busy(&streams);

    let before = database.statements_sent();
    let call = compiling(&compiler, Duration::from_secs(5));
    in_line(&streams, 1).await;
    streams.let_go(stream);
    answer(&streams, stream, &mut sent).await;
    assert_eq!(call.await.unwrap().as_deref(), Ok("42"));
    assert_eq!(
        database.statements_sent(),
        before,
        "the call sent the database nothing"
    );
}

// Catches: a row from a Coral Instance that holds no pull stream taken only
// once no caller waits where it is served, so under load it waits until its
// deadline.
#[tokio::test]
async fn a_relayed_call_waits_in_line_with_the_callers_where_it_is_served() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let (requester, [server]) = instances(&database).await;
    let (stream, mut sent) = open_busy(&server.streams);

    let call = compiling(&requester.compiler, Duration::from_secs(10));
    rows_reach(&database.database(), 1).await;
    // The pickup holds a place for the row, then a caller there joins.
    in_line(&server.streams, 1).await;
    let local = readying(&server.compiler);
    in_line(&server.streams, 2).await;

    server.streams.let_go(stream);
    answer(&server.streams, stream, &mut sent).await;
    assert_eq!(
        call.await.unwrap().as_deref(),
        Ok("42"),
        "the row came first"
    );
    let held = local.await.unwrap().map(|held| held.is_some());
    assert_eq!(
        held,
        Ok(true),
        "the answer frees the unit for the caller there"
    );
}

// Catches: `CompileRelay` stamping or judging relayed compile rows with the
// host's wall clock instead of its injected `coral_db::Clock`.
#[tokio::test]
async fn compile_relay_dates_relayed_rows_on_its_injected_clock() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let start_at = coral_db::UnixNanos::new(978_307_200_000_000_000);
    let clock = Arc::new(coral_test_support::ManualClock::starting_at(start_at));
    let requester_streams = PullStreams::default();
    let requester = PullStreamCompiler::relayed(
        requester_streams,
        None,
        CompileRelay::new(database.database(), "requester").with_clock(clock.clone()),
    );
    let server_streams = PullStreams::default();
    let server_relay = CompileRelay::new(database.database(), "server").with_clock(clock);
    let pickup = tokio::spawn(server_relay.serve(server_streams.clone()));
    let (stream, mut sent) = open_busy(&server_streams);

    let budget = Duration::from_secs(5);
    let call = compiling(&requester, budget);
    rows_reach(&database.database(), 1).await;
    let recorded = stamps(&database.database()).await.unwrap();
    let [(created_at, deadline)] = recorded.as_slice() else {
        panic!("expected one waiting compile row, got {recorded:?}");
    };
    assert_eq!(*created_at, start_at);
    assert!(
        *deadline > start_at && *deadline <= start_at.saturating_add(budget),
        "{deadline:?}"
    );

    server_streams.let_go(stream);
    answer(&server_streams, stream, &mut sent).await;
    assert_eq!(call.await.unwrap().as_deref(), Ok("42"));
    pickup.abort();
}

#[tokio::test]
async fn a_row_whose_taker_stopped_fails_as_a_stopped_compiler_and_is_gone() {
    let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let requester = instance(database.database(), "requester");

    // Generous headroom so database insert, observe, and claim always complete
    // before UNTAKEN_RESERVE (100 ms); once the requester has observed the
    // committed take, advance Tokio time past the deadline explicitly.
    let call = compiling(&requester.compiler, Duration::from_secs(30));
    rows_reach(&database.database(), 1).await;

    let db = database.database();
    let mut tx = db.begin().await.unwrap();
    let taken = take_oldest(
        &mut tx,
        Take {
            taker: "stopped",
            deadline_after: coral_db::UnixNanos::new(0),
            from: None,
        },
    )
    .await
    .unwrap();
    let before_commit = database.statements_sent();
    tx.commit().await.unwrap();
    assert!(taken.is_some(), "the simulated taker claimed the row");

    // Wait for the requester to start a post-commit status read (woken by
    // `take_oldest`'s change signal), then advance one LOOK_AGAIN tick and
    // observe a subsequent status read so we know the first read completed and
    // recorded `taken = true` before advancing past `taken_until`.
    let wait_for_read = |baseline: u64| {
        let database = &database;
        async move {
            while database.statements_sent() <= baseline {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), wait_for_read(before_commit))
        .await
        .expect("requester wakes after take commit");
    let after_first_read = database.statements_sent();
    tokio::time::timeout(Duration::from_secs(5), async {
        while database.statements_sent() <= after_first_read {
            tokio::time::pause();
            tokio::time::advance(Duration::from_millis(1_100)).await;
            tokio::time::resume();
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("requester completes post-take status read and re-enters wait");

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::time::resume();

    assert_eq!(
        call.await.unwrap(),
        Err(CompileError::Unavailable(Unavailable::Stopped))
    );
    assert_eq!(
        count(&database.database()).await.unwrap(),
        0,
        "the requester deletes its row"
    );
}

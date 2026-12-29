use std::time::Duration;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::*;
use crate::testing::MetricCapture;

/// The stable catalog: each instrument's name, kind, unit and the only
/// attribute keys it carries. A change here is a breaking change for
/// operators' dashboards.
const CATALOG: &[(&str, &str, &str, &[&str])] = &[
    (
        "coral.request.cpu.duration",
        "histogram",
        "s",
        &["interface", "operation", "outcome"],
    ),
    (
        "coral.request.duration",
        "histogram",
        "s",
        &["interface", "operation", "outcome"],
    ),
    (
        "coral.compiler.request.duration",
        "histogram",
        "s",
        &["compiler.role", "operation", "outcome"],
    ),
    (
        "coral.compiler.queue.duration",
        "histogram",
        "s",
        &["compiler.role", "operation"],
    ),
    (
        "coral.compiler.work.duration",
        "histogram",
        "s",
        &["compiler.role", "operation", "outcome"],
    ),
    (
        "coral.compiler.isolate.build.duration",
        "histogram",
        "s",
        &["build.reason", "compiler.role", "outcome"],
    ),
    (
        "coral.compiler.queue.depth",
        "gauge",
        "{request}",
        &["compiler.role"],
    ),
    (
        "coral.compiler.active",
        "gauge",
        "{request}",
        &["compiler.role"],
    ),
    ("coral.compile.relayed", "counter", "{call}", &[]),
    (
        "coral.persistence.acquisition.duration",
        "histogram",
        "s",
        &["db.system", "operation", "outcome"],
    ),
    (
        "coral.persistence.acquisition.waiters",
        "gauge",
        "{request}",
        &["db.system", "operation"],
    ),
    (
        "coral.search.index.backlog",
        "gauge",
        "{projection}",
        &["search.projection.kind"],
    ),
    ("coral.search.index.backlog.sample.age", "gauge", "s", &[]),
    (
        "coral.search.index.recovery.duration",
        "histogram",
        "s",
        &[],
    ),
    ("coral.search.index.first_visibility.age", "gauge", "s", &[]),
    ("coral.search.embed.backlog", "gauge", "{entity}", &[]),
    ("coral.search.embed.skipped", "gauge", "{entity}", &[]),
    (
        "coral.search.embed.batch.duration",
        "histogram",
        "s",
        &["outcome"],
    ),
    (
        "coral.search.publication.visibility.duration",
        "histogram",
        "s",
        &["outcome"],
    ),
    (
        "coral.program.compile.duration",
        "histogram",
        "s",
        &["outcome"],
    ),
    (
        "coral.program.execution.cpu.duration",
        "histogram",
        "s",
        &[],
    ),
    ("coral.program.execution.heap.peak", "histogram", "By", &[]),
    (
        "coral.program.termination",
        "counter",
        "{program}",
        &["outcome"],
    ),
    (
        "coral.run.accepted",
        "counter",
        "{run}",
        &["principal.kind"],
    ),
    (
        "coral.run.ended",
        "counter",
        "{run}",
        &["failure.code", "run.status"],
    ),
    ("coral.run.duration", "histogram", "s", &["run.status"]),
    ("coral.run.phase.duration", "histogram", "s", &["run.phase"]),
    (
        "coral.run.start.wait",
        "histogram",
        "s",
        &["run_executor.kind"],
    ),
    (
        "coral.run.put_backs",
        "counter",
        "{run}",
        &["run_executor.kind"],
    ),
    (
        "coral.run.reconnects",
        "counter",
        "{stream}",
        &["run_executor.kind"],
    ),
    ("coral.run.active", "gauge", "{run}", &[]),
    ("coral.run.waiting", "gauge", "{run}", &[]),
    ("coral.run.waiting.age", "gauge", "s", &[]),
    ("coral.run.held", "gauge", "{run}", &[]),
    (
        "coral.run_executor.linked",
        "gauge",
        "{stream}",
        &["run_executor.kind"],
    ),
    (
        "coral.run_executor.room.free",
        "gauge",
        "{run}",
        &["run_executor.kind"],
    ),
    (
        "coral.run_executor.room.limit",
        "gauge",
        "{run}",
        &["run_executor.kind"],
    ),
    (
        "coral.invocation.started",
        "counter",
        "{invocation}",
        &["provider.protocol", "tool.effect"],
    ),
    (
        "coral.invocation.ended",
        "counter",
        "{invocation}",
        &[
            "failure.code",
            "invocation.result_kind",
            "provider.protocol",
            "tool.effect",
        ],
    ),
    (
        "coral.invocation.duration",
        "histogram",
        "s",
        &["invocation.result_kind", "provider.protocol", "tool.effect"],
    ),
    (
        "coral.invocation.gate.duration",
        "histogram",
        "s",
        &["gate.kind"],
    ),
    ("coral.invocation.active", "gauge", "{invocation}", &[]),
    (
        "coral.upstream.duration",
        "histogram",
        "s",
        &["outcome", "provider.protocol"],
    ),
    (
        "coral.upstream.request.size",
        "histogram",
        "By",
        &["provider.protocol"],
    ),
    (
        "coral.upstream.response.size",
        "histogram",
        "By",
        &["provider.protocol"],
    ),
    (
        "coral.persistence.transaction.duration",
        "histogram",
        "s",
        &["db.system", "outcome"],
    ),
    (
        "coral.persistence.transaction.failures",
        "counter",
        "{transaction}",
        &["db.system", "failure.code"],
    ),
    (
        "coral.persistence.pool.in_use",
        "gauge",
        "{connection}",
        &["db.system"],
    ),
    ("coral.output.size", "histogram", "By", &["output.kind"]),
    (
        "coral.output.rejections",
        "counter",
        "{output}",
        &["output.kind"],
    ),
    (
        "coral.secret_store.read.duration",
        "histogram",
        "s",
        &["outcome", "secret_store.kind"],
    ),
    (
        "coral.sub_agent.turn.ended",
        "counter",
        "{turn}",
        &["failure.code", "sub_agent.turn.outcome"],
    ),
    (
        "coral.sub_agent.turn.duration",
        "histogram",
        "s",
        &["sub_agent.turn.outcome"],
    ),
    ("coral.sub_agent.turn.active", "gauge", "{turn}", &[]),
    (
        "coral.sub_agent.turn.model_calls",
        "histogram",
        "{call}",
        &[],
    ),
    (
        "coral.sub_agent.model_call.duration",
        "histogram",
        "s",
        &["outcome"],
    ),
    (
        "coral.sub_agent.model_call.tokens",
        "histogram",
        "{token}",
        &["gen_ai.token.type"],
    ),
    (
        "coral.sub_agent.compactions",
        "counter",
        "{compaction}",
        &["outcome"],
    ),
    (
        "coral.web_push.failures",
        "counter",
        "{attempt}",
        &["failure.code"],
    ),
    (
        "coral.history.expired",
        "counter",
        "{unit}",
        &["history.unit.kind"],
    ),
    (
        "coral.telemetry.dropped",
        "counter",
        "{signal}",
        &["drop.reason", "signal.kind"],
    ),
];

/// Records every instrument once, with every attribute it can carry. The
/// pool it returns is observed while it is held.
fn record_each(metrics: &Metrics) -> (Option<PoolObservation>, Option<SearchObservation>) {
    metrics.request_duration(
        Interface::Mcp,
        "/mcp".to_string(),
        RequestOutcome::Ok,
        Duration::from_millis(5),
    );
    database_acquiring(DbSystem::Sqlite, AcquisitionOperation::BeginWrite)
        .finish(&Ok::<(), ()>(()));
    compiler_queued(CompilerRole::Run, CompilerOperation::Program)
        .dequeued()
        .finish(CompilerOutcome::Ok);
    compiler_requested(
        CompilerRole::Run,
        CompilerOperation::Program,
        CompilerOutcome::Ok,
        Duration::from_millis(5),
    );
    compiler_isolate_built(
        CompilerRole::Run,
        CompilerBuildReason::Fault,
        CompilerBuildOutcome::Ok,
        Duration::from_millis(300),
    );
    metrics.request_cpu(
        Interface::Grpc,
        "_OTHER".to_string(),
        RequestOutcome::Ok,
        Duration::from_millis(1),
    );
    program_compiled(CompileOutcome::Ok, Duration::from_millis(30));
    compile_relayed();
    program_executed(Some(Duration::from_millis(12)), 4096);
    program_terminated(TerminationReason::Canceled);
    run_accepted(PrincipalKind::Agent);
    run_ended(
        RunStatus::Failed,
        Some("program_execution_failed"),
        Duration::from_secs(2),
    );
    drop(run_phase(RunPhase::Execute));
    run_start_wait(RunExecutorKind::Dialed, Duration::from_millis(80));
    run_put_back(RunExecutorKind::Dialed);
    run_reconnected(RunExecutorKind::Local);
    let active = run_active();
    run_queue_read(Some(RunQueue {
        waiting: 2,
        waiting_age: Duration::from_secs(4),
        held: 3,
    }));
    drop(run_executor_linked(RunExecutorKind::Local));
    run_executor_room(RunExecutorKind::Dialed, 4).reported(2);
    secret_store_read(
        "kv_v2",
        SecretStoreRead::EntryNotFound,
        Duration::from_millis(4),
    );
    let invocation = invocation_started(ProviderProtocol::Http, ToolEffect::Read);
    drop(invocation_gate(GateKind::Approval));
    invocation.end(InvocationEnd::CoralFailure, Some("account_required"));
    let _in_progress = invocation_started(ProviderProtocol::Mcp, ToolEffect::Write);
    upstream_exchanged(
        ProviderProtocol::Http,
        UpstreamOutcome::Response,
        Duration::from_millis(40),
        Some(10),
        Some(2048),
    );
    transaction_ended(
        DbSystem::Postgresql,
        TransactionOutcome::Committed,
        Duration::from_millis(3),
    );
    transaction_failed(DbSystem::Sqlite, "writer_busy");
    let pool = observe_pool_in_use(DbSystem::Sqlite, || 2);
    let search = observe_search_backlog(|| {
        Some(SearchBacklog {
            generations: 2,
            private_tools: 1,
            shared_tools: 3,
            first_visibility: Some(FirstVisibilityBacklog {
                waiting: 1,
                oldest_age: Some(Duration::from_secs(5)),
            }),
            sample_age: Duration::from_secs(1),
            embedder: Some(EmbedderBacklog {
                stale: 40,
                skipped: 1,
            }),
        })
    });
    embed_batch_ended(EmbedBatchOutcome::Ok, Duration::from_millis(900));
    publication_visible(VisibilityPath::Initial, Duration::from_secs(2));
    index_recovered(Duration::from_secs(1));
    output_kept(OutputKind::Emission, 512);
    output_rejected(OutputKind::FinalValue);
    metrics.telemetry_dropped(SignalKind::Span, DropReason::QueueFull, 3);
    record_sub_agent();
    drop(active);
    (pool, search)
}

/// Records each Sub-agent, notification and History Expiry instrument once,
/// with every attribute it can carry.
fn record_sub_agent() {
    drop(sub_agent_turn_active());
    sub_agent_turn_ended(
        SubAgentTurnOutcome::Failed,
        Some("model_refused"),
        Duration::from_secs(9),
        3,
    );
    sub_agent_model_called(
        ModelCallOutcome::TooManyRequests,
        Duration::from_secs(2),
        &[(TokenType::CachedInput, 40)],
    );
    sub_agent_compacted(CompactionOutcome::Skipped);
    web_push_failed(WebPushFailure::Busy);
    history_expired(HistoryUnitKind::TaskGroup);
    history_expired(HistoryUnitKind::StandaloneRun);
}

#[test]
fn every_instrument_exports_with_its_unit_and_only_its_attributes() {
    let capture = MetricCapture::default();
    let pool =
        tracing::subscriber::with_default(capture.subscriber(), || record_each(&capture.metrics()));
    assert!(
        pool.0.is_some() && pool.1.is_some(),
        "the pool is observed under the layer"
    );
    let points = capture.points();
    for (name, kind, unit, keys) in CATALOG {
        let found = points
            .iter()
            .filter(|point| point.name == *name)
            .collect::<Vec<_>>();
        assert!(!found.is_empty(), "{name} exports");
        for point in &found {
            assert_eq!((point.kind, point.unit.as_str()), (*kind, *unit), "{name}");
            let found_keys = point
                .attributes
                .keys()
                .map(String::as_str)
                .collect::<std::collections::BTreeSet<_>>();
            let expected = keys
                .iter()
                .copied()
                .filter(|key| {
                    *key != "failure.code"
                        || !matches!(*name, "coral.run.ended" | "coral.invocation.ended")
                        || point.attributes.contains_key("failure.code")
                })
                .collect();
            assert_eq!(
                found_keys, expected,
                "each {name} point carries exactly its required and present optional attributes"
            );
        }
        assert_eq!(
            found
                .iter()
                .flat_map(|point| point.attributes.keys().map(String::as_str))
                .collect::<std::collections::BTreeSet<_>>(),
            keys.iter().copied().collect(),
            "{name} exercises every catalog attribute, including optional ones"
        );
    }
    assert_eq!(
        points
            .iter()
            .map(|point| point.name.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        CATALOG.len(),
        "no instrument outside the catalog"
    );
}

/// A level counts what is live and returns to zero when it drops; an
/// Invocation that drops without an end counts as a host defect.
#[test]
fn levels_follow_their_guards_and_a_dropped_invocation_is_a_host_defect() {
    let capture = MetricCapture::default();
    tracing::subscriber::with_default(capture.subscriber(), || {
        let first = run_active();
        let second = run_active();
        drop(first);
        assert_eq!(capture.values("coral.run.active"), [1.0]);
        drop(second);
        drop(invocation_started(
            ProviderProtocol::Http,
            ToolEffect::Write,
        ));
    });
    assert_eq!(capture.values("coral.run.active"), [0.0]);
    assert_eq!(capture.values("coral.invocation.active"), [0.0]);
    let ended = capture.named("coral.invocation.ended");
    assert_eq!(
        ended
            .iter()
            .map(|point| point
                .attributes
                .get("invocation.result_kind")
                .map(String::as_str))
            .collect::<Vec<_>>(),
        [Some("host_defect")]
    );
}

/// A pool is observed only while its observation is held, and each
/// database's connections in use are read when metrics are collected.
#[test]
fn pools_are_read_at_collection_while_observed() {
    let capture = MetricCapture::default();
    let in_use = Arc::new(std::sync::atomic::AtomicU64::new(3));
    let read = Arc::clone(&in_use);
    let observed = tracing::subscriber::with_default(capture.subscriber(), || {
        observe_pool_in_use(DbSystem::Postgresql, move || read.load(Ordering::Relaxed))
    });
    assert_eq!(capture.values("coral.persistence.pool.in_use"), [3.0]);
    in_use.store(0, Ordering::Relaxed);
    assert_eq!(capture.values("coral.persistence.pool.in_use"), [0.0]);
    drop(observed);
    assert_eq!(
        capture.values("coral.persistence.pool.in_use"),
        [] as [f64; 0],
        "a dropped pool reports nothing"
    );
}

/// A failed queue read leaves the gauges unknown, never at zero or at the
/// reading before it.
#[test]
fn a_failed_queue_read_reports_nothing_until_the_next_reading() {
    let capture = MetricCapture::default();
    let _measured = tracing::subscriber::set_default(capture.subscriber());
    let queue = RunQueue {
        waiting: 1,
        waiting_age: Duration::from_millis(1500),
        held: 3,
    };
    run_queue_read(Some(queue));
    let reported = || {
        [
            "coral.run.waiting",
            "coral.run.waiting.age",
            "coral.run.held",
        ]
        .map(|name| capture.values(name))
    };
    assert_eq!(reported(), [vec![1.0], vec![1.5], vec![3.0]]);
    run_queue_read(None);
    assert_eq!(reported(), [vec![], vec![], vec![]] as [Vec<f64>; 3]);
    run_queue_read(Some(queue));
    assert_eq!(reported(), [vec![1.0], vec![1.5], vec![3.0]]);
}

/// Catches: a free room shown before the Run Executor reported any, also
/// once it retired, a report that leaves the earlier value on the gauge, or
/// one that a retired Run Executor shows after it retired, as one that
/// crossed the retire.
#[test]
fn the_free_room_is_absent_until_the_first_report_and_none_once_retired() {
    let capture = MetricCapture::default();
    let _measured = tracing::subscriber::set_default(capture.subscriber());
    let reported = || {
        [
            "coral.run_executor.room.free",
            "coral.run_executor.room.limit",
        ]
        .map(|name| capture.values(name))
    };
    let room = run_executor_room(RunExecutorKind::Local, 4);
    assert_eq!(reported(), [vec![], vec![4.0]]);
    room.reported(4);
    room.reported(1);
    assert_eq!(reported(), [vec![1.0], vec![4.0]]);
    room.retired();
    room.reported(3);
    assert_eq!(reported(), [vec![0.0], vec![4.0]]);
    // One that retires before it reports shows no free room until it does.
    let room = run_executor_room(RunExecutorKind::Local, 4);
    room.retired();
    assert_eq!(reported(), [vec![], vec![4.0]]);
    room.reported(2);
    assert_eq!(reported(), [vec![0.0], vec![4.0]]);
}

#[test]
fn partial_backlog_snapshots_report_unknown_until_every_live_source_is_readable() {
    let capture = MetricCapture::default();
    let _measured = tracing::subscriber::set_default(capture.subscriber());
    let known = observe_search_backlog(|| {
        Some(SearchBacklog {
            generations: 0,
            private_tools: 0,
            shared_tools: 0,
            first_visibility: Some(FirstVisibilityBacklog {
                waiting: 0,
                oldest_age: None,
            }),
            sample_age: Duration::ZERO,
            embedder: None,
        })
    });
    assert_eq!(
        capture.values("coral.search.index.backlog"),
        [0.0, 0.0, 0.0],
        "one point for each kind of projection"
    );
    assert_eq!(
        capture.values("coral.search.index.first_visibility.age"),
        [0.0]
    );
    assert!(
        capture.values("coral.search.embed.backlog").is_empty()
            && capture.values("coral.search.embed.skipped").is_empty(),
        "no Embedder gauge while no snapshot has an Embedder"
    );
    let unknown = observe_search_backlog(|| None);
    assert_eq!(capture.values("coral.search.index.backlog"), [] as [f64; 0]);
    assert_eq!(
        capture.values("coral.search.index.first_visibility.age"),
        [] as [f64; 0]
    );
    drop(unknown);
    assert_eq!(
        capture.values("coral.search.index.backlog"),
        [0.0, 0.0, 0.0],
        "one point for each kind of projection"
    );
    assert_eq!(
        capture.values("coral.search.index.first_visibility.age"),
        [0.0]
    );
    drop(known);
    assert_eq!(capture.values("coral.search.index.backlog"), [] as [f64; 0]);
}

/// Without the layer, domain code records nothing and does not fail.
#[test]
fn nothing_records_without_the_layer() {
    tracing::subscriber::with_default(tracing_subscriber::registry(), || {
        assert!(current().is_none(), "no catalog without the layer");
        run_accepted(PrincipalKind::User);
        drop(run_active());
    });
}

#[test]
fn request_cpu_histograms_distinguish_submillisecond_work_from_a_few_milliseconds() {
    let capture = MetricCapture::default();
    for micros in [200, 2000] {
        capture.metrics().request_cpu(
            Interface::Mcp,
            "tools/call exec".to_owned(),
            RequestOutcome::Ok,
            Duration::from_micros(micros),
        );
    }
    let histograms = capture.histogram_buckets("coral.request.cpu.duration");
    let histogram = histograms.first().expect("CPU histogram exported");
    assert!(
        histogram
            .bounds
            .iter()
            .any(|bound| *bound > 0.0 && *bound < 0.001),
        "CPU needs submillisecond resolution"
    );
    assert_eq!(
        histogram
            .counts
            .iter()
            .copied()
            .filter(|count| *count > 0)
            .collect::<Vec<_>>(),
        [1, 1],
        "the two request samples occupy different buckets"
    );
}

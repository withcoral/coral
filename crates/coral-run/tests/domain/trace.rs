//! The Run Trace: one Coral-owned trace per Run, linked to the request that
//! accepted it, that every phase joins on any Coral Instance.
use super::*;

use coral_telemetry::metric::Metrics;
use coral_telemetry::testing::{ExportCapture, SpanCapture, attribute, children};
use opentelemetry::trace::{SpanId, TraceContextExt as _};
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::data::{ResourceMetrics, ScopeMetrics};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{SdkMeterProvider, Temporality};
use opentelemetry_sdk::trace::SpanData;
use tracing::Instrument as _;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::layer::SubscriberExt as _;

/// The process-wide span capture. A subscriber set for one test's thread
/// misses a callsite that another test's thread registered first, so every
/// test here reads this one and selects its own spans.
pub(super) fn capture() -> &'static SpanCapture {
    static CAPTURE: std::sync::OnceLock<SpanCapture> = std::sync::OnceLock::new();
    CAPTURE.get_or_init(|| {
        let capture = SpanCapture::beside(FailingExporter(&REFUSED_SPANS));
        let subscriber = tracing_subscriber::registry()
            .with(capture.layer())
            .with(operational_logs().log_layer())
            .with(refused_meters().1.layer());
        tracing::subscriber::set_global_default(subscriber).expect("install the span capture");
        capture
    })
}

/// The operational logs of every test, as they leave the host.
fn operational_logs() -> &'static ExportCapture {
    static LOGS: std::sync::OnceLock<ExportCapture> = std::sync::OnceLock::new();
    LOGS.get_or_init(|| ExportCapture::beside(FailingExporter(&REFUSED_LOGS)))
}

/// The meters of every test, through the production exporter wrapper, and
/// their catalog. Nothing exports them until a test flushes them.
fn refused_meters() -> &'static (SdkMeterProvider, Metrics) {
    static METERS: std::sync::OnceLock<(SdkMeterProvider, Metrics)> = std::sync::OnceLock::new();
    METERS.get_or_init(|| {
        coral_telemetry::meter_provider(
            SdkMeterProvider::builder(),
            FailingExporter(&REFUSED_METRICS),
            Duration::from_secs(3600),
        )
    })
}

/// The telemetry of every test, once its capture is installed. Only
/// [`telemetry`] makes one, so a test takes it before its work.
pub(super) struct Telemetry {
    spans: &'static SpanCapture,
    logs: &'static ExportCapture,
}

pub(super) fn telemetry() -> Telemetry {
    Telemetry {
        spans: capture(),
        logs: operational_logs(),
    }
}

impl Telemetry {
    /// Asserts that no span, span event or operational log holds any of
    /// `canaries`.
    pub(super) fn assert_holds_none_of(&self, canaries: impl IntoIterator<Item = &'static str>) {
        let telemetry = format!("{:?}{}", self.spans.finished(), self.logs.text());
        for canary in canaries {
            assert!(!telemetry.contains(canary), "telemetry holds {canary}");
        }
    }
}

/// What [`FailingExporter`] refused of each signal: the `coral.run.id` of a
/// span, the text of a log record, the name of a metric.
static REFUSED_SPANS: Mutex<Vec<String>> = Mutex::new(Vec::new());
static REFUSED_LOGS: Mutex<Vec<String>> = Mutex::new(Vec::new());
static REFUSED_METRICS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// An exporter whose collector is down: it refuses everything and records it
/// in the list it holds. Every Run the capture sees exports through these.
#[derive(Debug)]
struct FailingExporter(&'static Mutex<Vec<String>>);

impl FailingExporter {
    fn refuse(&self, refused: impl IntoIterator<Item = String>) -> OTelSdkResult {
        self.0
            .lock()
            .map_err(|_poisoned| OTelSdkError::InternalFailure("poisoned".into()))?
            .extend(refused);
        Err(OTelSdkError::InternalFailure(
            "the collector is down".into(),
        ))
    }
}

impl opentelemetry_sdk::logs::LogExporter for FailingExporter {
    fn export(
        &self,
        batch: opentelemetry_sdk::logs::LogBatch<'_>,
    ) -> impl Future<Output = OTelSdkResult> + Send {
        let bodies = batch
            .iter()
            .filter_map(|(record, _scope)| record.body())
            .map(|body| format!("{body:?}"));
        std::future::ready(self.refuse(bodies))
    }
}

impl PushMetricExporter for FailingExporter {
    fn export(&self, metrics: &ResourceMetrics) -> impl Future<Output = OTelSdkResult> + Send {
        let names = metrics
            .scope_metrics()
            .flat_map(ScopeMetrics::metrics)
            .map(|metric| metric.name().to_owned());
        std::future::ready(self.refuse(names))
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }

    fn temporality(&self) -> Temporality {
        Temporality::default()
    }
}

impl opentelemetry_sdk::trace::SpanExporter for FailingExporter {
    fn export(&self, batch: Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send {
        let runs = batch
            .iter()
            .filter_map(|span| attribute(span, "coral.run.id"));
        std::future::ready(self.refuse(runs))
    }
}

/// Every finished span of the traces that hold a span of the Run `run_id`.
pub(super) fn of_run(run_id: &crate::RunId) -> Vec<SpanData> {
    let spans = capture().finished();
    let traces = spans
        .iter()
        .filter(|span| attribute(span, "coral.run.id").as_deref() == Some(run_id.as_str()))
        .map(|span| span.span_context.trace_id())
        .collect::<std::collections::HashSet<_>>();
    spans
        .into_iter()
        .filter(|span| traces.contains(&span.span_context.trace_id()))
        .collect()
}

/// Every finished span named `name`.
pub(super) fn named<'a>(spans: &'a [SpanData], name: &str) -> Vec<&'a SpanData> {
    spans.iter().filter(|span| span.name == name).collect()
}

/// The one finished span named `name`.
fn only<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    let found = named(spans, name);
    assert_eq!(found.len(), 1, "one {name} span in {:?}", span_names(spans));
    let [span] = found.as_slice() else {
        unreachable!("one span checked above")
    };
    span
}

fn span_names(spans: &[SpanData]) -> Vec<String> {
    spans.iter().map(|span| span.name.to_string()).collect()
}

/// A Run accepted under a request gets its own trace. Its compile is one
/// span under the request. Its accept span is a root, it and the request
/// link to each other once, even when the request goes on to observe the
/// Run, its phases are the accept span's children, and the Run row stores
/// the accept span's context.
#[tokio::test]
async fn an_accepted_run_gets_its_own_trace_linked_to_the_request() {
    let capture = capture();
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let runs = fixture.live(None).await;
    let (workspace_id, principal) = fixture.user_scope("user:run-trace", "Trace one Run").await;

    let request = tracing::info_span!("request");
    let request_trace = request.context().span().span_context().trace_id();
    let accepted = async {
        let accepted = runs
            .start(&principal, &workspace_id, submission("return 1;"))
            .await
            .expect("accept the Run");
        runs.observe(
            &principal,
            &workspace_id,
            accepted.run_id(),
            &crate::RunObservation::initial(std::time::Duration::ZERO)
                .expect("observation")
                .without_trace_link(),
        )
        .await
        .expect("observe the Run");
        accepted
    }
    .instrument(request.clone())
    .await;
    drop(request);
    let run = fixture
        .terminal_record(&workspace_id, accepted.run_id())
        .await;
    assert_eq!(run.state, RunState::Succeeded);
    wait_until(|| !named(&of_run(accepted.run_id()), "coral.run.complete").is_empty()).await;

    let finished = capture.finished();
    let request = finished
        .iter()
        .find(|span| span.name == "request" && span.span_context.trace_id() == request_trace)
        .expect("request span");
    assert_eq!(
        children(&finished, request, "coral.compile").len(),
        1,
        "one compile span under the request"
    );
    let spans = of_run(accepted.run_id());
    let accept = only(&spans, "coral.run.accept");
    let run_trace = accept.span_context.trace_id();
    assert_ne!(run_trace, request.span_context.trace_id());
    assert_eq!(accept.parent_span_id, SpanId::INVALID);
    assert_eq!(
        accept
            .links
            .iter()
            .map(|link| link.span_context.clone())
            .collect::<Vec<_>>(),
        vec![request.span_context.clone()]
    );
    assert_eq!(
        request
            .links
            .iter()
            .map(|link| (link.span_context.trace_id(), link.span_context.span_id()))
            .collect::<Vec<_>>(),
        [(run_trace, accept.span_context.span_id())]
    );
    assert_eq!(
        attribute(accept, "coral.run.id").as_deref(),
        Some(accepted.run_id().as_str())
    );
    for phase in ["coral.run.execute", "coral.run.complete"] {
        let phase = only(&spans, phase);
        assert_eq!(phase.span_context.trace_id(), run_trace, "{}", phase.name);
        assert_eq!(
            phase.parent_span_id,
            accept.span_context.span_id(),
            "{}",
            phase.name
        );
    }
    assert_eq!(
        run.trace
            .as_ref()
            .map(|trace| trace.trace_id().as_str().to_string()),
        Some(run_trace.to_string()),
        "the Run row stores the accept span's context"
    );
}

/// A Run that starts through a take traces its wait from its row, under
/// the accept span: `coral.run.queue` from its acceptance to its take, then
/// `coral.run.start` from the take to its start mark.
#[tokio::test]
async fn a_taken_run_traces_its_wait_in_the_queue_and_to_its_start() {
    use super::run_streams::{started_as, taker};
    capture();
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let (workspace_id, principal) = fixture
        .user_scope("user:run-wait", "Trace a Run's wait")
        .await;
    // Dated after the acceptance and before the start, on the test clock.
    let (run_id, _claim, _stream) = started_as(
        &fixture.runs,
        (&principal, &workspace_id),
        "return 1;",
        &taker(coral_run_executor::Kind::Dialed),
        || fixture.clock.next.load(Ordering::SeqCst),
    )
    .await;
    let run = fixture.run_record(&workspace_id, &run_id).await;
    let (accepted_at, taken_at, started_at) = (
        run.accepted_at_unix_nanos,
        run.taken_at_unix_nanos.expect("a take"),
        run.execution_started_at_unix_nanos.expect("a start mark"),
    );
    assert!(accepted_at < taken_at && taken_at < started_at);

    let spans = of_run(&run_id);
    let accept = only(&spans, "coral.run.accept");
    let (queue, start) = (
        only(&spans, "coral.run.queue"),
        only(&spans, "coral.run.start"),
    );
    let at = |nanos| coral_db::UnixNanos::new(nanos).to_system_time();
    assert_eq!(
        [
            (queue.start_time, queue.end_time),
            (start.start_time, start.end_time)
        ],
        [
            (at(accepted_at), at(taken_at)),
            (at(taken_at), at(started_at))
        ]
    );
    for span in [queue, start] {
        assert_eq!(
            (span.span_context.trace_id(), span.parent_span_id),
            (
                accept.span_context.trace_id(),
                accept.span_context.span_id()
            ),
            "{}",
            span.name
        );
        assert_eq!(
            attribute(span, "coral.run.id").as_deref(),
            Some(run_id.as_str())
        );
    }
}

/// A take dated on another Coral Instance's clock before the acceptance or
/// after the start is held between them, so the two spans stay end to end.
#[test]
fn a_take_dated_outside_the_wait_is_held_inside_it() {
    capture();
    let at = |nanos| coral_db::UnixNanos::new(nanos).to_system_time();
    for (taken_at, held) in [(50, 100), (400, 300)] {
        let mut run = unstarted_run();
        run.accepted_at_unix_nanos = 100;
        run.taken_at_unix_nanos = Some(taken_at);
        run.trace = Some(
            coral_telemetry::RunTrace::parse(&format!(
                "00-{}-0123456789abcdef-01",
                uuid::Uuid::new_v4().simple()
            ))
            .expect("a stored Run Trace"),
        );
        crate::trace::record_start(&run, 300);
        let spans = of_run(&run.id);
        let (queue, start) = (
            only(&spans, "coral.run.queue"),
            only(&spans, "coral.run.start"),
        );
        assert_eq!(
            [
                (queue.start_time, queue.end_time),
                (start.start_time, start.end_time)
            ],
            [(at(100), at(held)), (at(held), at(300))],
            "taken at {taken_at}"
        );
    }
}

/// The span status rules. The span that writes a Run's terminal state is an
/// error only for a Run that failed, timed out or was interrupted. A Tool
/// Invocation's span is an error for a Coral Failure, an `indeterminate`
/// end and a host defect, and never for a complete Upstream Outcome or a
/// Run that ended before its dispatch.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one table each of how a Run and an Invocation end"
)]
fn spans_are_errors_only_by_the_run_and_invocation_status_rules() {
    use crate::invocation::InvocationHostError;
    let runs = [
        (
            crate::RunTerminalOutcome::Succeeded {
                final_value: crate::FinalValue::Absent,
            },
            None,
        ),
        (
            crate::RunTerminalOutcome::Failed(crate::RunFailure::new(
                crate::RunFailureCode::ProgramRejected,
                "the Program threw".to_string(),
            )),
            Some("program_rejected"),
        ),
        (crate::RunTerminalOutcome::Canceled, None),
        (crate::RunTerminalOutcome::TimedOut, Some("timed_out")),
        (crate::RunTerminalOutcome::Interrupted, Some("interrupted")),
    ];
    let invocations = || {
        [
            (Ok("{}".to_string()), false, Some("upstream_outcome"), false),
            (
                Err(InvocationHostError::Rejected(
                    crate::CoralFailure::ToolDisabled.into(),
                )),
                false,
                Some("coral_failure"),
                true,
            ),
            (
                Err(InvocationHostError::Fatal(Error::ProgramHostTerminated)),
                false,
                Some("run_terminated"),
                false,
            ),
            (
                Err(InvocationHostError::Fatal(Error::ProgramHostTerminated)),
                true,
                Some("indeterminate"),
                true,
            ),
            (
                Err(InvocationHostError::Fatal(Error::OwnerLost)),
                true,
                None,
                true,
            ),
        ]
    };
    capture();
    let run_ids = runs
        .iter()
        .map(|(outcome, _)| {
            let run_id =
                crate::types::HeldRunId::fixture(crate::RunId::generate().expect("Run identifier"));
            crate::trace::phase_span(None, &run_id, crate::trace::Phase::Complete)
                .span()
                .in_scope(|| {
                    crate::trace::record_run_end(
                        &unstarted_run(),
                        &crate::trace::RunEnd::Unstarted(outcome),
                        0,
                    );
                });
            run_id
        })
        .collect::<Vec<_>>();
    let weather =
        coral_provider::ProviderCallRoot::parse("coral.providers.weather").expect("Call Root");
    let invocation_ids = invocations()
        .into_iter()
        .map(|(ended, sent, _, _)| {
            let id = crate::InvocationId::generate();
            let trace = crate::trace::InvocationTrace::begin(
                &id,
                coral_provider::ResolvedCallPath::fixture(&weather, "getForecast"),
                &coral_provider::ProviderId::parse("00000000-0000-4000-8000-000000000001")
                    .expect("Provider ID"),
            );
            if sent {
                trace.sending();
            }
            trace.end(ended.as_ref().map(drop));
            id.to_string()
        })
        .collect::<Vec<_>>();
    let spans = capture().finished();
    let with = |key: &str, value: &str| {
        spans
            .iter()
            .find(|span| attribute(span, key).as_deref() == Some(value))
            .unwrap_or_else(|| panic!("a span with {key} {value}"))
    };
    let is_error =
        |span: &SpanData| matches!(span.status, opentelemetry::trace::Status::Error { .. });
    for ((outcome, error_type), run_id) in runs.into_iter().zip(&run_ids) {
        let span = with("coral.run.id", run_id.run_id().as_str());
        assert_eq!(
            attribute(span, "coral.run.status").as_deref(),
            Some(outcome.state().as_storage_str())
        );
        assert_eq!(attribute(span, "error.type").as_deref(), error_type);
        assert_eq!(is_error(span), error_type.is_some(), "{outcome:?}");
    }
    for ((_, _, kind, error), id) in invocations().into_iter().zip(&invocation_ids) {
        let span = with("coral.invocation.id", id);
        assert_eq!(
            attribute(span, "coral.invocation.result_kind").as_deref(),
            kind
        );
        assert_eq!(is_error(span), error, "{kind:?}");
    }
    assert_eq!(
        attribute(
            with(
                "coral.invocation.id",
                invocation_ids.get(1).expect("the Coral Failure case")
            ),
            "coral.invocation.failure.code"
        )
        .as_deref(),
        Some(crate::CoralFailure::ToolDisabled.code())
    );
}

/// A Tool Invocation is a span of the Program's execute phase, admitted to
/// the end, and each step it takes on the way to its dispatch is a child.
#[tokio::test]
async fn a_tool_invocation_traces_its_gates_enforcement_and_persistence_under_the_run() {
    capture();
    let upstream = Arc::new(ScriptedUpstream::json(
        500,
        serde_json::json!({"down": true}),
    ));
    let mut fixture = TestModules::with_upstream(v8_engine(), upstream).await;
    fixture.serve().await;
    let tool = fixture.user_tool("user:traced-tool", "Call weather").await;
    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(INVOKE_WEATHER),
        )
        .await
        .expect("accept the Run");
    fixture
        .terminal_record(&tool.workspace_id, accepted.run_id())
        .await;
    wait_until(|| !named(&of_run(accepted.run_id()), "coral.run.complete").is_empty()).await;

    let spans = of_run(accepted.run_id());
    let execute = only(&spans, "coral.run.execute");
    let invocation = only(&spans, "coral.invocation");
    assert_eq!(
        invocation.span_context.trace_id(),
        execute.span_context.trace_id()
    );
    assert_eq!(invocation.parent_span_id, execute.span_context.span_id());
    assert_eq!(
        attribute(invocation, "coral.tool.call_path").as_deref(),
        Some(tool.call_path.as_str())
    );
    assert_eq!(
        attribute(invocation, "coral.invocation.result_kind").as_deref(),
        Some("upstream_outcome"),
        "an HTTP 500 is a complete Upstream Outcome"
    );
    assert_eq!(
        attribute(invocation, "coral.provider.protocol").as_deref(),
        Some("http")
    );
    assert_eq!(
        attribute(invocation, "coral.invocation.dispatch_started").as_deref(),
        Some("true")
    );
    assert_eq!(invocation.status, opentelemetry::trace::Status::Unset);
    let children = |name: &str| {
        named(&spans, name)
            .into_iter()
            .filter(|span| span.parent_span_id == invocation.span_context.span_id())
            .collect::<Vec<_>>()
    };
    for step in [
        "coral.invocation.plan",
        "coral.invocation.credentials",
        "coral.invocation.policy_enforcement_point",
        "coral.invocation.authorize",
        "coral.invocation.persist",
    ] {
        assert!(!children(step).is_empty(), "{step} under the Invocation");
    }
    let mut gates = children("coral.invocation.gate")
        .into_iter()
        .filter_map(|span| attribute(span, "coral.invocation.gate.kind"))
        .collect::<Vec<_>>();
    gates.sort();
    gates.dedup();
    assert_eq!(gates, ["account", "approval", "authority"]);
}

/// A Run that ends in error names its Run Trace: its terminal update and
/// detail carry the Run Trace identifier, and so does the Coral Failure the
/// Program saw, whether Coral or the Program runtime decided it. A Run that
/// succeeds names none.
#[tokio::test]
async fn a_failed_run_and_its_coral_failure_name_the_run_trace() {
    capture();
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let runs = fixture.live(None).await;
    let tool = fixture
        .user_tool("user:failure-trace", "Name the trace")
        .await;
    fixture
        .policies
        .set_access_state(
            &change(tool.user.clone(), 30, '3'),
            tool.policy_target.clone(),
            ToolAccessState::Disabled,
        )
        .await
        .expect("disable the forecast");
    let mut ended = Vec::new();
    for source in [
        "await coral.providers.weather.getForecast({});",
        "await coral.providers.weather.getForecast(1n);",
        "return 1;",
    ] {
        let accepted = runs
            .start(&tool.principal, &tool.workspace_id, submission(source))
            .await
            .expect("accept the Run");
        let update = wait_for_terminal(
            &runs,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await;
        let record = fixture
            .run_record(&tool.workspace_id, accepted.run_id())
            .await;
        let detail = runs
            .inspect_run(
                &tool.principal,
                &tool.workspace_id,
                accepted.run_id(),
                &crate::RunInspection::default(),
            )
            .await
            .expect("inspect the Run");
        ended.push((update, record, detail));
    }
    let (succeeded, _, succeeded_detail) = ended.pop().expect("the succeeded Run");

    for (failed, failed_record, failed_detail) in ended {
        let run_trace = failed_record.trace.expect("a stored Run Trace").trace_id();
        assert_eq!(failed.state(), RunState::Failed);
        assert_eq!(failed.trace_id(), Some(&run_trace));
        assert_eq!(failed_detail.trace_id.as_ref(), Some(&run_trace));
        let Some(RunTerminalOutcome::Failed(failure)) = failed.terminal_outcome() else {
            panic!("the rejected call fails its Run: {failed:?}");
        };
        let seen = failure
            .error()
            .and_then(|error| error.tool.as_ref())
            .and_then(|tool| tool.trace_id.as_deref());
        assert_eq!(seen, Some(run_trace.as_str()));
    }
    assert_eq!(succeeded.state(), RunState::Succeeded);
    assert_eq!(succeeded.trace_id(), None);
    assert_eq!(succeeded_detail.trace_id, None);
}

/// Every Run with a valid stored Run Trace exposes its `trace_id` on
/// `RunSummary` in every lifecycle state, while `RunUpdate` and `RunDetail`
/// keep `trace_id` diagnostic-only (failed, timed out, interrupted). A missing
/// or malformed stored `trace_parent` yields `None` without corrupting reads.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one table covers all six Run states plus missing and invalid stored traces"
)]
async fn run_summary_carries_trace_id_for_every_state_while_run_update_stays_diagnostic_only() {
    use super::run_streams::{started_as, taker};

    capture();
    let fixture = TestModules::new(v8_engine()).await;
    let (workspace_id, principal) = fixture
        .user_scope("user:summary-trace", "Summary trace across states")
        .await;
    let start_clock = 1_000_000_000_000_i64;
    fixture.clock.next.store(start_clock, Ordering::SeqCst);

    // 1. Canceled.
    let canceled_id = fixture
        .runs
        .start(&principal, &workspace_id, submission("return 1;"))
        .await
        .expect("accept canceled Run")
        .run_id()
        .clone();
    fixture
        .runs
        .cancel(
            &principal,
            &workspace_id,
            &canceled_id,
            &immediate(None, 10),
        )
        .await
        .expect("cancel Run");

    // 2. TimedOut and 3. Interrupted via real stream starts + sweeper.
    let live_taker = taker(coral_run_executor::Kind::Dialed);
    let lapsed_exec = "0b9d6c1e-2f3a-4b5c-8d7e-9f0a1b2c3d4e";
    for (id, lease_until) in [
        (live_taker.run_executor_id, start_clock + 60_000_000_000),
        (lapsed_exec, start_clock - 1),
    ] {
        assert_eq!(
            fixture
                .inject_fault(&format!(
                    "INSERT INTO run_executors (id, kind, lease_until) \
                     VALUES ('{id}', 'dialed', {lease_until})"
                ))
                .await,
            1
        );
    }
    let lapsed_taker = crate::run_repository::Taker {
        run_executor_id: lapsed_exec,
        run_executor_kind: coral_run_executor::Kind::Dialed,
    };
    let (timed_out_id, _, timed_out_stream) = started_as(
        &fixture.runs,
        (&principal, &workspace_id),
        "return 1;",
        &live_taker,
        || fixture.clock.next.load(Ordering::SeqCst),
    )
    .await;
    drop(timed_out_stream);
    assert_eq!(
        fixture
            .inject_fault(&format!(
                "UPDATE program_run_records \
                 SET deadline_at_unix_nanos = accepted_at_unix_nanos \
                 WHERE id = '{timed_out_id}'"
            ))
            .await,
        1
    );
    let (interrupted_id, _, interrupted_stream) = started_as(
        &fixture.runs,
        (&principal, &workspace_id),
        "return 1;",
        &lapsed_taker,
        || fixture.clock.next.load(Ordering::SeqCst),
    )
    .await;
    drop(interrupted_stream);
    fixture.runs.sweep_runs().await.expect("sweep runs");

    // 4. Running: started on a live scripted stream so the live Run Executor below does not take it.
    let (live_running_id, _, _held_stream) = started_as(
        &fixture.runs,
        (&principal, &workspace_id),
        "return 1;",
        &live_taker,
        || fixture.clock.next.load(Ordering::SeqCst),
    )
    .await;

    // 5. Succeeded and 6. Failed on a live Run Executor.
    let live = fixture.live(None).await;
    let succeeded_id = live
        .start(&principal, &workspace_id, submission("return 1;"))
        .await
        .expect("accept succeeded Run")
        .run_id()
        .clone();
    wait_for_terminal(&live, &principal, &workspace_id, &succeeded_id).await;
    let failed_id = live
        .start(
            &principal,
            &workspace_id,
            submission("throw new Error('summary-trace-failure');"),
        )
        .await
        .expect("accept failed Run")
        .run_id()
        .clone();
    wait_for_terminal(&live, &principal, &workspace_id, &failed_id).await;

    let cases = [
        (&live_running_id, RunState::Running, false),
        (&succeeded_id, RunState::Succeeded, false),
        (&failed_id, RunState::Failed, true),
        (&canceled_id, RunState::Canceled, false),
        (&timed_out_id, RunState::TimedOut, true),
        (&interrupted_id, RunState::Interrupted, true),
    ];

    let mut tx = fixture.database.begin_read_snapshot().await.unwrap();
    let authority = fixture
        .workspaces
        .history_authority_in_transaction(
            &mut tx,
            &principal,
            &coral_workspace::HistoryScope::Personal(Some(workspace_id.clone())),
        )
        .await
        .unwrap();
    let now = fixture.clock.now_unix_nanos().unwrap();
    let batch = crate::history_repository::run_summaries(
        &mut tx,
        &authority,
        cases.iter().map(|(id, _, _)| (&workspace_id, *id)),
        now,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    for (run_id, expected_state, diagnostic_expected) in cases {
        let record = fixture.run_record(&workspace_id, run_id).await;
        assert_eq!(record.state, expected_state, "{run_id}");
        let expected_trace = record.trace.expect("stored RunTrace").trace_id();

        let detail = fixture
            .runs
            .inspect_run(
                &principal,
                &workspace_id,
                run_id,
                &crate::RunInspection::default(),
            )
            .await
            .expect("inspect_run");
        assert_eq!(detail.summary.trace_id.as_ref(), Some(&expected_trace));
        assert_eq!(
            detail.trace_id.as_ref(),
            diagnostic_expected.then_some(&expected_trace),
            "RunDetail.trace_id for {expected_state:?}"
        );

        let entries = fixture
            .runs
            .activity_entries(
                &principal,
                &workspace_id,
                run_id,
                &crate::RunEntryWindow::Start,
                &crate::RunEntryLevel::Every,
                10,
                None,
            )
            .await
            .expect("activity_entries");
        assert_eq!(entries.run.trace_id.as_ref(), Some(&expected_trace));

        let from_batch = batch.of(&workspace_id, run_id).expect("batch summary");
        assert_eq!(from_batch.trace_id.as_ref(), Some(&expected_trace));

        let update = fixture
            .runs
            .observe(&principal, &workspace_id, run_id, &immediate(None, 10))
            .await
            .expect("observe");
        assert_eq!(
            update.trace_id(),
            diagnostic_expected.then_some(&expected_trace),
            "RunUpdate.trace_id for {expected_state:?}"
        );
    }

    // Missing and malformed stored `trace_parent` yield `None` without corrupting reads.
    for (label, sql_value) in [("null", "NULL"), ("malformed", "'not-a-valid-traceparent'")] {
        let run_id = live
            .start(&principal, &workspace_id, submission("return 2;"))
            .await
            .expect("accept trace edge case")
            .run_id()
            .clone();
        wait_for_terminal(&live, &principal, &workspace_id, &run_id).await;
        assert_eq!(
            fixture
                .inject_fault(&format!(
                    "UPDATE program_run_records SET trace_parent = {sql_value} WHERE id = '{run_id}'"
                ))
                .await,
            1
        );
        let detail = fixture
            .runs
            .inspect_run(
                &principal,
                &workspace_id,
                &run_id,
                &crate::RunInspection::default(),
            )
            .await
            .expect("inspect_run succeeds despite missing/invalid trace_parent");
        assert_eq!(detail.summary.trace_id, None, "{label}");
    }
}

/// A later request about a Run keeps its own trace and links to the Run
/// Trace once Coral has found the Run visible to its caller: a wait, an
/// approval decision and a cancellation. A caller who may not see the Run
/// gets no link.
#[tokio::test]
async fn requests_about_a_run_link_to_its_trace_only_when_authorized() {
    use crate::approval::ApprovalDecision;
    let capture = capture();
    let held = HeldApproval::new("user:linked-requests").await;
    let (fixture, workspace_id, run_id) = (&held.fixture, &held.tool.workspace_id, &held.run);
    let run_trace = fixture
        .run_record(workspace_id, run_id)
        .await
        .trace
        .expect("a stored Run Trace")
        .trace_id();
    let (_, stranger) = fixture
        .user_scope("user:linked-stranger", "Probe another Run")
        .await;
    let request = held
        .approvals
        .list_for_run(&held.actor, workspace_id, run_id)
        .await
        .expect("list Approval Requests")
        .remove(0);

    let traced = |name: &'static str| {
        let span = tracing::info_span!("request", request.kind = name);
        let trace = span.context().span().span_context().trace_id();
        (span, trace)
    };
    let (probe, probe_trace) = traced("probe");
    let concealed = fixture
        .runs
        .observe(&stranger, workspace_id, run_id, &immediate(None, 10))
        .instrument(probe)
        .await;
    assert!(matches!(concealed, Err(Error::RunNotFound)));
    let (wait, wait_trace) = traced("wait");
    fixture
        .runs
        .observe(&held.actor, workspace_id, run_id, &immediate(None, 10))
        .instrument(wait)
        .await
        .expect("wait");
    let (decide, decide_trace) = traced("decide");
    held.approvals
        .decide(
            &held.tool.principal,
            workspace_id,
            &request.id,
            ApprovalDecision::Approve,
            None,
            &TraceId::parse(&"e".repeat(32)).unwrap(),
        )
        .instrument(decide)
        .await
        .expect("decide");
    let (cancel, cancel_trace) = traced("cancel");
    fixture
        .runs
        .cancel(&held.actor, workspace_id, run_id, &immediate(None, 10))
        .instrument(cancel)
        .await
        .expect("cancel");

    // A request's span ends when the last task that carries it does, which
    // can be a moment after the request returns.
    let requests = [probe_trace, wait_trace, decide_trace, cancel_trace];
    wait_until(|| {
        let spans = capture.finished();
        requests.iter().all(|trace| {
            spans
                .iter()
                .any(|span| span.span_context.trace_id() == *trace)
        })
    })
    .await;
    let spans = capture.finished();
    let links = |trace| {
        let span = spans
            .iter()
            .find(|span| span.span_context.trace_id() == trace)
            .expect("request span");
        span.links
            .iter()
            .map(|link| link.span_context.trace_id().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(links(probe_trace), Vec::<String>::new());
    for trace in [wait_trace, decide_trace, cancel_trace] {
        assert_eq!(links(trace), vec![run_trace.as_str().to_string()]);
    }
}

/// Answers as a scripted upstream does, and logs as it dispatches. A Run that
/// succeeds logs nothing of its own, and what libraries log depends on how the
/// test binary was built, so this gives the Run a log record to lose.
struct LoggingUpstream(ScriptedUpstream);

#[async_trait]
impl UpstreamSender for LoggingUpstream {
    async fn send(
        &self,
        dispatch: ReadyDispatch,
        stop: Arc<ExecutionStop>,
    ) -> Result<UpstreamOutcome, crate::invocation::UpstreamSendError> {
        tracing::warn!("logged during the dispatch");
        self.0.send(dispatch, stop).await
    }
}

/// Whether [`FailingExporter`] refused a signal holding `text`.
fn refused(signal: &Mutex<Vec<String>>, text: &str) -> bool {
    signal
        .lock()
        .expect("refused signals")
        .iter()
        .any(|refused| refused.contains(text))
}

/// Telemetry is best effort: a Run whose every span, log record and metric
/// fails to export ends as it would without telemetry, and its Events are all
/// recorded.
#[tokio::test]
async fn a_run_ends_the_same_when_its_telemetry_fails_to_export() {
    capture();
    let upstream = Arc::new(LoggingUpstream(ScriptedUpstream::json(
        200,
        serde_json::json!({"t": 21}),
    )));
    let mut fixture = TestModules::with_upstream(v8_engine(), upstream).await;
    fixture.serve().await;
    let tool = fixture.user_tool("user:export-fails", "Call weather").await;
    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(INVOKE_WEATHER),
        )
        .await
        .expect("accept the Run");
    let ended = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;

    assert!(
        refused(&REFUSED_LOGS, "logged during the dispatch"),
        "the Run's log record was refused"
    );
    // A Run's spans close and its metrics record as it finishes, which can
    // follow the moment it reads as ended. A metric names no Run, so its name
    // is the closest it can be selected.
    wait_until(|| refused(&REFUSED_SPANS, accepted.run_id().as_str())).await;
    wait_until(|| {
        refused_meters().0.force_flush().is_err() && refused(&REFUSED_METRICS, "coral.run.ended")
    })
    .await;
    assert!(matches!(
        ended.terminal_outcome(),
        Some(RunTerminalOutcome::Succeeded {
            final_value: FinalValue::Present(value)
        }) if value.as_json() == &scripted_http_result(&serde_json::json!({"t": 21}))
    ));
    assert!(matches!(
        retained_events(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id()
        )
        .await
        .iter()
        .map(RunEvent::kind)
        .collect::<Vec<_>>()
        .as_slice(),
        [
            RunEventKind::Started,
            RunEventKind::InvocationStarted { .. },
            RunEventKind::InvocationEnded { .. },
            RunEventKind::Ended {
                state: RunState::Succeeded
            },
        ]
    ));
}

/// A Run row whose Program never started, for recording an end with no
/// database.
fn unstarted_run() -> crate::lifecycle::RunRecord {
    crate::lifecycle::RunRecord {
        id: crate::RunId::generate().expect("Run identifier"),
        workspace_id: coral_workspace::WorkspaceId::parse(&uuid::Uuid::new_v4().to_string())
            .expect("Workspace identifier"),
        principal: coral_workspace::Principal::from_parts(
            coral_workspace::PrincipalId::parse("user:trace").expect("a principal id"),
            coral_workspace::PrincipalKind::User,
        ),
        state: RunState::Running,
        accepted_at_unix_nanos: 0,
        deadline_at_unix_nanos: None,
        worker_claim_id: None,
        holder_instance_id: None,
        execution_claim_id: None,
        execution_started_at_unix_nanos: None,
        termination: None,
        chunk_sequence: 0,
        last_event_sequence: None,
        accumulated_output_bytes: 0,
        terminal_outcome: None,
        terminal_at_unix_nanos: None,
        value_limits: coral_value::ValueLimits::default(),
        trace: None,
        time_limit_nanos: None,
        taken_at_unix_nanos: None,
        run_executor_kind: None,
        committed_request_number: None,
        last_commit_at_unix_nanos: None,
    }
}

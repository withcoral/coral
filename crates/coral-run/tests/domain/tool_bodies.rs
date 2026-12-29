//! Private Tool calls whose body Coral performs in the Program, over the
//! real V8 engine: the outer call holds no slot under the Fan-out Limit, and
//! a Run that ends during a body ends the outer call as `run_terminated`,
//! while the calls the body made keep their own outcomes. The loop's
//! in-memory slot rule has its own row in the `apply` table (`run_loop.rs`).
use super::*;

use crate::InvocationResultKind;

const WEATHER: &str = "coral.providers.weather.getForecast";

/// Work a tool body starts and does not await. Its first call starts while
/// the body runs. Coral refuses its second call as `parent_invocation_ended`
/// once the body has ended, and the work emits that code, so a test reads
/// from the Emission that the body's end is recorded.
const LEFTOVER_WORK: &str = "void (async () => {
    await coral.providers.weather.getForecast();
    try {
        await coral.providers.weather.getForecast();
    } catch (error) {
        await coral.emit((error as { code: string }).code);
    }
})();";

/// A Workspace whose `weather` Tool sends through an upstream that holds
/// each send until released, and whose Runs call its Private Tools.
struct BodyScope {
    fixture: TestModules,
    upstream: Arc<BlockingUpstream>,
    tool: ToolFixture,
}

impl BodyScope {
    async fn new(user: &str) -> Self {
        Self::with_outcome(
            user,
            HttpOutcome::new(200, serde_json::json!({ "temperature": 21 })),
        )
        .await
    }

    async fn with_outcome(user: &str, outcome: HttpOutcome) -> Self {
        let upstream = Arc::new(BlockingUpstream::new(outcome));
        let mut fixture = TestModules::with_upstream(
            Arc::new(
                crate::engine::V8ProgramEngine::new(crate::IsolateLimits::default())
                    .expect("V8 engine"),
            ),
            upstream.clone(),
        )
        .await;
        let index =
            coral_search::SearchIndex::new(fixture.database.clone(), Duration::from_secs(3_600));
        fixture.runs = fixture
            .runs
            .clone()
            .with_private_tools(crate::PrivateTools::new(
                Self::private_tool_module(&fixture),
                index,
            ));
        fixture.serve().await;
        let tool = fixture.user_tool(user, "Tool bodies").await;
        assert_eq!(tool.call_path, WEATHER);
        Self {
            fixture,
            upstream,
            tool,
        }
    }

    fn private_tool_module(fixture: &TestModules) -> PrivateToolModule {
        PrivateToolModule::new(
            fixture.database.clone(),
            fixture.workspaces.clone(),
            crate::IsolateLimits::default(),
            coral_test_support::TEST_COMPILATION_TIMEOUT,
        )
        .expect("the Private Tool module")
    }

    /// Saves the User's Private Tool at `path`, whose module exports
    /// `body` as its default.
    async fn save(&self, path: &str, body: &str) {
        self.save_module(path, &format!("export default {body};"))
            .await;
    }

    /// Saves the User's Private Tool at `path` with the module `source`.
    async fn save_module(&self, path: &str, source: &str) {
        Self::private_tool_module(&self.fixture)
            .save(
                &PrivateToolChangeContext::new(
                    self.tool.principal.clone(),
                    coral_db::UnixNanos::new(60),
                    coral_workspace::TraceId::current_or_new(),
                ),
                &self.tool.workspace_id,
                PrivateToolSave::new(
                    PrivateToolPath::parse(path).expect("a path"),
                    AuthoredToolDescription::parse("A tool body").expect("a description"),
                    AuthoredToolSource::parse(source).expect("a source"),
                ),
            )
            .await
            .expect("save the Private Tool");
    }

    async fn start(&self, runs: &RunModule, run: RunSubmission) -> crate::RunId {
        runs.start(&self.tool.principal, &self.tool.workspace_id, run)
            .await
            .expect("accept the Program")
            .run_id()
            .clone()
    }

    async fn terminal(&self, run: &crate::RunId) -> crate::RunUpdate {
        wait_for_terminal(
            &self.fixture.runs,
            &self.tool.principal,
            &self.tool.workspace_id,
            run,
        )
        .await
    }

    async fn rows(&self, run: &crate::RunId) -> Vec<InvocationRow> {
        self.fixture
            .invocation_rows(&self.tool.workspace_id, run)
            .await
    }

    /// Ends `run` as `ending` says, while its body's call waits upstream.
    /// For a cancellation, returns the cancel call, which answers once the
    /// Run has ended.
    fn end(
        &self,
        ending: Ending,
        run: &crate::RunId,
    ) -> Option<tokio::task::JoinHandle<Result<crate::RunUpdate, Error>>> {
        match ending {
            Ending::Canceled => {
                let (runs, principal, workspace_id, run) = (
                    self.fixture.runs.clone(),
                    self.tool.principal.clone(),
                    self.tool.workspace_id.clone(),
                    run.clone(),
                );
                Some(tokio::spawn(async move {
                    runs.cancel(&principal, &workspace_id, &run, &immediate(None, 100))
                        .await
                }))
            }
            Ending::TimedOut | Ending::CpuLimitExceeded => None,
        }
    }

    /// Waits until `run` has ended.
    async fn run_has_ended(&self, run: &crate::RunId) {
        wait_until_async(async || {
            let record = self.fixture.run_record(&self.tool.workspace_id, run).await;
            record.state != RunState::Running
        })
        .await;
    }
}

/// The ended rows of `run` as (Call Path, result kind), sorted.
fn outcomes(rows: &[InvocationRow]) -> Vec<(&str, Option<InvocationResultKind>)> {
    let mut outcomes: Vec<_> = rows
        .iter()
        .map(|row| {
            assert_eq!(row.state, "ended", "{rows:?}");
            (row.call_path.as_str(), row.result_kind)
        })
        .collect();
    outcomes.sort_unstable_by_key(|(call_path, _)| *call_path);
    outcomes
}

// Catches: an outer Private Tool call that holds its slot under the Fan-out
// Limit while its body runs, so that the body's own calls wait for that slot
// and the Run deadlocks at the limit.
#[tokio::test]
async fn tool_bodies_that_make_more_concurrent_calls_than_the_fan_out_limit_complete() {
    let mut scope = BodyScope::new("user:tool-bodies-fan-out").await;
    scope.upstream.release();
    let runs = scope
        .fixture
        .runs
        .clone()
        .with_fan_out_limit(crate::FanOutLimit::new(1).expect("a limit"));
    scope.fixture.replace_runs(runs).await;
    scope
        .save(
            "weather.inner",
            "async () => (await coral.providers.weather.getForecast()).data",
        )
        .await;
    scope
        .save(
            "weather.outer",
            "async () => Promise.all([
                coral.providers.weather.getForecast().then((result) => result.data),
                coral.providers.weather.getForecast().then((result) => result.data),
                coral.private.weather.inner(),
            ])",
        )
        .await;

    let run = scope
        .start(
            &scope.fixture.runs,
            submission(
                "return await Promise.all([coral.private.weather.outer(), coral.private.weather.outer()]);",
            ),
        )
        .await;

    let terminal = scope.terminal(&run).await;
    let forecast = serde_json::json!({ "temperature": 21 });
    assert!(
        matches!(terminal.terminal_outcome(), Some(RunTerminalOutcome::Succeeded {
            final_value: FinalValue::Present(value)
        }) if value.as_json() == &serde_json::json!([
            [forecast, forecast, forecast],
            [forecast, forecast, forecast],
        ])),
        "{terminal:?}"
    );
    let rows = scope.rows(&run).await;
    let upstream = InvocationResultKind::UpstreamOutcome;
    assert_eq!(
        outcomes(&rows),
        [
            ("coral.private.weather.inner", Some(upstream)),
            ("coral.private.weather.inner", Some(upstream)),
            ("coral.private.weather.outer", Some(upstream)),
            ("coral.private.weather.outer", Some(upstream)),
            (WEATHER, Some(upstream)),
            (WEATHER, Some(upstream)),
            (WEATHER, Some(upstream)),
            (WEATHER, Some(upstream)),
            (WEATHER, Some(upstream)),
            (WEATHER, Some(upstream)),
        ]
    );
}

/// How a Run ends while a Private Tool's body runs.
#[derive(Debug, Clone, Copy)]
enum Ending {
    Canceled,
    TimedOut,
    /// The body spends the Run CPU Budget.
    CpuLimitExceeded,
}

/// Upstream that holds one send when armed and answers immediately when
/// disarmed, so one shared `BodyScope` can drive all three termination modes.
struct ArmableBodyUpstream {
    entered: AtomicBool,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    outcome: HttpOutcome,
}

impl ArmableBodyUpstream {
    fn new(outcome: HttpOutcome) -> Self {
        Self {
            entered: AtomicBool::new(false),
            release: Mutex::new(None),
            outcome,
        }
    }

    fn arm(&self) -> oneshot::Sender<()> {
        let (sender, receiver) = oneshot::channel();
        self.entered.store(false, Ordering::SeqCst);
        *self.release.lock().expect("upstream lock") = Some(receiver);
        sender
    }

    fn disarm(&self) {
        self.entered.store(false, Ordering::SeqCst);
        *self.release.lock().expect("upstream lock") = None;
    }

    fn entered(&self) -> bool {
        self.entered.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl UpstreamSender for ArmableBodyUpstream {
    async fn send(
        &self,
        _dispatch: ReadyDispatch,
        _stop: Arc<ExecutionStop>,
    ) -> Result<UpstreamOutcome, crate::invocation::UpstreamSendError> {
        let receiver = self.release.lock().expect("upstream lock").take();
        if let Some(receiver) = receiver {
            self.entered.store(true, Ordering::SeqCst);
            let _released = receiver.await;
        }
        Ok(UpstreamOutcome::Http(self.outcome.clone()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::too_many_lines,
    reason = "verifies Canceled, TimedOut, and CpuLimitExceeded endings during a Private Tool body on one warm fixture"
)]
async fn a_run_that_ends_during_a_tool_body_ends_its_call_as_run_terminated() {
    let upstream = Arc::new(ArmableBodyUpstream::new(HttpOutcome::new(
        200,
        serde_json::json!({ "temperature": 21 }),
    )));
    let mut fixture = TestModules::with_upstream(v8_engine(), upstream.clone()).await;
    let index =
        coral_search::SearchIndex::new(fixture.database.clone(), Duration::from_secs(3_600));
    let private_tools = BodyScope::private_tool_module(&fixture);
    let mut runs = fixture
        .runs
        .clone()
        .with_private_tools(crate::PrivateTools::new(private_tools.clone(), index));
    if coral_v8::cpu_budget_supported() {
        runs = runs.with_cpu_budget(
            crate::RunCpuBudget::new(Duration::from_millis(50)).expect("CPU budget"),
        );
    }
    fixture.replace_runs(runs).await;
    let tool = fixture
        .user_tool("user:tool-bodies-ending", "Tool body endings")
        .await;
    assert_eq!(tool.call_path, WEATHER);

    private_tools
        .save(
            &PrivateToolChangeContext::new(
                tool.principal.clone(),
                coral_db::UnixNanos::new(60),
                coral_workspace::TraceId::current_or_new(),
            ),
            &tool.workspace_id,
            PrivateToolSave::new(
                PrivateToolPath::parse("weather.spin").expect("path"),
                AuthoredToolDescription::parse("Spin after forecast").expect("description"),
                AuthoredToolSource::parse(
                    "export default async () => { await coral.providers.weather.getForecast(); while (true) {} };",
                )
                .expect("source"),
            ),
        )
        .await
        .expect("save weather.spin");

    let endings = if coral_v8::cpu_budget_supported() {
        vec![Ending::Canceled, Ending::TimedOut, Ending::CpuLimitExceeded]
    } else {
        vec![Ending::Canceled, Ending::TimedOut]
    };

    for ending in endings {
        let release = match ending {
            Ending::Canceled | Ending::TimedOut => Some(upstream.arm()),
            Ending::CpuLimitExceeded => {
                upstream.disarm();
                None
            }
        };

        let run = fixture
            .runs
            .start(
                &tool.principal,
                &tool.workspace_id,
                submission("return await coral.private.weather.spin();"),
            )
            .await
            .expect("accept Run")
            .run_id()
            .clone();

        let cancel_handle = match ending {
            Ending::Canceled => {
                wait_until(|| upstream.entered()).await;
                let (runs, principal, workspace_id, run_id) = (
                    fixture.runs.clone(),
                    tool.principal.clone(),
                    tool.workspace_id.clone(),
                    run.clone(),
                );
                Some(tokio::spawn(async move {
                    runs.cancel(&principal, &workspace_id, &run_id, &immediate(None, 100))
                        .await
                }))
            }
            Ending::TimedOut => {
                wait_until(|| upstream.entered()).await;
                if let Some(run_loop) = fixture.runs.loops.get(&run) {
                    run_loop.send(crate::run_stream::run_loop::Message::Timer(
                        crate::run_stream::run_loop::Timer::RunDeadline,
                    ));
                }
                None
            }
            Ending::CpuLimitExceeded => None,
        };

        wait_until_async(async || {
            fixture
                .run_record(&tool.workspace_id, &run)
                .await
                .state
                .is_terminal()
        })
        .await;

        if let Some(release) = release {
            let _released = release.send(());
        }
        wait_until(|| !fixture.runs.has_loop(&run)).await;

        if let Some(cancel) = cancel_handle {
            let canceled = cancel.await.expect("join cancel").expect("cancel Run");
            assert_eq!(canceled.state(), RunState::Canceled);
        }

        let terminal =
            wait_for_terminal(&fixture.runs, &tool.principal, &tool.workspace_id, &run).await;
        let rows = fixture.invocation_rows(&tool.workspace_id, &run).await;
        match ending {
            Ending::Canceled => {
                assert_eq!(terminal.state(), RunState::Canceled, "{terminal:?}");
                assert_eq!(
                    outcomes(&rows),
                    [
                        (
                            "coral.private.weather.spin",
                            Some(InvocationResultKind::RunTerminated),
                        ),
                        (WEATHER, Some(InvocationResultKind::Indeterminate)),
                    ]
                );
            }
            Ending::TimedOut => {
                assert_eq!(terminal.state(), RunState::TimedOut, "{terminal:?}");
                assert_eq!(
                    outcomes(&rows),
                    [
                        (
                            "coral.private.weather.spin",
                            Some(InvocationResultKind::RunTerminated),
                        ),
                        (WEATHER, Some(InvocationResultKind::Indeterminate)),
                    ]
                );
            }
            Ending::CpuLimitExceeded => {
                assert_eq!(terminal.state(), RunState::Failed, "{terminal:?}");
                assert!(
                    matches!(
                        terminal.terminal_outcome(),
                        Some(RunTerminalOutcome::Failed(failure))
                            if failure.code() == RunFailureCode::CpuLimitExceeded
                    ),
                    "{terminal:?}"
                );
                assert_eq!(
                    outcomes(&rows),
                    [
                        (
                            "coral.private.weather.spin",
                            Some(InvocationResultKind::RunTerminated),
                        ),
                        (WEATHER, Some(InvocationResultKind::UpstreamOutcome)),
                    ]
                );
            }
        }
    }
}

// Catches: a Program that ends while a tool body still waits on nothing
// Coral holds, leaving the outer Invocation `dispatching` so that the
// terminal write refuses and the Run stays `running`; or a Program that
// awaits it failing with a message that does not say why.
#[tokio::test]
async fn a_program_that_ends_before_a_tool_body_settles_ends_its_call_as_run_terminated() {
    let scope = BodyScope::new("user:tool-bodies-unsettled").await;
    scope
        .save("stuck.hang", "async () => { await new Promise(() => {}); }")
        .await;
    for (source, state) in [
        ("return await coral.private.stuck.hang();", RunState::Failed),
        ("coral.private.stuck.hang(); return 1;", RunState::Succeeded),
    ] {
        let run = scope.start(&scope.fixture.runs, submission(source)).await;
        let terminal = scope.terminal(&run).await;
        assert_eq!(terminal.state(), state, "{source}: {terminal:?}");
        if let Some(RunTerminalOutcome::Failed(failure)) = terminal.terminal_outcome() {
            assert_eq!(
                (failure.code(), failure.message()),
                (
                    RunFailureCode::ProgramExecutionFailed,
                    "Program awaited a Promise that nothing can settle"
                ),
                "{source}"
            );
        }
        assert_eq!(
            outcomes(&scope.rows(&run).await),
            [(
                "coral.private.stuck.hang",
                Some(InvocationResultKind::RunTerminated)
            )],
            "{source}"
        );
    }
}

// Catches: a call that ends with its Program, before its body did, traced
// as `indeterminate` (an error) though its row records `run_terminated`, or
// with a span that ends when the call was permitted instead of when it ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_that_ends_with_its_program_is_traced_as_run_terminated_when_it_ends() {
    super::trace::capture();
    let scope = BodyScope::new("user:tool-bodies-traced").await;
    scope.upstream.release();
    scope
        .save(
            "weather.spin",
            "async () => { await coral.providers.weather.getForecast(); while (true) {} }",
        )
        .await;
    let run = scope
        .start(
            &scope.fixture.runs,
            submission("return await coral.private.weather.spin();"),
        )
        .await;
    wait_until(|| scope.upstream.sends.load(Ordering::SeqCst) == 1).await;
    let spinning = Duration::from_millis(300);
    tokio::time::sleep(spinning).await;
    let canceled = scope
        .fixture
        .runs
        .cancel(
            &scope.tool.principal,
            &scope.tool.workspace_id,
            &run,
            &immediate(None, 100),
        )
        .await
        .expect("cancel the Run");
    assert_eq!(canceled.state(), RunState::Canceled);
    wait_until(|| {
        super::trace::named(&super::trace::of_run(&run), "coral.invocation")
            .iter()
            .any(|span| {
                coral_telemetry::testing::attribute(span, "coral.tool.call_path").as_deref()
                    == Some("coral.private.weather.spin")
            })
    })
    .await;

    let spans = super::trace::of_run(&run);
    let call = super::trace::named(&spans, "coral.invocation")
        .into_iter()
        .find(|span| {
            coral_telemetry::testing::attribute(span, "coral.tool.call_path").as_deref()
                == Some("coral.private.weather.spin")
        })
        .expect("the call's span");
    assert_eq!(
        coral_telemetry::testing::attribute(call, "coral.invocation.result_kind").as_deref(),
        Some("run_terminated")
    );
    assert_eq!(call.status, opentelemetry::trace::Status::Unset);
    let traced = call
        .end_time
        .duration_since(call.start_time)
        .expect("the span ends after it starts");
    assert!(
        traced >= spinning,
        "the span ends when the call did, not when it was permitted: {traced:?}"
    );
}

/// The Call Path of `row`'s parent, another of `rows`.
fn parent_path<'a>(rows: &'a [InvocationRow], row: &InvocationRow) -> Option<&'a str> {
    let parent = row.parent_id.as_ref()?;
    rows.iter()
        .find(|row| &row.id == parent)
        .map(|row| row.call_path.as_str())
        .or_else(|| panic!("the parent is a row of the Run: {rows:?}"))
}

/// Each row of `rows` as (Call Path, its parent's Call Path, its children's
/// Call Paths), sorted.
fn tree(rows: &[InvocationRow]) -> Vec<(&str, Option<&str>, Vec<&str>)> {
    let mut tree: Vec<_> = rows
        .iter()
        .map(|row| {
            let mut children: Vec<_> = rows
                .iter()
                .filter(|child| child.parent_id.as_ref() == Some(&row.id))
                .map(|child| child.call_path.as_str())
                .collect();
            children.sort_unstable();
            (row.call_path.as_str(), parent_path(rows, row), children)
        })
        .collect();
    tree.sort();
    tree
}

// Catches: a call a tool body makes that is recorded with no parent, or
// with the wrong one: after an await, inside another tool's body, or when
// two calls of one tool run at once; a module's top-level call recorded
// under a call's Invocation, or not named for its module; or a child whose
// span is not its parent's child in the trace.
#[tokio::test]
async fn each_call_a_tool_body_makes_is_a_child_of_the_call_it_runs_for() {
    super::trace::capture();
    let scope = BodyScope::new("user:tool-bodies-children").await;
    scope.upstream.release();
    scope
        .save(
            "weather.inner",
            "async () => (await coral.providers.weather.getForecast()).data",
        )
        .await;
    scope
        .save_module(
            "weather.outer",
            "await coral.providers.weather.getForecast();
            export default async function outer() {
                await Promise.resolve();
                return Promise.all([
                    coral.providers.weather.getForecast().then((result) => result.data),
                    coral.private.weather.inner(),
                ]);
            }",
        )
        .await;

    let run = scope
        .start(
            &scope.fixture.runs,
            submission(
                "return await Promise.all([coral.private.weather.outer(), coral.private.weather.outer()]);",
            ),
        )
        .await;

    let terminal = scope.terminal(&run).await;
    assert_eq!(terminal.state(), RunState::Succeeded, "{terminal:?}");
    let rows = scope.rows(&run).await;
    let (outer, inner) = ("coral.private.weather.outer", "coral.private.weather.inner");
    let mut expected = vec![
        // The module's top-level call.
        (WEATHER, None, vec![]),
        (outer, None, vec![inner, WEATHER]),
        (outer, None, vec![inner, WEATHER]),
        (WEATHER, Some(outer), vec![]),
        (WEATHER, Some(outer), vec![]),
        (inner, Some(outer), vec![WEATHER]),
        (inner, Some(outer), vec![WEATHER]),
        (WEATHER, Some(inner), vec![]),
        (WEATHER, Some(inner), vec![]),
    ];
    expected.sort();
    assert_eq!(tree(&rows), expected);

    // The top-level call names the module that made it: the one whose
    // body's calls the outer calls' are, not the inner tool's.
    let module_of = |parent: Option<&str>| {
        let sources: std::collections::BTreeSet<_> = rows
            .iter()
            .filter(|row| row.call_path == WEATHER && parent_path(&rows, row) == parent)
            .map(|row| row.source_private_tool_id.clone())
            .collect();
        assert_eq!(sources.len(), 1, "{parent:?}: {sources:?}");
        sources.into_iter().next().flatten().expect("a module")
    };
    assert_eq!(module_of(None), module_of(Some(outer)));
    assert_ne!(module_of(None), module_of(Some(inner)));

    spans_nest_as_rows_do(&run, &rows).await;
}

// Catches: an Invocation summary that names no parent for a call a tool
// body made, names one for a module's top-level call, or names the wrong
// kind of Tool for the call or its parent, so that a reader labels a
// tool's calls as the Program's own.
#[tokio::test]
async fn an_invocation_summary_names_its_tool_kind_and_the_call_that_made_it() {
    let scope = BodyScope::new("user:tool-bodies-summaries").await;
    scope.upstream.release();
    scope
        .save(
            "weather.inner",
            "async () => (await coral.providers.weather.getForecast()).data",
        )
        .await;
    scope
        .save_module(
            "weather.outer",
            "await coral.providers.weather.getForecast();
            export default async () => coral.private.weather.inner();",
        )
        .await;
    let run = scope
        .start(
            &scope.fixture.runs,
            submission("return await coral.private.weather.outer();"),
        )
        .await;
    assert_eq!(scope.terminal(&run).await.state(), RunState::Succeeded);

    let mut summaries = Vec::new();
    for row in scope.rows(&run).await {
        let summary = scope
            .fixture
            .runs
            .inspect_invocation(&scope.tool.principal, &scope.tool.workspace_id, &row.id)
            .await
            .expect("inspect the call")
            .summary;
        if let Some(parent) = &summary.parent {
            assert_eq!(Some(&parent.id), row.parent_id.as_ref(), "{summary:?}");
        }
        summaries.push((
            summary.call_path.clone(),
            summary.tool_kind,
            summary
                .parent
                .map(|parent| (parent.call_path, parent.tool_kind)),
        ));
    }
    summaries.sort();
    let (outer, inner) = ("coral.private.weather.outer", "coral.private.weather.inner");
    let private = |path: &str| Some((path.to_string(), crate::ToolKind::Private));
    let mut expected = vec![
        (outer.to_string(), crate::ToolKind::Private, None),
        (inner.to_string(), crate::ToolKind::Private, private(outer)),
        // The module's top-level call.
        (WEATHER.to_string(), crate::ToolKind::Provider, None),
        (
            WEATHER.to_string(),
            crate::ToolKind::Provider,
            private(inner),
        ),
    ];
    expected.sort();
    assert_eq!(summaries, expected);
}

// Catches: a level of a Run's records that lists a call under the wrong
// call, drops one, counts the calls of another level, or reads a call of
// another Run; and the full list losing the nested calls that every scan of
// a Run reads.
#[tokio::test]
async fn each_level_of_a_runs_records_lists_the_calls_made_at_it() {
    let scope = BodyScope::new("user:tool-bodies-levels").await;
    scope.upstream.release();
    scope
        .save(
            "weather.inner",
            "async () => (await coral.providers.weather.getForecast()).data",
        )
        .await;
    scope
        .save(
            "weather.outer",
            "async () => { await coral.private.weather.inner(); return (await coral.providers.weather.getForecast()).data; }",
        )
        .await;
    let run = scope
        .start(
            &scope.fixture.runs,
            submission(
                "await coral.private.weather.outer(); console.log('done'); return (await coral.providers.weather.getForecast()).data;",
            ),
        )
        .await;
    assert_eq!(scope.terminal(&run).await.state(), RunState::Succeeded);
    let rows = scope.rows(&run).await;
    let id_of = |path: &str| {
        rows.iter()
            .find(|row| row.call_path == path)
            .expect("the call")
            .id
            .clone()
    };
    let (outer, inner) = (
        id_of("coral.private.weather.outer"),
        id_of("coral.private.weather.inner"),
    );
    let listed = async |run: &crate::RunId, level: crate::RunEntryLevel| {
        let page = scope
            .fixture
            .runs
            .activity_entries(
                &scope.tool.principal,
                &scope.tool.workspace_id,
                run,
                &crate::RunEntryWindow::Start,
                &level,
                100,
                None,
            )
            .await?;
        let entries: Vec<_> = page
            .entries
            .iter()
            .map(|entry| match entry {
                crate::RunEntry::Invocation(call) => call.call_path.clone(),
                crate::RunEntry::Event { kind, .. } => kind.clone(),
            })
            .collect();
        assert_eq!(
            page.total,
            i64::try_from(entries.len()).unwrap(),
            "{entries:?}"
        );
        Ok::<_, Error>(entries)
    };
    let level = async |level| listed(&run, level).await;

    assert_eq!(
        level(crate::RunEntryLevel::Top).await.unwrap(),
        ["coral.private.weather.outer", "program.logged", WEATHER]
    );
    assert_eq!(
        level(crate::RunEntryLevel::Within(outer.clone()))
            .await
            .unwrap(),
        ["coral.private.weather.inner", WEATHER]
    );
    assert_eq!(
        level(crate::RunEntryLevel::Within(inner)).await.unwrap(),
        [WEATHER]
    );
    assert_eq!(
        level(crate::RunEntryLevel::Every).await.unwrap(),
        [
            "coral.private.weather.outer",
            "coral.private.weather.inner",
            WEATHER,
            WEATHER,
            "program.logged",
            WEATHER,
        ]
    );

    // A call of another Run names no level of this one.
    let other = scope
        .start(&scope.fixture.runs, submission("return 1;"))
        .await;
    assert_eq!(scope.terminal(&other).await.state(), RunState::Succeeded);
    let page = listed(&other, crate::RunEntryLevel::Within(outer)).await;
    assert!(matches!(page, Err(Error::RunNotFound)), "{page:?}");
}

// Catches: a parent link that blocks deleting a retained Run, so that its
// nested Invocations outlive it or the deletion fails.
#[tokio::test]
async fn retention_deletes_a_run_with_its_nested_invocations() {
    let scope = BodyScope::new("user:tool-bodies-retention").await;
    scope.upstream.release();
    scope
        .save(
            "weather.inner",
            "async () => (await coral.providers.weather.getForecast()).data",
        )
        .await;
    scope
        .save("weather.outer", "async () => coral.private.weather.inner()")
        .await;
    let run = scope
        .start(
            &scope.fixture.runs,
            submission("return await coral.private.weather.outer();"),
        )
        .await;
    assert_eq!(scope.terminal(&run).await.state(), RunState::Succeeded);
    assert_eq!(scope.rows(&run).await.len(), 3);

    let mut cleanup = scope.fixture.database.begin().await.expect("begin");
    crate::retention::delete_in_transaction(
        &mut cleanup,
        &scope.tool.workspace_id,
        &run,
        scope.tool.principal.principal(),
    )
    .await
    .expect("delete the retained Run");
    cleanup.commit().await.expect("commit the deletion");

    assert_eq!(scope.rows(&run).await, []);
}

// Pins: a call whose body left a nested tool call running whose own body
// never settles waits for that child, so its Run runs until its deadline and
// times out, and both calls end as `run_terminated`. Without the wait, the
// Program would end at once; a change to that is a deliberate one.
//
// The test sends the deadline's timer message itself: a real timer short
// enough to wait for would race the calls' start, and on a slow database it
// fired before the nested call existed. It sends it once the body has
// ended, which the body's leftover work reports: Coral refuses that work's
// second call as `parent_invocation_ended` only after the body's end, and
// the work emits the code. A call that did not wait for its child has by
// then recorded its own outcome, or ended its Run, so neither a timeout nor
// `run_terminated` can come from a Run that only ended late.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_waiting_on_a_child_that_never_settles_holds_its_run_until_the_deadline() {
    let scope = BodyScope::new("user:tool-bodies-held").await;
    scope.upstream.release();
    scope
        .save("stuck.hang", "async () => { await new Promise(() => {}); }")
        .await;
    scope
        .save(
            "stuck.leave",
            &format!(
                "async () => {{ void coral.private.stuck.hang(); {LEFTOVER_WORK} return 1; }}"
            ),
        )
        .await;
    let run = scope
        .start(
            &scope.fixture.runs,
            submission("return await coral.private.stuck.leave();"),
        )
        .await;
    // The body has ended, with its nested call still running; or the Run
    // ended, which the assertions below refuse.
    wait_until_async(async || {
        let events = retained_events(
            &scope.fixture.runs,
            &scope.tool.principal,
            &scope.tool.workspace_id,
            &run,
        )
        .await;
        events.iter().any(|event| match event.kind() {
            RunEventKind::ProgramEmitted { value } => {
                value.as_json() == &serde_json::json!("parent_invocation_ended")
            }
            RunEventKind::Ended { .. } => true,
            _ => false,
        })
    })
    .await;
    if let Some(run_loop) = scope.fixture.runs.loops.get(&run) {
        run_loop.send(crate::run_stream::run_loop::Message::Timer(
            crate::run_stream::run_loop::Timer::RunDeadline,
        ));
    }

    let terminal = scope.terminal(&run).await;
    assert_eq!(terminal.state(), RunState::TimedOut, "{terminal:?}");
    let terminated = Some(InvocationResultKind::RunTerminated);
    assert_eq!(
        outcomes(&scope.rows(&run).await),
        [
            ("coral.private.stuck.hang", terminated),
            ("coral.private.stuck.leave", terminated),
            (WEATHER, Some(InvocationResultKind::UpstreamOutcome)),
        ]
    );
}

/// Asserts that each Invocation's span in `run`'s trace is a child of its
/// parent's span, or of the Run's execute span when it has no parent.
async fn spans_nest_as_rows_do(run: &crate::RunId, rows: &[InvocationRow]) {
    wait_until(|| {
        super::trace::named(&super::trace::of_run(run), "coral.invocation").len() == rows.len()
    })
    .await;
    let spans = super::trace::of_run(run);
    let span_of = |id: &crate::InvocationId| {
        super::trace::named(&spans, "coral.invocation")
            .into_iter()
            .find(|span| {
                coral_telemetry::testing::attribute(span, "coral.invocation.id").as_deref()
                    == Some(id.to_string().as_str())
            })
            .unwrap_or_else(|| panic!("the span of {id}"))
    };
    let [execute] = super::trace::named(&spans, "coral.run.execute")[..] else {
        panic!("one execute span");
    };
    for row in rows {
        let expected = row
            .parent_id
            .as_ref()
            .map_or(execute.span_context.span_id(), |parent| {
                span_of(parent).span_context.span_id()
            });
        assert_eq!(
            span_of(&row.id).parent_span_id,
            expected,
            "{} under {:?}",
            row.call_path,
            row.parent_id
        );
    }
}

// Catches: a call that a tool body's leftover work makes after the body
// ended, admitted as the ended call's child or refused under any code but
// `parent_invocation_ended`; or a call that ends before a child its body
// left running.
#[tokio::test]
async fn a_call_made_after_its_tool_body_ended_is_refused() {
    let scope = BodyScope::new("user:tool-bodies-late").await;
    scope.upstream.release();
    scope
        .save(
            "stray.fire",
            &format!("async () => {{ {LEFTOVER_WORK} return 1; }}"),
        )
        .await;

    let run = scope
        .start(
            &scope.fixture.runs,
            submission("return await coral.private.stray.fire();"),
        )
        .await;

    let terminal = scope.terminal(&run).await;
    assert!(
        matches!(terminal.terminal_outcome(), Some(RunTerminalOutcome::Succeeded {
            final_value: FinalValue::Present(value)
        }) if value.as_json() == &serde_json::json!(1)),
        "{terminal:?}"
    );
    let emitted: Vec<_> = terminal
        .events()
        .iter()
        .filter_map(|event| match event.kind() {
            RunEventKind::ProgramEmitted { value } => Some(value.as_json().clone()),
            _ => None,
        })
        .collect();
    assert_eq!(emitted, [serde_json::json!("parent_invocation_ended")]);
    let rows = scope.rows(&run).await;
    let upstream = Some(InvocationResultKind::UpstreamOutcome);
    assert_eq!(
        outcomes(&rows),
        [("coral.private.stray.fire", upstream), (WEATHER, upstream)]
    );
    let [fire, child] = rows.as_slice() else {
        panic!("two rows: {rows:?}");
    };
    assert_eq!(child.parent_id.as_ref(), Some(&fire.id));
    assert!(
        fire.ended_at_unix_nanos >= child.ended_at_unix_nanos,
        "{rows:?}"
    );
}

// Catches: a call whose body ended but whose child still runs that the
// Run's cancellation leaves waiting for the child, or ends as anything but
// `run_terminated`; or a child result that lands after the cancellation
// ended the child `indeterminate` (ADR 0027: a termination is written first).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_that_ends_while_a_call_waits_for_its_children_ends_it_as_run_terminated() {
    let scope = BodyScope::new("user:tool-bodies-waiting").await;
    scope
        .save(
            "weather.leave",
            "async () => { void coral.providers.weather.getForecast(); return 1; }",
        )
        .await;
    let run = scope
        .start(
            &scope.fixture.runs,
            submission("return await coral.private.weather.leave();"),
        )
        .await;
    wait_until(|| scope.upstream.entered.load(Ordering::SeqCst)).await;

    let cancel = scope.end(Ending::Canceled, &run).expect("a cancel");
    scope.run_has_ended(&run).await;
    scope.upstream.release();

    let terminal = scope.terminal(&run).await;
    assert_eq!(terminal.state(), RunState::Canceled, "{terminal:?}");
    assert_eq!(
        outcomes(&scope.rows(&run).await),
        [
            (
                "coral.private.weather.leave",
                Some(InvocationResultKind::RunTerminated)
            ),
            (WEATHER, Some(InvocationResultKind::Indeterminate)),
        ]
    );
    let canceled = cancel.await.expect("join").expect("cancel the Run");
    assert_eq!(canceled.state(), RunState::Canceled);
}

// Catches: raw NUL bytes from a plain-text rejected Upstream Outcome leaking
// into `ToolError.message`, which would break PostgreSQL `TEXT` inserts for
// `program_run_events.log_message` (`console.log(error)`) and
// `tool_invocations.failure_message` (an uncaught throw from a Private Tool).
#[tokio::test]
async fn rejected_upstream_outcome_with_nul_bytes_persists_in_logs_and_private_tool_failures() {
    let scope = BodyScope::with_outcome(
        "user:nul-tool-error",
        HttpOutcome::new(400, serde_json::json!("bad\0query\r\nline2")),
    )
    .await;
    scope.upstream.release();
    scope
        .save(
            "weather.forward",
            "async () => {
                try { return await coral.providers.weather.getForecast(); }
                catch (error) { console.log(error); throw error; }
            }",
        )
        .await;

    let run = scope
        .start(
            &scope.fixture.runs,
            submission(
                "try { await coral.private.weather.forward(); return 'unexpected'; } catch { return 'caught'; }",
            ),
        )
        .await;
    let terminal = scope.terminal(&run).await;

    let expected_message = "The upstream service returned an error (HTTP 400): bad query line2";
    assert_eq!(terminal.state(), RunState::Succeeded, "{terminal:?}");

    let events = retained_events(
        &scope.fixture.runs,
        &scope.tool.principal,
        &scope.tool.workspace_id,
        terminal.run_id(),
    )
    .await;
    assert!(
        events.iter().any(|event| matches!(
            event.kind(),
            RunEventKind::ProgramLogged { message, .. }
                if message == &format!("ToolError: {expected_message}")
        )),
        "expected sanitized ProgramLogged event: {events:?}"
    );

    let rows = scope.rows(&run).await;
    let forward = rows
        .iter()
        .find(|row| row.call_path == "coral.private.weather.forward")
        .expect("Private Tool invocation row");
    let detail = scope
        .fixture
        .runs
        .inspect_invocation(&scope.tool.principal, &scope.tool.workspace_id, &forward.id)
        .await
        .expect("inspect Private Tool invocation");
    assert_eq!(
        detail.outcome,
        Some(crate::InvocationOutcome::CoralFailure {
            code: "tool_failed".to_string(),
            message: expected_message.to_string(),
        })
    );
}

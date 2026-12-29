use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use coral_test_support::TEST_COMPILATION_TIMEOUT;
use coral_v8::{
    AnalyzedSource, AuthoredToolCompilation, BuiltinTools, CallableDeclaration, CompiledProgram,
    CoralDeclarations, IsolateLimits, LinkedToolSource, SourceReferences,
};
use tokio::sync::oneshot;
use tonic::{Code, Status};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_client::HealthClient;

use super::*;
use crate::testing::{
    Answer, RUN_EXECUTOR_TOKEN, ScriptedCoral, ended, retired, run_executor_config,
    spawn_run_executor, start_run_executor,
};
use crate::{AnalysisError, CompileError, PullStreamCompiler};

fn config(coral: &ScriptedCoral, compiler_heap_bytes: usize) -> RunExecutorConfig {
    let isolate = IsolateLimits::new(
        IsolateLimits::defaults().execution_heap_bytes(),
        compiler_heap_bytes,
    )
    .expect("valid heap limits");
    let run_limits = RunLimits {
        isolate,
        ..RunLimits::default()
    };
    run_executor_config(coral, 8, run_limits)
}

/// Starts a Run Executor that holds eight Runs, until the sender drops.
fn start(coral: &ScriptedCoral, health: Option<TcpListener>) -> oneshot::Sender<()> {
    start_run_executor(coral, 8, RunLimits::default(), health)
}

#[tokio::test]
async fn hello_carries_the_token_and_a_move_reopens_on_a_fresh_connection() {
    let mut coral = ScriptedCoral::start([
        Answer::Move,
        Answer::Move,
        Answer::Move,
        Answer::Welcome(PROTOCOL_LEVEL),
    ])
    .await;
    let _retire = start(&coral, None);

    let first = coral.next_call().await;
    let hello = first.hello.clone().unwrap();
    uuid::Uuid::parse_str(&hello.run_executor_id).unwrap();
    let limits = Limits {
        max_run_duration_seconds: 900,
        fixed: None,
    };
    assert_eq!(
        (
            hello.protocol_level,
            hello.free,
            hello.limits,
            hello.retiring
        ),
        (3, 8, Some(limits), false)
    );
    let mut previous = None;
    // Three moves, then the fourth stream Coral holds.
    let mut calls = vec![first];
    for _ in 0..3 {
        calls.push(coral.next_call().await);
    }
    for call in calls {
        assert_eq!(
            call.authorization,
            Some(format!("Bearer {RUN_EXECUTOR_TOKEN}"))
        );
        assert_eq!(
            call.hello,
            Some(hello.clone()),
            "each reopen reports the room again"
        );
        assert_ne!(call.peer, previous, "each move dials a fresh connection");
        previous = call.peer;
    }
}

#[tokio::test]
async fn every_other_end_redials_with_the_backoff() {
    for answer in [
        Answer::Refuse(Code::Unavailable),
        Answer::Refuse(Code::FailedPrecondition),
        Answer::Welcome(PROTOCOL_LEVEL + 2),
        Answer::Close,
    ] {
        let mut coral = ScriptedCoral::start([answer; 4]).await;
        let _retire = start(&coral, None);
        let mut previous = coral.next_call().await.at;
        // Each wait is at least half its ceiling of 100, 200 and 400 ms.
        for floor in [50, 100, 200].map(Duration::from_millis) {
            let at = coral.next_call().await.at;
            assert!(at.duration_since(previous) >= floor, "{answer:?}");
            previous = at;
        }
    }
}

/// Catches: a Run Executor that retires while its link is down and keeps
/// showing the free room it last reported.
#[tokio::test]
async fn a_run_executor_that_retires_while_its_link_is_down_shows_no_free_room() {
    let metrics = coral_telemetry::testing::MetricCapture::default();
    let _subscriber = tracing::subscriber::set_default(metrics.subscriber());
    let free = || metrics.values("coral.run_executor.room.free");
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let (retire, task) = spawn_run_executor(&coral, 8, RunLimits::default(), None);
    drop(coral.next_call().await);
    // The held stream fails, and each redial after the script is refused.
    coral.release();
    drop(coral.next_call().await);
    assert_eq!(
        free(),
        [8.0],
        "the Hello that Coral answered reports its room"
    );
    drop(retire);
    retired(task).await;
    assert_eq!(free(), [0.0]);
}

#[test]
fn the_backoff_doubles_to_five_seconds_skips_a_move_and_resets() {
    let mut backoff = Backoff::default();
    let ceilings = [100, 200, 400, 800, 1600, 3200, 5000, 5000].map(Duration::from_millis);
    for ceiling in ceilings {
        // A move reopens at once and leaves the next wait where it is.
        assert_eq!(backoff.after(&End::Moved), None);
        let delay = backoff.after(&End::Failed).unwrap();
        assert!(ceiling / 2 <= delay && delay <= ceiling, "{delay:?}");
    }
    backoff.reset();
    assert!(backoff.after(&End::Failed).unwrap() <= FIRST_BACKOFF);
}

#[test]
fn an_address_dials_only_http_with_a_host() {
    for (address, dials) in [
        ("http://coral:50052", true),
        ("http://127.0.0.1:50052", true),
        ("https://coral:50052", false),
        ("coral:50052", false),
        ("http:///path", false),
        ("not a url", false),
    ] {
        let parsed = address.parse::<CoralAddress>();
        assert_eq!(parsed.is_ok(), dials, "{address}");
        if let Err(error) = parsed {
            assert!(matches!(error, AddressError), "{address}");
        }
    }
}

#[test]
fn a_token_is_visible_ascii_up_to_16_kib() {
    for (token, accepted) in [
        ("x".to_owned(), true),
        ("x".repeat(31), true),
        ("x".repeat(32), true),
        ("x".repeat(16 * 1024), true),
        (String::new(), false),
        (" ".to_owned(), false),
        ("two words".to_owned(), false),
        ("line\nbreak".to_owned(), false),
        ("\x00".to_owned(), false),
        ("caf\u{e9}".to_owned(), false),
        ("x".repeat(16 * 1024 + 1), false),
    ] {
        let created = Token::new(token.clone());
        assert_eq!(created.is_ok(), accepted, "{token:.16}");
        if let Ok(created) = &created {
            assert_eq!(created.expose(), token);
            assert!(!format!("{created:?}").contains(&token));
        }
        if let Err(error) = created {
            assert!(matches!(error, TokenError), "{token:.16}");
        }
    }
    let canary = format!("canary-{}", "t".repeat(BearerToken::MIN_LEN - 7));
    let from_bearer = Token::from(BearerToken::from_string(canary.clone()).unwrap());
    assert_eq!(from_bearer.expose(), canary);
    assert!(!format!("{from_bearer:?}").contains("canary"));
}

#[tokio::test]
async fn readiness_serves_only_while_a_pull_stream_is_linked() {
    let mut coral = ScriptedCoral::start([
        Answer::Refuse(Code::Unavailable),
        Answer::Welcome(PROTOCOL_LEVEL),
    ])
    .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let health = format!("http://{}", listener.local_addr().unwrap());
    let _retire = start(&coral, Some(listener));
    let mut health = HealthClient::new(Endpoint::from_shared(health).unwrap().connect_lazy());

    coral.next_call().await;
    wait_for(&mut health, ServingStatus::NotServing).await;
    coral.next_call().await;
    wait_for(&mut health, ServingStatus::Serving).await;
    coral.release();
    wait_for(&mut health, ServingStatus::NotServing).await;
}

/// Catches: a retiring Run Executor that reports room, drops a Run that
/// crossed its report, serves readiness, or exits before its last Run ends.
#[tokio::test]
async fn a_retiring_run_executor_reports_no_room_and_exits_after_its_last_run() {
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let health = format!("http://{}", listener.local_addr().unwrap());
    let (retire, task) = spawn_run_executor(&coral, 8, RunLimits::default(), Some(listener));
    let mut health = HealthClient::new(Endpoint::from_shared(health).unwrap().connect_lazy());
    let mut call = coral.next_call().await;
    wait_for(&mut health, ServingStatus::Serving).await;
    coral.take("run-1", "claim-1");
    let first = coral.next_run().await;

    drop(retire);
    assert_eq!(call.rooms.recv().await, Some(0), "retiring reports zero");
    wait_for(&mut health, ServingStatus::NotServing).await;
    // A take that crossed the report.
    coral.take("run-2", "claim-2");
    let second = coral.next_run().await;
    assert_eq!(second.open.run_id, "run-2", "the crossed take is honored");
    first.send(ended()).await;
    second.send(ended()).await;
    retired(task).await;
    assert_eq!(
        call.rooms.recv().await,
        None,
        "no more room is reported, and the stream closes after the last Run"
    );
}

/// Catches: a retiring Run Executor that Coral still sends compiles while
/// it waits for its Runs, so that steady compiles hold off its exit.
#[tokio::test]
async fn a_retiring_run_executor_takes_no_compile_while_its_run_finishes() {
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let (retire, task) = spawn_run_executor(&coral, 8, RunLimits::default(), None);
    let mut call = coral.next_call().await;
    coral.take("run-1", "claim-1");
    let run = coral.next_run().await;

    drop(retire);
    assert_eq!(call.rooms.recv().await, Some(0), "retiring reports zero");
    let compiled = call
        .compiler
        .compile(
            TEST_COMPILATION_TIMEOUT,
            "return 1;",
            &[],
            &BuiltinTools::default(),
            None,
        )
        .await;
    assert!(
        matches!(
            compiled,
            Err(CompileError::Unavailable(crate::Unavailable::Busy))
        ),
        "Coral sends the retiring Run Executor no compile: {compiled:?}"
    );
    run.send(ended()).await;
    retired(task).await;
}

/// Catches: a retiring Run Executor that redials for its Run and says hello
/// as one that takes compiles.
#[tokio::test]
async fn a_retiring_run_executor_says_so_when_it_redials() {
    let mut coral = ScriptedCoral::start([
        Answer::Welcome(PROTOCOL_LEVEL),
        Answer::Welcome(PROTOCOL_LEVEL),
    ])
    .await;
    let (retire, _task) = spawn_run_executor(&coral, 8, RunLimits::default(), None);
    let mut call = coral.next_call().await;
    coral.take("run-1", "claim-1");
    let _run = coral.next_run().await;
    drop(retire);
    assert_eq!(call.rooms.recv().await, Some(0), "retiring reports zero");

    coral.release();
    let hello = coral.next_call().await.hello.unwrap();
    assert_eq!((hello.free, hello.retiring), (0, true));
}

/// Catches: a Run Executor that holds nothing and keeps its stream, or
/// keeps redialing, after the order to retire.
#[tokio::test]
async fn a_run_executor_that_holds_nothing_exits_at_once_when_it_retires() {
    for answer in [
        Answer::Welcome(PROTOCOL_LEVEL),
        // Every dial after it is refused, so it waits out back-offs.
        Answer::Refuse(Code::Unavailable),
    ] {
        let mut coral = ScriptedCoral::start([answer]).await;
        let (retire, task) = spawn_run_executor(&coral, 8, RunLimits::default(), None);
        coral.next_call().await;
        drop(retire);
        retired(task).await;
    }
}

/// Catches: a Run taken as a retiring stream closes, then held with no
/// pull stream open, or one the Run Executor exits before.
#[tokio::test]
async fn a_run_taken_as_the_stream_closes_is_held_on_a_fresh_stream() {
    let script = [
        Answer::TakeAtClose("run-1"),
        Answer::Welcome(PROTOCOL_LEVEL),
    ];
    let mut coral = ScriptedCoral::start(script).await;
    let (retire, task) = spawn_run_executor(&coral, 8, RunLimits::default(), None);
    coral.next_call().await;
    drop(retire);
    let run = coral.next_run().await;
    assert_eq!(run.open.run_id, "run-1", "the crossed take is honored");
    let mut fresh = coral.next_call().await;
    assert_eq!(fresh.hello.as_ref().map(|hello| hello.free), Some(0));
    assert_eq!(fresh.rooms.recv().await, Some(0), "it reports none again");
    assert!(!task.is_finished(), "it holds the Run");
    run.send(ended()).await;
    retired(task).await;
    assert_eq!(fresh.rooms.recv().await, None, "it closes after the Run");
}

/// Catches: a refused token that redials, that waits for a Run whose stream
/// is lost, or that ends the Run Executor without the refusal.
#[tokio::test]
async fn a_refused_token_retires_the_run_executor() {
    let script = [
        Answer::Welcome(PROTOCOL_LEVEL),
        Answer::Refuse(Code::Unauthenticated),
    ];
    let mut coral = ScriptedCoral::start(script).await;
    let (_retire, task) = spawn_run_executor(&coral, 8, RunLimits::default(), None);
    coral.next_call().await;
    coral.take("run-1", "claim-1");
    let run = coral.next_run().await;
    coral.release();
    coral.next_call().await;
    run.fail(Status::unavailable("the Run stream is lost"))
        .await;
    let retired = tokio::time::timeout(Duration::from_secs(10), task).await;
    assert!(matches!(retired, Ok(Ok(Err(RunError::Refused)))));
    assert!(coral.try_next_call().is_none(), "it dials no more");
}

/// Catches: a retired local child that outlives its parent, waiting for
/// Runs no Coral will end, or a dialed Run Executor that gives up its Run
/// while no Coral answers, as in a rolling deploy.
#[tokio::test]
async fn a_retired_local_child_exits_once_its_parent_is_gone_and_a_dialed_one_waits() {
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL); 2]).await;
    let [local_config, dialed_config] = [true, false].map(|local_child| RunExecutorConfig {
        local_child,
        ..run_executor_config(&coral, 8, RunLimits::default())
    });
    let spawn = |config| {
        let (retire, retired) = oneshot::channel::<()>();
        let task = tokio::spawn(run(config, None, async {
            drop(retired.await);
        }));
        (retire, task)
    };
    let (retire_local, local) = spawn(local_config);
    let mut calls = vec![coral.next_call().await];
    let (retire_dialed, dialed) = spawn(dialed_config);
    calls.push(coral.next_call().await);
    // Each pull stream takes the Run, so each Run Executor holds one.
    coral.take("run-1", "claim-1");
    let runs = [coral.next_run().await, coral.next_run().await];
    drop((retire_local, retire_dialed));
    for call in &mut calls {
        assert_eq!(call.rooms.recv().await, Some(0), "it retires");
    }
    assert!(
        !local.is_finished() && !dialed.is_finished(),
        "each holds its Run while Coral answers"
    );

    coral.stop().await;
    for run in runs {
        run.fail(Status::unavailable("Coral is gone")).await;
    }
    let exited = tokio::time::timeout(Duration::from_secs(10), local).await;
    assert!(
        matches!(exited, Ok(Ok(Err(RunError::ParentGone)))),
        "{exited:?}"
    );
    assert!(!dialed.is_finished(), "the dialed one keeps its Run");
    // Windows refuses the port while the old connections hold it.
    #[cfg(unix)]
    {
        coral.restart([Answer::Welcome(PROTOCOL_LEVEL)]).await;
        let call = coral.next_call().await;
        assert_eq!(call.hello.map(|hello| hello.free), Some(0));
        let run = coral.next_run().await;
        assert_eq!(run.open.run_id, "run-1", "it reopens the Run it held");
        run.send(ended()).await;
        retired(dialed).await;
    }
}

async fn wait_for(health: &mut HealthClient<tonic::transport::Channel>, status: ServingStatus) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let request = HealthCheckRequest {
            service: READINESS_SERVICE.to_owned(),
        };
        if let Ok(response) = health.check(request).await
            && response.into_inner().status == status as i32
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "readiness never reached {status:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

const PROGRAM: &str = "const team = await coral.private.team.lookup({});\n\
    const org = await coral.shared.team.org({});\n\
    return await coral.providers.github.repos.get({ owner: team, repo: org })\n\
    + await coral.providers.notion.search({});";
const LOOKUP: &str = "export default async function lookup() { return \"withcoral\"; }";
const ORG: &str = "export default async function org() { return \"coral\"; }";
const SAVED: &str = "export default async function repo(input: { owner: string }) {\n\
    return coral.providers.github.repos.get({ owner: input.owner, repo: 1 })\n\
    ?? coral.private.team.lookup({}) ?? coral.shared.team.org({})\n\
    ?? coral.providers.github[input.owner]({});\n}";
const NOT_DATA: &str = "export default async function run(input: { callback: () => void }) {\n\
    return coral.search({ query: \"repos\" });\n}";
const REPOS_GET: &str = "export default function (input: { \"owner\": string; \"repo\": string }): Promise<{ status: 200; data: { \"id\": number } }>;";

/// The Tool the callable checks below allow.
const REPOS_GET_PATH: &str = "coral.providers.github.repos.get";

/// What a call returned: its result's debug text, which carries every field,
/// and its error's code.
type Called = (String, Option<&'static str>);

/// What a call does, on the client it is given.
type CallOn =
    for<'a> fn(&'a dyn CompilerClient) -> Pin<Box<dyn Future<Output = Called> + Send + 'a>>;

/// A call: its name, the error code it ends with, and the call.
type NamedCall = (&'static str, Option<&'static str>, CallOn);

fn called<T: std::fmt::Debug>(result: &Result<T, CompileError>) -> Called {
    let code = result.as_ref().err().map(CompileError::code);
    (format!("{result:?}"), code)
}

fn analyzed<T: std::fmt::Debug>(result: &Result<T, AnalysisError>) -> Called {
    let code = result.as_ref().err().map(|stopped| stopped.error.code());
    (format!("{result:?}"), code)
}

/// One call of each kind, on success and on a typed error.
const CALLS: [NamedCall; 12] = [
    ("an analysis", None, |client| {
        Box::pin(async move {
            let sources = [
                AnalyzedSource::Program(PROGRAM.to_owned()),
                AnalyzedSource::AuthoredTool(SAVED.to_owned()),
            ];
            analyzed(&client.analyze(TEST_COMPILATION_TIMEOUT, &sources).await)
        })
    }),
    (
        "an invalid reference in the second source",
        Some("invalid_linked_tool_reference"),
        |client| {
            Box::pin(async move {
                let sources = [
                    AnalyzedSource::Program(PROGRAM.to_owned()),
                    AnalyzedSource::Program("return await coral.private[name]();".to_owned()),
                ];
                analyzed(&client.analyze(TEST_COMPILATION_TIMEOUT, &sources).await)
            })
        },
    ),
    ("a compile", None, |client| {
        Box::pin(async move {
            let none = BuiltinTools::default();
            called(
                &client
                    .compile(TEST_COMPILATION_TIMEOUT, "return 42;", &[], &none, None)
                    .await,
            )
        })
    }),
    ("a linked compile with Built-in Tools", None, |client| {
        Box::pin(async move {
            let source = "return [await coral.private.team.lookup({}), \
            await coral.shared.team.org({}), await coral.search({ query: \"x\" })];";
            let linked = [lookup(), org()];
            let search = BuiltinTools::new(["search"]);
            called(
                &client
                    .compile(TEST_COMPILATION_TIMEOUT, source, &linked, &search, None)
                    .await,
            )
        })
    }),
    ("a checked compile", None, |client| {
        Box::pin(async move {
            let source = "return await coral.providers.github.repos.get({});";
            let callable = [REPOS_GET_PATH.to_owned()];
            let none = BuiltinTools::default();
            called(
                &client
                    .compile(
                        TEST_COMPILATION_TIMEOUT,
                        source,
                        &[],
                        &none,
                        Some(&callable),
                    )
                    .await,
            )
        })
    }),
    ("unknown Tool calls", Some("unknown_tool_calls"), |client| {
        Box::pin(async move {
            let callable = [REPOS_GET_PATH.to_owned()];
            let linked = [lookup(), org()];
            let none = BuiltinTools::default();
            called(
                &client
                    .compile(
                        TEST_COMPILATION_TIMEOUT,
                        PROGRAM,
                        &linked,
                        &none,
                        Some(&callable),
                    )
                    .await,
            )
        })
    }),
    (
        "unknown Tool calls in a linked Tool",
        Some("unknown_tool_calls"),
        |client| {
            Box::pin(async move {
                let callable = [REPOS_GET_PATH.to_owned()];
                let linked = [LinkedToolSource::shared(
                    vec!["team".to_owned(), "org".to_owned()],
                    "export default async function org() { \
                    return coral.providers.notion.search({}); }"
                        .to_owned(),
                )];
                let source = "return await coral.shared.team.org({});";
                let none = BuiltinTools::default();
                called(
                    &client
                        .compile(
                            TEST_COMPILATION_TIMEOUT,
                            source,
                            &linked,
                            &none,
                            Some(&callable),
                        )
                        .await,
                )
            })
        },
    ),
    ("a rejected compile", Some("compilation"), |client| {
        Box::pin(async move {
            let none = BuiltinTools::default();
            called(
                &client
                    .compile(TEST_COMPILATION_TIMEOUT, "return (", &[], &none, None)
                    .await,
            )
        })
    }),
    ("an untyped prepare", None, |client| {
        Box::pin(async move {
            let none = BuiltinTools::default();
            let prepared = client
                .prepare(TEST_COMPILATION_TIMEOUT, SAVED, &none, None)
                .await;
            // The case carries every reference kind, so a field the wire drops
            // shows as a difference.
            let found = prepared.as_ref().map(|prepared| {
                let tools = prepared.tools();
                (
                    prepared.references().len(),
                    prepared.shared_references().len(),
                    tools.called_paths(),
                    tools.runtime_built_paths(),
                )
            });
            let expected = (
                1,
                1,
                vec![REPOS_GET_PATH.to_owned()],
                vec!["coral.providers.github".to_owned()],
            );
            assert_eq!(found.ok(), Some(expected));
            called(&prepared)
        })
    }),
    (
        "a prepare that takes something other than data",
        None,
        |client| {
            Box::pin(async move {
                let search = BuiltinTools::new(["search"]);
                let prepared = client
                    .prepare(TEST_COMPILATION_TIMEOUT, NOT_DATA, &search, None)
                    .await;
                let not_data = prepared
                    .as_ref()
                    .map(|prepared| prepared.not_data().is_some());
                assert_eq!(not_data.ok(), Some(true));
                called(&prepared)
            })
        },
    ),
    ("a typed prepare", None, |client| {
        Box::pin(async move {
            let declaration = |path: &str, text: &str| {
                CallableDeclaration::new(
                    path.split('.').map(str::to_owned).collect(),
                    text.to_owned(),
                )
            };
            let declarations = CoralDeclarations::new(256 * 1024)
                .with_tools(vec![declaration("providers.github.repos.get", REPOS_GET)])
                .with_private_tools(vec![declaration(
                    "team.lookup",
                    "export default function lookup(): Promise<string>;",
                )])
                .with_shared_tools(vec![declaration(
                    "team.org",
                    "export default function org(): Promise<string>;",
                )]);
            let none = BuiltinTools::default();
            called(
                &client
                    .prepare(TEST_COMPILATION_TIMEOUT, SAVED, &none, Some(&declarations))
                    .await,
            )
        })
    }),
    (
        "a rejected prepare",
        Some("invalid_authored_tool"),
        |client| {
            Box::pin(async move {
                let none = BuiltinTools::default();
                let source = "import x from \"y\";";
                called(
                    &client
                        .prepare(TEST_COMPILATION_TIMEOUT, source, &none, None)
                        .await,
                )
            })
        },
    ),
];

fn lookup() -> LinkedToolSource {
    LinkedToolSource::private(
        vec!["team".to_owned(), "lookup".to_owned()],
        LOOKUP.to_owned(),
    )
}

fn org() -> LinkedToolSource {
    LinkedToolSource::shared(vec!["team".to_owned(), "org".to_owned()], ORG.to_owned())
}

#[tokio::test]
async fn each_call_on_a_pull_stream_returns_what_the_in_process_client_returns() {
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let _retire = start(&coral, None);
    let call = coral.next_call().await;
    let remote = Arc::clone(&call.compiler);
    let local = tokio::task::spawn_blocking(|| InProcessCompiler::new(IsolateLimits::defaults()))
        .await
        .unwrap()
        .unwrap();
    for (name, code, call) in CALLS {
        let remote = call(remote.as_ref()).await;
        assert_eq!(remote, call(&local).await, "{name}");
        assert_eq!(remote.1, code, "{name}: {}", remote.0);
    }
    assert!(call.rooms.is_empty(), "compiles report no room");
}

/// The in-process compiler with a gate: each compile reports the time it
/// was given, then waits for a release.
struct Gated {
    compiler: InProcessCompiler,
    entered: mpsc::UnboundedSender<Duration>,
    released: tokio::sync::Mutex<mpsc::UnboundedReceiver<()>>,
}

#[tonic::async_trait]
impl CompilerClient for Gated {
    async fn analyze(
        &self,
        time_left: Duration,
        sources: &[AnalyzedSource],
    ) -> Result<Vec<SourceReferences>, AnalysisError> {
        self.compiler.analyze(time_left, sources).await
    }

    async fn compile(
        &self,
        time_left: Duration,
        source: &str,
        linked_tools: &[LinkedToolSource],
        builtin_tools: &BuiltinTools,
        callable: Option<&[String]>,
    ) -> Result<CompiledProgram, CompileError> {
        let stopped = || CompileError::Unavailable(crate::Unavailable::Stopped);
        self.entered.send(time_left).map_err(|_gone| stopped())?;
        self.released
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(stopped)?;
        self.compiler
            .compile(time_left, source, linked_tools, builtin_tools, callable)
            .await
    }

    async fn prepare(
        &self,
        time_left: Duration,
        source: &str,
        builtin_tools: &BuiltinTools,
        declarations: Option<&CoralDeclarations>,
    ) -> Result<AuthoredToolCompilation, CompileError> {
        self.compiler
            .prepare(time_left, source, builtin_tools, declarations)
            .await
    }
}

// Catches: a compile that takes room for Runs, so a Run Executor full of Runs
// reports none for them while it compiles, or a Compiled that sends an extra
// Room frame.
#[tokio::test]
async fn a_queued_compile_takes_no_room_and_its_time_runs_from_its_arrival() {
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let (entered, mut entries) = mpsc::unbounded_channel();
    let (release, released) = mpsc::unbounded_channel();
    let compiler =
        tokio::task::spawn_blocking(|| InProcessCompiler::new(IsolateLimits::defaults()))
            .await
            .unwrap()
            .unwrap();
    let gated = Gated {
        compiler,
        entered,
        released: tokio::sync::Mutex::new(released),
    };
    let heap = IsolateLimits::defaults().compiler_heap_bytes();
    let (linked, _linked) = watch::channel(false);
    let (on_queued, mut queued) = mpsc::unbounded_channel();
    let mut link = Link::new(config(&coral, heap), Arc::new(gated), linked);
    link.on_queued = Some(on_queued);
    tokio::spawn(async move { link.hold().await });
    let mut call = coral.next_call().await;
    let compile = |compiler: &Arc<PullStreamCompiler>, time_left| {
        let compiler = Arc::clone(compiler);
        tokio::spawn(async move {
            compiler
                .compile(time_left, "return 42;", &[], &BuiltinTools::default(), None)
                .await
                .map(drop)
        })
    };
    let first = compile(&call.compiler, TEST_COMPILATION_TIMEOUT);
    entries.recv().await.unwrap();
    // A second compile arrives while the first holds the compiler thread.
    let short = Duration::from_millis(500);
    let second = compile(&call.compiler, short);
    for _compile in 0..2 {
        queued.recv().await.unwrap();
    }
    coral.take("run-1", "claim-1");
    coral.take("run-2", "claim-2");
    let (first_run, second_run) = (coral.next_run().await, coral.next_run().await);
    first_run.send(ended()).await;
    assert_eq!(
        call.rooms.recv().await,
        Some(7),
        "held and queued compiles take no Run room"
    );
    // Its time runs out while it waits.
    tokio::time::sleep(short).await;
    release.send(()).unwrap();
    assert_eq!(entries.recv().await, Some(Duration::ZERO), "no time left");
    release.send(()).unwrap();
    assert_eq!(first.await.unwrap(), Ok(()));
    // Its caller stopped waiting at its own deadline, before this answer.
    let _gave_up = second.await.unwrap();
    second_run.send(ended()).await;
    // `call.rooms` is FIFO, so receiving `Some(8)` proves `Compiled` queued no `Room(7)` ahead of the Run's free.
    assert_eq!(call.rooms.recv().await, Some(8), "the Run's unit frees");
    assert!(call.rooms.is_empty(), "Compiled sends no Room");
}

#[tokio::test]
async fn a_compiler_that_cannot_start_ends_the_run_executor_before_any_dial() {
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    // A valid heap limit too small for the compiler to load in.
    let result = run(config(&coral, 8 * 1024 * 1024), None, pending()).await;
    assert!(
        matches!(
            result,
            Err(RunError::Compiler(coral_v8::Error::MemoryLimitExceeded))
        ),
        "{result:?}"
    );
    assert!(coral.try_next_call().is_none(), "no pull stream opened");
}

#[tokio::test]
async fn a_link_that_drops_logs_one_warning_and_one_line_when_it_is_back() {
    use tracing::instrument::WithSubscriber as _;

    let messages = [
        "the link to Coral is down",
        "the link to Coral is back",
        "protocol level is more than one apart",
    ];
    let welcome = Answer::Welcome(PROTOCOL_LEVEL);
    let apart = Answer::Welcome(PROTOCOL_LEVEL + 2);
    let refused = Answer::Refuse(Code::Unavailable);

    let compiler = crate::testing::LazyTestCompiler::client();
    let run_case = |name: &'static str,
                    script: [Answer; 5],
                    release_first: bool,
                    expected_deltas: [usize; 3]| {
        let compiler = Arc::clone(&compiler);
        async move {
            let logs = coral_telemetry::testing::ExportCapture::default();
            let matching = |message: &str| {
                logs.log_records()
                    .into_iter()
                    .filter(|record| record.contains(message))
                    .collect::<Vec<_>>()
            };
            let mut coral = ScriptedCoral::start(script).await;
            let cfg = RunExecutorConfig {
                coral_address: coral.address().parse().unwrap(),
                ..run_executor_config(&coral, 8, RunLimits::default())
            };
            let (retire, retired_rx) = oneshot::channel::<()>();
            let task = tokio::spawn(
                run_with_compiler(cfg, compiler, None, async move {
                    drop(retired_rx.await);
                })
                .with_subscriber(logs.log_subscriber()),
            );

            coral.next_call().await;
            if release_first {
                coral.release();
            }
            for _ in 0..4 {
                coral.next_call().await;
            }
            coral.take("run-1", "claim-1");
            let run = coral.next_run().await;
            assert_eq!(run.open.run_id, "run-1", "{name}: recovered link takes Run");
            run.send(ended()).await;
            drop(retire);
            retired(task).await;

            let counts = messages.map(|message| matching(message).len());
            assert_eq!(counts, expected_deltas, "{name}");
            let down_records = matching(messages[0]);
            let [down] = down_records.as_slice() else {
                panic!("{name}: expected one down warning, got {down_records:?}");
            };
            assert!(
                down.contains("stream_failed"),
                "{name}: expected stream_failed in {down:?}"
            );
        }
    };

    tokio::join!(
        run_case(
            "held stream that fails",
            [welcome, refused, refused, refused, welcome],
            true,
            [1, 1, 0],
        ),
        run_case(
            "welcomes two levels apart",
            [apart, apart, apart, apart, welcome],
            false,
            [1, 1, 1],
        ),
        run_case(
            "refusal then welcomes two levels apart",
            [refused, apart, apart, apart, welcome],
            false,
            [1, 1, 1],
        ),
    );
}

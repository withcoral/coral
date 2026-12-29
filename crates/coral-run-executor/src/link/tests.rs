use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use coral_credentials::BearerToken;
use coral_telemetry::testing::{ExportCapture, MetricCapture};
use coral_test_support::TEST_COMPILATION_TIMEOUT;
use coral_v8::{
    AnalyzedSource, AuthoredToolCompilation, BuiltinTools, CallableDeclaration, CompiledProgram,
    CoralDeclarations, IsolateLimits, LinkedToolSource, SourceReferences,
};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};
use tonic::Status;
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tracing::instrument::WithSubscriber as _;

use super::*;
use crate::testing::{
    Answer, LazyTestCompiler, RUN_EXECUTOR_TOKEN, ScriptedCoral, ended, retired,
    run_executor_config, spawn_run_executor_with_compiler_at,
};
use crate::{AnalysisError, CompileError, Unavailable};

fn start_lazy(
    coral: &ScriptedCoral,
    room: u32,
    health: Option<TcpListener>,
) -> (
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), RunError>>,
) {
    spawn_run_executor_with_compiler_at(
        coral.address(),
        room,
        RunLimits::default(),
        LazyTestCompiler::client(),
        health,
    )
}

fn config(coral: &ScriptedCoral, compiler_heap_bytes: usize) -> RunExecutorConfig {
    let isolate = IsolateLimits::new(
        IsolateLimits::defaults().execution_heap_bytes(),
        compiler_heap_bytes,
    )
    .expect("valid isolate limits");
    let limits = RunLimits {
        isolate,
        ..RunLimits::default()
    };
    run_executor_config(coral, 2, limits)
}

async fn health_listener() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind health listener");
    let address = format!("http://{}", listener.local_addr().expect("health addr"));
    (listener, address)
}

async fn wait_for(address: &str, expected: ServingStatus) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut client = loop {
        match Endpoint::from_shared(address.to_owned())
            .expect("health endpoint")
            .connect()
            .await
        {
            Ok(channel) => break HealthClient::new(channel),
            Err(error) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "connect health service at {address}: {error}"
                );
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
    };
    loop {
        if let Ok(response) = client
            .check(HealthCheckRequest {
                service: READINESS_SERVICE.to_owned(),
            })
            .await
            && response.into_inner().status() == expected
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "readiness did not reach {expected:?} within 10 s"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn recv_room(rooms: &mut mpsc::UnboundedReceiver<u32>) -> Option<u32> {
    tokio::time::timeout(Duration::from_secs(10), rooms.recv())
        .await
        .expect("room update within 10 s")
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
    let (retire, task) = start_lazy(&coral, 8, None);

    let mut calls = Vec::with_capacity(4);
    for _ in 0..4 {
        calls.push(coral.next_call().await);
    }

    let first_hello = calls
        .first()
        .and_then(|call| call.hello.clone())
        .expect("first Hello");
    uuid::Uuid::parse_str(&first_hello.run_executor_id).expect("valid run_executor_id UUID");
    assert_eq!(first_hello.protocol_level, 3);
    assert_eq!(first_hello.free, 8);
    assert_eq!(
        first_hello.limits,
        Some(Limits {
            max_run_duration_seconds: 900,
            fixed: None,
        })
    );
    assert!(!first_hello.retiring);

    let expected_auth = format!("Bearer {RUN_EXECUTOR_TOKEN}");
    for call in &calls {
        assert_eq!(call.authorization.as_deref(), Some(expected_auth.as_str()));
        assert_eq!(call.hello.as_ref(), Some(&first_hello));
        assert!(call.peer.is_some());
    }
    for pair in calls.windows(2) {
        let [prev, next] = pair else {
            unreachable!("windows of size 2");
        };
        assert_ne!(
            prev.peer, next.peer,
            "each Move dials a fresh TCP connection"
        );
    }

    drop(retire);
    retired(task).await;
}

#[tokio::test]
async fn every_other_end_redials_with_the_backoff() {
    async fn check(answer: Answer) {
        let mut coral = ScriptedCoral::start([answer; 4]).await;
        let (retire, task) = start_lazy(&coral, 1, None);
        let mut at = Vec::with_capacity(4);
        for _ in 0..4 {
            at.push(coral.next_call().await.at);
        }
        for (pair, min_ms) in at.windows(2).zip([50_u64, 100, 200]) {
            let [prev, next] = pair else {
                unreachable!("windows of size 2");
            };
            let gap = next.saturating_duration_since(*prev);
            let floor = Duration::from_millis(min_ms);
            assert!(
                gap >= floor,
                "{answer:?}: redial gap {gap:?} was below floor {floor:?}"
            );
        }
        drop(retire);
        retired(task).await;
    }

    tokio::join!(
        check(Answer::Refuse(Code::Unavailable)),
        check(Answer::Refuse(Code::FailedPrecondition)),
        check(Answer::Welcome(PROTOCOL_LEVEL + 2)),
        check(Answer::Close),
    );
}

#[tokio::test]
async fn a_run_executor_that_retires_while_its_link_is_down_shows_no_free_room() {
    let metrics = MetricCapture::default();
    let _measured = tracing::subscriber::set_default(metrics.subscriber());
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let (retire, task) = start_lazy(&coral, 8, None);

    let _first = coral.next_call().await;
    coral.release();
    let _refused = coral.next_call().await;
    assert_eq!(metrics.values("coral.run_executor.room.free"), vec![8.0]);

    drop(retire);
    retired(task).await;
    assert_eq!(metrics.values("coral.run_executor.room.free"), vec![0.0]);
}

#[test]
fn the_backoff_doubles_to_five_seconds_skips_a_move_and_resets() {
    let mut backoff = Backoff::default();
    for ms in [100_u64, 200, 400, 800, 1600, 3200, 5000, 5000] {
        let ceiling = Duration::from_millis(ms);
        assert_eq!(backoff.after(&End::Moved), None);
        let delay = backoff.after(&End::Failed).expect("delay after failure");
        assert!(
            delay >= ceiling / 2 && delay <= ceiling,
            "delay {delay:?} outside [{:?}, {ceiling:?}]",
            ceiling / 2
        );
    }
    backoff.reset();
    let after_reset = backoff
        .after(&End::Failed)
        .expect("delay after backoff reset");
    assert!(
        after_reset <= FIRST_BACKOFF,
        "after reset {after_reset:?} > {FIRST_BACKOFF:?}"
    );
}

#[test]
fn an_address_dials_only_http_with_a_host() {
    for valid in ["http://coral:50052", "http://127.0.0.1:50052"] {
        valid
            .parse::<CoralAddress>()
            .unwrap_or_else(|error| panic!("{valid} should parse: {error}"));
    }
    for invalid in [
        "https://coral:50052",
        "coral:50052",
        "http:///path",
        "not a url",
    ] {
        let err = invalid
            .parse::<CoralAddress>()
            .expect_err(&format!("{invalid} should be rejected"));
        let _: AddressError = err;
    }
}

#[test]
fn a_token_is_visible_ascii_up_to_16_kib() {
    for valid in [
        "x".to_owned(),
        "x".repeat(31),
        "x".repeat(32),
        "x".repeat(16 * 1024),
    ] {
        let created = Token::new(valid.clone()).expect("valid token");
        assert_eq!(created.expose(), valid);
        assert!(
            !format!("{created:?}").contains(&valid),
            "Debug must hide token"
        );
    }
    for invalid in [
        String::new(),
        " ".to_owned(),
        "two words".to_owned(),
        "line\nbreak".to_owned(),
        "\x00".to_owned(),
        "caf\u{e9}".to_owned(),
        "x".repeat(16 * 1024 + 1),
    ] {
        let err = Token::new(invalid.clone()).expect_err("invalid token");
        let _: TokenError = err;
    }
    let canary = "canary-secret-value-at-least-32-chars";
    let from_bearer =
        Token::from(BearerToken::from_string(canary.to_owned()).expect("valid bearer token"));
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
    let (listener, health) = health_listener().await;
    let (retire, task) = start_lazy(&coral, 1, Some(listener));

    let _refused = coral.next_call().await;
    wait_for(&health, ServingStatus::NotServing).await;

    let _welcomed = coral.next_call().await;
    wait_for(&health, ServingStatus::Serving).await;

    coral.release();
    wait_for(&health, ServingStatus::NotServing).await;

    drop(retire);
    retired(task).await;
}

#[tokio::test]
async fn a_retiring_run_executor_reports_no_room_and_exits_after_its_last_run() {
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let (listener, health) = health_listener().await;
    let (retire, task) = start_lazy(&coral, 8, Some(listener));
    let mut call = coral.next_call().await;
    wait_for(&health, ServingStatus::Serving).await;

    coral.take("run-1", "claim-1");
    let first = coral.next_run().await;
    assert_eq!(first.open.run_id, "run-1");

    drop(retire);
    assert_eq!(recv_room(&mut call.rooms).await, Some(0));
    wait_for(&health, ServingStatus::NotServing).await;

    coral.take("run-2", "claim-2");
    let second = coral.next_run().await;
    assert_eq!(second.open.run_id, "run-2");

    first.send(ended()).await;
    second.send(ended()).await;
    retired(task).await;
    assert_eq!(recv_room(&mut call.rooms).await, None);
}

#[tokio::test]
async fn a_retiring_run_executor_takes_no_compile_while_its_run_finishes() {
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let (retire, task) = start_lazy(&coral, 1, None);
    let mut call = coral.next_call().await;

    coral.take("run-1", "claim-1");
    let run = coral.next_run().await;
    drop(retire);
    assert_eq!(recv_room(&mut call.rooms).await, Some(0));

    let refused = call
        .compiler
        .compile(
            TEST_COMPILATION_TIMEOUT,
            "return 1;",
            &[],
            &BuiltinTools::default(),
            None,
        )
        .await;
    assert_eq!(refused, Err(CompileError::Unavailable(Unavailable::Busy)));

    run.send(ended()).await;
    retired(task).await;
}

#[tokio::test]
async fn a_retiring_run_executor_says_so_when_it_redials() {
    let mut coral = ScriptedCoral::start([
        Answer::Welcome(PROTOCOL_LEVEL),
        Answer::Welcome(PROTOCOL_LEVEL),
    ])
    .await;
    let (retire, task) = start_lazy(&coral, 1, None);
    let mut first = coral.next_call().await;

    coral.take("run-1", "claim-1");
    let run = coral.next_run().await;
    drop(retire);
    assert_eq!(recv_room(&mut first.rooms).await, Some(0));

    coral.release();
    let second = coral.next_call().await;
    let hello = second.hello.expect("redial Hello");
    assert_eq!((hello.free, hello.retiring), (0, true));

    run.send(ended()).await;
    retired(task).await;
}

#[tokio::test]
async fn a_run_executor_that_holds_nothing_exits_at_once_when_it_retires() {
    async fn check(answer: Answer) {
        let mut coral = ScriptedCoral::start([answer]).await;
        let (retire, task) = start_lazy(&coral, 1, None);
        let _call = coral.next_call().await;
        drop(retire);
        retired(task).await;
    }

    tokio::join!(
        check(Answer::Welcome(PROTOCOL_LEVEL)),
        check(Answer::Refuse(Code::Unavailable)),
    );
}

#[tokio::test]
async fn a_run_taken_as_the_stream_closes_is_held_on_a_fresh_stream() {
    let mut coral = ScriptedCoral::start([
        Answer::TakeAtClose("run-1"),
        Answer::Welcome(PROTOCOL_LEVEL),
    ])
    .await;
    let (retire, task) = start_lazy(&coral, 1, None);
    let _first = coral.next_call().await;

    drop(retire);
    let run = coral.next_run().await;
    assert_eq!(run.open.run_id, "run-1");

    let mut fresh = coral.next_call().await;
    assert_eq!(fresh.hello.as_ref().map(|hello| hello.free), Some(0));
    assert_eq!(recv_room(&mut fresh.rooms).await, Some(0));
    assert!(!task.is_finished());

    run.send(ended()).await;
    retired(task).await;
    assert_eq!(recv_room(&mut fresh.rooms).await, None);
}

#[tokio::test]
async fn a_refused_token_retires_the_run_executor() {
    let mut coral = ScriptedCoral::start([
        Answer::Welcome(PROTOCOL_LEVEL),
        Answer::Refuse(Code::Unauthenticated),
    ])
    .await;
    let (_retire, task) = start_lazy(&coral, 1, None);
    let _first = coral.next_call().await;

    coral.take("run-1", "claim-1");
    let run = coral.next_run().await;
    coral.release();
    let _refused = coral.next_call().await;

    run.fail(Status::unavailable("lost")).await;
    let result = tokio::time::timeout(Duration::from_secs(10), task).await;
    assert!(
        matches!(result, Ok(Ok(Err(RunError::Refused)))),
        "expected RunError::Refused, got {result:?}"
    );
    assert!(coral.try_next_call().is_none());
}

#[tokio::test]
async fn a_retired_local_child_exits_once_its_parent_is_gone_and_a_dialed_one_waits() {
    let mut coral = ScriptedCoral::start([
        Answer::Welcome(PROTOCOL_LEVEL),
        Answer::Welcome(PROTOCOL_LEVEL),
    ])
    .await;

    let spawn = |local_child: bool| {
        let mut cfg = run_executor_config(&coral, 1, RunLimits::default());
        cfg.local_child = local_child;
        let (retire, retired_rx) = oneshot::channel::<()>();
        let task = tokio::spawn(run_with_compiler(
            cfg,
            LazyTestCompiler::client(),
            None,
            async {
                drop(retired_rx.await);
            },
        ));
        (retire, task)
    };

    let (retire_local, local) = spawn(true);
    let (retire_dialed, dialed) = spawn(false);

    let mut call_a = coral.next_call().await;
    let mut call_b = coral.next_call().await;

    coral.take("run-1", "claim-1");
    let run_a = coral.next_run().await;
    let run_b = coral.next_run().await;

    drop(retire_local);
    drop(retire_dialed);
    assert_eq!(recv_room(&mut call_a.rooms).await, Some(0));
    assert_eq!(recv_room(&mut call_b.rooms).await, Some(0));
    assert!(!local.is_finished());
    assert!(!dialed.is_finished());

    coral.stop().await;
    run_a.fail(Status::unavailable("parent gone")).await;
    run_b.fail(Status::unavailable("parent gone")).await;

    let local_res = tokio::time::timeout(Duration::from_secs(10), local).await;
    assert!(
        matches!(local_res, Ok(Ok(Err(RunError::ParentGone)))),
        "expected ParentGone, got {local_res:?}"
    );
    assert!(!dialed.is_finished());

    #[cfg(unix)]
    {
        coral.restart([Answer::Welcome(PROTOCOL_LEVEL)]).await;
        let redial = coral.next_call().await;
        assert_eq!(redial.hello.as_ref().map(|hello| hello.free), Some(0));
        let reopened = coral.next_run().await;
        assert_eq!(reopened.open.run_id, "run-1");
        reopened.send(ended()).await;
        retired(dialed).await;
    }
    #[cfg(not(unix))]
    {
        dialed.abort();
    }
}

const REPOS_GET_PATH: &str = "coral.providers.github.repos.get";

async fn assert_same_analyze(
    remote: &dyn CompilerClient,
    local: &dyn CompilerClient,
    sources: &[AnalyzedSource],
    expected_err_code: Option<&str>,
) {
    let (r, l) = tokio::join!(
        remote.analyze(TEST_COMPILATION_TIMEOUT, sources),
        local.analyze(TEST_COMPILATION_TIMEOUT, sources),
    );
    assert_eq!(r.as_ref().err().map(|e| e.error.code()), expected_err_code);
    assert_eq!(format!("{r:?}"), format!("{l:?}"));
}

async fn assert_same_compile(
    remote: &dyn CompilerClient,
    local: &dyn CompilerClient,
    source: &str,
    linked: &[LinkedToolSource],
    builtins: &BuiltinTools,
    callable: Option<&[String]>,
    expected_err_code: Option<&str>,
) {
    let (r, l) = tokio::join!(
        remote.compile(TEST_COMPILATION_TIMEOUT, source, linked, builtins, callable),
        local.compile(TEST_COMPILATION_TIMEOUT, source, linked, builtins, callable),
    );
    assert_eq!(r.as_ref().err().map(CompileError::code), expected_err_code);
    assert_eq!(format!("{r:?}"), format!("{l:?}"));
}

async fn assert_same_prepare(
    remote: &dyn CompilerClient,
    local: &dyn CompilerClient,
    source: &str,
    builtins: &BuiltinTools,
    declarations: Option<&CoralDeclarations>,
    expected_err_code: Option<&str>,
) -> Result<AuthoredToolCompilation, CompileError> {
    let (r, l) = tokio::join!(
        remote.prepare(TEST_COMPILATION_TIMEOUT, source, builtins, declarations),
        local.prepare(TEST_COMPILATION_TIMEOUT, source, builtins, declarations),
    );
    assert_eq!(r.as_ref().err().map(CompileError::code), expected_err_code);
    assert_eq!(format!("{r:?}"), format!("{l:?}"));
    r
}

async fn check_analyze_and_compile_calls(remote: &dyn CompilerClient, local: &dyn CompilerClient) {
    let none = BuiltinTools::default();
    let search = BuiltinTools::new(["search"]);
    let callable = [REPOS_GET_PATH.to_owned()];

    // 1. analyze (Program + AuthoredTool) -> Ok
    assert_same_analyze(
        remote,
        local,
        &[
            AnalyzedSource::Program(
                "await coral.private.team.lookup({}); return await coral.providers.github.repos.get({});"
                    .to_owned(),
            ),
            AnalyzedSource::AuthoredTool(
                "export default async function org() { return await coral.shared.team.org({}); }"
                    .to_owned(),
            ),
        ],
        None,
    )
    .await;

    // 2. analyze (invalid dynamic reference) -> invalid_linked_tool_reference
    assert_same_analyze(
        remote,
        local,
        &[AnalyzedSource::Program(
            "const name = 'x'; return await coral.private[name]();".to_owned(),
        )],
        Some("invalid_linked_tool_reference"),
    )
    .await;

    // 3. compile ("return 42;") -> Ok
    assert_same_compile(remote, local, "return 42;", &[], &none, None, None).await;

    // 4. compile (linked private team.lookup + shared team.org + builtin search) -> Ok
    let linked = [
        LinkedToolSource::shared(
            vec!["team".to_owned(), "org".to_owned()],
            "export default async function org() { return await coral.search({ query: 'x' }); }"
                .to_owned(),
        ),
        LinkedToolSource::private(
            vec!["team".to_owned(), "lookup".to_owned()],
            "export default async function lookup() { return await coral.shared.team.org({}); }"
                .to_owned(),
        ),
    ];
    assert_same_compile(
        remote,
        local,
        "return await coral.private.team.lookup({});",
        &linked,
        &search,
        None,
        None,
    )
    .await;

    // 5. compile (checked callable [coral.providers.github.repos.get]) -> Ok
    assert_same_compile(
        remote,
        local,
        "return await coral.providers.github.repos.get({ owner: 'a', repo: 'b' });",
        &[],
        &none,
        Some(&callable),
        None,
    )
    .await;

    // 6. compile (unknown tool calls in program) -> unknown_tool_calls
    assert_same_compile(
        remote,
        local,
        "return await coral.providers.github.repos.delete({ owner: 'a', repo: 'b' });",
        &[],
        &none,
        Some(&callable),
        Some("unknown_tool_calls"),
    )
    .await;

    // 7. compile (unknown tool calls in linked shared tool) -> unknown_tool_calls
    let bad_shared = [LinkedToolSource::shared(
        vec!["team".to_owned(), "org".to_owned()],
        "export default async function org() { return await coral.providers.github.repos.delete({}); }"
            .to_owned(),
    )];
    assert_same_compile(
        remote,
        local,
        "return await coral.shared.team.org({});",
        &bad_shared,
        &none,
        Some(&callable),
        Some("unknown_tool_calls"),
    )
    .await;

    // 8. compile (syntax error "return (") -> compilation
    assert_same_compile(
        remote,
        local,
        "return (",
        &[],
        &none,
        None,
        Some("compilation"),
    )
    .await;
}

async fn check_prepare_calls(remote: &dyn CompilerClient, local: &dyn CompilerClient) {
    const SAVED: &str = r#"
export default async function saved(input: { key: string }): Promise<unknown> {
    const a = await coral.private.team.lookup({});
    const b = await coral.shared.team.org({});
    const c = await coral.providers.github.repos.get({ owner: "a", repo: "b" });
    const d = await coral.providers.github[input.key]({});
    return { a, b, c, d };
}
"#;
    const NOT_DATA: &str = r"
export default async function bad(input: { cb: () => void }): Promise<unknown> {
    return await coral.search({ query: String(input.cb) });
}
";
    const TYPED_TOOL: &str = r#"
export default async function typed(): Promise<{ id: number; a: string; b: string }> {
    const repo = await coral.providers.github.repos.get({ owner: "a", repo: "b" });
    const a = await coral.private.team.lookup({});
    const b = await coral.shared.team.org({});
    return { id: repo.id, a, b };
}
"#;
    let none = BuiltinTools::default();
    let search = BuiltinTools::new(["search"]);

    // 9. prepare untyped (SAVED)
    let prepared = assert_same_prepare(remote, local, SAVED, &none, None, None)
        .await
        .expect("case 9 prepared");
    assert_eq!(
        (
            prepared.references().len(),
            prepared.shared_references().len(),
            prepared.tools().called_paths(),
            prepared.tools().runtime_built_paths(),
        ),
        (
            1,
            1,
            vec![REPOS_GET_PATH.to_owned()],
            vec!["coral.providers.github".to_owned()],
        )
    );

    // 10. prepare with non-data callback input (NOT_DATA, builtin search)
    let not_data = assert_same_prepare(remote, local, NOT_DATA, &search, None, None)
        .await
        .expect("case 10 prepared");
    assert!(not_data.not_data().is_some(), "expected not_data");

    // 11. prepare typed with CoralDeclarations
    let declarations = CoralDeclarations::new(64 * 1024)
        .with_tools(vec![CallableDeclaration::new(
            vec![
                "providers".to_owned(),
                "github".to_owned(),
                "repos".to_owned(),
                "get".to_owned(),
            ],
            "export default function get(input: { owner: string; repo: string }): Promise<{ id: number }>;"
                .to_owned(),
        )])
        .with_private_tools(vec![CallableDeclaration::new(
            vec!["team".to_owned(), "lookup".to_owned()],
            "export default function lookup(input: {}): Promise<string>;".to_owned(),
        )])
        .with_shared_tools(vec![CallableDeclaration::new(
            vec!["team".to_owned(), "org".to_owned()],
            "export default function org(input: {}): Promise<string>;".to_owned(),
        )]);
    let _typed = assert_same_prepare(remote, local, TYPED_TOOL, &none, Some(&declarations), None)
        .await
        .expect("case 11 prepared");

    // 12. prepare rejected ("import x from \"y\";") -> invalid_authored_tool
    let _rejected = assert_same_prepare(
        remote,
        local,
        "import x from \"y\";",
        &none,
        None,
        Some("invalid_authored_tool"),
    )
    .await;
}

#[tokio::test]
async fn each_call_on_a_pull_stream_returns_what_the_in_process_client_returns() {
    let local = Arc::new(
        tokio::task::spawn_blocking(|| InProcessCompiler::new(IsolateLimits::defaults()))
            .await
            .expect("spawn compiler")
            .expect("in-process compiler"),
    );
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let (retire, task) = spawn_run_executor_with_compiler_at(
        coral.address(),
        1,
        RunLimits::default(),
        Arc::clone(&local) as Arc<dyn CompilerClient>,
        None,
    );
    let call = coral.next_call().await;
    let remote = call.compiler.as_ref();
    let local = local.as_ref();

    check_analyze_and_compile_calls(remote, local).await;
    check_prepare_calls(remote, local).await;

    assert!(call.rooms.is_empty(), "compiles report no room");
    drop(retire);
    retired(task).await;
}

struct GatedCompiler {
    entered: mpsc::UnboundedSender<(Duration, oneshot::Sender<()>)>,
}

#[tonic::async_trait]
impl CompilerClient for GatedCompiler {
    async fn analyze(
        &self,
        _time_left: Duration,
        _sources: &[AnalyzedSource],
    ) -> Result<Vec<SourceReferences>, AnalysisError> {
        unreachable!("unused")
    }

    async fn compile(
        &self,
        time_left: Duration,
        _source: &str,
        _linked_tools: &[LinkedToolSource],
        _builtin_tools: &BuiltinTools,
        _callable: Option<&[String]>,
    ) -> Result<CompiledProgram, CompileError> {
        let (release_tx, release_rx) = oneshot::channel();
        self.entered
            .send((time_left, release_tx))
            .expect("test reads entered");
        drop(release_rx.await);
        if time_left.is_zero() {
            return Err(CompileError::TimedOut);
        }
        Ok(CompiledProgram::restore(
            "return 1;".to_owned(),
            String::new(),
        ))
    }

    async fn prepare(
        &self,
        _time_left: Duration,
        _source: &str,
        _builtin_tools: &BuiltinTools,
        _declarations: Option<&CoralDeclarations>,
    ) -> Result<AuthoredToolCompilation, CompileError> {
        unreachable!("unused")
    }
}

#[tokio::test]
async fn a_queued_compile_takes_no_room_and_its_time_runs_from_its_arrival() {
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
    let (queued_tx, mut queued_rx) = mpsc::unbounded_channel();
    let (linked, _linked_rx) = watch::channel(false);
    let mut link = Link::new(
        run_executor_config(&coral, 8, RunLimits::default()),
        Arc::new(GatedCompiler {
            entered: entered_tx,
        }),
        linked,
    );
    link.on_queued = Some(queued_tx);
    let runs = Arc::clone(&link.runs);
    let task = tokio::spawn(async move { link.hold().await });

    let mut call = coral.next_call().await;
    let short = Duration::from_millis(25);

    let compiler_first = Arc::clone(&call.compiler);
    let first = tokio::spawn(async move {
        compiler_first
            .compile(
                TEST_COMPILATION_TIMEOUT,
                "return 1;",
                &[],
                &BuiltinTools::default(),
                None,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), queued_rx.recv())
        .await
        .expect("1st compile queued")
        .expect("queued channel open");
    let (_first_left, release_first) =
        tokio::time::timeout(Duration::from_secs(10), entered_rx.recv())
            .await
            .expect("1st compile enters")
            .expect("entered channel open");

    let compiler_second = Arc::clone(&call.compiler);
    let second = tokio::spawn(async move {
        compiler_second
            .compile(short, "return 2;", &[], &BuiltinTools::default(), None)
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), queued_rx.recv())
        .await
        .expect("2nd compile queued")
        .expect("queued channel open");

    coral.take("run-1", "claim-1");
    let run_1 = coral.next_run().await;
    coral.take("run-2", "claim-2");
    let run_2 = coral.next_run().await;

    run_1.send(ended()).await;
    assert_eq!(recv_room(&mut call.rooms).await, Some(7));

    tokio::time::sleep(short + Duration::from_millis(15)).await;
    drop(release_first);

    let (second_left, release_second) =
        tokio::time::timeout(Duration::from_secs(10), entered_rx.recv())
            .await
            .expect("2nd compile enters")
            .expect("entered channel open");
    assert_eq!(
        second_left,
        Duration::ZERO,
        "2nd compile's time ran out while queued"
    );
    drop(release_second);

    first
        .await
        .expect("first join")
        .expect("first compile succeeds");
    let _second_result = second.await.expect("second join");

    run_2.send(ended()).await;
    assert_eq!(recv_room(&mut call.rooms).await, Some(8));
    assert!(
        call.rooms.is_empty(),
        "Compiled sends no extra Room message"
    );

    runs.order_to_retire();
    retired(task).await;
}

#[tokio::test]
async fn a_compiler_that_cannot_start_ends_the_run_executor_before_any_dial() {
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let err = run(config(&coral, 8 * 1024 * 1024), None, pending())
        .await
        .expect_err("8 MiB compiler heap must fail before dialing");
    assert!(
        matches!(
            err,
            RunError::Compiler(coral_v8::Error::MemoryLimitExceeded)
        ),
        "unexpected error: {err:?}"
    );
    assert!(coral.try_next_call().is_none());
}

#[tokio::test]
async fn a_link_that_drops_logs_one_warning_and_one_line_when_it_is_back() {
    async fn check(script: Vec<Answer>, release_first: bool, expected: [usize; 3]) {
        let logs = ExportCapture::default();
        let count = script.len();
        let mut coral = ScriptedCoral::start(script).await;
        let (retire, retired_rx) = oneshot::channel::<()>();
        let cfg = run_executor_config(&coral, 1, RunLimits::default());
        let task = tokio::spawn(
            run_with_compiler(cfg, LazyTestCompiler::client(), None, async {
                drop(retired_rx.await);
            })
            .with_subscriber(logs.log_subscriber()),
        );

        for index in 0..count {
            let _call = coral.next_call().await;
            if index == 0 && release_first {
                coral.release();
            }
        }

        coral.take("run-1", "claim-1");
        let run = coral.next_run().await;
        assert_eq!(run.open.run_id, "run-1");
        run.send(ended()).await;

        drop(retire);
        retired(task).await;

        let down = logs.log_records_with("the link to Coral is down");
        let back = logs.log_records_with("the link to Coral is back");
        let apart = logs.log_records_with("Coral's protocol level is more than one apart");
        assert_eq!(
            [down.len(), back.len(), apart.len()],
            expected,
            "down={down:?}\nback={back:?}\napart={apart:?}"
        );
        assert!(
            down.first()
                .is_some_and(|record| record.contains("stream_failed")),
            "expected stream_failed in down warning: {down:?}"
        );
    }

    tokio::join!(
        check(
            vec![
                Answer::Welcome(PROTOCOL_LEVEL),
                Answer::Refuse(Code::Unavailable),
                Answer::Refuse(Code::Unavailable),
                Answer::Welcome(PROTOCOL_LEVEL),
            ],
            true,
            [1, 1, 0],
        ),
        check(
            vec![
                Answer::Welcome(PROTOCOL_LEVEL + 2),
                Answer::Welcome(PROTOCOL_LEVEL + 2),
                Answer::Welcome(PROTOCOL_LEVEL),
            ],
            false,
            [1, 1, 1],
        ),
        check(
            vec![
                Answer::Refuse(Code::Unavailable),
                Answer::Welcome(PROTOCOL_LEVEL + 2),
                Answer::Welcome(PROTOCOL_LEVEL + 2),
                Answer::Welcome(PROTOCOL_LEVEL),
            ],
            false,
            [1, 1, 1],
        ),
    );
}

use std::sync::{Arc, LazyLock, RwLock};
use std::time::{Duration, Instant};

use coral_telemetry::metric::CompilerRole;
use coral_telemetry::testing::ExportCapture;
use coral_test_support::TEST_COMPILATION_TIMEOUT;
use coral_v8::{IsolateLimits, LinkedToolSource, ProgramCompiler};
use tokio::sync::{mpsc, oneshot};
use tonic::Status;

use super::*;
use crate::compile_wire::package_sha256;
use crate::link::Runs;
use crate::testing::{
    Answer, LazyTestCompiler, PullCall, RunCall, ScriptedCoral, ended, loaded, package, retired,
    spawn_run_executor_with_compiler_at, start, started,
};
use crate::wire::v1::{
    Awaited, Committed, Complete, CoralFailure, Emit, Fatal, Finish, FinishEnd, InvocationResult,
    LinkedSnapshot, LinkedToolRoot, Loaded, Location, Log, LogLevel, OutputKind, OutputRejected,
    Perform, Permitted, Request, Terminate, TerminateReason, Threw, UpstreamOutcome, complete,
    finish, invocation_result, request,
};

const WAITS: &str = "return await coral.providers.tracker.issues.get({ id: 1 });";

static COMPILER: LazyLock<ProgramCompiler> = LazyLock::new(|| {
    ProgramCompiler::new(IsolateLimits::defaults(), CompilerRole::Run).expect("program compiler")
});

/// What `receiver` gets next, within 10 s.
pub(super) async fn next<T>(receiver: &mut mpsc::UnboundedReceiver<T>, what: &str) -> T {
    tokio::time::timeout(Duration::from_secs(10), receiver.recv())
        .await
        .unwrap_or_else(|_elapsed| panic!("{what} within 10 s"))
        .unwrap_or_else(|| panic!("{what}: its sender is gone"))
}

struct Linked {
    coral: ScriptedCoral,
    call: PullCall,
    retire: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<Result<(), crate::RunError>>>,
}

impl Linked {
    async fn finish(mut self) {
        drop(self.retire.take());
        if let Some(task) = self.task.take() {
            retired(task).await;
        }
    }
}

impl Drop for Linked {
    fn drop(&mut self) {
        drop(self.retire.take());
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn linked_with(limits: RunLimits, room: u32) -> Linked {
    let mut coral = ScriptedCoral::start([Answer::Welcome(PROTOCOL_LEVEL)]).await;
    let (retire, task) = spawn_run_executor_with_compiler_at(
        coral.address(),
        room,
        limits,
        LazyTestCompiler::client(),
        None,
    );
    let call = coral.next_call().await;
    Linked {
        coral,
        call,
        retire: Some(retire),
        task: Some(task),
    }
}

async fn linked(applied_cap_bytes: usize) -> Linked {
    linked_with(
        RunLimits {
            applied_cap_bytes,
            ..RunLimits::default()
        },
        2,
    )
    .await
}

fn compiled(source: &str) -> RunPackage {
    let deadline = Instant::now() + TEST_COMPILATION_TIMEOUT;
    let program = COMPILER
        .compile(deadline, source)
        .unwrap_or_else(|error| panic!("compile `{source}`: {error}"));
    package(program.javascript(), program.source_map())
}

async fn compile_async(source: &'static str) -> RunPackage {
    tokio::task::spawn_blocking(move || compiled(source))
        .await
        .expect("compile task")
}

fn compiled_linked(source: &str, private_tools: &[(&[&str], &str, &str)]) -> RunPackage {
    let deadline = Instant::now() + TEST_COMPILATION_TIMEOUT;
    let linked_sources: Vec<LinkedToolSource> = private_tools
        .iter()
        .map(|(segments, tool_source, _)| {
            LinkedToolSource::private(
                segments.iter().map(|s| (*s).to_owned()).collect(),
                (*tool_source).to_owned(),
            )
        })
        .collect();
    let program = COMPILER
        .compile_linked(deadline, source, &linked_sources)
        .unwrap_or_else(|error| panic!("compile linked `{source}`: {error}"));
    let mut pkg = package(program.javascript(), program.source_map());
    pkg.linked_snapshots = private_tools
        .iter()
        .map(|(segments, _, tool_id)| LinkedSnapshot {
            path: segments.join("."),
            tool_id: (*tool_id).to_owned(),
            root: LinkedToolRoot::Private.into(),
        })
        .collect();
    pkg
}

async fn compile_linked_async(
    source: &'static str,
    private_tools: &'static [(&'static [&'static str], &'static str, &'static str)],
) -> RunPackage {
    tokio::task::spawn_blocking(move || compiled_linked(source, private_tools))
        .await
        .expect("compile linked task")
}

const fn committed(request_number: u64) -> run_response::Message {
    run_response::Message::Committed(Committed { request_number })
}

fn result_json(number: u64, bytes: u64, json: &str) -> run_response::Message {
    run_response::Message::InvocationResult(InvocationResult {
        number,
        bytes,
        outcome: Some(invocation_result::Outcome::ResultJson(json.to_owned())),
    })
}

const fn permitted(number: u64) -> run_response::Message {
    run_response::Message::InvocationResult(InvocationResult {
        number,
        bytes: 0,
        outcome: Some(invocation_result::Outcome::Permitted(Permitted {})),
    })
}

fn coral_failure(number: u64, code: &str) -> run_response::Message {
    run_response::Message::InvocationResult(InvocationResult {
        number,
        bytes: 0,
        outcome: Some(invocation_result::Outcome::CoralFailure(CoralFailure {
            code: code.to_owned(),
            message: format!("failed: {code}"),
            trace_id: String::new(),
            suggestions: Vec::new(),
        })),
    })
}

fn upstream_outcome(number: u64, code: &str, status: u16) -> run_response::Message {
    run_response::Message::InvocationResult(InvocationResult {
        number,
        bytes: 0,
        outcome: Some(invocation_result::Outcome::UpstreamOutcome(
            UpstreamOutcome {
                code: code.to_owned(),
                message: format!("upstream {status}"),
                outcome_json: format!(r#"{{"status":{status}}}"#),
            },
        )),
    })
}

const fn fatal(number: u64) -> run_response::Message {
    run_response::Message::InvocationResult(InvocationResult {
        number,
        bytes: 0,
        outcome: Some(invocation_result::Outcome::Fatal(Fatal {})),
    })
}

fn terminate(reason: TerminateReason) -> run_response::Message {
    run_response::Message::Terminate(Terminate {
        reason: reason.into(),
    })
}

async fn next_request(run: &mut RunCall) -> (u64, request::Kind) {
    match run.next().await {
        Some(run_request::Message::Request(Request {
            number,
            kind: Some(kind),
        })) => (number, kind),
        other => panic!("expected numbered Request, got {other:?}"),
    }
}

async fn next_room(call: &mut PullCall) -> Option<u32> {
    tokio::time::timeout(Duration::from_secs(10), call.rooms.recv())
        .await
        .expect("room update within 10 s")
}

#[tokio::test]
async fn a_program_invokes_emits_logs_and_returns_in_numbered_order() {
    const SOURCE: &str = concat!(
        "const [issue, missing] = await Promise.all([\n",
        "  coral.providers.tracker.issues.get({ id: 7 }),\n",
        "  coral.providers.tracker.issues.get({ id: 99 }).catch((error) => error.code),\n",
        "]);\n",
        "await coral.emit(issue.title);\n",
        "console.warn(\"seen\", missing);\n",
        "return issue.id;\n",
    );
    let (mut env, pkg) = tokio::join!(linked(APPLIED_CAP_BYTES), compile_async(SOURCE));
    let mut run = started(&mut env.coral, pkg, None).await;

    let (n1, k1) = next_request(&mut run).await;
    assert_eq!(n1, 1);
    let request::Kind::Invoke(inv1) = k1 else {
        panic!("expected Invoke 1, got {k1:?}");
    };
    assert_eq!(inv1.call_path, "coral.providers.tracker.issues.get");
    assert_eq!(inv1.arguments_json, r#"{"id":7}"#);
    assert_eq!(inv1.location.as_ref().map(|loc| loc.line), Some(2));

    let (n2, k2) = next_request(&mut run).await;
    assert_eq!(n2, 2);
    let request::Kind::Invoke(inv2) = k2 else {
        panic!("expected Invoke 2, got {k2:?}");
    };
    assert_eq!(inv2.call_path, "coral.providers.tracker.issues.get");
    assert_eq!(inv2.arguments_json, r#"{"id":99}"#);
    assert_eq!(inv2.location.as_ref().map(|loc| loc.line), Some(3));

    run.send(coral_failure(2, "tool_not_found")).await;
    run.send(result_json(1, 30, r#"{"id":7,"title":"Ship it"}"#))
        .await;

    assert_eq!(
        next_request(&mut run).await,
        (
            3,
            request::Kind::Emit(Emit {
                value_json: "\"Ship it\"".to_owned(),
                location: Some(Location {
                    tool_id: String::new(),
                    line: 5,
                    column: 13,
                }),
            })
        )
    );
    assert_eq!(
        next_request(&mut run).await,
        (
            4,
            request::Kind::Log(Log {
                level: LogLevel::Warn.into(),
                message: "seen tool_not_found".to_owned(),
                location: Some(Location {
                    tool_id: String::new(),
                    line: 6,
                    column: 9,
                }),
            })
        )
    );
    assert_eq!(
        next_request(&mut run).await,
        (
            5,
            request::Kind::Finish(Finish {
                completion: Some(finish::Completion::ValueJson("7".to_owned())),
            })
        )
    );

    run.send(committed(5)).await;
    run.send(ended()).await;
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn an_invocation_result_settles_its_request_by_its_outcome() {
    const CATCH_INVOKE: &str = "try { await coral.providers.tracker.issues.get({ id: 1 }); return 'ok'; } catch (e) { return e.code; }";
    const PERFORM_TOOLS: &[(&[&str], &str, &str)] = &[(
        &["notes", "title"],
        "export default async function title() { coral.emit('ran'); return 'bad'; }",
        "tool-7",
    )];

    let (mut env1, mut env2, mut env3, catch_invoke, perform_pkg) = tokio::join!(
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        compile_async(CATCH_INVOKE),
        compile_linked_async(
            "try { return await coral.private.notes.title({ id: 1 }); } catch (e) { return e.code; }",
            PERFORM_TOOLS,
        ),
    );

    let case_upstream = async {
        let mut run = started(&mut env1.coral, catch_invoke.clone(), None).await;
        assert!(matches!(
            next_request(&mut run).await,
            (1, request::Kind::Invoke(_))
        ));
        run.send(upstream_outcome(1, "upstream_not_found", 404))
            .await;
        assert_eq!(
            next_request(&mut run).await,
            (
                2,
                request::Kind::Finish(Finish {
                    completion: Some(finish::Completion::ValueJson(
                        "\"upstream_not_found\"".to_owned()
                    )),
                })
            )
        );
        run.send(ended()).await;
        assert_eq!(next_room(&mut env1.call).await, Some(2));
        env1.finish().await;
    };

    let case_fatal = async {
        let mut run = started(&mut env2.coral, catch_invoke.clone(), None).await;
        assert!(matches!(
            next_request(&mut run).await,
            (1, request::Kind::Invoke(_))
        ));
        run.send(fatal(1)).await;
        assert_eq!(
            next_request(&mut run).await,
            (
                2,
                request::Kind::Finish(Finish {
                    completion: Some(finish::Completion::End(FinishEnd::HostTerminated.into())),
                })
            )
        );
        run.send(ended()).await;
        assert_eq!(next_room(&mut env2.call).await, Some(2));
        env2.finish().await;
    };

    let case_perform = async {
        let mut run = started(&mut env3.coral, perform_pkg, None).await;
        assert!(matches!(
            next_request(&mut run).await,
            (1, request::Kind::Perform(Perform { call_path, .. }))
                if call_path == "coral.private.notes.title"
        ));
        run.send(coral_failure(1, "policy_denied")).await;
        assert_eq!(
            next_request(&mut run).await,
            (
                2,
                request::Kind::Finish(Finish {
                    completion: Some(finish::Completion::ValueJson(
                        "\"policy_denied\"".to_owned()
                    )),
                })
            )
        );
        run.send(ended()).await;
        assert_eq!(next_room(&mut env3.call).await, Some(2));
        env3.finish().await;
    };

    tokio::join!(case_upstream, case_fatal, case_perform);
}

#[tokio::test]
async fn a_private_tool_call_is_permitted_then_its_body_runs_and_completes() {
    const TITLE_SRC: &str = concat!(
        "export default async function title(input: { id: number }): Promise<string> {\n",
        "  const issue = await coral.providers.tracker.issues.get({ id: input.id });\n",
        "  return issue.title;\n",
        "}\n",
    );
    const LOUD_SRC: &str = concat!(
        "export default async function loud(input: { id: number }): Promise<string> {\n",
        "  const text = await coral.private.notes.title({ id: input.id });\n",
        "  return text.toUpperCase();\n",
        "}\n",
    );
    const TOOLS: &[(&[&str], &str, &str)] = &[
        (&["notes", "title"], TITLE_SRC, "tool-7"),
        (&["notes", "loud"], LOUD_SRC, "tool-8"),
    ];

    let (mut env, pkg) = tokio::join!(
        linked(APPLIED_CAP_BYTES),
        compile_linked_async("return await coral.private.notes.loud({ id: 7 });", TOOLS),
    );
    let mut run = started(&mut env.coral, pkg, None).await;

    let (n1, k1) = next_request(&mut run).await;
    assert_eq!(n1, 1);
    let request::Kind::Perform(p1) = k1 else {
        panic!("expected Perform 1, got {k1:?}");
    };
    assert_eq!(p1.call_path, "coral.private.notes.loud");
    assert_eq!(p1.parent, None);
    run.send(permitted(1)).await;

    let (n2, k2) = next_request(&mut run).await;
    assert_eq!(n2, 2);
    let request::Kind::Perform(p2) = k2 else {
        panic!("expected Perform 2, got {k2:?}");
    };
    assert_eq!(p2.call_path, "coral.private.notes.title");
    assert_eq!(p2.parent, Some(1));
    assert_eq!(
        p2.location.as_ref().map(|loc| (&loc.tool_id, loc.line)),
        Some((&"tool-8".to_owned(), 2))
    );
    run.send(permitted(2)).await;

    let (n3, k3) = next_request(&mut run).await;
    assert_eq!(n3, 3);
    let request::Kind::Invoke(inv3) = k3 else {
        panic!("expected Invoke 3, got {k3:?}");
    };
    assert_eq!(inv3.call_path, "coral.providers.tracker.issues.get");
    assert_eq!(inv3.parent, Some(2));
    assert_eq!(
        inv3.location,
        Some(Location {
            tool_id: "tool-7".to_owned(),
            line: 2,
            column: 54,
        })
    );
    run.send(result_json(3, 20, r#"{"title":"Ship it"}"#)).await;

    assert_eq!(
        next_request(&mut run).await,
        (
            4,
            request::Kind::Complete(Complete {
                perform: 2,
                outcome: Some(complete::Outcome::ReturnedJson("\"Ship it\"".to_owned())),
            })
        )
    );
    // Coral's answer replaces what the body returned.
    run.send(result_json(4, 11, "\"Ship this\"")).await;

    assert_eq!(
        next_request(&mut run).await,
        (
            5,
            request::Kind::Complete(Complete {
                perform: 1,
                outcome: Some(complete::Outcome::ReturnedJson("\"SHIP THIS\"".to_owned())),
            })
        )
    );
    run.send(result_json(5, 9, "\"SHIP IT\"")).await;

    assert_eq!(
        next_request(&mut run).await,
        (
            6,
            request::Kind::Finish(Finish {
                completion: Some(finish::Completion::ValueJson("\"SHIP IT\"".to_owned())),
            })
        )
    );
    run.send(committed(6)).await;
    run.send(ended()).await;
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn an_answer_of_the_wrong_kind_closes_the_stream() {
    const TOOLS: &[(&[&str], &str, &str)] = &[(
        &["notes", "title"],
        "export default async function title() { return 'ok'; }",
        "tool-1",
    )];

    async fn check(mut env: Linked, pkg: RunPackage, wrong_answer: run_response::Message) {
        let mut run = started(&mut env.coral, pkg, None).await;
        let (number, _kind) = next_request(&mut run).await;
        assert_eq!(number, 1);
        run.send(wrong_answer).await;
        while run.next().await.is_some() {}
        assert_eq!(next_room(&mut env.call).await, Some(2));
        env.finish().await;
    }

    let (env1, env2, env3, perform_pkg, invoke_pkg) = tokio::join!(
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        compile_linked_async("return await coral.private.notes.title({});", TOOLS),
        compile_async(WAITS),
    );

    tokio::join!(
        check(env1, perform_pkg.clone(), result_json(1, 4, "\"ok\"")),
        check(
            env2,
            perform_pkg,
            upstream_outcome(1, "upstream_error", 500)
        ),
        check(env3, invoke_pkg, permitted(1)),
    );
}

#[tokio::test]
async fn a_value_over_its_limit_throws_at_the_call() {
    const SOURCE: &str = r#"
const caught = [];
for (const action of [
  () => coral.emit("x".repeat(100)),
  () => coral.emit("y".repeat(100)),
  () => console.log("z".repeat(70_000)),
]) {
  try {
    await action();
  } catch (error) {
    caught.push(error.name);
  }
}
return caught;
"#;
    let (mut env, mut pkg) = tokio::join!(linked(APPLIED_CAP_BYTES), compile_async(SOURCE));
    let defaults = coral_value::ValueLimits::default();
    let limits = coral_value::ValueLimits::new(
        defaults.binary_bytes(),
        64,
        defaults.upstream_bytes(),
        defaults.run_output_bytes(),
    )
    .expect("valid limits");
    pkg.value_limits = Some(limits.into());

    let mut run = started(&mut env.coral, pkg, None).await;

    assert_eq!(
        run.next().await,
        Some(run_request::Message::OutputRejected(OutputRejected {
            kind: OutputKind::Emission.into(),
            count: 2,
        }))
    );
    assert_eq!(
        run.next().await,
        Some(run_request::Message::OutputRejected(OutputRejected {
            kind: OutputKind::Log.into(),
            count: 1,
        }))
    );
    assert_eq!(
        next_request(&mut run).await,
        (
            1,
            request::Kind::Finish(Finish {
                completion: Some(finish::Completion::ValueJson(
                    r#"["RangeError","RangeError","RangeError"]"#.to_owned()
                )),
            })
        )
    );
    run.send(ended()).await;
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn a_call_or_a_result_that_the_link_cannot_carry_fails_the_call() {
    const SOURCE: &str = r#"
try {
  await coral.providers.tracker.issues.create({ body: "a".repeat(17 * 1024 * 1024) });
} catch (error) {
  coral.emit(error.code);
}
try {
  await coral.private.big.make({});
} catch (error) {
  return error.code;
}
"#;
    const TOOLS: &[(&[&str], &str, &str)] = &[(
        &["big", "make"],
        "export default async function make(): Promise<string> { return 'b'.repeat(17 * 1024 * 1024); }",
        "tool-big",
    )];

    let (mut env, mut pkg) = tokio::join!(
        linked(APPLIED_CAP_BYTES),
        compile_linked_async(SOURCE, TOOLS),
    );
    let huge = 64 * 1024 * 1024;
    let limits = coral_value::ValueLimits::new(huge, huge, huge, huge).expect("valid limits");
    pkg.value_limits = Some(limits.into());

    let mut run = started(&mut env.coral, pkg, None).await;

    // Oversized tool input is never sent as an Invoke; Program catches it and emits the code.
    let (n1, k1) = next_request(&mut run).await;
    assert_eq!(n1, 1);
    assert!(
        matches!(k1, request::Kind::Emit(Emit { ref value_json, .. }) if value_json == "\"tool_input_too_large\""),
        "expected Emit(tool_input_too_large), got {k1:?}"
    );

    let (n2, k2) = next_request(&mut run).await;
    assert_eq!(n2, 2);
    assert!(matches!(k2, request::Kind::Perform(_)));
    run.send(permitted(2)).await;

    assert_eq!(
        next_request(&mut run).await,
        (
            3,
            request::Kind::Complete(Complete {
                perform: 2,
                outcome: Some(complete::Outcome::Threw(Threw {
                    message: "Tool result exceeds its limit".to_owned(),
                    tool_error: Some("upstream_result_too_large".to_owned()),
                })),
            })
        )
    );
    run.send(coral_failure(3, "upstream_result_too_large"))
        .await;
    assert_eq!(
        next_request(&mut run).await,
        (
            4,
            request::Kind::Finish(Finish {
                completion: Some(finish::Completion::ValueJson(
                    "\"upstream_result_too_large\"".to_owned()
                )),
            })
        )
    );
    run.send(ended()).await;
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn output_over_the_run_output_budget_ends_the_run() {
    const SOURCE: &str = r#"
await coral.providers.tracker.issues.get({});
coral.emit("12345");
try {
  coral.emit("1234567890");
} catch {
  coral.emit("caught");
}
return "done";
"#;
    let (mut env, mut pkg) = tokio::join!(linked(APPLIED_CAP_BYTES), compile_async(SOURCE));
    let defaults = coral_value::ValueLimits::default();
    let limits = coral_value::ValueLimits::new(
        defaults.binary_bytes(),
        defaults.host_bytes(),
        defaults.upstream_bytes(),
        20,
    )
    .expect("valid limits");
    pkg.value_limits = Some(limits.into());

    let mut run = started(&mut env.coral, pkg, None).await;

    assert!(matches!(
        next_request(&mut run).await,
        (1, request::Kind::Invoke(_))
    ));
    run.send(result_json(1, 5, "null")).await;

    assert!(matches!(
        next_request(&mut run).await,
        (2, request::Kind::Emit(Emit { ref value_json, .. })) if value_json == "\"12345\""
    ));
    assert_eq!(
        run.next().await,
        Some(run_request::Message::OutputRejected(OutputRejected {
            kind: OutputKind::Emission.into(),
            count: 1,
        }))
    );
    assert_eq!(
        next_request(&mut run).await,
        (
            3,
            request::Kind::Finish(Finish {
                completion: Some(finish::Completion::End(FinishEnd::OutputBudget.into())),
            })
        )
    );
    run.send(ended()).await;
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn a_final_value_counts_against_the_run_output_budget() {
    let (mut env1, mut env2, base) = tokio::join!(
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        compile_async("coral.emit('12345'); return '1234567';"),
    );
    let defaults = coral_value::ValueLimits::default();
    let with_budget = |budget: usize| {
        let mut pkg = base.clone();
        pkg.value_limits = Some(
            coral_value::ValueLimits::new(
                defaults.binary_bytes(),
                defaults.host_bytes(),
                defaults.upstream_bytes(),
                budget,
            )
            .expect("valid limits")
            .into(),
        );
        pkg
    };

    // Budget 16: 7 + 9 = 16 fits.
    let fits = async {
        let mut run = started(&mut env1.coral, with_budget(16), None).await;
        assert!(matches!(
            next_request(&mut run).await,
            (1, request::Kind::Emit(_))
        ));
        assert_eq!(
            next_request(&mut run).await,
            (
                2,
                request::Kind::Finish(Finish {
                    completion: Some(finish::Completion::ValueJson("\"1234567\"".to_owned())),
                })
            )
        );
        run.send(ended()).await;
        assert_eq!(next_room(&mut env1.call).await, Some(2));
        env1.finish().await;
    };

    // Budget 15: 7 + 9 = 16 exceeds budget.
    let over = async {
        let mut run = started(&mut env2.coral, with_budget(15), None).await;
        assert!(matches!(
            next_request(&mut run).await,
            (1, request::Kind::Emit(_))
        ));
        assert_eq!(
            run.next().await,
            Some(run_request::Message::OutputRejected(OutputRejected {
                kind: OutputKind::FinalValue.into(),
                count: 1,
            }))
        );
        assert_eq!(
            next_request(&mut run).await,
            (
                2,
                request::Kind::Finish(Finish {
                    completion: Some(finish::Completion::End(FinishEnd::OutputBudget.into())),
                })
            )
        );
        run.send(ended()).await;
        assert_eq!(next_room(&mut env2.call).await, Some(2));
        env2.finish().await;
    };

    tokio::join!(fits, over);
}

#[tokio::test]
async fn the_applied_cap_holds_the_next_request_until_committed() {
    const SOURCE: &str = r#"
await Promise.all([
  coral.providers.tracker.issues.get({ body: "aaaaaaaaaa" }),
  coral.providers.tracker.issues.get({ body: "bbbbbbbbbb" }),
  coral.providers.tracker.issues.get({ body: "cccccccccc" }),
]);
coral.emit("123456789");
console.log("ok");
coral.emit("123456789");
return 1;
"#;
    let (on_parked, mut parked) = mpsc::unbounded_channel();
    let limits = RunLimits {
        applied_cap_bytes: 8,
        on_parked: Some(Box::leak(Box::new(on_parked))),
        ..RunLimits::default()
    };
    let (mut env, pkg) = tokio::join!(linked_with(limits, 2), compile_async(SOURCE));
    let mut run = started(&mut env.coral, pkg, None).await;

    for expected in 1..=3 {
        let (number, kind) = next_request(&mut run).await;
        assert_eq!(number, expected);
        assert!(matches!(kind, request::Kind::Invoke(_)));
    }
    assert!(parked.try_recv().is_err(), "Invokes count no output");
    for number in 1..=3 {
        run.send(result_json(number, 0, "null")).await;
    }

    assert!(matches!(
        next_request(&mut run).await,
        (4, request::Kind::Emit(_))
    ));
    assert_eq!(next(&mut parked, "Log 5 parks").await, 5);

    run.send(committed(4)).await;
    assert!(matches!(
        next_request(&mut run).await,
        (5, request::Kind::Log(_))
    ));
    assert!(matches!(
        next_request(&mut run).await,
        (6, request::Kind::Emit(_))
    ));
    assert_eq!(next(&mut parked, "Finish 7 parks").await, 7);

    run.send(committed(6)).await;
    assert_eq!(
        next_request(&mut run).await,
        (
            7,
            request::Kind::Finish(Finish {
                completion: Some(finish::Completion::ValueJson("1".to_owned())),
            })
        )
    );
    run.send(committed(7)).await;
    run.send(ended()).await;
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn terminate_ends_a_program_that_waits_on_a_request() {
    let (on_parked, mut parked) = mpsc::unbounded_channel();
    let cap_limits = RunLimits {
        applied_cap_bytes: 8,
        on_parked: Some(Box::leak(Box::new(on_parked))),
        ..RunLimits::default()
    };
    let (mut env1, mut env2, invoke_pkg, cap_pkg) = tokio::join!(
        linked(APPLIED_CAP_BYTES),
        linked_with(cap_limits, 2),
        compile_async(
            "try { await coral.providers.tracker.issues.get({}); } finally { coral.emit('finally'); }",
        ),
        compile_async(
            "try { coral.emit('123456789'); coral.emit('blocked'); } finally { coral.emit('finally'); }",
        ),
    );

    let invoke_case = async {
        let mut run = started(&mut env1.coral, invoke_pkg, None).await;
        assert!(matches!(
            next_request(&mut run).await,
            (1, request::Kind::Invoke(_))
        ));
        run.send(terminate(TerminateReason::Canceled)).await;
        assert_eq!(
            next_request(&mut run).await,
            (
                2,
                request::Kind::Finish(Finish {
                    completion: Some(finish::Completion::End(FinishEnd::HostTerminated.into())),
                })
            )
        );
        run.send(ended()).await;
        assert_eq!(next_room(&mut env1.call).await, Some(2));
        env1.finish().await;
    };

    let cap_case = async {
        let mut run = started(&mut env2.coral, cap_pkg, None).await;
        assert!(matches!(
            next_request(&mut run).await,
            (1, request::Kind::Emit(_))
        ));
        assert_eq!(next(&mut parked, "request 2 parks on Applied cap").await, 2);
        run.send(terminate(TerminateReason::Canceled)).await;
        assert_eq!(
            next_request(&mut run).await,
            (
                2,
                request::Kind::Finish(Finish {
                    completion: Some(finish::Completion::End(FinishEnd::HostTerminated.into())),
                })
            )
        );
        run.send(ended()).await;
        assert_eq!(next_room(&mut env2.call).await, Some(2));
        env2.finish().await;
    };

    tokio::join!(invoke_case, cap_case);
}

#[tokio::test]
async fn a_run_that_never_starts_finishes_as_request_one() {
    let (mut env1, mut env2, valid_pkg) = tokio::join!(
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        compile_async("coral.emit('ran');"),
    );
    let bad_script = package("function (", &valid_pkg.source_map);

    // Case 1: unparseable JS script -> Finish(Failure(_)) as request 1, no Loaded
    let unparseable = async {
        env1.coral.take("run-1", "claim-1");
        let mut run = env1.coral.next_run().await;
        run.send(run_response::Message::Package(bad_script)).await;
        let (number, kind) = next_request(&mut run).await;
        assert_eq!(number, 1);
        assert!(
            matches!(
                kind,
                request::Kind::Finish(Finish {
                    completion: Some(finish::Completion::Failure(_))
                })
            ),
            "expected Finish(Failure), got {kind:?}"
        );
        run.send(ended()).await;
        assert_eq!(next_room(&mut env1.call).await, Some(2));
        env1.finish().await;
    };

    // Case 2: Terminate after Loaded (before Started) -> HostTerminated as request 1
    let terminated = async {
        let mut run = loaded(&mut env2.coral, "run-2", valid_pkg).await;
        run.send(terminate(TerminateReason::Canceled)).await;
        assert_eq!(
            next_request(&mut run).await,
            (
                1,
                request::Kind::Finish(Finish {
                    completion: Some(finish::Completion::End(FinishEnd::HostTerminated.into())),
                })
            )
        );
        run.send(ended()).await;
        assert_eq!(next_room(&mut env2.call).await, Some(2));
        env2.finish().await;
    };

    tokio::join!(unparseable, terminated);
}

#[tokio::test]
async fn a_panicked_stream_task_stops_its_program() {
    let runs = Arc::new(Runs::default());
    let held = HeldRun::take(&runs);
    let isolates = Isolates::new(RunLimits::default(), 1);
    let (outbound, mut requests) = mpsc::unbounded_channel();
    let Program { host, stopped, .. } = load(
        compile_async(WAITS).await,
        outbound,
        &isolates,
        held.unit,
        &RunId::new("run-1"),
        held.stream,
    )
    .expect("package loads");

    assert_eq!(
        next(&mut requests, "Loaded").await.message,
        Some(run_request::Message::Loaded(Loaded {}))
    );

    let panicked = tokio::spawn(async move {
        let _host = host;
        panic!("stream task panicked");
    });
    assert!(panicked.await.expect_err("task panicked").is_panic());

    let stream = tokio::time::timeout(Duration::from_secs(10), stopped)
        .await
        .expect("stopped resolves")
        .expect("watch_stop did not panic");
    drop(stream);

    let mut holding = runs.holding.subscribe();
    tokio::time::timeout(Duration::from_secs(10), holding.wait_for(|h| h.held() == 0))
        .await
        .expect("held units drop to 0")
        .expect("holding watch open");
}

#[tokio::test]
async fn a_package_that_breaks_the_protocol_closes_the_stream() {
    let logs = ExportCapture::default();
    let _subscriber = tracing::subscriber::set_default(logs.log_subscriber());

    let (env0, env1, env2, env3, env4, mut env_ok, loadable) = tokio::join!(
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        compile_async("return 1;"),
    );

    let with_trace = |suffix: &str| {
        let trace_id = format!("4bf92f3577b34da6a3ce929d0e0e{suffix}");
        let mut pkg = loadable.clone();
        pkg.traceparent = format!("00-{trace_id}-00f067aa0ba902b7-01");
        (trace_id, pkg)
    };

    let (t0, mut bad_sha) = with_trace("0001");
    if let Some(first) = bad_sha.sha256.first_mut() {
        *first ^= 0xff;
    }

    let (t1, mut bad_map) = with_trace("0002");
    bad_map.source_map = "not a source map".to_owned();
    bad_map.sha256 = package_sha256(&bad_map.script, &bad_map.source_map).to_vec();

    let (t2, mut missing_limits) = with_trace("0003");
    missing_limits.value_limits = None;

    let (t3, mut zero_host) = with_trace("0004");
    zero_host
        .value_limits
        .as_mut()
        .expect("value limits")
        .host_bytes = 0;

    let (t4, mut bad_level) = with_trace("0005");
    bad_level.protocol_level = PROTOCOL_LEVEL + 2;

    let (_, control_pkg) = with_trace("0006");

    let check_broken = |mut env: Linked, index: usize, broken: RunPackage, trace_id: String| {
        let logs = logs.clone();
        async move {
            env.coral.take(&format!("run-{index}"), "claim-1");
            let mut run = env.coral.next_run().await;
            run.send(run_response::Message::Package(broken)).await;
            assert_eq!(run.next().await, None, "case {index} closes stream");
            assert_eq!(next_room(&mut env.call).await, Some(2));
            let records: Vec<_> = logs
                .log_records_with("closing the Run stream")
                .into_iter()
                .filter(|record| record.contains(&trace_id))
                .collect();
            assert_eq!(records.len(), 1, "case {index} warning: {records:?}");
            env.finish().await;
        }
    };

    let control = async {
        let run = loaded(&mut env_ok.coral, "run-control", control_pkg).await;
        run.send(ended()).await;
        assert_eq!(next_room(&mut env_ok.call).await, Some(2));
        env_ok.finish().await;
    };

    tokio::join!(
        check_broken(env0, 0, bad_sha, t0),
        check_broken(env1, 1, bad_map, t1),
        check_broken(env2, 2, missing_limits, t2),
        check_broken(env3, 3, zero_host, t3),
        check_broken(env4, 4, bad_level, t4),
        control,
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_spent_cpu_budget_finishes_with_the_cpu_end() {
    let (mut env, pkg) = tokio::join!(linked(APPLIED_CAP_BYTES), compile_async("while (true) {}"));
    let mut run = started(&mut env.coral, pkg, Some(30)).await;
    assert_eq!(
        next_request(&mut run).await,
        (
            1,
            request::Kind::Finish(Finish {
                completion: Some(finish::Completion::End(FinishEnd::CpuBudget.into())),
            })
        )
    );
    run.send(committed(1)).await;
    run.send(ended()).await;
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn a_lost_stream_reopens_and_resends_what_is_above_the_watermark_once() {
    const SOURCE: &str = r#"
await coral.providers.tracker.issues.get({ id: 1 });
coral.emit("between");
return await coral.providers.tracker.issues.get({ id: 2 });
"#;
    let (mut env, pkg) = tokio::join!(linked(APPLIED_CAP_BYTES), compile_async(SOURCE));
    let mut run = started(&mut env.coral, pkg, None).await;

    assert!(matches!(
        next_request(&mut run).await,
        (1, request::Kind::Invoke(_))
    ));
    run.send(result_json(1, 0, "null")).await;
    assert!(matches!(
        next_request(&mut run).await,
        (2, request::Kind::Emit(_))
    ));
    assert!(matches!(
        next_request(&mut run).await,
        (3, request::Kind::Invoke(_))
    ));

    run.fail(Status::unavailable("lost")).await;

    let mut reopened = env.coral.next_run().await;
    assert_eq!(
        reopened.open.awaited,
        vec![Awaited {
            number: 3,
            perform: 0
        }]
    );
    reopened.send(committed(1)).await;

    assert!(matches!(
        next_request(&mut reopened).await,
        (2, request::Kind::Emit(_))
    ));
    assert!(matches!(
        next_request(&mut reopened).await,
        (3, request::Kind::Invoke(_))
    ));

    // Repeat answer for committed Invoke 1 keeps the stream open.
    reopened.send(result_json(1, 0, "null")).await;
    reopened.send(result_json(3, 6, "\"done\"")).await;

    assert_eq!(
        next_request(&mut reopened).await,
        (
            4,
            request::Kind::Finish(Finish {
                completion: Some(finish::Completion::ValueJson("\"done\"".to_owned())),
            })
        )
    );

    // Clean drop -> immediate reopen with empty awaited.
    drop(reopened);
    let mut moved = env.coral.next_run().await;
    assert_eq!(moved.open.awaited, []);
    moved.send(committed(2)).await;

    assert!(matches!(
        next_request(&mut moved).await,
        (3, request::Kind::Invoke(_))
    ));
    assert_eq!(
        next_request(&mut moved).await,
        (
            4,
            request::Kind::Finish(Finish {
                completion: Some(finish::Completion::ValueJson("\"done\"".to_owned())),
            })
        )
    );

    moved.send(committed(4)).await;
    moved.send(ended()).await;
    assert_eq!(moved.next().await, None);
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn a_reopen_names_a_waiting_complete_with_its_perform() {
    const TOOLS: &[(&[&str], &str, &str)] = &[(
        &["notes", "title"],
        "export default async function title() { const i = await coral.providers.tracker.issues.get({}); return i.title; }",
        "tool-7",
    )];
    let (mut env, pkg) = tokio::join!(
        linked(APPLIED_CAP_BYTES),
        compile_linked_async("return await coral.private.notes.title({});", TOOLS),
    );
    let mut run = started(&mut env.coral, pkg, None).await;

    assert!(matches!(
        next_request(&mut run).await,
        (1, request::Kind::Perform(_))
    ));
    run.send(permitted(1)).await;

    assert!(matches!(
        next_request(&mut run).await,
        (2, request::Kind::Invoke(_))
    ));
    run.send(result_json(2, 14, r#"{"title":"hi"}"#)).await;

    assert!(matches!(
        next_request(&mut run).await,
        (3, request::Kind::Complete(Complete { perform: 1, .. }))
    ));

    run.fail(Status::unavailable("lost")).await;
    let reopened = env.coral.next_run().await;
    assert_eq!(
        reopened.open.awaited,
        vec![Awaited {
            number: 3,
            perform: 1
        }]
    );

    reopened.send(ended()).await;
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn a_reopen_skips_the_load_by_the_digest() {
    let (mut env, original) = tokio::join!(
        linked(APPLIED_CAP_BYTES),
        compile_async("coral.emit('ran'); return 1;"),
    );
    let run = loaded(&mut env.coral, "run-1", original.clone()).await;

    drop(run);
    let mut reopened = env.coral.next_run().await;
    let different_script = RunPackage {
        script: "return 2;".to_owned(),
        ..original
    };
    reopened
        .send(run_response::Message::Package(different_script))
        .await;
    assert_eq!(
        reopened.next().await,
        Some(run_request::Message::Loaded(Loaded {}))
    );

    start(&reopened, 60_000, None).await;
    assert!(matches!(
        next_request(&mut reopened).await,
        (1, request::Kind::Emit(Emit { ref value_json, .. })) if value_json == "\"ran\""
    ));
    assert_eq!(
        next_request(&mut reopened).await,
        (
            2,
            request::Kind::Finish(Finish {
                completion: Some(finish::Completion::ValueJson("1".to_owned())),
            })
        )
    );
    reopened.send(ended()).await;
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn a_started_lost_with_its_stream_arrives_on_the_reopen() {
    let (mut env, pkg) = tokio::join!(linked(APPLIED_CAP_BYTES), compile_async(WAITS));
    let run = loaded(&mut env.coral, "run-1", pkg).await;
    run.fail(Status::unavailable("lost before started")).await;

    let mut reopened = env.coral.next_run().await;
    reopened.send(committed(0)).await;
    let begun = Instant::now();
    start(&reopened, 30, None).await;
    // Repeat Started neither resets the deadline nor closes the stream.
    start(&reopened, 60_000, None).await;

    let mut finished = false;
    for _ in 0..2 {
        match next_request(&mut reopened).await {
            (_, request::Kind::Invoke(_)) => {}
            (
                _,
                request::Kind::Finish(Finish {
                    completion: Some(finish::Completion::End(end)),
                }),
            ) if end == i32::from(FinishEnd::DeadlineReached) => {
                finished = true;
                break;
            }
            other => panic!("unexpected request: {other:?}"),
        }
    }
    assert!(finished, "expected DeadlineReached");
    assert!(
        begun.elapsed() < Duration::from_secs(5),
        "repeat Started must not extend deadline"
    );

    reopened.send(ended()).await;
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn a_reopen_answered_by_ended_or_a_wrong_package_ends_the_program() {
    let (mut env1, mut env2, mut env3, pkg) = tokio::join!(
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        linked(APPLIED_CAP_BYTES),
        compile_async(WAITS),
    );
    let mut wrong_sha = pkg.clone();
    if let Some(first) = wrong_sha.sha256.first_mut() {
        *first ^= 0xff;
    }

    // 1. Ended after started
    let case_ended = async {
        let mut run = started(&mut env1.coral, pkg.clone(), None).await;
        assert!(matches!(
            next_request(&mut run).await,
            (1, request::Kind::Invoke(_))
        ));
        drop(run);
        let mut reopened = env1.coral.next_run().await;
        reopened.send(ended()).await;
        assert_eq!(reopened.next().await, None);
        assert_eq!(next_room(&mut env1.call).await, Some(2));
        env1.finish().await;
    };

    // 2. Package after started
    let case_pkg_after_start = async {
        let mut run = started(&mut env2.coral, pkg.clone(), None).await;
        assert!(matches!(
            next_request(&mut run).await,
            (1, request::Kind::Invoke(_))
        ));
        drop(run);
        let mut reopened = env2.coral.next_run().await;
        reopened
            .send(run_response::Message::Package(pkg.clone()))
            .await;
        assert_eq!(reopened.next().await, None);
        assert_eq!(next_room(&mut env2.call).await, Some(2));
        env2.finish().await;
    };

    // 3. Wrong-sha256 Package before started
    let case_wrong_sha = async {
        let run = loaded(&mut env3.coral, "run-3", pkg.clone()).await;
        drop(run);
        let mut reopened = env3.coral.next_run().await;
        reopened
            .send(run_response::Message::Package(wrong_sha))
            .await;
        assert_eq!(reopened.next().await, None);
        assert_eq!(next_room(&mut env3.call).await, Some(2));
        env3.finish().await;
    };

    tokio::join!(case_ended, case_pkg_after_start, case_wrong_sha);
}

#[tokio::test]
async fn a_lost_run_redials_with_the_backoff_and_ends_at_its_deadline() {
    let (mut env, pkg) = tokio::join!(linked(APPLIED_CAP_BYTES), compile_async(WAITS));
    let mut run = loaded(&mut env.coral, "run-1", pkg).await;
    let deadline = Duration::from_millis(250);
    let past = deadline + Duration::from_millis(80);
    let begun = Instant::now();
    start(&run, 250, None).await;

    assert!(matches!(
        next_request(&mut run).await,
        (1, request::Kind::Invoke(_))
    ));
    run.fail(Status::unavailable("lost")).await;

    let mut times = Vec::new();
    let mut reopened = loop {
        let attempt = env.coral.next_run().await;
        times.push(attempt.at);
        if times.len() >= 3 && begun.elapsed() > past {
            break attempt;
        }
        attempt.fail(Status::unavailable("still down")).await;
    };

    for (pair, min_ms) in times.windows(2).zip([100_u64, 200]) {
        let [prev, next_at] = pair else {
            unreachable!("windows of size 2");
        };
        let gap = next_at.saturating_duration_since(*prev);
        let floor = Duration::from_millis(min_ms);
        assert!(
            gap >= floor,
            "reopen gap {gap:?} was below backoff floor {floor:?}"
        );
    }

    reopened.send(committed(0)).await;
    let finish_number = loop {
        match next_request(&mut reopened).await {
            (1, request::Kind::Invoke(_)) => {}
            (
                number,
                request::Kind::Finish(Finish {
                    completion: Some(finish::Completion::End(end)),
                }),
            ) if end == i32::from(FinishEnd::DeadlineReached) => break number,
            other => panic!("unexpected resent request: {other:?}"),
        }
    };
    reopened.send(committed(finish_number)).await;
    reopened.send(ended()).await;
    assert_eq!(reopened.next().await, None);
    assert_eq!(next_room(&mut env.call).await, Some(2));
    env.finish().await;
}

#[tokio::test]
async fn a_lost_run_keeps_running_up_to_a_cap_then_waits() {
    async fn check(
        mut env: Linked,
        mut parked: mpsc::UnboundedReceiver<u64>,
        pkg: RunPackage,
        parks_at: u64,
    ) {
        let run = loaded(&mut env.coral, "run-1", pkg).await;
        start(&run, 60_000, None).await;
        run.fail(Status::unavailable("lost")).await;

        assert_eq!(
            next(&mut parked, "request parks while stream is lost").await,
            parks_at
        );

        let mut reopened = env.coral.next_run().await;
        reopened.send(committed(0)).await;
        for expected in 1..parks_at {
            let (number, kind) = next_request(&mut reopened).await;
            assert_eq!(number, expected);
            assert!(matches!(kind, request::Kind::Emit(_)));
        }

        reopened.send(committed(parks_at - 1)).await;
        let (number, kind) = next_request(&mut reopened).await;
        assert_eq!(number, parks_at);
        assert!(matches!(kind, request::Kind::Log(_)));

        let (finish_num, finish_kind) = next_request(&mut reopened).await;
        assert_eq!(finish_num, parks_at + 1);
        assert!(matches!(finish_kind, request::Kind::Finish(_)));

        reopened.send(ended()).await;
        assert_eq!(next_room(&mut env.call).await, Some(2));
        env.finish().await;
    }

    let (on_parked_a, parked_a) = mpsc::unbounded_channel();
    let (on_parked_h, parked_h) = mpsc::unbounded_channel();
    let limits_a = RunLimits {
        applied_cap_bytes: 8,
        on_parked: Some(Box::leak(Box::new(on_parked_a))),
        ..RunLimits::default()
    };
    let limits_h = RunLimits {
        held_cap: 2,
        on_parked: Some(Box::leak(Box::new(on_parked_h))),
        ..RunLimits::default()
    };
    let (env_a, env_h, applied_pkg, held_pkg) = tokio::join!(
        linked_with(limits_a, 2),
        linked_with(limits_h, 2),
        compile_async("coral.emit('123456789'); console.log('parked'); return 1;"),
        compile_async("coral.emit('a'); coral.emit('b'); console.log('parked'); return 1;"),
    );

    tokio::join!(
        check(env_a, parked_a, applied_pkg, 2),
        check(env_h, parked_h, held_pkg, 3),
    );
}

#[tokio::test]
async fn an_isolate_that_misses_its_stop_retires_the_run_executor() {
    #[expect(
        clippy::await_holding_lock,
        reason = "intentionally holds the test stall lock across awaits while the Run Executor retires"
    )]
    async fn check(
        mut env: Linked,
        stall: &'static RwLock<()>,
        waits: RunPackage,
        with_another_run: bool,
    ) {
        let stalled = stall.write().expect("hold stall lock");
        let mut stuck = started(&mut env.coral, waits.clone(), None).await;
        assert!(matches!(
            next_request(&mut stuck).await,
            (1, request::Kind::Invoke(_))
        ));

        let other = if with_another_run {
            let mut run = loaded(&mut env.coral, "run-2", waits).await;
            start(&run, 60_000, None).await;
            assert!(matches!(
                next_request(&mut run).await,
                (1, request::Kind::Invoke(_))
            ));
            Some(run)
        } else {
            None
        };

        stuck.send(terminate(TerminateReason::Canceled)).await;
        assert_eq!(next_room(&mut env.call).await, Some(0));

        if let Some(mut other) = other {
            assert!(
                !env.task.as_ref().expect("task").is_finished(),
                "executor stays alive until the other Run finishes"
            );
            other.send(result_json(1, 2, "42")).await;
            assert_eq!(
                next_request(&mut other).await,
                (
                    2,
                    request::Kind::Finish(Finish {
                        completion: Some(finish::Completion::ValueJson("42".to_owned())),
                    })
                )
            );
            other.send(committed(2)).await;
            other.send(ended()).await;
        }

        // Executor retires cleanly even while the stuck isolate still waits on `stall`.
        let task = env.task.take().expect("task");
        retired(task).await;
        drop(stalled);
    }

    let stall_a: &'static RwLock<()> = Box::leak(Box::new(RwLock::new(())));
    let stall_b: &'static RwLock<()> = Box::leak(Box::new(RwLock::new(())));
    let limits_a = RunLimits {
        stop_grace: Duration::from_millis(30),
        stall: Some(stall_a),
        ..RunLimits::default()
    };
    let limits_b = RunLimits {
        stop_grace: Duration::from_millis(30),
        stall: Some(stall_b),
        ..RunLimits::default()
    };
    let (env_a, env_b, waits) = tokio::join!(
        linked_with(limits_a, 2),
        linked_with(limits_b, 2),
        compile_async(WAITS),
    );
    tokio::join!(
        check(env_a, stall_a, waits.clone(), false),
        check(env_b, stall_b, waits, true),
    );
}

#[tokio::test]
async fn a_load_takes_the_warm_isolate_when_more_than_one_run_is_held() {
    async fn check(
        mut env: Linked,
        mut events: mpsc::UnboundedReceiver<IsolateEvent>,
        pkg: RunPackage,
        room: u32,
        keeps_warm: bool,
    ) {
        let mut warm = if keeps_warm {
            let IsolateEvent::Started(thread) = next(&mut events, "warm isolate starts").await
            else {
                panic!("expected warm isolate Started event");
            };
            assert!(
                events.try_recv().is_err(),
                "only one warm isolate starts before any Run"
            );
            Some(thread)
        } else {
            assert!(
                events.try_recv().is_err(),
                "no warm isolate starts when room == 1"
            );
            None
        };

        let mut runs = Vec::new();
        for index in 0..room {
            let run = loaded(&mut env.coral, &format!("run-{index}"), pkg.clone()).await;
            let IsolateEvent::Started(started_thread) =
                next(&mut events, "isolate thread starts on load").await
            else {
                panic!("expected Started event on load");
            };
            let IsolateEvent::Took(took_thread) =
                next(&mut events, "isolate thread takes Run").await
            else {
                panic!("expected Took event on load");
            };
            if let Some(previous_warm) = warm {
                assert_ne!(
                    started_thread, previous_warm,
                    "replacement thread differs from taken warm thread"
                );
                assert_eq!(
                    took_thread, previous_warm,
                    "Run takes the warm isolate thread"
                );
                warm = Some(started_thread);
            } else {
                assert_eq!(
                    took_thread, started_thread,
                    "room == 1 Run takes its own newly started thread"
                );
            }
            runs.push(run);
        }

        for run in runs {
            run.send(ended()).await;
        }
        env.finish().await;
    }

    let (on_isolate_1, events_1) = mpsc::unbounded_channel();
    let (on_isolate_2, events_2) = mpsc::unbounded_channel();
    let limits_1 = RunLimits {
        on_isolate: Some(Box::leak(Box::new(on_isolate_1))),
        ..RunLimits::default()
    };
    let limits_2 = RunLimits {
        on_isolate: Some(Box::leak(Box::new(on_isolate_2))),
        ..RunLimits::default()
    };
    let (env_1, env_2, pkg) = tokio::join!(
        linked_with(limits_1, 1),
        linked_with(limits_2, 2),
        compile_async("return 1;"),
    );

    tokio::join!(
        check(env_1, events_1, pkg.clone(), 1, false),
        check(env_2, events_2, pkg, 2, true),
    );
}

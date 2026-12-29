use std::sync::Arc;

use coral_run::{ProgramSource, RunModule, RunSubmission, RunTimeout, RuntimeLimits};
use coral_search::UniversalSearchModule;
use coral_task::{TaskCommands, TaskModule};
use coral_test_support::TestDatabase;
use coral_workspace::{
    AuthenticatedPrincipal, ChangeContext, OrganizationModule, TraceId, WorkspaceDisplayName,
    WorkspaceModule, local_organization_owner,
};

use super::*;
use serde_json::{Value, json};

/// A Run Module over `database`. Nothing takes its Runs: an accepted Run
/// waits for a take, and none of these tests runs a Program.
fn run_module(database: &Arc<coral_db::Database>, workspaces: &WorkspaceModule) -> RunModule {
    RunModule::with_compiler_client(
        coral_run::RunOutbound::new(coral_outbound::DestinationPolicy::default()),
        database.clone(),
        workspaces.clone(),
        coral_provider::ProviderModule::with_running_catalog(
            coral_outbound::DestinationPolicy::default(),
            database.clone(),
            workspaces.clone(),
        ),
        RuntimeLimits::default()
            .with_compilation_timeout(coral_test_support::TEST_COMPILATION_TIMEOUT),
        coral_run_executor::testing::LazyTestCompiler::client(),
        coral_run::CoralInstanceId::generate(),
    )
    .unwrap()
}

/// `principal`'s MCP server on `workspace`, over the real modules.
fn server_on(
    database: &Arc<coral_db::Database>,
    workspaces: WorkspaceModule,
    runs: RunModule,
    principal: AuthenticatedPrincipal,
    workspace: WorkspaceId,
) -> McpServer {
    let tasks = TaskModule::new(database.clone(), workspaces.clone());
    let search = UniversalSearchModule::new(database.clone(), workspaces.clone());
    let commands = TaskCommands::new(tasks.clone(), runs.clone());
    McpServer::new(
        crate::McpModules::new(
            workspaces,
            tasks,
            commands,
            runs,
            search,
            crate::HumanInterfaceUrl::parse("https://reef.example.test").unwrap(),
        ),
        McpCaller::new(
            principal,
            workspace,
            coral_db::Clock::now(&coral_db::SystemClock),
        ),
    )
}

/// The local owner's MCP server on a new Workspace.
async fn workspace_server() -> (TestDatabase, McpServer) {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let user = local_organization_owner();
    let change = ChangeContext::new(
        user.clone(),
        coral_db::UnixNanos::new(1),
        TraceId::current_or_new(),
    );
    OrganizationModule::new(database.clone())
        .provision_login(&change)
        .await
        .unwrap();
    let workspaces = WorkspaceModule::new(database.clone());
    let workspace = workspaces
        .create(&change, WorkspaceDisplayName::parse("MCP waits").unwrap())
        .await
        .unwrap();
    let actor = AuthenticatedPrincipal::user(user);
    let runs = run_module(&database, &workspaces);
    let server = server_on(&database, workspaces, runs, actor, workspace.id().clone());
    (fixture, server)
}

async fn accepted_unlaunched_run() -> (TestDatabase, McpServer, RunId) {
    let (fixture, server) = workspace_server().await;
    let runs = &server.modules.runs;
    // Commit acceptance without launching execution. There can be no authored output,
    // human actions, or terminal transition to wake the observation early.
    let prepared = runs
        .prepare(
            server.caller.principal(),
            server.caller.workspace_id(),
            RunSubmission::new(
                ProgramSource::parse("return 1;").unwrap(),
                RunTimeout::from_millis(60_000).unwrap(),
            ),
        )
        .await
        .unwrap();
    let database = fixture.database();
    let mut transaction = database.begin().await.unwrap();
    let staged = runs
        .accept_in_transaction(&mut transaction, prepared)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let run_id = staged.run_id().clone();
    (fixture, server, run_id)
}

// Catches: a caller that lost the Workspace being served the tools without
// namespaces, as when the lookup only failed, instead of the denial every
// later call of its repeats.
#[tokio::test]
async fn a_caller_that_lost_the_workspace_is_refused_the_tool_list() {
    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let user = local_organization_owner();
    OrganizationModule::new(database.clone())
        .provision_login(&ChangeContext::new(
            user.clone(),
            coral_db::UnixNanos::new(1),
            TraceId::current_or_new(),
        ))
        .await
        .unwrap();
    let workspaces = WorkspaceModule::new(database.clone());
    let runs = run_module(&database, &workspaces);
    // No Workspace has this id, as after the caller's one is gone.
    let gone = WorkspaceId::parse("6f1d2c3b-5e4a-4d7c-9b8a-0123456789ab").unwrap();
    let server = server_on(
        &database,
        workspaces,
        runs,
        AuthenticatedPrincipal::user(user),
        gone,
    );
    let Err(denied) = server.listed_tools().await else {
        panic!("a caller that lost the Workspace gets no tools")
    };
    assert_eq!(denied.code, rmcp::model::ErrorCode::INVALID_REQUEST);
    assert_eq!(denied.message, "Permission was denied");
}

/// Calls `wait` on `run_id` and returns its structured update.
async fn wait(server: &McpServer, run_id: &RunId, wait_ms: Option<Value>) -> Value {
    let mut arguments = json!({"run_id": run_id.to_string()});
    if let Some(wait_ms) = wait_ms {
        arguments
            .as_object_mut()
            .unwrap()
            .insert("wait_ms".into(), wait_ms);
    }
    let request =
        CallToolRequestParams::new("wait").with_arguments(arguments.as_object().unwrap().clone());
    let Ok(CallToolResponse::Complete(result)) = server.dispatch(request, None).await else {
        panic!("wait completes")
    };
    assert_ne!(result.is_error, Some(true));
    result.structured_content.unwrap()
}

/// `RunModule::observe` owns waiting; this covers how `wait_ms` selects it.
#[tokio::test]
async fn omitted_null_and_zero_wait_observe_immediately_but_positive_wait_waits() {
    const POSITIVE_WAIT_MS: u64 = 200;
    let (_fixture, server, run_id) = accepted_unlaunched_run().await;

    // Freeze virtual time: real database I/O still completes, but a handler
    // that waits on a timer never finishes, and nextest times it out. The
    // spinner stops Tokio from auto-advancing the paused clock during that I/O.
    tokio::time::pause();
    let keep_time_frozen = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    let mut updates = Vec::new();
    for wait_ms in [None, Some(Value::Null), Some(json!(0))] {
        updates.push(wait(&server, &run_id, wait_ms).await);
    }
    keep_time_frozen.abort();
    tokio::time::resume();

    // Nothing changes this Run, so only the deadline ends a positive wait.
    // Load can only delay the reply, so this lower bound cannot flake.
    let started = tokio::time::Instant::now();
    updates.push(wait(&server, &run_id, Some(json!(POSITIVE_WAIT_MS))).await);
    assert!(
        started.elapsed() >= Duration::from_millis(POSITIVE_WAIT_MS),
        "positive wait must not read immediately"
    );

    let first = updates.first().unwrap();
    assert_eq!(first.get("state"), Some(&json!("running")));
    assert_eq!(first.get("events"), Some(&json!([])));
    for update in &updates {
        assert_eq!(
            update, first,
            "observation does not change Run state or consume output"
        );
    }
}

/// Calls `tool` and returns its structured result, or its failure's code.
async fn call(
    server: &McpServer,
    tool: &'static str,
    arguments: &Value,
) -> Result<Value, &'static str> {
    let request =
        CallToolRequestParams::new(tool).with_arguments(arguments.as_object().unwrap().clone());
    match server.dispatch(request, None).await {
        Ok(CallToolResponse::Complete(result)) => {
            assert_ne!(result.is_error, Some(true));
            Ok(result.structured_content.unwrap())
        }
        Ok(_) => panic!("{tool} completes"),
        Err(super::ToolCallError::Protocol(error)) => panic!("{tool} was refused: {error:?}"),
        Err(super::ToolCallError::Tool(failure)) => Err(failure.code()),
    }
}

// Catches: an `exec` whose first observation fails answering with a failure
// that names neither the Run it accepted nor the Task it started. The caller
// can then neither read nor cancel that Run, and its retry with `goal` runs
// the Program again in a second Task.
#[tokio::test]
async fn exec_reports_the_run_it_accepted_when_its_first_observation_fails() {
    use tracing_subscriber::layer::SubscriberExt as _;

    // A Program that never ends: an observation reads a running Run's pending
    // approvals, and skips them once the Run has ended.
    const PROGRAM: &str = "while (true) {}";
    const WARNING: &str = "failed to observe the Run that exec accepted";
    // For the whole process: `set_default` misses a callsite another test's
    // thread registered first. No other test here asserts on logs.
    let exported = coral_telemetry::testing::ExportCapture::default();
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(exported.log_layer()),
    )
    .unwrap();
    let (fixture, server) = workspace_server().await;
    // Acceptance and a Program that calls no Tool never read an approval, so
    // this fails only the observation.
    fixture
        .execute_fixture_sql("ALTER TABLE invocation_approvals RENAME TO approvals_away")
        .await
        .unwrap();
    let started = call(
        &server,
        "exec",
        &json!({"goal": "Loop", "intent": "Start it", "program": PROGRAM}),
    )
    .await
    .unwrap();
    let task_id = started.get("task_id").and_then(Value::as_str);
    assert!(task_id.is_some(), "the call names the Task it started");
    let continued = call(
        &server,
        "exec",
        &json!({"task_id": task_id, "intent": "Start it again", "program": PROGRAM}),
    )
    .await
    .unwrap();
    assert_eq!(continued.get("task_id"), None);
    assert_ne!(started.get("run_id"), continued.get("run_id"));
    let runs = [&started, &continued].map(|accepted| json!({"run_id": accepted["run_id"]}));
    // The fault is in force: an observation of each Run fails. Without it,
    // `exec` reports a running Run whether or not it keeps the Run's id.
    for (accepted, run) in [&started, &continued].into_iter().zip(&runs) {
        assert_eq!(accepted.get("state"), Some(&json!("running")));
        assert_eq!(call(&server, "wait", run).await, Err("internal_error"));
    }
    fixture
        .execute_fixture_sql("ALTER TABLE approvals_away RENAME TO invocation_approvals")
        .await
        .unwrap();

    // Each `exec` logged the Run it could not observe, the Task it started,
    // and the kind of the error, not the code its caller would have read.
    let warnings = exported.log_records();
    let warning = |run: &Value| {
        let run_id = run["run_id"].as_str().unwrap();
        warnings
            .iter()
            .find(|record| record.contains(WARNING) && record.contains(run_id))
            .unwrap_or_else(|| panic!("no warning names Run {run_id}"))
    };
    let [first, second] = runs.each_ref().map(warning);
    assert!(first.contains(task_id.unwrap()), "{first}");
    assert!(!second.contains("coral.task.id"), "{second}");
    for record in [first, second] {
        assert!(record.contains("\"database\""), "{record}");
    }

    for run in &runs {
        // The caller reads the Run with the `run_id` the call reported.
        let observed = call(&server, "wait", run).await.unwrap();
        assert_eq!(observed.get("run_id"), run.get("run_id"));
        assert_eq!(observed.get("state"), Some(&json!("running")));
        // Nothing else ends the Program before the Run's deadline.
        while call(&server, "cancel", run).await == Err("run_request_not_yet_recorded") {}
        let run_id = RunId::parse(run["run_id"].as_str().unwrap()).unwrap();
        let ended = loop {
            let update = wait(&server, &run_id, Some(json!(arguments::MAX_WAIT_MS))).await;
            if update.get("state") != Some(&json!("running")) {
                break update;
            }
        };
        assert_eq!(ended.get("state"), Some(&json!("canceled")));
    }
}

/// A fault no decoder accepts, for a variant that wraps a JSON error.
fn json_fault() -> serde_json::Error {
    serde_json::from_str::<Value>("{").unwrap_err()
}

/// Each Run Module error with the code its tool failure reports.
/// `Upstream` is absent: this crate cannot build its error.
fn run_error_codes() -> Vec<(coral_run::Error, &'static str)> {
    use coral_run::Error;
    let internal = "internal_error";
    vec![
        (Error::InvalidInput("bad".into()), "invalid_input"),
        (Error::RunNotFound, "run_not_found"),
        (Error::ApprovalNotFound, "approval_not_found"),
        (
            Error::ProgramAdmission("bad".into()),
            "program_admission_failed",
        ),
        (
            Error::Tools(coral_tools::Error::PrivateToolExists),
            "private_tool_exists",
        ),
        (
            Error::Tools(coral_tools::Error::CompilerWorkerStopped),
            internal,
        ),
        (Error::PermissionDenied("denied"), "permission_denied"),
        (Error::CompilationTimedOut, "program_compilation_timed_out"),
        (Error::CompilerBusy, "program_compiler_busy"),
        (Error::CompilerUnavailable, "program_compiler_unavailable"),
        (
            Error::PackageTooLarge {
                component: "source",
                maximum_bytes: 1,
            },
            "program_package_too_large",
        ),
        (Error::ProgramRuntimeUnavailable("bad".into()), internal),
        (Error::ProgramWorkerStopped, internal),
        (Error::IdentifierIssuance("bad".into()), internal),
        (Error::ProgramValueTooLarge, "program_value_too_large"),
        (Error::InvalidProgramValue, internal),
        (Error::ProgramValueJson(json_fault()), internal),
        (
            Error::InvocationRejected(coral_run::CoralFailure::ToolNotFound.into()),
            "invocation_rejected",
        ),
        (Error::InvocationPersistence("bad".into()), internal),
        (Error::RunEventPersistence("bad".into()), internal),
        (Error::ClaimMismatch, internal),
        (Error::HeadMismatch, internal),
        (Error::RunEnded, internal),
        // A Run stream's loop that stopped before answering and a request
        // not yet recorded are retryable, not internal errors.
        (Error::OwnerLost, "run_owner_lost"),
        (
            Error::RunRequestNotYetRecorded,
            "run_request_not_yet_recorded",
        ),
        (Error::ShuttingDown, "shutting_down"),
        (
            Error::ExecutionsPaused {
                reason: coral_cloud::ExecutionsPausedReason::PaymentRequired,
                billing_url: "https://acme.withcoral.cloud/organization/billing".into(),
            },
            "executions_paused",
        ),
        (Error::ProgramHostTerminated, internal),
        (
            Error::Provider(coral_provider::Error::ConsentDestinationRejected),
            internal,
        ),
        (Error::Policy(coral_policy::Error::ToolNotFound), internal),
        (
            Error::Workspace(coral_workspace::Error::InvalidInput("bad".into())),
            "invalid_input",
        ),
        (
            Error::Workspace(coral_workspace::Error::WorkspaceArchived),
            "workspace_archived",
        ),
        (
            Error::Workspace(coral_workspace::Error::EtagMismatch),
            internal,
        ),
        (Error::CorruptData("bad".into()), internal),
        (Error::Database(coral_db::Error::WriterBusy), internal),
    ]
}

/// Each authored Tool error with the code its tool failure reports.
fn tools_error_codes() -> Vec<(coral_tools::Error, &'static str)> {
    use coral_catalog::AuthoredToolKind::{Private, Shared};
    use coral_tools::Error;
    let internal = "internal_error";
    vec![
        (Error::InvalidInput("bad".into()), "invalid_input"),
        (Error::NotFound(Shared), "shared_tool_not_found"),
        (Error::PrivateToolExists, "private_tool_exists"),
        (
            Error::RevisionConflict {
                kind: Private,
                current: 1,
            },
            "private_tool_revision_conflict",
        ),
        (
            Error::Admission(Shared, "bad".into()),
            "shared_tool_admission_failed",
        ),
        (
            Error::SharedToolSourceUnreadable,
            "shared_tool_source_unreadable",
        ),
        (
            Error::SharedToolRestoreDiffers,
            "shared_tool_restore_differs",
        ),
        (
            Error::SharedToolDeclarationChanged,
            "shared_tool_declaration_changed",
        ),
        (
            Error::SharedToolHasDependents {
                dependent: coral_tools::SharedToolPath::parse("reports.weekly").unwrap(),
            },
            "shared_tool_has_dependents",
        ),
        (Error::PathConflict(Shared), "shared_tool_path_conflict"),
        (
            Error::NotData(Private, "bad".into()),
            "private_tool_not_data",
        ),
        (
            Error::CompilationTimedOut(Shared),
            "shared_tool_compilation_timed_out",
        ),
        (Error::CompilerBusy, "authoring_compiler_busy"),
        (Error::NoCompiler, "authoring_compiler_unavailable"),
        (Error::PermissionDenied("denied"), "permission_denied"),
        (Error::CompilerUnavailable("bad".into()), internal),
        (Error::CompilerWorkerStopped, internal),
        (Error::Json(json_fault()), internal),
        (
            Error::Workspace(coral_workspace::Error::InvalidInput("bad".into())),
            "invalid_input",
        ),
        (
            Error::Workspace(coral_workspace::Error::WorkspaceArchived),
            "workspace_archived",
        ),
        (
            Error::Workspace(coral_workspace::Error::EtagMismatch),
            internal,
        ),
        (Error::CorruptData("bad".into()), internal),
        (Error::Database(coral_db::Error::WriterBusy), internal),
    ]
}

/// Each Universal Search error with the code its tool failure reports and
/// the kind a log names it by.
fn search_error_codes() -> Vec<(coral_search::Error, &'static str, &'static str)> {
    use coral_search::Error;
    let internal = "internal_error";
    vec![
        (Error::InvalidInput("bad".into()), "invalid_input", "search"),
        (
            Error::UnknownProviderCallRoot {
                searchable: Vec::new(),
                unmatched: vec![0],
            },
            "invalid_input",
            "search",
        ),
        (Error::ServiceUnavailable, "service_unavailable", "search"),
        (
            Error::AuthoringDescriptionNotFound,
            "authoring_description_not_found",
            "search",
        ),
        (Error::TypesLimit, "types_limit", "search"),
        (
            Error::UndeclaredTypes {
                undeclared: vec!["Missing".into()],
                declared: Vec::new(),
            },
            "undeclared_types",
            "search",
        ),
        (
            Error::PermissionDenied("denied"),
            "permission_denied",
            "search",
        ),
        (
            Error::Provider(coral_provider::Error::ConsentDestinationRejected),
            internal,
            "provider",
        ),
        (
            Error::Policy(coral_policy::Error::ToolNotFound),
            internal,
            "policy",
        ),
        (
            Error::Tools(coral_tools::Error::PrivateToolExists),
            "private_tool_exists",
            "tools",
        ),
        (
            Error::Tools(coral_tools::Error::CompilerWorkerStopped),
            internal,
            "tools",
        ),
        (
            Error::Workspace(coral_workspace::Error::InvalidInput("bad".into())),
            "invalid_input",
            "workspace",
        ),
        (
            Error::Workspace(coral_workspace::Error::WorkspaceArchived),
            "workspace_archived",
            "workspace",
        ),
        (
            Error::Workspace(coral_workspace::Error::EtagMismatch),
            internal,
            "workspace",
        ),
        (
            Error::Database(coral_db::Error::WriterBusy),
            internal,
            "database",
        ),
    ]
}

// Catches: a domain error whose tool failure changes its code, or loses its
// message, when its match arm moves.
#[test]
fn each_domain_error_projects_one_code_and_a_message() {
    let mut cases = vec![(
        "task Workspace(InvalidInput)".to_owned(),
        super::task_failure(coral_task::Error::Workspace(
            coral_workspace::Error::InvalidInput("bad".into()),
        )),
        "invalid_input",
    )];
    for (error, code) in run_error_codes() {
        cases.push((format!("run {error:?}"), super::run_failure(error), code));
    }
    for (error, code) in tools_error_codes() {
        cases.push((
            format!("tools {error:?}"),
            super::tools_failure(&error),
            code,
        ));
    }
    for (error, code, kind) in search_error_codes() {
        let label = format!("search {error:?}");
        assert_eq!(super::lookup_error_kind(&error), kind, "{label}");
        cases.push((label, super::search_failure(error), code));
    }
    for (label, error, code) in cases {
        let super::ToolCallError::Tool(failure) = error else {
            panic!("{label}: a tool failure, not a protocol error");
        };
        let projected = crate::projection::failure(&failure, &TraceId::current_or_new())
            .structured_content
            .expect("structured failure");
        assert_eq!(
            projected.get("code").and_then(Value::as_str),
            Some(code),
            "{label}"
        );
        assert!(
            projected
                .get("message")
                .and_then(Value::as_str)
                .is_some_and(|message| !message.is_empty()),
            "{label}"
        );
    }
}

/// Wraps a Workspace error as a Task error.
type WrapWorkspaceError = fn(coral_workspace::Error) -> coral_task::Error;

/// Every way a Task error wraps a Workspace error, with the modules it
/// passes through.
fn workspace_error_wrappers() -> [(WrapWorkspaceError, &'static str); 12] {
    use coral_policy::Error as Policy;
    use coral_provider::Error as Provider;
    use coral_run::Error as Run;
    use coral_search::Error as Search;
    use coral_task::Error as Task;
    use coral_tools::Error as Tools;
    [
        (Task::Workspace, "task"),
        (|error| Task::Run(Run::Workspace(error)), "run"),
        (
            |error| Task::Run(Run::Provider(Provider::Workspace(error))),
            "run provider",
        ),
        (
            |error| Task::Run(Run::Policy(Policy::Workspace(error))),
            "run policy",
        ),
        (
            |error| Task::Run(Run::Policy(Policy::Provider(Provider::Workspace(error)))),
            "run policy provider",
        ),
        (
            |error| Task::Run(Run::Tools(Tools::Workspace(error))),
            "run tools",
        ),
        (|error| Task::Tools(Tools::Workspace(error)), "tools"),
        (|error| Task::Search(Search::Workspace(error)), "search"),
        (
            |error| Task::Search(Search::Provider(Provider::Workspace(error))),
            "search provider",
        ),
        (
            |error| Task::Search(Search::Policy(Policy::Workspace(error))),
            "search policy",
        ),
        (
            |error| Task::Search(Search::Policy(Policy::Provider(Provider::Workspace(error)))),
            "search policy provider",
        ),
        (
            |error| Task::Search(Search::Tools(Tools::Workspace(error))),
            "search tools",
        ),
    ]
}

/// Catches: a Workspace refusal that reports another code or message, or
/// `internal_error`, because of the module error that wrapped it.
#[test]
fn a_workspace_refusal_projects_one_code_and_message_through_every_wrapper() {
    use coral_workspace::{AuthorityRefusal as Refusal, Error as Workspace};
    let refusals: [(fn() -> Workspace, Refusal); 7] = [
        (|| Workspace::WorkspaceNotFound, Refusal::WorkspaceNotFound),
        (
            || Workspace::PermissionDenied(coral_workspace::Denial::WorkspaceOwnerRequired),
            Refusal::PermissionDenied,
        ),
        (|| Workspace::WorkspaceArchived, Refusal::WorkspaceArchived),
        (|| Workspace::AgentNotFound, Refusal::AgentNotFound),
        (|| Workspace::AgentDisabled, Refusal::AgentDisabled),
        (
            || Workspace::AgentRegistrationExpired,
            Refusal::AgentRegistrationExpired,
        ),
        (
            || Workspace::InvalidAgentCredential,
            Refusal::InvalidAgentCredential,
        ),
    ];
    for (wrap, wrapper) in workspace_error_wrappers() {
        for (error, refusal) in refusals {
            let label = format!("{wrapper} {refusal:?}");
            let super::ToolCallError::Tool(failure) = super::task_failure(wrap(error())) else {
                panic!("{label}: a tool failure, not a protocol error");
            };
            let projected = crate::projection::failure(&failure, &TraceId::current_or_new())
                .structured_content
                .expect("structured failure");
            assert_eq!(
                projected.get("code").and_then(Value::as_str),
                Some(refusal.code()),
                "{label}"
            );
            assert_eq!(
                projected.get("message").and_then(Value::as_str),
                Some(refusal.message()),
                "{label}"
            );
        }
    }
}

/// A launch that fails after an `exec` with `goal` started its Task keeps the
/// failure's code and names the Task, so the agent continues it with
/// `task_id` instead of starting a second Task with `goal`.
#[test]
fn a_failure_after_goal_started_its_task_names_the_task() {
    let task = TaskId::parse("alpha-bravo-charlie-delta").unwrap();
    let super::ToolCallError::Tool(failure) = super::started_task_failure(
        super::task_failure(coral_task::Error::Run(coral_run::Error::CorruptData(
            "unreadable Run".into(),
        ))),
        &task,
    ) else {
        panic!("a tool failure, not a protocol error");
    };
    let projected = crate::projection::failure(&failure, &TraceId::current_or_new())
        .structured_content
        .expect("structured failure");
    assert_eq!(
        projected.get("code").and_then(Value::as_str),
        Some("internal_error")
    );
    assert_eq!(
        projected.get("message").and_then(Value::as_str),
        Some(
            "Coral could not complete the tool call. This call started Task alpha-bravo-charlie-delta: pass it as `task_id` to later calls instead of `goal`."
        )
    );
}

/// A projection that fails after `exec` accepted its Run keeps the failure's
/// code and names the Run, and the Task when the call started it, so the
/// agent reads that Run with `wait` instead of running the Program again.
#[test]
fn a_failure_after_exec_accepted_its_run_names_the_run_and_the_started_task() {
    let run = RunId::parse("height-word-database-library").unwrap();
    let task = TaskId::parse("alpha-bravo-charlie-delta").unwrap();
    let cases = [
        (
            None,
            "Coral could not complete the tool call. This call started Run height-word-database-library: pass it as `run_id` to `wait` instead of calling `exec` again.",
        ),
        (
            Some(&task),
            "Coral could not complete the tool call. This call started Run height-word-database-library: pass it as `run_id` to `wait` instead of calling `exec` again. This call started Task alpha-bravo-charlie-delta: pass it as `task_id` to later calls instead of `goal`.",
        ),
    ];
    for (started, message) in cases {
        let super::ToolCallError::Tool(failure) =
            super::accepted_run_failure(ToolFailure::internal(), &run, started)
        else {
            panic!("a tool failure, not a protocol error");
        };
        let projected = crate::projection::failure(&failure, &TraceId::current_or_new())
            .structured_content
            .expect("structured failure");
        assert_eq!(
            projected.get("code").and_then(Value::as_str),
            Some("internal_error")
        );
        assert_eq!(
            projected.get("message").and_then(Value::as_str),
            Some(message)
        );
    }
}

// Catches: paused `[cloud]` Organizations starting a `Task` or `Program Run`
// on MCP `exec`, failing to surface the `/organization/billing` URL, or
// blocking `tools/list`, `wait`, or `end_task` while Executions are paused.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercises upfront MCP exec blocking without Task creation alongside live tools/list, wait, cancel, and end_task"
)]
async fn paused_cloud_executions_block_mcp_exec_upfront_while_leaving_tools_list_wait_and_end_task_live()
 {
    use coral_cloud::{CloudModule, CloudStateSnapshot, CloudToken, ExecutionsPausedReason};
    use coral_edition::EditionCheck;
    use coral_outbound::{Configured, EndpointUrl};
    use rmcp::model::CallToolRequestParams;
    use url::Url;
    use zeroize::Zeroizing;

    let fixture = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let database = fixture.database();
    let user = local_organization_owner();
    let change = ChangeContext::new(
        user.clone(),
        coral_db::UnixNanos::new(1),
        TraceId::current_or_new(),
    );
    OrganizationModule::new(database.clone())
        .provision_login(&change)
        .await
        .unwrap();
    let workspaces = WorkspaceModule::new(database.clone());
    let workspace = workspaces
        .create(&change, WorkspaceDisplayName::parse("Cloud MCP").unwrap())
        .await
        .unwrap();

    let cloud = CloudModule::boot(coral_cloud::CloudBootConfig {
        database: database.clone(),
        clock: Arc::new(coral_test_support::ManualClock::starting_at(
            coral_db::UnixNanos::new(1_800_000_000_000_000_000),
        )),
        policy: coral_outbound::DestinationPolicy::default(),
        url: EndpointUrl::<Configured>::parse("https://api.withcoral.com/internal/v1/cell")
            .unwrap(),
        token: CloudToken::new(Zeroizing::new(
            "cell_tok_0123456789abcdef0123456789abcdef".to_owned(),
        ))
        .unwrap(),
        edition: EditionCheck::default(),
        human_interface: Url::parse("https://acme.withcoral.cloud").unwrap(),
    })
    .await
    .unwrap();
    let runs = run_module(&database, &workspaces).with_cloud(cloud.clone());
    let actor = AuthenticatedPrincipal::user(user);
    let make_server = || {
        server_on(
            &database,
            workspaces.clone(),
            runs.clone(),
            actor.clone(),
            workspace.id().clone(),
        )
    };

    // Start one Task + Run via MCP `exec` while unpaused so we can verify `wait` and `end_task` while paused.
    let started_body = call(
        &make_server(),
        "exec",
        &json!({
            "goal": "Existing task",
            "intent": "First run",
            "program": "return 1;",
            "wait_ms": 0
        }),
    )
    .await
    .expect("unpaused exec completes");
    let existing_task_id = started_body
        .get("task_id")
        .and_then(Value::as_str)
        .unwrap()
        .to_owned();
    let existing_run_id = started_body
        .get("run_id")
        .and_then(Value::as_str)
        .unwrap()
        .to_owned();

    // Pause Executions (`spend_limit_reached`).
    cloud
        .apply_pushed_state(
            CloudStateSnapshot {
                edition: coral_edition::Edition::Community,
                features: Vec::new(),
                executions_paused_reason: Some(ExecutionsPausedReason::SpendLimitReached),
            },
            coral_db::UnixNanos::new(2),
        )
        .await
        .unwrap();

    // `exec` with `goal` blocks upfront without creating a new Task or Run.
    let paused_server = make_server();
    let Err(ToolCallError::Tool(failure)) = paused_server
        .dispatch(
            CallToolRequestParams::new("exec").with_arguments(
                json!({
                    "goal": "Blocked task",
                    "intent": "Blocked run",
                    "program": "return 2;"
                })
                .as_object()
                .unwrap()
                .clone(),
            ),
            None,
        )
        .await
    else {
        panic!("expected tool failure");
    };
    let projected = crate::projection::failure(&failure, &TraceId::current_or_new())
        .structured_content
        .expect("structured failure");
    assert_eq!(projected.get("code"), Some(&json!("executions_paused")));
    assert!(
        projected
            .get("message")
            .and_then(Value::as_str)
            .unwrap()
            .contains("https://acme.withcoral.cloud/organization/billing")
    );
    assert!(
        projected.get("task_id").is_none(),
        "no new Task may be created when exec is blocked upfront: {projected}"
    );
    let visible_tasks = TaskModule::new(database.clone(), workspaces.clone())
        .list(&actor, workspace.id())
        .await
        .unwrap();
    assert_eq!(
        visible_tasks.len(),
        1,
        "paused exec with goal must not persist a Task row"
    );
    assert_eq!(
        call(
            &make_server(),
            "exec",
            &json!({
                "task_id": existing_task_id,
                "intent": "Blocked continuation",
                "program": "return 3;"
            }),
        )
        .await,
        Err("executions_paused"),
        "paused exec continuing an existing Task also refuses upfront"
    );

    // `tools/list`, `wait`, `cancel`, and `end_task` remain live while paused.
    assert_ne!(
        make_server()
            .listed_tools()
            .await
            .expect("tools/list")
            .len(),
        0
    );
    assert!(
        call(
            &make_server(),
            "wait",
            &json!({
                "run_id": existing_run_id,
                "wait_ms": 0
            }),
        )
        .await
        .is_ok(),
        "wait stays live while paused"
    );
    let cancel_result = loop {
        let attempt = call(
            &make_server(),
            "cancel",
            &json!({
                "run_id": existing_run_id
            }),
        )
        .await;
        if attempt != Err("run_request_not_yet_recorded") {
            break attempt;
        }
    };
    assert!(
        cancel_result.is_ok(),
        "cancel stays live while paused: {cancel_result:?}"
    );
    let ended_task = call(
        &make_server(),
        "end_task",
        &json!({
            "task_id": existing_task_id,
            "outcome": "success"
        }),
    )
    .await;
    assert!(
        ended_task.is_ok(),
        "end_task stays live while paused: {ended_task:?}"
    );
}

// Catches: a transition input stored past the previous release's limit, one
// changed when it already fits, or one refused text the cut would hide.
#[test]
fn an_exec_intent_past_the_write_limit_is_shortened_up_to_200_characters() {
    let padded_80 = format!(" {} ", "a".repeat(78));
    let cut = format!("{}…", "🪸".repeat(79));
    for (value, stored) in [
        (padded_80.clone(), Some(padded_80)),
        (format!("   {}   ", "a".repeat(78)), Some("a".repeat(78))),
        ("🪸".repeat(81), Some(cut.clone())),
        ("🪸".repeat(200), Some(cut)),
        // The cut falls after a space.
        (
            format!("{} {}", "a".repeat(78), "b".repeat(20)),
            Some(format!("{}…", "a".repeat(78))),
        ),
        ("🪸".repeat(201), None),
        (format!("{}\0tail", "a".repeat(85)), None),
        (" ".repeat(100), None),
    ] {
        match (parse_exec_intent(&value), stored) {
            (Ok(intent), Some(stored)) => assert_eq!(intent.as_str(), stored, "{value:?}"),
            (Err(coral_task::Error::InvalidInput(_)), None) => {}
            (parsed, _) => panic!("{value:?}: {parsed:?}"),
        }
    }
}

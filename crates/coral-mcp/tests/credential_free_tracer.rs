//! Public Streamable HTTP MCP tracer for local credential-free Tools.

use coral_outbound::DestinationPolicy;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use async_trait as _;
use axum::Router;
use axum::extract::State;
use axum::http::header;
use axum::routing::get;
use coral_auth as _;
use coral_catalog::{OpenApiDocument, ToolKey};
use coral_mcp::{McpHttpConfig, McpModules, SUPPORTED_PROTOCOL_VERSIONS, start_local};
use coral_policy::{ToolAccessState, ToolPolicyModule, ToolPolicyTarget};
use coral_provider::access::{CredentialRoute, ProviderNamespace};
use coral_provider::{ManagementRequestId, ProviderModule, WorkspaceProviderPublicationRequest};
use coral_run::RunModule;
use coral_search::UniversalSearchModule;
use coral_task::TaskModule;
use coral_telemetry::testing::{ExportCapture, SpanCapture};
use coral_test_support::TestDatabase;
use coral_tools::PrivateToolModule;
use coral_workspace::{
    AuthenticatedUser, ChangeContext, RequestId, TraceId, WorkspaceDisplayName, WorkspaceId,
    WorkspaceModule, local_organization_owner,
};
use reqwest::header::{HeaderMap, HeaderValue};
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ClientCapabilities, ClientConfig, Implementation,
    ProtocolVersion,
};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::{ClientLifecycleMode, ClientServiceExt as _, ServiceExt as _};
use schemars as _;
use serde as _;
use serde_json::{Map, Value, json};
use serde_path_to_error as _;
use thiserror as _;
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tower as _;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::prelude::*;

#[path = "credential_free_tracer/contracts.rs"]
mod contracts;
use contracts::OutputContracts;

/// SDK journeys and raw-wire journeys validate the same advertised contracts.
struct SdkClient {
    service: rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    outputs: OutputContracts,
}

impl SdkClient {
    async fn checked(
        service: rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    ) -> Self {
        let tools = serde_json::to_value(service.list_all_tools().await.expect("advertised tools"))
            .expect("tool JSON");
        Self {
            service,
            outputs: OutputContracts::new(tools.as_array().expect("tools")),
        }
    }
}

impl std::ops::Deref for SdkClient {
    type Target = rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>;
    fn deref(&self) -> &Self::Target {
        &self.service
    }
}

impl std::ops::DerefMut for SdkClient {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.service
    }
}

/// The tracer's target for one encoded `exec`, `wait` or `cancel` result. It
/// is small, so a few kilobytes of output exercise paging.
const RUN_UPDATE_PAGE_BYTES: usize = 4096;

/// The Program runtime's own bound on one encoded Program error.
const PROGRAM_ERROR_MAX_BYTES: usize = 8 * 1024;

const TOOL_NAMES: [&str; 5] = [
    "exec",
    "wait",
    "show_required_actions",
    "cancel",
    "end_task",
];

#[derive(Clone, Default)]
struct LogCapture(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for LogCapture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .map_err(|_poisoned| std::io::Error::other("log capture lock poisoned"))?
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Default)]
struct UpstreamSignals {
    first_arrived: Arc<Notify>,
    release: Arc<Notify>,
    second_arrived: Arc<Notify>,
    worker_arrived: Arc<Notify>,
    release_worker: Arc<Notify>,
}

struct TestUpstream {
    address: SocketAddr,
    signals: UpstreamSignals,
    shutdown: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<Result<(), std::io::Error>>,
}

impl TestUpstream {
    async fn start() -> Self {
        async fn forecast() -> ([(header::HeaderName, &'static str); 1], &'static str) {
            json_response(r#"{"temperatureC":18}"#)
        }
        async fn disconnected_first(
            State(signals): State<UpstreamSignals>,
        ) -> ([(header::HeaderName, &'static str); 1], &'static str) {
            signals.first_arrived.notify_one();
            signals.release.notified().await;
            json_response(r#"{"first":true}"#)
        }
        async fn disconnected_second(
            State(signals): State<UpstreamSignals>,
        ) -> ([(header::HeaderName, &'static str); 1], &'static str) {
            signals.second_arrived.notify_one();
            json_response(r#"{"second":true}"#)
        }
        async fn lost_worker(
            State(signals): State<UpstreamSignals>,
        ) -> ([(header::HeaderName, &'static str); 1], &'static str) {
            signals.worker_arrived.notify_one();
            signals.release_worker.notified().await;
            json_response(r#"{"released":true}"#)
        }
        /// A Result and a response header that hold private data.
        async fn private_record() -> ([(header::HeaderName, &'static str); 2], &'static str) {
            (
                [
                    (header::CONTENT_TYPE, "application/json"),
                    (header::SET_COOKIE, "session=response-header-c0ral-private"),
                ],
                r#"{"record":"result-c0ral-private"}"#,
            )
        }
        /// Records of two kinds whose titles live in different places, and a
        /// third whose title is text: a Program that guesses one shape crashes.
        async fn search_records() -> ([(header::HeaderName, &'static str); 1], &'static str) {
            json_response(
                r#"{"object":"list","results":[{"object":"page","id":"page-c0ral-1","properties":{"Name":{"title":[{"plain_text":"Plan c0ral"}]}}},{"object":"data_source","id":"source-c0ral-2","title":[{"plain_text":"Roadmap c0ral"}]},{"object":"data_source","id":"source-c0ral-3","title":"Legacy c0ral"}],"has_more":false,"next_cursor":null}"#,
            )
        }
        fn json_response(
            body: &'static str,
        ) -> ([(header::HeaderName, &'static str); 1], &'static str) {
            ([(header::CONTENT_TYPE, "application/json")], body)
        }

        let signals = UpstreamSignals::default();
        let router = Router::new()
            .route("/forecast", get(forecast))
            .route("/disconnected-first", get(disconnected_first))
            .route("/disconnected-second", get(disconnected_second))
            .route("/lost-worker", get(lost_worker))
            .route("/private-record", get(private_record))
            .route("/search-records", get(search_records))
            .with_state(signals.clone());
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .expect("bind tracer upstream");
        let address = listener.local_addr().expect("tracer upstream address");
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _result = shutdown_rx.await;
                })
                .await
        });
        Self {
            address,
            signals,
            shutdown: Some(shutdown_tx),
            task,
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.address)
    }
}

impl Drop for TestUpstream {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _result = shutdown.send(());
        }
        self.task.abort();
    }
}

/// One credential-free MCP server over a fresh database: Workspaces A and B, the
/// weather Provider published and enabled in A, and an Agent registered in A.
struct Tracer {
    /// Serves the Runs on a Run Executor in this process, until a test
    /// stops it.
    serving: std::sync::Mutex<Option<coral_run::testing::Serving>>,
    database: TestDatabase,
    upstream: TestUpstream,
    server: coral_mcp::RunningMcpHttpServer,
    local_user: AuthenticatedUser,
    workspace_a: WorkspaceId,
    workspace_b: WorkspaceId,
    provider_id: coral_provider::ProviderId,
    agent_credential: String,
    workspaces: WorkspaceModule,
    /// Publishes the Providers a test adds to Workspace A.
    providers: ProviderModule,
    runs: RunModule,
    policies: ToolPolicyModule,
    approvals: coral_run::approval::ApprovalModule,
    /// Reads what Coral recorded about Private Tool changes.
    private_tools: PrivateToolModule,
    /// The search index. The Task save notifies it; the tracer Provider is
    /// published without the Provider workflow, so `start` indexes it with one
    /// reconcile pass.
    index: coral_search::SearchIndex,
}

impl Tracer {
    async fn start() -> Self {
        Self::start_at(Arc::new(coral_db::SystemClock)).await
    }

    /// The tracer over a server that reads `clock`, for a test that moves
    /// time. The Task, search and Private Tool modules read it too; the Run
    /// Module reads the host's clock.
    #[expect(
        clippy::too_many_lines,
        reason = "composes the real domain graph and the tracer's Workspace and Agent once"
    )]
    async fn start_at(clock: Arc<dyn coral_db::Clock>) -> Self {
        let upstream = TestUpstream::start().await;
        let database = TestDatabase::new(coral_db::migration_plan())
            .await
            .expect("create MCP tracer database");
        let db = database.database();
        let local_user = local_organization_owner();
        let workspaces = WorkspaceModule::new(db.clone());
        coral_workspace::OrganizationModule::new(db.clone())
            .provision_login(&ChangeContext::new(
                local_user.clone(),
                coral_db::UnixNanos::new(1),
                TraceId::current_or_new(),
            ))
            .await
            .expect("provision the local User");
        let tasks = TaskModule::new(db.clone(), workspaces.clone()).with_clock(clock.clone());
        let loopback =
            DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps);
        let providers =
            ProviderModule::with_running_catalog(loopback, db.clone(), workspaces.clone());
        let policies = ToolPolicyModule::new(db.clone(), workspaces.clone());
        let compiler = coral_run_executor::testing::LazyTestCompiler::client();
        let private_tools = PrivateToolModule::with_compiler_client(
            db.clone(),
            workspaces.clone(),
            compiler.clone(),
            coral_test_support::TEST_COMPILATION_TIMEOUT,
        )
        .with_clock(clock.clone());
        let runs = RunModule::with_compiler_client(
            coral_run::RunOutbound::new(loopback),
            db.clone(),
            workspaces.clone(),
            providers.clone(),
            coral_run::RuntimeLimits::default()
                .with_compilation_timeout(coral_test_support::TEST_COMPILATION_TIMEOUT),
            compiler,
            coral_run::CoralInstanceId::generate(),
        )
        .expect("start real Program runtime")
        // Built-in Tools such as coral.search run only where Reef's
        // origin is named, as every Coral that runs Programs names it.
        .with_human_interface(
            coral_run::HumanInterfaceUrl::parse("https://reef.example.test")
                .expect("human interface URL"),
        );
        let search =
            UniversalSearchModule::new(db.clone(), workspaces.clone()).with_clock(clock.clone());
        // Reef decides through the Run Module that owns the Runs.
        let approvals = runs.approvals();
        let workspace_a = create_workspace(&workspaces, &local_user, "Tracer A", 10, '1').await;
        let workspace_b = create_workspace(&workspaces, &local_user, "Tracer B", 11, '2').await;
        // Agents discover through the Built-in Provider's search and describe
        // their Private Tools through the Private Provider, both of which
        // creating a Workspace in production installs.
        for (workspace, at) in [(&workspace_a, 13), (&workspace_b, 14)] {
            let mut transaction = db.begin().await.expect("begin the Built-in install");
            providers
                .install_coral_defined_in_transaction(
                    &mut transaction,
                    &change(local_user.clone(), at, '2'),
                    workspace,
                    coral_provider::CoralDefinedProvider::Builtin,
                )
                .await
                .expect("install the Built-in Provider")
                // The reconcile below indexes it.
                .skip_search();
            providers
                .install_coral_defined_in_transaction(
                    &mut transaction,
                    &change(local_user.clone(), at, '2'),
                    workspace,
                    coral_provider::CoralDefinedProvider::Private,
                )
                .await
                .expect("install the Private Provider")
                .skip_search();
            transaction
                .commit()
                .await
                .expect("commit the Built-in install");
        }
        let provider_id = publish_tools(
            &providers,
            &policies,
            &local_user,
            &workspace_a,
            &upstream.url(),
        )
        .await;
        let index = coral_search::SearchIndex::new(db.clone(), std::time::Duration::from_mins(5))
            .with_clock(clock.clone());
        // The test helper publishes without the workflow, so nothing notified.
        index.reconcile().await;
        // Programs save through the one module the Task commands use, and
        // notify the same index.
        let runs = runs.with_private_tools(coral_run::PrivateTools::new(
            private_tools.clone(),
            index.clone(),
        ));
        let (runs, serving) = coral_run::testing::serve_on_run_executor(runs).await;
        let agent = workspaces
            .create_agent(
                &change(local_user.clone(), 12, '3'),
                &RequestId::generate(),
                &workspace_a,
                coral_workspace::AgentDisplayName::parse("Tracer Agent").expect("Agent name"),
                None,
            )
            .await
            .expect("register tracer Agent");
        let commands = coral_task::TaskCommands::new(tasks.clone(), runs.clone());
        let modules = McpModules::new(
            workspaces.clone(),
            tasks.clone(),
            commands,
            runs.clone(),
            search,
            coral_mcp::HumanInterfaceUrl::parse("https://reef.example.test")
                .expect("human interface URL"),
        )
        .with_run_update_page_bytes(
            std::num::NonZeroUsize::new(RUN_UPDATE_PAGE_BYTES).expect("positive page target"),
        );
        let server = start_local(
            McpHttpConfig::new(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
                .expect("loopback MCP config"),
            modules,
            Arc::new(|| Box::pin(async { true })),
            clock,
        )
        .await
        .expect("start credential-free MCP");
        Self {
            database,
            upstream,
            server,
            local_user,
            workspace_a,
            workspace_b,
            provider_id,
            agent_credential: agent.credential.expose().to_owned(),
            workspaces,
            providers,
            runs,
            serving: std::sync::Mutex::new(Some(serving)),
            policies,
            approvals,
            private_tools,
            index,
        }
    }

    /// Workspace A's MCP endpoint.
    fn endpoint(&self) -> String {
        self.endpoint_for(&self.workspace_a)
    }

    /// The Organization MCP Endpoint.
    fn organization_endpoint(&self) -> String {
        format!("http://{}/mcp", self.server.local_addr())
    }

    fn endpoint_for(&self, workspace: &WorkspaceId) -> String {
        format!(
            "http://{}/workspaces/{workspace}/mcp",
            self.server.local_addr()
        )
    }

    /// An SDK session on `workspace` through the handshake `version` defines. RMCP's
    /// legacy `initialize` lifecycle never attaches 2026-07-28 request metadata,
    /// so newer versions use its `server/discover` lifecycle.
    async fn sdk_on(&self, workspace: &WorkspaceId, version: &ProtocolVersion) -> SdkClient {
        let transport = StreamableHttpClientTransport::from_uri(self.endpoint_for(workspace));
        let service = if is_legacy(version.as_str()) {
            sdk_client(version).serve(transport).await
        } else {
            sdk_client(version)
                .serve_with_lifecycle(
                    transport,
                    ClientLifecycleMode::Discover {
                        preferred_versions: vec![version.clone()],
                    },
                )
                .await
        }
        .expect("open MCP session");
        SdkClient::checked(service).await
    }

    /// An SDK session on Workspace A at the newest supported version.
    async fn sdk(&self) -> SdkClient {
        self.sdk_on(&self.workspace_a, protocol_window_ends().1)
            .await
    }

    /// Publishes and indexes `acme_code`, the Provider `exec`'s example
    /// searches, in Workspace A. Its `createPullRequest` takes a body whose
    /// type the signature line names but does not show, so that hit is never
    /// complete.
    async fn publish_example_provider(&self) {
        let operation = |id: &str, summary: &str| {
            json!({
                "operationId": id,
                "summary": summary,
                "responses": {"200": {
                    "description": "Tracer response",
                    "content": {"application/json": {"schema": {"type": "object"}}}
                }}
            })
        };
        let mut create = operation("createPullRequest", "Create a pull request");
        create.as_object_mut().expect("operation").insert(
            "requestBody".to_owned(),
            json!({"required": true, "content": {"application/json": {"schema": {
                "type": "object",
                "properties": {"title": {"type": "string"}},
                "required": ["title"]
            }}}}),
        );
        let document = json!({
            "openapi": "3.1.0",
            "info": {"title": "Acme Code Tracer", "version": "1"},
            "servers": [{"url": self.upstream.url()}],
            "security": [],
            "paths": {"/pulls": {
                "get": operation("listPullRequests", "List pull requests"),
                "post": create
            }}
        });
        publish_openapi(
            &self.providers,
            &self.policies,
            &self.local_user,
            &self.workspace_a,
            &Publication {
                namespace: "acme_code",
                request_id: "54000000-0000-4000-8000-000000000002",
                document,
                tool_keys: &["listPullRequests", "createPullRequest"],
                at: 60,
            },
        )
        .await;
        self.index.reconcile().await;
    }

    /// Makes `getForecast` wait for the invoking User's approval.
    async fn require_approval(&self) {
        self.require_approval_of("getForecast").await;
    }

    /// Makes `tool` wait for the invoking User's approval.
    async fn require_approval_of(&self, tool: &str) {
        self.policies
            .set_access_state(
                &change(self.local_user.clone(), 50, 'a'),
                ToolPolicyTarget::new(
                    self.workspace_a.clone(),
                    self.provider_id.clone(),
                    ToolKey::parse(tool).expect("Tool Key"),
                ),
                ToolAccessState::ApprovalRequired,
            )
            .await
            .expect("require approval");
    }
}

/// Starts a Task for `goal` the way an agent does: with its first `exec`.
async fn start_task(client: &SdkClient, goal: &str) -> String {
    let started = call(
        client,
        "exec",
        json!({"goal": goal, "intent": "Start the Task", "program": "return null;"}),
    )
    .await;
    structured(&started)["task_id"]
        .as_str()
        .unwrap_or_else(|| panic!("the first exec names its Task: {started:?}"))
        .to_string()
}

/// Runs `program` in `task` and returns its Final Value, as an agent reads
/// what a Program found with `coral.search`.
async fn program_value(client: &SdkClient, task: &str, program: &str) -> Value {
    let mut update = structured(
        &call(
            client,
            "exec",
            json!({"task_id": task, "intent": "Discover in a Program", "program": program, "wait_ms": 30_000}),
        )
        .await,
    )
    .clone();
    while update.get("state") == Some(&json!("running"))
        || update.get("has_more") == Some(&json!(true))
    {
        update = structured(
            &call(
                client,
                "wait",
                json!({"run_id": update.get("run_id"), "cursor": update.get("next_cursor"), "wait_ms": 30_000}),
            )
            .await,
        )
        .clone();
    }
    assert_eq!(update.get("state"), Some(&json!("succeeded")), "{update}");
    update
        .pointer("/final_value/value")
        .cloned()
        .unwrap_or_else(|| panic!("a Final Value: {update}"))
}

/// Calls the Built-in authoring `tool` with `arguments` from a Program in
/// `task`, as an agent adds, updates or removes a Private Tool, and returns
/// the Tool Result's data or the failure the Program caught.
async fn authoring_value(client: &SdkClient, task: &str, tool: &str, arguments: &Value) -> Value {
    program_value(client, task, &authoring_program(tool, arguments)).await
}

/// Saves the function `name` that `declarations` declare at the top level
/// of a Program in `task`, as an agent adds a Private Tool, and returns the
/// Tool Result's data or the failure the Program caught.
async fn saving_value(client: &SdkClient, task: &str, save: &Save<'_>) -> Value {
    program_value(client, task, &save.program()).await
}

/// One save of a function a Program declares.
struct Save<'a> {
    path: &'a str,
    description: &'a str,
    /// Top-level declarations that declare `name`.
    declarations: &'a str,
    name: &'a str,
}

impl Save<'_> {
    /// The Program that declares the function and adds it, as
    /// [`authoring_program`] calls a Tool.
    fn program(&self) -> String {
        format!(
            "{}\n{}",
            self.declarations,
            authored_call(
                "addCustomTool",
                &format!(
                    "{{ path: {}, description: {}, source: {} }}",
                    json!(self.path),
                    json!(self.description),
                    self.name
                ),
            )
        )
    }
}

/// A Program that calls `coral.<tool>` with `arguments` and
/// returns the Tool Result's data, or the code and message it caught.
fn authoring_program(tool: &str, arguments: &Value) -> String {
    authored_call(tool, &arguments.to_string())
}

/// [`authoring_program`] with `arguments` as TypeScript source.
fn authored_call(tool: &str, arguments: &str) -> String {
    format!(
        "try {{ return (await coral.{tool}({arguments})).data; }} \
         catch (error) {{ if (!(error instanceof coral.ToolError)) throw error; \
         return {{ code: error.code, message: error.message }}; }}"
    )
}

/// Local mode has no sign-in to pick a Workspace with, so `/mcp` needs an
/// Agent credential, whose Registration fixes the Workspace.
#[tokio::test(flavor = "multi_thread")]
async fn the_organization_endpoint_needs_an_agent_credential_in_local_mode() {
    let tracer = Tracer::start().await;
    let organization = tracer.organization_endpoint();
    let initialize = async |url: &str, bearer: Option<&str>| {
        authorized(initialize_request(url), bearer)
            .send()
            .await
            .unwrap()
    };
    let baseline =
        parse_message(initialize(&organization, Some(&tracer.agent_credential)).await).await;
    assert_eq!(
        baseline
            .pointer("/result/serverInfo/title")
            .and_then(Value::as_str),
        Some("Coral · Tracer A")
    );
    for suffix in ["", "?x=1", "?second", "?"] {
        let endpoint = format!("{organization}{suffix}");
        let refused = initialize(&endpoint, None).await;
        assert_eq!(refused.status(), reqwest::StatusCode::UNAUTHORIZED);
        assert_eq!(refused.headers()["www-authenticate"], "Bearer");
        assert_eq!(
            refused.text().await.unwrap(),
            "Use the workspace MCP URL from Coral."
        );
        let accepted = initialize(&endpoint, Some(&tracer.agent_credential)).await;
        assert_eq!(accepted.status(), reqwest::StatusCode::OK, "{endpoint}");
        assert_eq!(parse_message(accepted).await, baseline, "{endpoint}");
    }
    check_only_post_is_served(&organization).await;
    let metadata = reqwest::get(format!(
        "http://{}/.well-known/oauth-protected-resource/mcp",
        tracer.server.local_addr()
    ))
    .await
    .unwrap();
    assert_eq!(metadata.status(), reqwest::StatusCode::NOT_FOUND);
}

/// coral-workspace owns when an Agent Registration expires
/// (`rotation_preserves_identity_and_lifecycle_loss_blocks_stale_authority`)
/// and coral-task what ending a Task records. At the MCP endpoint one instant
/// dates a request: the server's clock, as authentication read it.
///
/// Catches: the Adapter reading the host's clock, a quarter of a century
/// after this one. Such an Adapter would refuse the Agent while its
/// Registration still lasts, and would date the Task's end by the host. A
/// Task Module on the host's clock would refuse the Agent the same way,
/// after the Adapter admitted it.
#[tokio::test(flavor = "multi_thread")]
async fn the_servers_clock_dates_a_request() {
    // 2001-01-01.
    let start = coral_db::UnixNanos::new(978_307_200 * 1_000_000_000);
    let lifetime = Duration::from_hours(1);
    let clock = coral_test_support::ManualClock::starting_at(start);
    let tracer = Tracer::start_at(Arc::new(clock.clone())).await;
    let endpoint = tracer.endpoint();
    let expiring = tracer
        .workspaces
        .create_agent(
            &change(tracer.local_user.clone(), 70, 'c'),
            &RequestId::generate(),
            &tracer.workspace_a,
            coral_workspace::AgentDisplayName::parse("Expiring Agent").expect("Agent name"),
            Some(start.checked_add(lifetime).expect("expiry")),
        )
        .await
        .expect("register the expiring Agent");
    let initialize = async || {
        reqwest::Client::new()
            .post(&endpoint)
            .bearer_auth(expiring.credential.expose())
            .header("Accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0", "id":1, "method":"initialize", "params":{"protocolVersion":"2025-11-25", "capabilities":{}, "clientInfo":{"name":"expiring", "version":"1"}}}))
            .send()
            .await
            .expect("initialize")
    };

    assert_eq!(initialize().await.status(), reqwest::StatusCode::OK);

    // The Agent ends its Task a minute later.
    let agent = tracer
        .workspaces
        .authenticate_agent(&tracer.workspace_a, expiring.credential.expose(), start)
        .await
        .expect("authenticate the expiring Agent");
    let tasks = TaskModule::new(tracer.database.database(), tracer.workspaces.clone())
        .with_clock(Arc::new(clock.clone()));
    let task = tasks
        .start(
            &agent,
            &tracer.workspace_a,
            coral_task::TaskIntent::parse("Dated by the clock").expect("Task intent"),
            start,
        )
        .await
        .expect("start the Task");
    clock.advance(Duration::from_mins(1));
    let session = RawSession::open_as(
        &endpoint,
        protocol_window_ends().1,
        Some(expiring.credential.expose()),
    )
    .await;
    let ended = session
        .tool(
            "end_task",
            json!({"task_id": task.id().to_string(), "outcome": "success"}),
        )
        .await;
    assert_eq!(
        ended.pointer("/structuredContent/outcome"),
        Some(&json!("success")),
        "{ended}"
    );
    let owner = coral_workspace::AuthenticatedPrincipal::user(tracer.local_user.clone());
    let recorded = tasks
        .get(&owner, &tracer.workspace_a, task.id())
        .await
        .expect("read the ended Task");
    assert_eq!(
        recorded.ended_at(),
        start.checked_add(Duration::from_mins(1))
    );

    clock.set(start.checked_add(lifetime).expect("expiry"));

    let refused = initialize().await;
    assert_eq!(refused.status(), reqwest::StatusCode::UNAUTHORIZED);
    assert_eq!(
        refused.headers()["www-authenticate"],
        "Bearer error=\"invalid_token\""
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_are_bound_to_host_credential_workspace_and_protocol_window() {
    let tracer = Tracer::start().await;
    let endpoint = tracer.endpoint();
    let hostile_host = reqwest::Client::new()
        .post(&endpoint)
        .header("Host", "attacker.example")
        .header("Accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc":"2.0", "id":1, "method":"initialize", "params":{"protocolVersion":"2025-11-25", "capabilities":{}, "clientInfo":{"name":"hostile-host", "version":"1"}}}))
        .send().await.unwrap();
    assert_eq!(hostile_host.status(), reqwest::StatusCode::FORBIDDEN);
    let rejected = reqwest::Client::new()
        .post(&endpoint)
        .bearer_auth("invalid-credential-must-not-be-ignored")
        .header("Accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc":"2.0", "id":1, "method":"initialize", "params":{"protocolVersion":"2025-03-26", "capabilities":{}, "clientInfo":{"name":"owner", "version":"1"}}}))
        .send().await.unwrap();
    assert_eq!(rejected.status(), reqwest::StatusCode::UNAUTHORIZED);
    assert!(
        !rejected
            .text()
            .await
            .unwrap()
            .contains("invalid-credential")
    );
    // The SDK clients pin the two ends of the protocol window, so the SDK path
    // is exercised with and without the SEP-2243 standard-header obligations.
    let (oldest_version, newest_version) = protocol_window_ends();
    let client_a = tracer.sdk().await;
    assert_eq!(
        &client_a
            .peer_info()
            .expect("initialize result")
            .protocol_version,
        newest_version,
        "the newest supported version is echoed"
    );
    let tools = client_a.list_all_tools().await.expect("list MCP tools");
    assert_eq!(
        tools
            .iter()
            .map(|tool| tool.name.as_ref())
            .collect::<Vec<_>>(),
        TOOL_NAMES
    );
    assert!(
        !client_a
            .peer_info()
            .expect("initialize result")
            .capabilities
            .supports_tasks(),
        "Coral Program Runs are not MCP Tasks"
    );
    check_protocol_window(&endpoint).await;
    check_only_post_is_served(&endpoint).await;
    check_endpoint_http_guards(&tracer).await;

    // A client on Workspace B reaches nothing that belongs to Workspace A.
    let task_id = start_task(&client_a, "Keep Workspace A private").await;
    let failed = call(
        &client_a,
        "exec",
        json!({
            "task_id": task_id, "intent": "Leave a private failure in Workspace A", "wait_ms": 5000,
            "program": "throw new TypeError('Customer address is missing');"
        }),
    )
    .await;
    let client_b = tracer.sdk_on(&tracer.workspace_b, oldest_version).await;
    assert_eq!(
        &client_b
            .peer_info()
            .expect("initialize result")
            .protocol_version,
        oldest_version,
        "the oldest supported version is echoed"
    );
    let forbidden = call(&client_b, "wait", json!({
        "run_id": structured(&failed)["run_id"], "cursor": structured(&failed)["next_cursor"], "wait_ms": 0
    })).await;
    assert_eq!(forbidden.is_error, Some(true));
    assert!(
        !serde_json::to_string(&forbidden)
            .expect("encode failure")
            .contains("Customer address")
    );
    let concealed = call(
        &client_b,
        "exec",
        json!({
            "task_id": task_id,
            "intent": "Try to cross the Workspace scope",
            "program": "return 1;"
        }),
    )
    .await;
    assert_eq!(concealed.is_error, Some(true));
    assert_eq!(structured(&concealed)["code"], "task_not_found");
}

/// `show_required_actions` links the MCP App that shows a Run's Required
/// Action, no other tool does, and the app is the one readable resource. A
/// client renders the app for every call of a tool that links it, so `exec`
/// and `wait` must not.
async fn the_app_is_linked_and_readable(session: &RawSession, version: &ProtocolVersion) {
    const APP: &str = "ui://coral/required-actions";
    let tools = session
        .result("tools/list", json!({}))
        .await
        .expect("tools/list");
    let tools = tools.get("tools").and_then(Value::as_array).expect("tools");
    let mut shown = 0;
    for tool in tools {
        let name = tool.get("name").and_then(Value::as_str).expect("tool name");
        let linked = tool.pointer("/_meta/ui/resourceUri");
        if name == "show_required_actions" {
            assert_eq!(linked, Some(&json!(APP)), "{version}: {name} shows the app");
            shown += 1;
        } else {
            assert_eq!(linked, None, "{version}: {name} shows no app");
        }
    }
    assert_eq!(shown, 1, "{version}: one tool shows the app");
    let app = session
        .result("resources/read", json!({"uri": APP}))
        .await
        .expect("the app is readable");
    let content = app.pointer("/contents/0").expect("one content");
    assert_eq!(content.get("uri"), Some(&json!(APP)), "{version}");
    assert_eq!(
        content.get("mimeType"),
        Some(&json!("text/html;profile=mcp-app")),
        "{version}"
    );
    let html = content
        .get("text")
        .and_then(Value::as_str)
        .expect("the app's HTML");
    assert!(
        html.starts_with("<!DOCTYPE html>") && html.contains("ui/open-link"),
        "{version}: the app opens the entry's link through the host"
    );
    assert_eq!(
        content.pointer("/_meta/ui/prefersBorder"),
        Some(&json!(false)),
        "{version}"
    );
}

/// Clients add server instructions to the model's context, so they carry the
/// agent workflow. Embedded output blocks declare the resources capability,
/// but their URIs are never listed or readable; the one readable resource is
/// the MCP App that shows a Run's Required Action, which
/// `show_required_actions` links and the server declares as an extension.
#[tokio::test(flavor = "multi_thread")]
async fn handshakes_carry_instructions_and_only_the_app_is_readable_on_every_version() {
    let tracer = Tracer::start().await;
    for version in SUPPORTED_PROTOCOL_VERSIONS {
        let session = RawSession::open(&tracer.endpoint(), version).await;
        let instructions = session
            .handshake
            .get("instructions")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("{version} instructions: {}", session.handshake));
        for expected in [
            "`wait`",
            "`next_cursor`",
            "`url`",
            "complete literal call path",
            "`fetch`",
            "`setTimeout`",
            "`coral.ToolError`",
            "`coral.search`",
            "`invoking_user`",
            "`show_required_actions`",
        ] {
            assert!(
                instructions.contains(expected),
                "{version} instructions mention {expected}"
            );
        }
        let capabilities = session
            .handshake
            .get("capabilities")
            .expect("server capabilities");
        assert!(capabilities.get("tools").is_some(), "{version}");
        assert!(capabilities.get("resources").is_some(), "{version}");
        assert!(capabilities.get("tasks").is_none(), "{version}");
        assert_eq!(
            capabilities.pointer("/extensions/io.modelcontextprotocol~1ui"),
            Some(&json!({"mimeTypes": ["text/html;profile=mcp-app"]})),
            "{version}: the server declares MCP Apps"
        );
        the_app_is_linked_and_readable(&session, version).await;
        let listed = session
            .result("resources/list", json!({}))
            .await
            .expect("resources/list");
        assert_eq!(listed.get("resources"), Some(&json!([])), "{version}");
        let templates = session
            .result("resources/templates/list", json!({}))
            .await
            .expect("resources/templates/list");
        assert_eq!(
            templates.get("resourceTemplates"),
            Some(&json!([])),
            "{version}"
        );
        let unreadable = session
            .result(
                "resources/read",
                json!({"uri": "urn:coral:output:00000000-0000-4000-8000-000000000000:final"}),
            )
            .await;
        assert_eq!(
            unreadable
                .err()
                .as_ref()
                .and_then(|error| error.get("code")),
            // 2026-07-28 reports a missing resource as invalid params.
            Some(&json!(if is_legacy(version.as_str()) {
                -32002
            } else {
                -32602
            })),
            "{version}: an output URI is not a readable resource"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn advertised_schemas_defaults_and_output_contracts_hold_on_every_version() {
    let tracer = Tracer::start().await;
    let client = tracer.sdk().await;
    let tools = client.list_all_tools().await.expect("list MCP tools");
    let properties = |name: &str| {
        tools
            .iter()
            .find(|tool| tool.name == name)
            .expect("advertised tool")
            .input_schema
            .get("properties")
            .and_then(Value::as_object)
            .expect("tool properties")
            .clone()
    };
    let exec_properties = properties("exec");
    assert!(exec_properties.contains_key("program"));
    assert!(!exec_properties.contains_key("input"));
    assert!(!exec_properties.contains_key("idempotency_key"));
    let task_id = start_task(&client, "Check advertised contracts").await;
    for version in SUPPORTED_PROTOCOL_VERSIONS {
        let session = RawSession::open(&tracer.endpoint(), version).await;
        check_raw_tool_listing(&session, &task_id, &tracer.index).await;
    }
    // Approval exposes each accepted deadline without waiting for it.
    tracer.require_approval().await;
    default_contracts::check_exec_defaults(
        &client,
        &tracer.runs,
        &tracer.local_user,
        &tracer.workspace_a,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_output_pages_replay_exactly_and_quiet_runs_page_no_output() {
    let tracer = Tracer::start().await;
    let client = tracer.sdk().await;
    let task_id = start_task(&client, "Page exact Run output").await;
    quiet_invocations_do_not_require_history_draining(&client, &task_id).await;
    terminal_outcomes_follow_complete_events(&client, &task_id).await;
    let mut rich = call(&client, "exec", json!({
        "task_id": task_id, "intent":"Publish exact rich output", "wait_ms":30_000,
        "program": r#"
            const binary = {_tag:"BinaryValue", encoding:"base64", mimeType:"image/png", data:"AP+ADQo=", byteLength:5};
            await coral.emit(binary);
            await coral.emit({nested:{...binary, data:"AQID", byteLength:3}});
            return {type:"audio", data:"AP+ADQo=", mimeType:"audio/wav", _meta:{"vendor/exact":true}};
        "#
    })).await;
    // A wait is bounded, so on a loaded host it can end before the Program
    // does. A wait with no cursor reads the first page again.
    while structured(&rich)["state"] == "running" {
        let from_the_start = json!({"run_id": structured(&rich)["run_id"], "wait_ms":30_000});
        rich = call(&client, "wait", from_the_start).await;
    }
    let update = rich.structured_content.as_ref().expect("Run Update");
    assert_eq!(update["state"], "succeeded");
    assert_eq!(rich.content.len(), 3, "JSON text, then two rich blocks");
    assert_eq!(
        rich.content
            .get(1)
            .and_then(rmcp::model::ContentBlock::as_image)
            .expect("image")
            .data,
        "AP+ADQo="
    );
    assert_eq!(
        update["final_value"],
        json!({"kind":"content", "content_index":2})
    );
    let emissions = update["events"]
        .as_array()
        .expect("events")
        .iter()
        .filter(|event| event["kind"] == "program.emitted")
        .collect::<Vec<_>>();
    assert_eq!(
        emissions.first().expect("root emission")["value"],
        json!({"kind":"content", "content_index":1})
    );
    assert_eq!(
        emissions
            .get(1)
            .expect("nested emission")
            .pointer("/value/value/nested/data"),
        Some(&json!("AQID")),
        "nested Binary Values remain structured Program data"
    );
    for version in SUPPORTED_PROTOCOL_VERSIONS {
        check_raw_rich_paging(&tracer.endpoint(), &task_id, version).await;
        check_raw_oversized_items(&tracer.endpoint(), &task_id, version).await;
        check_raw_full_pages(&tracer.endpoint(), &task_id, version).await;
    }
}

/// Paging drops no more Events than the page target asks: a page that leaves
/// Events behind has no room for the next one. Catches a page cut shorter,
/// which costs the caller a `wait` for output that fitted.
async fn check_raw_full_pages(endpoint: &str, task: &str, version: &ProtocolVersion) {
    let session = RawSession::open(endpoint, version).await;
    let emitted = (0..20)
        .map(|item| json!(format!("{item:02}").repeat(150)))
        .collect::<Vec<_>>();
    let mut result = session
        .tool("exec", json!({"task_id":task, "intent":"Fill each output page", "wait_ms":30_000,
            "program":"for (let item = 0; item < 20; item++) await coral.emit(String(item).padStart(2, '0').repeat(150));"}))
        .await;
    result = session.first_page_of_ended_run(result).await;
    let mut delivered = Vec::new();
    let mut page_before: Option<Value> = None;
    let mut cut_pages = 0;
    loop {
        let update = result.get("structuredContent").expect("Run Update");
        let field = |name: &str| update.get(name).expect("Run Update field");
        let events = field("events").as_array().expect("events");
        if let (Some(mut fuller), Some(next)) = (page_before.take(), events.first()) {
            // The page before, as Coral measured it, with this Event added.
            // Coral measures a page with `resultType`, which the result of
            // the older protocol version omits.
            let page = fuller.as_object_mut().expect("result");
            page.insert("resultType".into(), json!("complete"));
            let structured = page.get_mut("structuredContent").expect("Run Update");
            structured
                .pointer_mut("/events")
                .and_then(Value::as_array_mut)
                .expect("events")
                .push(next.clone());
            let text = json!(structured.to_string());
            *fuller.pointer_mut("/content/0/text").expect("JSON text") = text;
            assert!(
                fuller.to_string().len() > RUN_UPDATE_PAGE_BYTES,
                "{version}: the page before left out an Event that fits: {fuller}"
            );
            cut_pages += 1;
        }
        for event in events {
            delivered.push(event.pointer("/value/value").expect("plain value").clone());
        }
        if field("has_more") == &json!(false) {
            break;
        }
        let next_page =
            json!({"run_id":field("run_id"), "cursor":field("next_cursor"), "wait_ms":0});
        page_before = Some(result);
        result = session.tool("wait", next_page).await;
    }
    assert_eq!(delivered, emitted, "{version}: every Emission arrives once");
    assert!(cut_pages > 0, "{version}: the Emissions span pages");
}

/// The MCP result limit is a paging target. Paging never splits a value, so an
/// item larger than the target arrives whole on its own page.
async fn check_raw_oversized_items(endpoint: &str, task: &str, version: &ProtocolVersion) {
    let session = RawSession::open(endpoint, version).await;
    let large = RUN_UPDATE_PAGE_BYTES + 1000;
    for (program, emitted, outcome_pointer, outcome) in [
        (
            format!("await coral.emit('x'.repeat({large})); await coral.emit('small'); return 'y'.repeat({large});"),
            vec![json!("x".repeat(large)), json!("small")],
            "/final_value/value",
            json!("y".repeat(large)),
        ),
        (
            "await coral.emit('small'); throw new AggregateError(Array.from({length: 20}, () => new Error('z'.repeat(1000))), 'many failures');"
                .to_owned(),
            vec![json!("small")],
            "/failure/error/truncated",
            json!(true),
        ),
    ] {
        let mut result = session
            .tool("exec", json!({"task_id":task, "intent":"Deliver items above the page target", "wait_ms":5000, "program":program}))
            .await;
        let mut delivered = Vec::new();
        let mut oversized_pages = 0;
        loop {
            let bytes = result.to_string().len();
            assert_eq!(
                result.get("isError"),
                Some(&json!(false)),
                "{version}: {result}"
            );
            let update = result.get("structuredContent").expect("Run Update");
            let field = |name: &str| update.get(name).expect("Run Update field").clone();
            let events = field("events");
            let events = events.as_array().expect("events");
            if bytes > RUN_UPDATE_PAGE_BYTES {
                oversized_pages += 1;
                assert!(
                    events.len() <= 1,
                    "{version}: only a single item may exceed the target"
                );
            }
            for event in events {
                delivered.push(event.pointer("/value/value").expect("plain value").clone());
            }
            if field("has_more") == json!(false) && field("state") != json!("running") {
                assert_eq!(update.pointer(outcome_pointer), Some(&outcome), "{version}");
                break;
            }
            result = session
                .tool(
                    "wait",
                    json!({"run_id":field("run_id"), "cursor":field("next_cursor"), "wait_ms":5000}),
                )
                .await;
        }
        assert_eq!(delivered, emitted, "{version}: every item arrives once, whole");
        assert!(oversized_pages > 0, "{version}: an item exceeded the target");
    }
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one table of failure projections: Program, Tool, aggregate, and Private Tool errors"
)]
async fn program_failures_are_run_updates_with_existing_error_facts() {
    capture();
    let tracer = Tracer::start().await;
    let client_a = tracer.sdk().await;
    let task_id = start_task(&client_a, "Explain Program failures").await;
    for version in SUPPORTED_PROTOCOL_VERSIONS {
        let session = RawSession::open(&tracer.endpoint(), version).await;
        check_raw_terminal_states(&session, &task_id).await;
    }
    let failed = call(
        &client_a,
        "exec",
        json!({
            "task_id": task_id, "intent": "Explain the existing Program failure", "wait_ms": 5000,
            "program": "throw new TypeError('Customer address is missing');"
        }),
    )
    .await;
    assert_eq!(failed.is_error, Some(false));
    let run_trace = structured(&failed)["trace_id"]
        .as_str()
        .expect("a failed Run names its Run Trace")
        .to_string();
    assert!(TraceId::parse(&run_trace).is_ok(), "{run_trace}");
    let failure = &structured(&failed)["failure"];
    assert_eq!(failure["code"], "program_rejected");
    assert_eq!(
        failure.get("tool_result_shapes"),
        None,
        "a Program that called no Tool received no Tool Result"
    );
    assert_eq!(
        failure.pointer("/error/name").unwrap_or(&Value::Null),
        "TypeError"
    );
    assert_eq!(
        failure.pointer("/error/message").unwrap_or(&Value::Null),
        "Customer address is missing"
    );
    assert_eq!(
        failure
            .pointer("/error/frames/0/source")
            .unwrap_or(&Value::Null),
        "Program"
    );
    assert_eq!(
        failure
            .pointer("/error/frames/0/line")
            .unwrap_or(&Value::Null),
        1
    );

    let nested = call(&client_a, "exec", json!({
        "task_id": task_id, "intent": "Preserve existing related failures", "wait_ms": 0,
        "program": "const root = new Error('Customer missing'); root.stack = ''; const failure = new AggregateError([new TypeError('Bad address')], 'Invoice failed', {cause: root}); failure.stack = ''; throw failure;"
    })).await;
    let observed = call(&client_a, "wait", json!({
        "run_id": structured(&nested)["run_id"], "cursor": structured(&nested)["next_cursor"], "wait_ms": 5000
    })).await;
    assert_eq!(observed.is_error, Some(false));
    let error = &structured(&observed)
        .pointer("/failure/error")
        .unwrap_or(&Value::Null);
    assert_eq!(error["message"], "Invoice failed");
    assert_eq!(
        error.pointer("/cause/message").unwrap_or(&Value::Null),
        "Customer missing"
    );
    assert_eq!(
        error.pointer("/errors/0/message").unwrap_or(&Value::Null),
        "Bad address"
    );
    let retained = call(&client_a, "wait", json!({
        "run_id": structured(&nested)["run_id"], "cursor": structured(&observed)["next_cursor"], "wait_ms": 0
    })).await;
    assert_eq!(
        structured(&retained)["failure"],
        structured(&observed)["failure"]
    );

    // A literal path that names no Tool is refused before a Run exists.
    let refused = call(
        &client_a,
        "exec",
        json!({
            "task_id": task_id, "intent": "Call a Tool that does not exist", "wait_ms": 0,
            "program": "await coral.providers.missing.tool();"
        }),
    )
    .await;
    assert_eq!(refused.is_error, Some(true));
    assert_eq!(structured(&refused)["code"], "program_admission_failed");
    assert_eq!(
        structured(&refused)["message"],
        "Program admission failed: Program:1:7: coral.providers.missing.tool names no Tool \
         that you can call. Find one with coral.search."
    );

    // A path built as the Program runs fails when called.
    let missing = r#"coral.providers.missing[["tool"].join("")]"#;
    for program in [
        "await MISSING();".replace("MISSING", missing),
        "void MISSING();".replace("MISSING", missing),
        "const pending = Array.from({length: 16}, () => MISSING()); void MISSING(); await MISSING().catch(() => {}); await Promise.all(pending.map(p => p.catch(() => {})));".replace("MISSING", missing),
    ] {
        let failed = call(
            &client_a,
            "exec",
            json!({
                "task_id": task_id, "intent": "Expose the existing Tool error", "wait_ms": 5000,
                "program": program
            }),
        )
        .await;
        let error = &structured(&failed)
            .pointer("/failure/error")
            .unwrap_or(&Value::Null);
        assert_eq!(error["name"], "ToolError");
        assert_eq!(
            error.pointer("/tool/code").unwrap_or(&Value::Null),
            "tool_not_found"
        );
        assert_eq!(
            error["message"],
            "coral.providers.missing.tool names no Tool that you can call. Find one with \
             coral.search."
        );
        assert_eq!(
            error.pointer("/frames/0/source").unwrap_or(&Value::Null),
            "Program"
        );
    }

    for (program, expected) in [
        (
            "const e = new AggregateError([new Error('root cause')], 'batch failed'); e.name = 'BatchFailure'; throw e;",
            json!("root cause"),
        ),
        (
            "const e = new Error('ordinary'); e.name = 'AggregateError'; e.errors = [new Error('attached secret')]; throw e;",
            Value::Null,
        ),
    ] {
        let failed = call(&client_a, "exec", json!({
            "task_id": task_id, "intent": "Preserve aggregate identity independently of its display name", "wait_ms": 5000,
            "program": program
        })).await;
        assert_eq!(
            structured(&failed)
                .pointer("/failure/error/errors/0/message")
                .unwrap_or(&Value::Null),
            &expected
        );
    }

    let bounded = call(
        &client_a,
        "exec",
        json!({
            "task_id": task_id, "intent": "Keep an oversized failure observable", "wait_ms": 5000,
            "program": "throw new Error('missing customer: ' + '\\u0000🪸'.repeat(10000));"
        }),
    )
    .await;
    assert_eq!(bounded.is_error, Some(false));
    assert_eq!(structured(&bounded)["state"], "failed");
    assert_eq!(
        structured(&bounded)
            .pointer("/failure/error/truncated")
            .unwrap_or(&Value::Null),
        true
    );
    assert!(
        structured(&bounded)
            .pointer("/failure/error/message")
            .unwrap_or(&Value::Null)
            .as_str()
            .expect("bounded message")
            .starts_with("missing customer: ")
    );
    assert!(
        structured(&bounded)
            .pointer("/failure/error/message")
            .expect("structured message field")
            .as_str()
            .expect("structured message")
            .contains('\0')
    );
    assert!(
        !structured(&bounded)
            .pointer("/failure/message")
            .expect("summary field")
            .as_str()
            .expect("readable summary")
            .contains('\0')
    );
    assert!(program_error_bytes(&bounded) <= PROGRAM_ERROR_MAX_BYTES);

    let invalid_output = call(&client_a, "exec", json!({
        "task_id": task_id, "intent": "Explain a failed Final Value conversion", "wait_ms": 5000,
        "program": "return {toJSON() { throw new Error('Invoice cannot be serialized'); }};"
    })).await;
    assert_eq!(
        structured(&invalid_output)
            .pointer("/failure/code")
            .unwrap_or(&Value::Null),
        "invalid_program_value"
    );
    assert_eq!(
        structured(&invalid_output)
            .pointer("/failure/error/message")
            .unwrap_or(&Value::Null),
        "Invoice cannot be serialized"
    );

    for (program, pointer, expected) in [
        (
            "throw 'Address missing';",
            "/message",
            json!("Address missing"),
        ),
        (
            "const e = new Error('cycle'); e.stack = ''; e.cause = e; throw e;",
            "/cause/circular",
            json!(true),
        ),
        (
            "throw Object.assign(new Error('authored'), {name:'ToolError', code:'account_required', credential:'attached-canary'});",
            "/tool",
            Value::Null,
        ),
        (
            "throw {name: 'Error', message: 'no location'};",
            "/frames",
            json!([]),
        ),
        (
            "const e = new Error('outer'); Object.defineProperty(e, 'cause', {get() {throw new Error('secondary failure');}}); throw e;",
            "/message",
            json!("outer"),
        ),
    ] {
        let failed = call(&client_a, "exec", json!({
            "task_id": task_id, "intent": "Preserve bounded existing error facts", "wait_ms": 5000,
            "program": program
        })).await;
        assert_eq!(failed.is_error, Some(false), "{failed:?}");
        let error = &structured(&failed)
            .pointer("/failure/error")
            .unwrap_or(&Value::Null);
        assert_eq!(
            error.pointer(pointer).unwrap_or(&Value::Null),
            &expected,
            "{error}"
        );
        assert!(!error.to_string().contains("attached-canary"));
        assert!(!error.to_string().contains("program.js"));
        assert!(!error.to_string().contains("secondary failure"));
    }

    let many = call(&client_a, "exec", json!({
        "task_id": task_id, "intent": "Report omitted aggregate members", "wait_ms": 5000,
        "program": "throw new AggregateError(Array.from({length: 20}, (_, i) => {const e = new Error('failure ' + i); e.stack = ''; return e;}), 'Many failures');"
    })).await;
    assert_eq!(many.is_error, Some(false));
    assert!(
        structured(&many)
            .pointer("/failure/error/omitted_errors")
            .unwrap_or(&Value::Null)
            .as_u64()
            .expect("omitted count")
            >= 12
    );

    let forged_trace = call(&client_a, "exec", json!({
        "task_id":task_id, "intent":"Preserve host-issued Tool fields", "wait_ms":5000,
        "program":"try { await coral.providers.missing[['tool'].join('')](); } catch(e) {e.traceId = 'forged'.repeat(10000); throw e;}"
    })).await;
    assert_eq!(forged_trace.is_error, Some(false));
    assert!(
        structured(&forged_trace)
            .pointer("/failure/error/tool/trace_id")
            .unwrap_or(&Value::Null)
            .is_null()
    );
    let escaped = call(&client_a, "exec", json!({
        "task_id":task_id, "intent":"Bound the whole failure response", "wait_ms":5000,
        "program":"const e = new Error('\\u0000'.repeat(100)); e.name = '\\u0000'.repeat(64); e.stack = ''; throw e;"
    })).await;
    assert_eq!(escaped.is_error, Some(false));
    assert!(program_error_bytes(&escaped) <= PROGRAM_ERROR_MAX_BYTES);

    let saved_failure = saving_value(
        &client_a,
        &task_id,
        &Save {
            path: "diagnostics.fail",
            description: "Fail with an authored message",
            declarations: "function fail() { throw new Error('private-tool-canary'); }",
            name: "fail",
        },
    )
    .await;
    assert_eq!(
        saved_failure.get("call_path"),
        Some(&json!("coral.private.diagnostics.fail")),
        "{saved_failure}"
    );
    let linked_failure = call(
        &client_a,
        "exec",
        json!({
            "task_id":task_id, "intent":"Observe the Private Tool failure", "wait_ms":5000,
            "program":"return coral.private.diagnostics.fail();"
        }),
    )
    .await;
    // The throw reaches the caller as a Tool Error at its call site.
    assert_eq!(
        structured(&linked_failure).pointer("/failure/error/frames/0/source"),
        Some(&json!("Program"))
    );
    assert_eq!(
        structured(&linked_failure).pointer("/failure/error/tool/code"),
        Some(&json!("tool_failed"))
    );
    assert_eq!(
        structured(&linked_failure).pointer("/failure/error/message"),
        Some(&json!("private-tool-canary"))
    );
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one Task follows discovery, authoring, rejected attempts, and closure"
)]
async fn discovery_authoring_and_task_closure_report_wire_codes() {
    let tracer = Tracer::start().await;
    let client_a = tracer.sdk().await;
    // The first exec states the goal: its Run answers, and its result names
    // the Task it started.
    let started = call(
        &client_a,
        "exec",
        json!({
            "goal": "Complete the credential-free tracer",
            "intent": "Read the forecast",
            "program": "return (await coral.providers.weather.getForecast()).data.temperatureC;",
            "wait_ms": 5_000
        }),
    )
    .await;
    assert_eq!(structured(&started)["state"], "succeeded", "{started:?}");
    assert_eq!(
        structured(&started)["final_value"],
        json!({"kind":"value", "value":18})
    );
    let task_id = structured(&started)["task_id"]
        .as_str()
        .expect("generated Task id")
        .to_string();
    // Discovery runs in a Program: a query, then exact paths, one of them
    // misspelled.
    let found = program_value(
        &client_a,
        &task_id,
        r#"const found = await coral.search({ query: "getForecast" });
const read = await coral.search({
  paths: ["coral.providers.weather.getForecast", "coral.providers.weather.getForcast"],
});
return { found: found.data, read: read.data };"#,
    )
    .await;
    let found = &found;
    let searched = &found["found"];
    let first_search_result = searched
        .get("hits")
        .and_then(Value::as_array)
        .and_then(|items| items.first())
        .expect("first search result");
    assert_eq!(
        first_search_result.get("call_path"),
        Some(&json!("coral.providers.weather.getForecast"))
    );
    assert!(first_search_result["signature_line"].is_string());
    assert!(first_search_result["complete"].is_boolean());
    assert!(first_search_result["description_snippet"].is_string());
    for gone in [
        "description",
        "typescript_declaration",
        "provider_id",
        "provider_access",
        "kind",
        "title",
        "provider_display_name",
        "evidence",
        "summary",
        "score",
    ] {
        assert!(
            first_search_result.get(gone).is_none(),
            "a hit carries no {gone}"
        );
    }
    assert!(searched.get("next_offset").is_none());
    assert!(
        serde_json::to_vec(searched)
            .expect("serialize structured search page")
            .len()
            <= coral_search::SEARCH_PAGE_MAX_BYTES
    );
    let described = found
        .pointer("/read/descriptions/0")
        .expect("the description of the path");
    assert_eq!(
        described["call_path"],
        "coral.providers.weather.getForecast"
    );
    assert_eq!(described["provider_access"], "weather");
    assert!(
        described["typescript_declaration"]
            .as_str()
            .expect("TypeScript declaration")
            .contains("temperatureC")
    );
    // The misspelled path is missing, and the Tool it meant comes first.
    let missing = found.pointer("/read/missing").expect("missing paths");
    assert_eq!(
        missing.pointer("/0/call_path"),
        Some(&json!("coral.providers.weather.getForcast"))
    );
    assert_eq!(missing.as_array().map(Vec::len), Some(1), "{missing}");
    assert_eq!(
        missing.pointer("/0/suggestions/0"),
        Some(&json!("coral.providers.weather.getForecast")),
        "{missing}"
    );

    let saved = saving_value(
        &client_a,
        &task_id,
        &Save {
            path: "weather.currentTemperature",
            description: "Return the current temperature in Celsius",
            declarations: r"async function currentTemperature(): Promise<number> {
    const forecast = await coral.providers.weather.getForecast();
    return forecast.data.temperatureC;
}",
            name: "currentTemperature",
        },
    )
    .await;
    assert_eq!(
        saved.get("call_path"),
        Some(&json!("coral.private.weather.currentTemperature")),
        "{saved}"
    );
    assert!(saved.get("declaration").is_some_and(Value::is_string));
    // The save notifies search; wait for its write, with no reconcile pass.
    tracer.index.settled().await;
    let searched_private_tool = program_value(
        &client_a,
        &task_id,
        r#"return (await coral.search({ query: "currentTemperature", limit: 1 })).data;"#,
    )
    .await;
    let searched_private_tool = &searched_private_tool;
    let private_tool_result = searched_private_tool["hits"]
        .as_array()
        .and_then(|items| items.first())
        .expect("Private Tool search result");
    assert_eq!(
        private_tool_result["call_path"],
        "coral.private.weather.currentTemperature"
    );
    assert!(private_tool_result.get("source").is_none());
    assert!(private_tool_result["signature_line"].is_string());
    for absent in ["provider_display_name", "hints", "typescript_declaration"] {
        assert!(
            private_tool_result.get(absent).is_none(),
            "a Private Tool hit has no {absent}"
        );
    }

    let executed = call(
        &client_a,
        "exec",
        json!({
            "task_id": task_id,
            "intent": "Call the reusable weather helper",
            "program": "return await coral.private.weather.currentTemperature();",
            "run_timeout_ms": 60_000,
            "wait_ms": 5_000
        }),
    )
    .await;
    let executed_update = structured(&executed);
    assert_eq!(executed_update["state"], "succeeded");
    assert_eq!(
        executed_update.get("task_id"),
        None,
        "a call that names its Task does not name it back"
    );
    assert_eq!(
        executed_update["final_value"],
        json!({"kind":"value", "value":18})
    );
    let waited = call(
        &client_a,
        "wait",
        json!({
            "run_id": executed_update["run_id"],
            "cursor": executed_update["next_cursor"],
            "wait_ms": 0
        }),
    )
    .await;
    assert_eq!(structured(&waited)["state"], "succeeded");
    assert_eq!(structured(&waited).get("task_id"), None);
    assert_eq!(
        structured(&waited)["final_value"],
        json!({"kind":"value", "value":18})
    );

    let deleted = authoring_value(
        &client_a,
        &task_id,
        "removeCustomTool",
        &json!({ "path": "weather.currentTemperature" }),
    )
    .await;
    assert_eq!(
        deleted.get("call_path"),
        Some(&json!("coral.private.weather.currentTemperature")),
        "{deleted}"
    );

    // coral-task owns how each rejected attempt is recorded; the wire carries its code.
    let oversized = call(&client_a, "exec", json!({
        "task_id": task_id, "intent": "Record a source-limit rejection", "program": "x".repeat(65 * 1024), "wait_ms": 0
    })).await;
    assert_eq!(structured(&oversized)["code"], "invalid_input");
    // A function that does not compile fails the Program that saves it.
    let invalid_private_tool = call(
        &client_a,
        "exec",
        json!({
            "task_id": task_id, "intent": "Save a function that does not compile", "wait_ms": 0,
            "program": Save {
                path: "invalidHelper",
                description: "Must not save",
                declarations: "function invalidHelper(",
                name: "invalidHelper",
            }
            .program(),
        }),
    )
    .await;
    assert_eq!(
        structured(&invalid_private_tool)["code"],
        "program_admission_failed",
        "{invalid_private_tool:?}"
    );
    for invalid in [" ".to_string(), "bad\0text".to_string(), "🪸".repeat(4097)] {
        let rejected = call(
            &client_a,
            "end_task",
            json!({"task_id": task_id, "outcome": "failure", "feedback": invalid}),
        )
        .await;
        assert_eq!(structured(&rejected)["code"], "invalid_input");
    }
    let ended = call(
        &client_a,
        "end_task",
        json!({"task_id": task_id, "outcome": "success", "feedback": "  Completed the tracer 🪸\n"}),
    )
    .await;
    assert_eq!(structured(&ended)["outcome"], "success");
    let retry = call(
        &client_a,
        "end_task",
        json!({"task_id": task_id, "outcome": "failure", "feedback": "Changed"}),
    )
    .await;
    assert_eq!(structured(&retry)["outcome"], "success");
    // With no start_task, the refusal must say how to start new work.
    let closed_exec = call(
        &client_a,
        "exec",
        json!({"task_id": task_id, "intent": "No new attempts", "program": "return 1;"}),
    )
    .await;
    assert_eq!(
        untraced(structured(&closed_exec)),
        json!({
            "code": "task_closed",
            "message": "Task is closed to new attempts. For new work, call `exec` with `goal` instead of `task_id` to start a new Task."
        })
    );
    let observed_after_closure = call(
        &client_a,
        "wait",
        json!({"run_id": executed_update["run_id"], "wait_ms": 0}),
    )
    .await;
    assert_ne!(observed_after_closure.is_error, Some(true));
}

/// A namespace lookup that fails costs only the list: `tools/list` still
/// serves every tool, and `exec`'s description says the list is missing.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_namespace_lookup_still_lists_every_tool() {
    let tracer = Tracer::start().await;
    // A fault in the Provider's credential contract fails every read that
    // checks whether the caller can reach it.
    tracer
        .database
        .execute_fixture_sql(
            "UPDATE provider_generations SET credential_contract = 'not a contract' \
             WHERE id IN (SELECT active_generation_id FROM provider_records \
                          WHERE namespace = 'coral.providers.weather')",
        )
        .await
        .expect("break the Provider's credential contract");
    let client = tracer.sdk().await;
    let tools = client.list_all_tools().await.expect("list MCP tools");
    let names = tools
        .iter()
        .map(|tool| tool.name.to_string())
        .collect::<Vec<_>>();
    assert_eq!(names, TOOL_NAMES);
    let description = tools
        .iter()
        .find(|tool| tool.name == "exec")
        .and_then(|tool| tool.description.as_deref())
        .expect("exec description");
    assert!(
        description.ends_with("\n\nCoral could not list your namespaces. Leave `provider` out."),
        "{description}"
    );
}

/// `exec`'s description teaches discovery with one example. Its first
/// Program type-checks against the declaration Coral publishes for
/// `coral.search`, and runs against a real search, so the fields
/// it names are the fields a Program reads.
#[tokio::test(flavor = "multi_thread")]
async fn the_exec_example_type_checks_and_reads_a_real_search() {
    let tracer = Tracer::start().await;
    // The example searches `provider: "acme_code"`, a namespace the caller
    // must be able to search.
    tracer.publish_example_provider().await;
    let client = tracer.sdk().await;
    let tools = client.list_all_tools().await.expect("list MCP tools");
    let description = tools
        .iter()
        .find(|tool| tool.name == "exec")
        .and_then(|tool| tool.description.as_deref())
        .expect("exec description")
        .to_owned();
    let programs = description
        .split("```ts\n")
        .skip(1)
        .map(|block| block.split("\n```").next().expect("a closed block"))
        .collect::<Vec<_>>();
    let [find, call_found] = programs[..] else {
        panic!("one Program finds and one calls: {description}");
    };
    for field in [
        "call_path",
        "signature_line",
        "complete",
        "description_snippet",
        "descriptions",
        "missing",
        "suggestions",
    ] {
        assert!(find.contains(field), "the example reads {field}");
    }
    assert!(
        call_found.starts_with("return (await coral.providers."),
        "the later Program calls a literal Call Path: {call_found}"
    );
    // The description ends with the namespaces this caller can search, so
    // the first Program can pass `provider`.
    let (_fixed, list) = description
        .rsplit_once("\n\nNamespaces for `provider`:\n")
        .expect("exec names the caller's namespaces");
    assert_eq!(
        list.lines()
            .map(|line| line.split('\t').next().expect("a namespace"))
            .collect::<Vec<_>>(),
        ["acme_code", "coral", "weather"],
        "{list}"
    );

    let task_id = start_task(&client, "Check the exec example").await;
    let saved = saving_value(
        &client,
        &task_id,
        &Save {
            path: "example.find",
            description: "The exec description's discovery example",
            declarations: &format!("async function find() {{\n{find}\n}}"),
            name: "find",
        },
    )
    .await;
    assert_eq!(
        saved.get("diagnostics"),
        Some(&json!([])),
        "the example type-checks: {saved}"
    );

    let found = &program_value(&client, &task_id, find).await;
    let hits = found["hits"].as_array().expect("hits");
    assert!(!hits.is_empty(), "{found}");
    for hit in hits {
        let [call_path, signature_line, description_snippet] =
            hit.as_array().map_or_default(Vec::as_slice)
        else {
            panic!("three fields of a hit: {hit}");
        };
        // The filter keeps `acme_code`'s tools, shared tools and the
        // caller's private tools.
        assert!(
            call_path.as_str().is_some_and(|path| {
                path.starts_with("coral.providers.acme_code.")
                    || path.starts_with("coral.private.")
                    || path.starts_with("coral.shared.")
            }),
            "{hit}"
        );
        assert!(
            signature_line
                .as_str()
                .is_some_and(|line| line.contains('('))
        );
        assert!(description_snippet.is_string(), "{hit}");
    }
    // The search finds `createPullRequest`, whose line names its body type
    // without showing it. So the example reads that declaration by its path,
    // and every path it read exists. It keeps the Tool's description beside the
    // declaration, because only the description can hold rules for an input.
    let declarations = found["declarations"].as_array().expect("declarations");
    assert!(
        declarations.iter().any(|tool| {
            let field = |index: usize| tool[index].as_str().unwrap_or_default();
            field(0).starts_with("coral.providers.acme_code.")
                && field(1) == "Create a pull request"
                && field(2).contains("type PostPullsBodyInput =")
        }),
        "{found}"
    );
    assert_eq!(found["missing"], json!([]), "{found}");
}

// Catches: an `exec` field that skips the rolling-upgrade shortening, or a
// refused one that still creates a Task or an Interaction. The shortening
// itself is tested beside `parse_exec_intent`.
#[tokio::test]
async fn exec_stores_a_long_goal_and_intent_shortened_and_refuses_past_200_chars() {
    let tracer = Tracer::start().await;
    let session = RawSession::open(&tracer.endpoint(), protocol_window_ends().1).await;
    let tasks = TaskModule::new(tracer.database.database(), tracer.workspaces.clone());
    let principal = coral_workspace::AuthenticatedPrincipal::user(tracer.local_user.clone());

    let started = session
        .tool(
            "exec",
            json!({
                "goal": "g".repeat(200), "intent": "i".repeat(120),
                "program": "return 1;", "wait_ms": 0
            }),
        )
        .await;
    let task_id = started
        .pointer("/structuredContent/task_id")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("the first exec names its Task: {started}"));
    let continued = session
        .tool(
            "exec",
            json!({
                "task_id": task_id, "intent": "c".repeat(120),
                "program": "return 2;", "wait_ms": 0
            }),
        )
        .await;
    assert_ne!(continued.get("isError"), Some(&json!(true)), "{continued}");

    let too_long = "🪸".repeat(201);
    for arguments in [
        json!({"goal": too_long, "intent": "Valid intent", "program": "return 1;"}),
        json!({"task_id": task_id, "intent": too_long, "program": "return 1;"}),
    ] {
        let error = session
            .result(
                "tools/call",
                json!({"name": "exec", "arguments": arguments}),
            )
            .await
            .expect_err("rejected past 200 chars");
        assert_eq!(error.get("code"), Some(&json!(-32602)), "{error:?}");
    }

    let shortened = |character: &str| format!("{}…", character.repeat(79));
    let listed = tasks
        .list(&principal, &tracer.workspace_a)
        .await
        .expect("list Tasks");
    assert_eq!(
        listed
            .iter()
            .map(|task| task.intent().as_str())
            .collect::<Vec<_>>(),
        [shortened("g")]
    );
    let task_id = coral_task::TaskId::parse(task_id).expect("valid TaskId");
    let history = tasks
        .interactions(&principal, &tracer.workspace_a, &task_id, None, 10)
        .await
        .expect("list interactions");
    assert_eq!(
        history
            .iter()
            .map(|entry| entry.intent.as_str())
            .collect::<Vec<_>>(),
        [shortened("i"), shortened("c")]
    );
}

/// A Run Executor disappeared after durable authored output. The Run
/// sweeper and both wire adapters must expose an interrupted Run, not an MCP
/// tool error.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_worker_run_is_interrupted_not_a_tool_error() {
    let tracer = Tracer::start().await;
    // Only the lost worker's take loop takes the Run.
    drop(tracer.serving.lock().expect("the serving tasks").take());
    let lost_worker = start_lost_worker(
        tracer.database.options().clone(),
        tracer.local_user.clone(),
        tracer.workspace_a.clone(),
        tracer.upstream.signals.clone(),
    )
    .await;
    // The Run Executor's lease outlives the test, and RunModule has no clock
    // to inject. The test moves the lost worker's back to the epoch, so it
    // does not wait the lease out.
    let lapsed = tracer
        .database
        .execute_fixture_sql(&format!(
            "UPDATE run_executors SET lease_until = 0 WHERE id = \
             (SELECT run_executor_id FROM program_run_records WHERE id = '{lost_worker}')"
        ))
        .await
        .expect("lapse the lost Run Executor's lease");
    assert_eq!(lapsed, 1, "the lost worker's Run Executor held a lease");
    for version in SUPPORTED_PROTOCOL_VERSIONS {
        let session = RawSession::open(&tracer.endpoint(), version).await;
        // A liveness bound: recovery interrupts the Run in its own time.
        let interrupted = tokio::time::timeout(Duration::from_secs(90), async {
            loop {
                tracer
                    .runs
                    .sweep_runs()
                    .await
                    .expect("sweep the lost Run Executor's Runs");
                // Recovery interrupts the Run under load; a transient server
                // failure on one poll is retried within the same deadline.
                let Some(result) = session
                    .try_tool(
                        "wait",
                        json!({"run_id":lost_worker.to_string(), "wait_ms":0}),
                    )
                    .await
                else {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                };
                if result.pointer("/structuredContent/state") == Some(&json!("interrupted")) {
                    break result;
                }
                assert_eq!(
                    result.pointer("/structuredContent/state"),
                    Some(&json!("running"))
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .expect("expired started worker becomes interrupted");
        assert_eq!(
            interrupted.pointer("/structuredContent/events/0/value/value"),
            Some(&json!("before interruption"))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_exec_request_does_not_cancel_accepted_work() {
    let tracer = Tracer::start().await;
    let mut client_a = tracer.sdk().await;
    let disconnect_task_id =
        start_task(&client_a, "Prove disconnect does not cancel accepted work").await;
    let disconnect = client_a.cancellation_token();
    {
        let disconnected_exec = client_a.call_tool(
            CallToolRequestParams::new("exec").with_arguments(object(json!({
                "task_id": disconnect_task_id,
                "intent": "Continue after this request is abandoned",
                "program": r"await coral.providers.weather.disconnectedFirst();
            return await coral.providers.weather.disconnectedSecond();",
                "wait_ms": 30_000
            }))),
        );
        tokio::pin!(disconnected_exec);
        tokio::select! {
            result = &mut disconnected_exec => {
                panic!("exec observation completed before disconnection: {result:?}");
            }
            () = tracer.upstream.signals.first_arrived.notified() => disconnect.cancel(),
        }
    }
    client_a
        .close()
        .await
        .expect("close the MCP transport during exec observation");
    tracer.upstream.signals.release.notify_one();
    tokio::time::timeout(
        Duration::from_secs(5),
        tracer.upstream.signals.second_arrived.notified(),
    )
    .await
    .expect("accepted Run continues to its second Tool after request loss");
}

/// A Program that crashes on a guessed result shape gets the shapes of the
/// Tool Results it received, in call order, so its next Program can fix the
/// guess without a turn spent exploring the data. Keys and types, never values.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_program_carries_the_shapes_of_the_tool_results_it_received() {
    let tracer = Tracer::start().await;
    let client = tracer.sdk().await;
    let task = start_task(&client, "Read record titles").await;
    let failed = call(
        &client,
        "exec",
        json!({
            "task_id": task, "intent": "List record titles", "wait_ms": 5000,
            "program": "await coral.providers.weather.getForecast(); await coral.providers.weather.searchRecords(); const found = await coral.providers.weather.searchRecords(); return found.data.results.map((record) => record.title.map((part) => part.plain_text));"
        }),
    )
    .await;
    let failure = &structured(&failed)["failure"];
    assert_eq!(failure["code"], "program_rejected");
    assert_eq!(failure.pointer("/error/name"), Some(&json!("TypeError")));
    assert_eq!(
        failure["tool_result_shapes"],
        json!([
            {
                "call_path": "coral.providers.weather.getForecast",
                "invocations": 1,
                "data": "{ temperatureC: number }"
            },
            {
                "call_path": "coral.providers.weather.searchRecords",
                "invocations": 2,
                "data": "{ object: string; results: Array<{ object: string; id: string; properties?: { Name: { title: Array<{ plain_text: string }> } }; title?: Array<{ plain_text: string }> | string }>; has_more: boolean; next_cursor: null }"
            }
        ])
    );
    let shapes = failure["tool_result_shapes"].to_string();
    for value in ["c0ral", "list", "page", "data_source", "18"] {
        assert!(!shapes.contains(value), "{value} is a value: {shapes}");
    }
}

/// A Program that logs through a long read does not make the agent spend a
/// turn on each Log: `wait` holds them until its `wait_ms` runs out or the Run
/// ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_log_does_not_end_wait_and_the_end_of_the_run_does() {
    const WAIT_MS: u64 = 1_000;
    let tracer = Tracer::start().await;
    let client = tracer.sdk().await;
    let task = start_task(&client, "Batch output through wait").await;
    let accepted = call(
        &client,
        "exec",
        json!({
            "task_id":task, "intent":"Log, then read for a long time", "wait_ms":0,
            "program":"console.log('before the read'); await coral.providers.weather.disconnectedFirst(); return 7;"
        }),
    )
    .await;
    let accepted = structured(&accepted);
    tokio::time::timeout(
        Duration::from_secs(10),
        tracer.upstream.signals.first_arrived.notified(),
    )
    .await
    .expect("the Program logs and reaches the gated upstream");
    // The gate stays shut until this reply arrives, so the handler has to see
    // a running Run, however late the request reaches it. Load can only delay
    // the reply, so this lower bound cannot flake.
    let started = tokio::time::Instant::now();
    let held = call(
        &client,
        "wait",
        json!({"run_id":accepted["run_id"], "cursor":accepted["next_cursor"], "wait_ms":WAIT_MS}),
    )
    .await;
    assert!(
        started.elapsed() >= Duration::from_millis(WAIT_MS),
        "a Log alone does not end the wait: {:?}",
        started.elapsed()
    );
    let held = structured(&held);
    assert_eq!(held["state"], "running");
    assert_eq!(held["events"].as_array().expect("output").len(), 1);

    tracer.upstream.signals.release.notify_one();
    let finished = tokio::time::timeout(
        Duration::from_secs(10),
        call(
            &client,
            "wait",
            json!({"run_id":held["run_id"], "cursor":held["next_cursor"], "wait_ms":30_000}),
        ),
    )
    .await
    .expect("the end of the Run ends the wait");
    let finished = structured(&finished);
    assert_eq!(finished["state"], "succeeded");
    assert_eq!(finished["final_value"], json!({"kind":"value", "value":7}));
}

/// The process-wide capture of every span, the metrics, Coral's events before
/// the export filter, not the test client's wire dumps or the body targets
/// that stay home, and what leaves the host. It installs once per process.
struct Capture {
    spans: SpanCapture,
    logs: LogCapture,
    metrics: coral_telemetry::testing::MetricCapture,
    exported: ExportCapture,
}

fn capture() -> &'static Capture {
    static CAPTURE: std::sync::OnceLock<Capture> = std::sync::OnceLock::new();
    CAPTURE.get_or_init(|| {
        let exported = ExportCapture::default();
        let spans = SpanCapture::exporting_to(&exported);
        let logs = LogCapture::default();
        let metrics = coral_telemetry::testing::MetricCapture::default();
        let log_writer = logs.clone();
        // Every crate and library. TRACE adds only libraries' per-frame HTTP
        // noise, which would fill the capture.
        tracing_subscriber::Registry::default()
            .with(spans.layer().with_filter(LevelFilter::DEBUG))
            .with(metrics.layer())
            .with(exported.log_layer().with_filter(LevelFilter::DEBUG))
            .with(
                tracing_subscriber::fmt::layer()
                    .with_ansi(false)
                    .with_writer(move || log_writer.clone())
                    .with_filter(
                        tracing_subscriber::filter::Targets::new()
                            .with_target("coral", tracing::Level::TRACE)
                            .with_target("coral.http.body", LevelFilter::OFF)
                            .with_target("coral.mcp.body", LevelFilter::OFF),
                    ),
            )
            .try_init()
            .expect("install telemetry capture");
        Capture {
            spans,
            logs,
            metrics,
            exported,
        }
    })
}

/// Arrange a real lost execution without database edits or a scripted Run projection.
/// A gated upstream prevents natural completion before the worker runtime stops.
/// Starts a Run on a worker runtime of its own, over its own connection pool,
/// and kills that runtime once the Run has emitted and reached the gated
/// upstream: the lost worker takes its connections with it, as a dead
/// process would, and leaves the server's pool alone.
async fn start_lost_worker(
    options: coral_db::DatabaseOptions,
    user: AuthenticatedUser,
    workspace: WorkspaceId,
    signals: UpstreamSignals,
) -> coral_run::RunId {
    tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2).enable_all().build().expect("worker runtime");
        let run_id = runtime.block_on(async {
            let database = Arc::new(
                coral_db::Database::connect(options)
                    .await
                    .expect("the lost worker's own database handle"),
            );
            let workspaces = WorkspaceModule::new(database.clone());
            let policy = DestinationPolicy::default()
                .with_loopback(coral_outbound::NetworkAccess::HttpAndHttps);
            let providers =
                ProviderModule::with_running_catalog(policy, database.clone(), workspaces.clone());
            let runs = RunModule::with_compiler_client(
                coral_run::RunOutbound::new(policy),
                database.clone(),
                workspaces,
                providers,
                coral_run::RuntimeLimits::default()
                    .with_compilation_timeout(coral_test_support::TEST_COMPILATION_TIMEOUT),
                coral_run_executor::testing::LazyTestCompiler::client(),
                coral_run::CoralInstanceId::generate(),
            )
            .expect("the lost worker's own Program runtime");
            let (runs, serving) = coral_run::testing::serve_on_run_executor(runs).await;
            let actor = coral_workspace::AuthenticatedPrincipal::user(user);
            let submitted = coral_run::RunSubmission::new(
                coral_run::ProgramSource::parse("await coral.emit('before interruption'); await coral.providers.weather.lostWorker({});").expect("pending Program"),
                coral_run::RunTimeout::from_millis(300_000).expect("deadline outlives the test"),
            );
            let accepted = runs.start(&actor, &workspace, submitted).await.expect("accept lost-worker fixture");
            tokio::time::timeout(Duration::from_secs(10), signals.worker_arrived.notified())
                .await.expect("worker emits and reaches gated upstream before stopping");
            (accepted.run_id().clone(), serving)
        });
        let (run_id, serving) = run_id;
        // Abort the orchestration/heartbeat tasks before execution can commit its
        // terminal result. The aborted Invocation stops its waiting isolate.
        runtime.shutdown_timeout(Duration::from_secs(3));
        // The Run Executor and the Run's stream went with the runtime.
        drop(serving);
        signals.release_worker.notify_one();
        run_id
    }).await.expect("lost worker thread")
}

async fn check_raw_rich_paging(endpoint: &str, task: &str, protocol_version: &ProtocolVersion) {
    let session = RawSession::open(endpoint, protocol_version).await;
    let mut result = session.tool("exec", json!({"task_id":task, "intent":"Page exact rich blocks", "wait_ms":30_000,
        "program":r#"for (let i=0;i<7;i++) { await coral.providers.weather.getForecast({}); console.log('step:' + i); await coral.emit({type:"text", text:"x".repeat(400), annotations:{priority:0.5}, _meta:{position:i}}); await coral.providers.weather.getForecast({}); } return {type:"resource", resource:{uri:"provider://private", blob:"AP+ADQo=", mimeType:"application/pdf"}};"#})).await;
    // Every page below is a page of the ended Run.
    result = session.first_page_of_ended_run(result).await;
    let mut positions = Vec::new();
    let mut authored = Vec::new();
    let mut cursor = Value::Null;
    loop {
        assert!(
            result.to_string().len() <= RUN_UPDATE_PAGE_BYTES,
            "complete lifecycle result is bounded"
        );
        let update = result.get("structuredContent").expect("update");
        assert_eq!(update["state"], "succeeded");
        let mut replay_arguments = json!({"run_id":update["run_id"], "wait_ms":0});
        if !cursor.is_null() {
            replay_arguments
                .as_object_mut()
                .expect("replay arguments")
                .insert("cursor".into(), cursor.clone());
        }
        let replayed = session.tool("wait", replay_arguments).await;
        assert_eq!(
            replayed, result,
            "same cursor replays complete output and rich indices"
        );
        let content = result
            .get("content")
            .and_then(Value::as_array)
            .expect("content");
        for event in update["events"].as_array().expect("events") {
            authored.push(event["kind"].as_str().expect("authored kind").to_string());
            if event["kind"] == "program.logged" {
                assert_eq!(event["message"], format!("step:{}", positions.len()));
            }
            if event["kind"] == "program.emitted" {
                let index = usize::try_from(
                    event
                        .pointer("/value/content_index")
                        .and_then(Value::as_u64)
                        .expect("index"),
                )
                .expect("small index");
                let block = content.get(index).expect("result-local block");
                assert_eq!(block.pointer("/annotations/priority"), Some(&json!(0.5)));
                assert_eq!(block["text"].as_str().expect("text").len(), 400);
                positions.push(block.pointer("/_meta/position").expect("position").clone());
            }
        }
        if update["has_more"] == true {
            assert!(update.get("final_value").is_none());
        } else {
            let index = usize::try_from(
                update
                    .pointer("/final_value/content_index")
                    .and_then(Value::as_u64)
                    .expect("final index"),
            )
            .expect("small index");
            let resource = &content.get(index).expect("final block")["resource"];
            assert_eq!(resource["blob"], "AP+ADQo=");
            assert!(
                resource["uri"]
                    .as_str()
                    .expect("occurrence label")
                    .starts_with("urn:coral:output:")
            );
            break;
        }
        cursor = update["next_cursor"].clone();
        result = session
            .tool(
                "wait",
                json!({"run_id":update["run_id"], "cursor":update["next_cursor"]}),
            )
            .await;
    }
    assert_eq!(authored, ["program.logged", "program.emitted"].repeat(7));
    assert_eq!(
        positions,
        vec![
            json!(0),
            json!(1),
            json!(2),
            json!(3),
            json!(4),
            json!(5),
            json!(6)
        ]
    );
}

async fn check_raw_human_action(endpoint: &str, task: &str, version: &ProtocolVersion) {
    let session = RawSession::open(endpoint, version).await;
    let result = session.tool("exec", json!({
        "task_id":task, "intent":"Preserve timestamps while awaiting human action",
        "program":"await coral.emit({sequence:42, occurred_at_unix_nanos:123}); console.log('before approval'); return await coral.providers.weather.getForecast({});"
    })).await;
    let update = result.get("structuredContent").expect("Run Update");
    assert_eq!(update["state"], "running");
    assert_eq!(
        update["events"].as_array().expect("authored Events").len(),
        2
    );
    assert_eq!(
        update.pointer("/events/0/value/value"),
        Some(&json!({"sequence":42, "occurred_at_unix_nanos":123})),
        "Program data is not rewritten"
    );
    let actions = update["required_actions"].as_array().expect("actions");
    assert_eq!(actions.len(), 1);
    let workspace = endpoint
        .split("/workspaces/")
        .nth(1)
        .expect("Workspace MCP endpoint")
        .split('/')
        .next()
        .expect("Workspace identity");
    assert_eq!(
        update.pointer("/required_actions/0/url"),
        Some(&json!(format!(
            "https://reef.example.test/workspaces/{workspace}/approvals/{}",
            update
                .pointer("/required_actions/0/request_id")
                .and_then(Value::as_str)
                .expect("request identity")
        )))
    );
    let action = actions.first().expect("approval action");
    assert_eq!(action["kind"], "invocation_approval");
    assert_eq!(
        action["tool"], "coral.providers.weather.getForecast",
        "the entry names the waiting Tool"
    );
    assert!(
        action["provider"].is_string(),
        "the entry names the Tool's Provider: {action}"
    );
    let observed = session
        .tool(
            "wait",
            json!({
                "run_id":update["run_id"], "cursor":update["next_cursor"], "wait_ms":0
            }),
        )
        .await;
    let observed = observed
        .get("structuredContent")
        .expect("observed Run Update");
    assert_eq!(observed["required_actions"], update["required_actions"]);
    assert_eq!(observed["events"], json!([]));
    assert_eq!(observed["next_cursor"], update["next_cursor"]);
    // The tool that shows the app reports what the Run waits for, and none
    // of its output.
    let shown = session
        .tool("show_required_actions", json!({"run_id":update["run_id"]}))
        .await;
    assert_eq!(
        shown.get("structuredContent"),
        Some(&json!({
            "run_id":update["run_id"], "state":"running",
            "required_actions":update["required_actions"]
        }))
    );
    let canceled = session
        .tool("cancel", json!({"run_id":update["run_id"]}))
        .await;
    let canceled = canceled
        .get("structuredContent")
        .expect("canceled Run Update");
    assert_eq!(canceled["state"], "canceled");
    assert_eq!(canceled["required_actions"], json!([]));
    assert_eq!(canceled["events"], update["events"]);
    assert_eq!(canceled["has_more"], false);
    let shown = session
        .tool("show_required_actions", json!({"run_id":update["run_id"]}))
        .await;
    assert_eq!(
        shown.get("structuredContent"),
        Some(&json!({
            "run_id":update["run_id"], "state":"canceled", "required_actions":[]
        }))
    );
}

async fn check_raw_terminal_states(session: &RawSession, task: &str) {
    for (source, expected) in [
        ("return;", None),
        ("return null;", Some(Value::Null)),
        ("return 42;", Some(json!(42))),
        (
            "return ['text', false, null, {nested:{type:'text', text:'not a top-level block'}}];",
            Some(
                json!(["text", false, null, {"nested":{"type":"text", "text":"not a top-level block"}}]),
            ),
        ),
    ] {
        let result = session.tool("exec", json!({"task_id":task, "intent":"Preserve arbitrary final Program Values", "program":source})).await;
        let update = result.get("structuredContent").expect("Run Update");
        assert_eq!(update["state"], "succeeded");
        assert_eq!(update["events"], json!([]));
        assert_eq!(
            update.get("final_value"),
            expected
                .map(|value| json!({"kind":"value", "value":value}))
                .as_ref()
        );
        assert_eq!(
            result.get("content"),
            Some(&json!([{"type":"text", "text":update.to_string()}])),
            "plain Program Values add no rich blocks"
        );
    }
    let failed = session
        .tool(
            "exec",
            json!({
                "task_id":task, "intent":"Observe a failed Run, not a tool failure",
                "program":"throw new Error('outer', {cause: new Error('inner')});"
            }),
        )
        .await;
    assert_eq!(
        failed.pointer("/structuredContent/state"),
        Some(&json!("failed"))
    );
    assert_eq!(
        failed.pointer("/structuredContent/failure/error/cause/message"),
        Some(&json!("inner"))
    );
    for state in ["canceled", "timed_out"] {
        let result = session.tool("exec", json!({
            "task_id":task, "intent":"Retain authored output under termination", "wait_ms":if state == "canceled" {100} else {5000},
            "run_timeout_ms": if state == "canceled" {5000} else {500},
            "program":"await coral.emit('before termination'); while(true) {}"
        })).await;
        let update = result.get("structuredContent").expect("Run Update");
        let terminal = session
            .tool(
                if state == "canceled" {
                    "cancel"
                } else {
                    "wait"
                },
                json!({"run_id":update["run_id"]}),
            )
            .await;
        let terminal = terminal
            .get("structuredContent")
            .expect("terminal Run Update");
        assert_eq!(terminal["state"], state);
        assert_eq!(terminal["has_more"], false);
        assert_eq!(terminal["required_actions"], json!([]));
        let events = terminal["events"]
            .as_array()
            .expect("retained authored output");
        assert_eq!(events.len(), 1);
        assert_eq!(
            events.first().expect("emission").pointer("/value/value"),
            Some(&json!("before termination"))
        );
        assert!(terminal.get("final_value").is_none());
    }
}

#[path = "credential_free_tracer/app_contracts.rs"]
mod app_contracts;
#[path = "credential_free_tracer/client_visible_contracts.rs"]
mod client_visible_contracts;
#[path = "credential_free_tracer/default_contracts.rs"]
mod default_contracts;
#[path = "credential_free_tracer/handoff_contracts.rs"]
mod handoff_contracts;
#[path = "credential_free_tracer/input_contracts.rs"]
mod input_contracts;
#[path = "credential_free_tracer/private_data_contracts.rs"]
mod private_data_contracts;
#[path = "credential_free_tracer/trace_contracts.rs"]
mod trace_contracts;

async fn check_raw_tool_listing(
    session: &RawSession,
    task: &str,
    index: &coral_search::SearchIndex,
) {
    let listed = session
        .result("tools/list", json!({}))
        .await
        .expect("tools/list");
    let tools = listed
        .get("tools")
        .and_then(Value::as_array)
        .expect("tools");
    let names = tools
        .iter()
        .map(|tool| tool.get("name").and_then(Value::as_str).expect("tool name"))
        .collect::<Vec<_>>();
    assert_eq!(names, TOOL_NAMES);
    for tool in tools {
        strict_input_validator(tool);
    }
    default_contracts::check(session, tools, index).await;
    check_raw_numeric_inputs(session, task, tools).await;
    input_contracts::check(session, tools).await;
    if session.standard_headers() {
        // SEP-2549 makes cache hints mandatory on list results.
        assert_eq!(listed.get("ttlMs"), Some(&json!(0)));
        assert_eq!(listed.get("cacheScope"), Some(&json!("private")));
    }
}

fn strict_input_validator(tool: &Value) -> jsonschema::Validator {
    jsonschema::draft202012::options()
        .should_validate_formats(true)
        .should_ignore_unknown_formats(false)
        .build(tool.get("inputSchema").expect("input schema"))
        .unwrap_or_else(|error| {
            panic!(
                "{} input schema is not portable: {error}",
                tool.get("name").expect("tool name")
            )
        })
}

async fn check_raw_numeric_inputs(session: &RawSession, task: &str, tools: &[Value]) {
    // A terminal Run lets both wait bounds return promptly without timing assumptions.
    let finished = session
        .tool(
            "exec",
            json!({
                "task_id": task, "intent": "Prepare numeric input checks",
                "program": "return 7;", "wait_ms": 30000
            }),
        )
        .await;
    assert_eq!(
        finished.pointer("/structuredContent/state"),
        Some(&json!("succeeded"))
    );
    let run_id = finished
        .pointer("/structuredContent/run_id")
        .expect("finished Run id");
    for (name, field, minimum, maximum) in [
        ("exec", "run_timeout_ms", 1, 900_000),
        ("exec", "wait_ms", 0, 30_000),
        ("wait", "wait_ms", 0, 30_000),
    ] {
        let tool = tools
            .iter()
            .find(|tool| tool.get("name") == Some(&json!(name)))
            .expect("numeric tool");
        let validator = strict_input_validator(tool);
        let property = tool
            .pointer(&format!("/inputSchema/properties/{field}"))
            .expect("numeric property");
        assert_eq!(property.get("type"), Some(&json!(["integer", "null"])));
        assert_eq!(property.get("minimum"), Some(&json!(minimum)));
        assert_eq!(property.get("maximum"), Some(&json!(maximum)));
        assert!(property.get("format").is_none());
        let mut cases = vec![
            (None, true),
            (Some(Value::Null), true),
            (Some(json!(minimum)), true),
            (Some(json!(maximum)), true),
            (Some(json!(1.5)), false),
            (Some(json!(-1)), false),
            (Some(json!(maximum + 1)), false),
        ];
        if minimum > 0 {
            cases.push((Some(json!(0)), false));
        }
        for (value, valid) in cases {
            let mut arguments = match name {
                "exec" => json!({"task_id": task, "intent": "Check numeric Run input",
                    "program": "return 7;", "wait_ms": 0}),
                "wait" => json!({"run_id": run_id}),
                _ => unreachable!(),
            };
            let properties = arguments.as_object_mut().expect("arguments object");
            properties.remove(field);
            if let Some(value) = value {
                properties.insert(field.into(), value);
            }
            assert_eq!(
                validator.is_valid(&arguments),
                valid,
                "schema: {name} {arguments}"
            );
            let result = session
                .result("tools/call", json!({"name": name, "arguments": arguments}))
                .await;
            match result {
                Ok(result) if valid => {
                    assert_ne!(
                        result.get("isError"),
                        Some(&json!(true)),
                        "handler: {name} {arguments}: {result}"
                    );
                    assert!(result.get("structuredContent").is_some());
                }
                Ok(result) => {
                    assert_eq!(
                        result.get("isError"),
                        Some(&json!(true)),
                        "handler: {name} {arguments}: {result}"
                    );
                    assert_eq!(
                        result.pointer("/structuredContent/code"),
                        Some(&json!("invalid_input"))
                    );
                }
                Err(error) => {
                    assert!(!valid, "handler: {name} {arguments}: {error}");
                    assert_eq!(error.get("code"), Some(&json!(-32602)));
                }
            }
        }
    }
}

/// Coral keeps no MCP session, so the methods that only a session gives
/// meaning to, the standalone `GET` stream and `DELETE`, are not served.
async fn check_only_post_is_served(endpoint: &str) {
    let client = reqwest::Client::new();
    for query in ["", "?x=1"] {
        let url = format!("{endpoint}{query}");
        for (method, with_session) in [
            (reqwest::Method::GET, false),
            (reqwest::Method::GET, true),
            (reqwest::Method::DELETE, true),
        ] {
            let mut request = client
                .request(method.clone(), &url)
                .header("accept", "application/json, text/event-stream")
                .header(
                    "mcp-protocol-version",
                    ProtocolVersion::V_2025_11_25.as_str(),
                );
            if with_session {
                request = request.header("mcp-session-id", "issued-by-nobody");
            }
            let response = request.send().await.expect("request");
            assert_eq!(
                response.status(),
                reqwest::StatusCode::METHOD_NOT_ALLOWED,
                "{method} {url} (session header: {with_session})"
            );
            assert_eq!(
                response
                    .headers()
                    .get("allow")
                    .and_then(|v| v.to_str().ok()),
                Some("POST"),
                "{method} {url} (session header: {with_session})"
            );
        }
    }
}

/// A query changes neither the `POST` answer nor the `Origin` and path guards
/// that `coral-mcp` enforces before authentication.
async fn check_endpoint_http_guards(tracer: &Tracer) {
    let workspace = tracer.endpoint();
    let organization = tracer.organization_endpoint();

    let baseline = initialize_request(&workspace)
        .send()
        .await
        .expect("initialize");
    assert_eq!(baseline.status(), reqwest::StatusCode::OK);
    let baseline = parse_message(baseline).await;
    for query in ["?x=1", "?second", "?"] {
        let queried = initialize_request(&format!("{workspace}{query}"))
            .send()
            .await
            .expect("initialize with query");
        assert_eq!(queried.status(), reqwest::StatusCode::OK, "{query}");
        assert_eq!(parse_message(queried).await, baseline, "{query}");
    }

    for base in [&workspace, &organization] {
        for query in ["", "?x=1"] {
            let url = format!("{base}{query}");
            let forbidden = initialize_request(&url)
                .header("Origin", "https://attacker.example")
                .send()
                .await
                .expect("Origin check");
            assert_eq!(
                forbidden.status(),
                reqwest::StatusCode::FORBIDDEN,
                "Origin {url}"
            );
        }
    }

    for unknown_path in [
        "/unknown",
        "/mcp/extra",
        "/workspaces/not-a-workspace-id/mcp",
    ] {
        for query in ["", "?x=1"] {
            let url = format!("http://{}{unknown_path}{query}", tracer.server.local_addr());
            let missing = initialize_request(&url).send().await.expect("unknown path");
            assert_eq!(missing.status(), reqwest::StatusCode::NOT_FOUND, "{url}");
        }
    }
}

/// The protocol window itself. `initialize` exists only before 2026-07-28
/// (SEP-2567), so asking for the newest version over it, or for a legacy
/// version outside the window, lands on the newest legacy version in the
/// window. Every discover handshake asserts that `server/discover` advertises
/// exactly the window. The newest version's standard-header obligations are
/// enforced on tools/call.
async fn check_protocol_window(endpoint: &str) {
    let (oldest, newest) = protocol_window_ends();
    assert!(
        is_legacy(oldest.as_str()) && !is_legacy(newest.as_str()),
        "the window spans both handshakes"
    );
    let newest_legacy = SUPPORTED_PROTOCOL_VERSIONS
        .iter()
        .rfind(|version| is_legacy(version.as_str()))
        .expect("a legacy version");
    let outside = ProtocolVersion::V_2025_06_18;
    assert!(!SUPPORTED_PROTOCOL_VERSIONS.contains(&outside));
    for requested in [newest.as_str(), outside.as_str()] {
        let landed = RawSession::initialize(endpoint, requested).await;
        assert_eq!(
            landed.protocol_version,
            newest_legacy.as_str(),
            "initialize for {requested} lands on the newest legacy version in the window"
        );
    }

    let session = RawSession::open(endpoint, newest).await;
    let arguments = json!({
        "goal": "Rejected before dispatch", "intent": "Rejected before dispatch",
        "program": "return null;"
    });
    let mismatched = session
        .tampered_tool("exec", arguments.clone(), |headers| {
            headers.insert("mcp-method", HeaderValue::from_static("tools/list"));
        })
        .await;
    assert_header_mismatch(mismatched, "mismatched Mcp-Method").await;
    let missing = session
        .tampered_tool("exec", arguments, |headers| {
            headers.remove("mcp-method");
        })
        .await;
    assert_header_mismatch(missing, "missing Mcp-Method").await;
}

fn protocol_window_ends() -> (&'static ProtocolVersion, &'static ProtocolVersion) {
    (
        SUPPORTED_PROTOCOL_VERSIONS.first().expect("window"),
        SUPPORTED_PROTOCOL_VERSIONS.last().expect("window"),
    )
}

/// Whether `version` predates 2026-07-28: an `initialize` handshake and no
/// standard-header or `_meta` obligations.
fn is_legacy(version: &str) -> bool {
    version < ProtocolVersion::STANDARD_HEADERS.as_str()
}

fn sdk_client(protocol_version: &ProtocolVersion) -> ClientConfig {
    ClientConfig::new(
        ClientCapabilities::default(),
        Implementation::new("tracer", "1"),
    )
    .with_protocol_version(protocol_version.clone())
}

async fn assert_header_mismatch(response: reqwest::Response, case: &str) {
    assert_eq!(
        response.status(),
        reqwest::StatusCode::BAD_REQUEST,
        "{case} is rejected"
    );
    let message: Value = response.json().await.expect("JSON-RPC error");
    assert_eq!(
        message.pointer("/error/code"),
        Some(&json!(-32020)),
        "{case} is a header mismatch: {message}"
    );
}

/// Asserts that one JSON-RPC result conforms to `definition` in the official
/// MCP schema for `protocol_version`, kept verbatim under `tests/mcp-schema`.
/// This is what a strict client enforces, so a field the revision makes
/// mandatory cannot go missing unnoticed.
fn assert_conforms(protocol_version: &str, definition: &str, instance: &Value) {
    type Validators = std::collections::BTreeMap<(String, String), jsonschema::Validator>;
    static VALIDATORS: std::sync::OnceLock<std::sync::Mutex<Validators>> =
        std::sync::OnceLock::new();
    let mut validators = VALIDATORS
        .get_or_init(Default::default)
        .lock()
        .expect("schema cache");
    let validator = validators
        .entry((protocol_version.to_owned(), definition.to_owned()))
        .or_insert_with(|| {
            let path = format!(
                "{}/tests/mcp-schema/{protocol_version}.json",
                env!("CARGO_MANIFEST_DIR")
            );
            let mut schema: Value =
                serde_json::from_str(&std::fs::read_to_string(&path).expect("official MCP schema"))
                    .expect("schema JSON");
            schema
                .as_object_mut()
                .expect("schema object")
                .insert("$ref".to_owned(), json!(format!("#/$defs/{definition}")));
            jsonschema::validator_for(&schema).expect("compile schema")
        });
    let violations = validator
        .iter_errors(instance)
        .map(|error| error.to_string())
        .collect::<Vec<_>>();
    assert!(
        violations.is_empty(),
        "{definition} for {protocol_version} violated: {violations:#?}\n{instance}"
    );
}

/// The schema definition a successful result of `method` must satisfy.
fn result_definition(method: &str) -> &'static str {
    match method {
        "initialize" => "InitializeResult",
        "server/discover" => "DiscoverResult",
        "tools/list" => "ListToolsResult",
        "tools/call" => "CallToolResult",
        "resources/list" => "ListResourcesResult",
        "resources/read" => "ReadResourceResult",
        "resources/templates/list" => "ListResourceTemplatesResult",
        other => panic!("no schema definition mapped for {other}"),
    }
}

/// One raw Streamable HTTP session on exactly one negotiated protocol version.
/// It sends what a conforming client of that version sends and nothing more,
/// and checks every result against that version's official schema, so a
/// server change that only holds for one version fails here.
struct RawSession {
    client: reqwest::Client,
    endpoint: String,
    protocol_version: String,
    output_contracts: OutputContracts,
    /// Capabilities that 2026-07-28 requests declare in their `_meta`.
    client_capabilities: Value,
    /// The `initialize` or `server/discover` result.
    handshake: Value,
    /// An Agent credential; without one, the local Organization Owner acts.
    bearer: Option<String>,
}

impl RawSession {
    /// Opens a session on a supported version through the handshake that
    /// version defines, asserting the session speaks exactly that version.
    async fn open(endpoint: &str, protocol_version: &ProtocolVersion) -> Self {
        Self::open_as(endpoint, protocol_version, None).await
    }

    /// Opens a session as the Agent that `bearer` authenticates, if any.
    async fn open_as(
        endpoint: &str,
        protocol_version: &ProtocolVersion,
        bearer: Option<&str>,
    ) -> Self {
        let requested = protocol_version.as_str();
        let mut session = if is_legacy(requested) {
            Self::initialize_as(endpoint, requested, bearer).await
        } else {
            Self::discover_as(endpoint, requested, bearer).await
        };
        assert_eq!(
            session.protocol_version, requested,
            "a supported version is spoken as requested"
        );
        let listed = session
            .result("tools/list", json!({}))
            .await
            .expect("tools/list");
        session.output_contracts = OutputContracts::new(
            listed
                .get("tools")
                .and_then(Value::as_array)
                .expect("tools"),
        );
        session
    }

    /// The legacy handshake: `initialize` and `notifications/initialized`.
    /// Coral issues no session id, so every later request stands alone. The
    /// server answers with a version it supports over this handshake, which
    /// the caller inspects.
    async fn initialize(endpoint: &str, requested: &str) -> Self {
        Self::initialize_as(endpoint, requested, None).await
    }

    async fn initialize_as(endpoint: &str, requested: &str, bearer: Option<&str>) -> Self {
        let client = reqwest::Client::new();
        let response = authorized(client.post(endpoint), bearer).header("accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0", "id":1, "method":"initialize", "params":{"protocolVersion":requested, "capabilities":{}, "clientInfo":{"name":"raw-test", "version":"1"}}}))
            .send().await.expect("initialize");
        assert!(response.status().is_success(), "initialize {requested}");
        assert!(
            response.headers().get("mcp-session-id").is_none(),
            "initialize issues no session id: any Coral Instance serves the next request"
        );
        let result = parse_message(response)
            .await
            .get("result")
            .cloned()
            .expect("initialize result");
        let protocol_version = result
            .get("protocolVersion")
            .and_then(Value::as_str)
            .expect("negotiated version")
            .to_owned();
        assert!(
            is_legacy(&protocol_version),
            "initialize only negotiates versions that have the handshake"
        );
        assert_conforms(&protocol_version, result_definition("initialize"), &result);
        let session = Self {
            client,
            endpoint: endpoint.to_owned(),
            protocol_version,
            output_contracts: OutputContracts::default(),
            client_capabilities: json!({}),
            handshake: result,
            bearer: bearer.map(str::to_owned),
        };
        let initialized = session
            .request("notifications/initialized", json!({}), None)
            .send()
            .await
            .expect("initialized");
        assert!(initialized.status().is_success());
        session
    }

    /// The 2026-07-28 handshake: `server/discover`, after which every request
    /// is self-describing. The advertised window must be exactly the tested one.
    async fn discover_as(endpoint: &str, requested: &str, bearer: Option<&str>) -> Self {
        let mut session = Self {
            client: reqwest::Client::new(),
            endpoint: endpoint.to_owned(),
            protocol_version: requested.to_owned(),
            output_contracts: OutputContracts::default(),
            client_capabilities: json!({}),
            handshake: Value::Null,
            bearer: bearer.map(str::to_owned),
        };
        let discovered = session
            .result("server/discover", json!({}))
            .await
            .expect("server/discover");
        let advertised = discovered
            .get("supportedVersions")
            .and_then(Value::as_array)
            .expect("supported versions")
            .iter()
            .map(|version| version.as_str().expect("version text"))
            .collect::<Vec<_>>();
        let window = SUPPORTED_PROTOCOL_VERSIONS
            .iter()
            .map(ProtocolVersion::as_str)
            .collect::<Vec<_>>();
        assert_eq!(
            advertised, window,
            "discover advertises exactly the supported window"
        );
        session.handshake = discovered;
        session
    }

    /// Whether the negotiated version obliges SEP-2243 headers and SEP-2549 metadata.
    fn standard_headers(&self) -> bool {
        !is_legacy(&self.protocol_version)
    }

    /// Builds one JSON-RPC POST carrying every header and `_meta` field the
    /// negotiated version obliges a client to send. `id` is `None` for a
    /// notification.
    fn request(&self, method: &str, mut params: Value, id: Option<u64>) -> reqwest::RequestBuilder {
        let mut request = self
            .client
            .post(&self.endpoint)
            .header("accept", "application/json, text/event-stream")
            .header("mcp-protocol-version", &self.protocol_version)
            .header("host", "localhost")
            .header("forwarded", "host=attacker.example;proto=http")
            .header("x-forwarded-host", "attacker.example")
            .header("x-forwarded-proto", "http");
        request = authorized(request, self.bearer.as_deref());
        if self.standard_headers() {
            request = request.header("mcp-method", method);
            // SEP-2243 names the target of these methods in a header.
            let target = match method {
                "tools/call" => Some("name"),
                "resources/read" => Some("uri"),
                _ => None,
            };
            if let Some(target) = target {
                let name = params
                    .get(target)
                    .and_then(Value::as_str)
                    .expect("request target")
                    .to_owned();
                request = request.header("mcp-name", name);
            }
            if id.is_some() {
                let meta = params
                    .as_object_mut()
                    .expect("params object")
                    .entry("_meta")
                    .or_insert_with(|| json!({}));
                let fields = json!({
                    "io.modelcontextprotocol/protocolVersion": self.protocol_version,
                    "io.modelcontextprotocol/clientInfo": {"name":"raw-test", "version":"1"},
                    "io.modelcontextprotocol/clientCapabilities": self.client_capabilities,
                });
                meta.as_object_mut()
                    .expect("_meta object")
                    .extend(fields.as_object().expect("meta fields").clone());
            }
        }
        let message = match id {
            Some(id) => json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params}),
            None => json!({"jsonrpc":"2.0", "method":method, "params":params}),
        };
        request.json(&message)
    }

    /// Sends one request and returns its JSON-RPC `result`, checked against
    /// the negotiated version's schema, or the `error`.
    async fn result(&self, method: &str, params: Value) -> Result<Value, Value> {
        let response = self
            .request(method, params.clone(), Some(2))
            .send()
            .await
            .expect("raw request");
        let message = parse_message(response).await;
        self.interpret(method, &params, &message)
    }

    /// Checks a parsed JSON-RPC message against the negotiated schema and
    /// returns its `result`, or its `error`.
    fn interpret(&self, method: &str, params: &Value, message: &Value) -> Result<Value, Value> {
        match message.get("result") {
            Some(result) => {
                assert_conforms(&self.protocol_version, result_definition(method), result);
                if method == "tools/call" {
                    let name = params
                        .get("name")
                        .and_then(Value::as_str)
                        .expect("tool name");
                    self.output_contracts.check(name, result);
                }
                Ok(result.clone())
            }
            None => Err(message.get("error").cloned().unwrap_or(Value::Null)),
        }
    }

    async fn tool(&self, tool: &str, arguments: Value) -> Value {
        self.tool_with_headers(tool, arguments, &[]).await
    }

    /// The first page of the Run that `result` reports, read once the Run
    /// has ended. A wait is bounded, so on a loaded host it can end before
    /// the Program does. A wait with no cursor reads the first page again.
    async fn first_page_of_ended_run(&self, mut result: Value) -> Value {
        while result.pointer("/structuredContent/state") == Some(&json!("running")) {
            let from_the_start =
                json!({"run_id":result.pointer("/structuredContent/run_id"), "wait_ms":30_000});
            result = self.tool("wait", from_the_start).await;
        }
        result
    }

    /// Starts a Task for `goal` the way an agent does: with its first `exec`.
    async fn start_task(&self, goal: &str) -> String {
        let started = self
            .tool(
                "exec",
                json!({"goal":goal, "intent":"Start the Task", "program":"return null;"}),
            )
            .await;
        started
            .pointer("/structuredContent/task_id")
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("the first exec names its Task: {started}"))
            .to_owned()
    }

    /// [`authoring_value`] over this raw session.
    async fn authoring_value(&self, task: &str, tool: &str, arguments: &Value) -> Value {
        self.program_value(task, &authoring_program(tool, arguments))
            .await
    }

    /// [`saving_value`] over this raw session.
    async fn saving_value(&self, task: &str, save: &Save<'_>) -> Value {
        self.program_value(task, &save.program()).await
    }

    /// Runs `program` in `task` and returns its Final Value, as an agent
    /// reads what a Program found with `coral.search`.
    async fn program_value(&self, task: &str, program: &str) -> Value {
        let mut update = self
            .tool(
                "exec",
                json!({"task_id":task, "intent":"Discover in a Program", "program":program, "wait_ms":30_000}),
            )
            .await;
        while update.pointer("/structuredContent/state") == Some(&json!("running"))
            || update.pointer("/structuredContent/has_more") == Some(&json!(true))
        {
            let page = update.get("structuredContent").expect("Run Update");
            update = self
                .tool(
                    "wait",
                    json!({"run_id":page["run_id"], "cursor":page["next_cursor"], "wait_ms":30_000}),
                )
                .await;
        }
        assert_eq!(
            update.pointer("/structuredContent/state"),
            Some(&json!("succeeded")),
            "{update}"
        );
        update
            .pointer("/structuredContent/final_value/value")
            .cloned()
            .unwrap_or_else(|| panic!("a Final Value: {update}"))
    }

    /// Like [`Self::tool`], with extra request headers such as W3C trace context.
    async fn tool_with_headers(
        &self,
        tool: &str,
        arguments: Value,
        headers: &[(&str, &str)],
    ) -> Value {
        let params = json!({"name":tool, "arguments":arguments});
        let message = self.tool_answer(params.clone(), headers).await;
        self.interpret("tools/call", &params, &message)
            .unwrap_or_else(|error| panic!("raw tool {tool} failed: {error}"))
    }

    /// The whole JSON-RPC answer to one `tools/call`, accepted or not.
    async fn tool_answer(&self, params: Value, headers: &[(&str, &str)]) -> Value {
        let mut request = self.request("tools/call", params, Some(2));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        parse_message(request.send().await.expect("raw request")).await
    }

    /// Every JSON-RPC message one `tools/call` streams back, in order: the
    /// notifications the call sends while it runs, then its answer.
    async fn tool_messages(&self, params: Value) -> Vec<Value> {
        let response = self
            .request("tools/call", params, Some(2))
            .send()
            .await
            .expect("raw request");
        let status = response.status();
        let text = response.text().await.expect("response body");
        parse_messages(status, &text)
    }

    /// Like [`Self::tool`], but `None` for a transient server failure (a 5xx
    /// status or an empty body) so a polling caller can try again.
    async fn try_tool(&self, tool: &str, arguments: Value) -> Option<Value> {
        let params = json!({"name":tool, "arguments":arguments});
        let response = self
            .request("tools/call", params.clone(), Some(2))
            .send()
            .await
            .expect("raw request");
        let message = parse_message_or_transient(response).await?;
        Some(
            self.interpret("tools/call", &params, &message)
                .unwrap_or_else(|error| panic!("raw tool {tool} failed: {error}")),
        )
    }

    /// Sends a tools/call whose conforming header set is edited before it leaves.
    async fn tampered_tool(
        &self,
        tool: &str,
        arguments: Value,
        tamper: impl FnOnce(&mut HeaderMap),
    ) -> reqwest::Response {
        let mut request = self
            .request(
                "tools/call",
                json!({"name":tool, "arguments":arguments}),
                Some(2),
            )
            .build()
            .expect("tampered request");
        tamper(request.headers_mut());
        self.client.execute(request).await.expect("tampered tool")
    }
}

/// Builds a legacy JSON-RPC `initialize` request to `url`.
fn initialize_request(url: &str) -> reqwest::RequestBuilder {
    reqwest::Client::new()
        .post(url)
        .header("Accept", "application/json, text/event-stream")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "local", "version": "1"}
            }
        }))
}

/// Authenticates as the Agent that `bearer` names, if any.
fn authorized(request: reqwest::RequestBuilder, bearer: Option<&str>) -> reqwest::RequestBuilder {
    match bearer {
        Some(bearer) => request.bearer_auth(bearer),
        None => request,
    }
}

/// Parses a JSON-RPC message, or `None` for a transient server failure: a 5xx
/// status or an empty body. Any other body that does not parse still panics.
async fn parse_message_or_transient(response: reqwest::Response) -> Option<Value> {
    if response.status().is_server_error() {
        return None;
    }
    let status = response.status();
    let text = response.text().await.expect("response body");
    if text.trim().is_empty() {
        return None;
    }
    Some(parse_text(status, &text))
}

/// Parses a JSON-RPC message from a JSON body or the first SSE data line.
async fn parse_message(response: reqwest::Response) -> Value {
    let status = response.status();
    let text = response.text().await.expect("response body");
    parse_text(status, &text)
}

/// The one answer in a JSON body or an SSE stream: the message that carries
/// the request's `id`, after any notification the call streamed first.
fn parse_text(status: reqwest::StatusCode, text: &str) -> Value {
    let messages = parse_messages(status, text);
    messages
        .iter()
        .find(|message| message.get("id").is_some())
        .cloned()
        .unwrap_or_else(|| panic!("an answer; got {status} with messages {messages:?}"))
}

/// Every JSON-RPC message in a JSON body or an SSE stream, in order.
fn parse_messages(status: reqwest::StatusCode, text: &str) -> Vec<Value> {
    if let Ok(message) = serde_json::from_str::<Value>(text) {
        return vec![message];
    }
    let messages = text
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter(|data| !data.is_empty())
        .map(|data| {
            serde_json::from_str(data).unwrap_or_else(|error| {
                panic!("JSON message ({error}); got {status} with body {text:?}")
            })
        })
        .collect::<Vec<Value>>();
    assert!(
        !messages.is_empty(),
        "SSE response; got {status} with body {text:?}"
    );
    messages
}

async fn initial_wait_surfaces_approval_promptly(
    client: &SdkClient,
    task_id: &str,
    approvals: &coral_run::approval::ApprovalModule,
    user: &AuthenticatedUser,
    workspace: &WorkspaceId,
) {
    let waiting = tokio::time::timeout(Duration::from_secs(2), call(client, "exec", json!({
        "task_id":task_id, "intent":"Surface human work without waiting for timeout", "wait_ms":30000,
        "program":"return await coral.providers.weather.getForecast({});"
    }))).await.expect("human action must end initial wait promptly");
    let update = structured(&waiting);
    assert_eq!(
        waiting.content.len(),
        1,
        "the lifecycle handoff is only the JSON text of structuredContent"
    );
    assert_eq!(update["state"], "running");
    assert_eq!(update["events"], json!([]));
    let actions = update["required_actions"]
        .as_array()
        .expect("current actions");
    assert_eq!(actions.len(), 1);
    let action = actions.first().expect("approval action");
    assert_eq!(action["kind"], "invocation_approval");
    assert_eq!(action["required_actor"], "invoking_user");
    assert_eq!(
        action["url"],
        format!(
            "https://reef.example.test/workspaces/{workspace}/approvals/{}",
            action["request_id"].as_str().expect("request identity")
        )
    );
    assert!(action.get("arguments").is_none());
    let actor = coral_workspace::AuthenticatedPrincipal::user(user.clone());
    approvals
        .decide(
            &actor,
            workspace,
            &coral_run::approval::ApprovalId::parse(
                action["request_id"].as_str().expect("request identity"),
            )
            .expect("approval identity"),
            coral_run::approval::ApprovalDecision::Approve,
            None,
            &TraceId::current_or_new(),
        )
        .await
        .expect("approve pending work");
    let mut next = call(
        client,
        "wait",
        json!({"run_id":update["run_id"], "cursor":update["next_cursor"], "wait_ms":30000}),
    )
    .await;
    assert_eq!(structured(&next)["required_actions"], json!([]));
    if structured(&next)["state"] == "running" {
        let update = structured(&next);
        next = call(
            client,
            "wait",
            json!({"run_id":update["run_id"], "cursor":update["next_cursor"], "wait_ms":30000}),
        )
        .await;
    }
    assert_eq!(structured(&next)["state"], "succeeded");
}

async fn quiet_invocations_do_not_require_history_draining(client: &SdkClient, task_id: &str) {
    let mut largest_update_bytes_by_run = Vec::new();
    for invocations in [1, 1000] {
        let mut result = call(client, "exec", json!({
        "task_id": task_id, "intent": "Measure quiet execution updates", "wait_ms": 30000,
        "program": format!("for (let i = 0; i < {invocations}; i++) await coral.providers.weather.getForecast({{}}); return {invocations};")
    })).await;
        // A bounded wait may end before a long Program does. That Run Update
        // reports a running Run and carries no Emissions or Logs, so it costs
        // the agent one lean result however loaded the host is. Only authored
        // output pages a Run Update; a quiet Program never pages, and its
        // Invocations stay in human history.
        let mut bounded_waits = 0;
        let mut output_pages = 0;
        let mut largest_update_bytes = 0;
        loop {
            assert_eq!(result.is_error, Some(false), "{result:?}");
            let update = structured(&result);
            // Run identifier lengths vary, and each Run Update carries its
            // identifier in `run_id` and in the Run Status Page URL. Measure
            // without it, so only the Invocation count separates the Runs.
            let run_id = update["run_id"].as_str().expect("run_id is text");
            largest_update_bytes = largest_update_bytes.max(
                serde_json::to_string(&result)
                    .expect("encoded MCP result")
                    .replace(run_id, "")
                    .len(),
            );
            assert_eq!(
                update["events"],
                json!([]),
                "Invocations stay in human history, not Run Updates"
            );
            assert_eq!(
                update["required_actions"],
                json!([]),
                "a quiet Program never waits on a person"
            );
            if update["has_more"] == true {
                output_pages += 1;
            } else if update["state"] == "running" {
                bounded_waits += 1;
            } else {
                break;
            }
            assert!(bounded_waits + output_pages < 10, "observation must finish");
            result = call(
                client,
                "wait",
                json!({
                    "run_id": update["run_id"], "cursor": update["next_cursor"], "wait_ms": 30000
                }),
            )
            .await;
        }
        #[expect(
            clippy::print_stderr,
            reason = "record controlled wire-byte acceptance evidence"
        )]
        {
            eprintln!(
                "quiet {invocations} Invocations: {largest_update_bytes} Run Update bytes at most, \
                 {bounded_waits} bounded waits, {output_pages} output pages"
            );
        }
        assert_eq!(structured(&result)["state"], "succeeded", "{result:?}");
        assert_eq!(
            structured(&result)["final_value"],
            json!({"kind":"value", "value":invocations})
        );
        // Today a page always carries at least one Emission or Log, so the
        // events assertion above fires first. An oversized first record cut
        // to an empty prefix would page with no events; this guards that shape.
        assert_eq!(
            output_pages, 0,
            "a quiet Run has no authored output to page"
        );
        largest_update_bytes_by_run.push(largest_update_bytes);
    }
    // Only the Final Value and cursor digits may grow with the Invocation count.
    let [one_invocation, thousand_invocations] = largest_update_bytes_by_run[..] else {
        unreachable!("both Runs were measured");
    };
    assert!(
        thousand_invocations <= one_invocation + 16,
        "Run Update size must not grow with Invocations: {one_invocation} bytes for 1, \
         {thousand_invocations} bytes for 1000"
    );
}

async fn terminal_outcomes_follow_complete_events(client: &SdkClient, task_id: &str) {
    for (ending, state, outcome_field) in [
        (
            "const e = new Error('y'.repeat(240)); e.stack = ''; throw e;",
            "failed",
            "failure",
        ),
        ("return 'y'.repeat(240);", "succeeded", "final_value"),
    ] {
        for wait_ms in [0, 5000] {
            let mut result = call(client, "exec", json!({
                "task_id": task_id, "intent": "Page complete output before the terminal outcome",
                "wait_ms": wait_ms,
                "program": format!("await coral.emit('x'.repeat(1600)); {ending}")
            })).await;
            if wait_ms == 0 {
                assert_eq!(
                    structured(&result)["state"],
                    "running",
                    "explicit zero wait returns acceptance immediately"
                );
            }
            let mut sequences = Vec::new();
            let mut emitted = Vec::new();
            let mut terminal_pages = 0;
            for _ in 0..6 {
                assert_eq!(result.is_error, Some(false), "{result:?}");
                assert!(
                    serde_json::to_vec(&result).expect("encoded response").len()
                        <= RUN_UPDATE_PAGE_BYTES
                );
                let update = structured(&result);
                let events = update["events"].as_array().expect("Events");
                for event in events {
                    sequences.push(event["sequence"].clone());
                    if event["kind"] == "program.emitted" {
                        emitted.push(
                            event
                                .pointer("/value/value")
                                .expect("emitted value")
                                .clone(),
                        );
                    }
                }
                if update["state"] == state && update["has_more"] == false {
                    if wait_ms != 0 {
                        assert!(events.is_empty(), "outcome needs its own page in this case");
                    }
                    if state == "failed" {
                        assert_eq!(
                            update.pointer("/failure/error/message"),
                            Some(&json!("y".repeat(240)))
                        );
                        assert!(update.pointer("/failure/error/truncated").is_none());
                    } else {
                        assert_eq!(
                            update.pointer("/final_value/value"),
                            Some(&json!("y".repeat(240)))
                        );
                    }
                    let later = call(client, "wait", json!({
                        "run_id": update["run_id"], "cursor": update["next_cursor"], "wait_ms": 0
                    })).await;
                    assert_eq!(later.is_error, Some(false));
                    assert_eq!(structured(&later)[outcome_field], update[outcome_field]);
                    assert_eq!(structured(&later)["has_more"], false);
                    assert_eq!(structured(&later)["events"], json!([]));
                    terminal_pages += 1;
                    break;
                }
                assert!(update.get("failure").is_none());
                assert!(update.get("final_value").is_none());
                let next = call(
                    client,
                    "wait",
                    json!({
                        "run_id": update["run_id"], "cursor": update["next_cursor"], "wait_ms": 5000
                    }),
                )
                .await;
                assert!(
                    structured(&next)["next_cursor"] != update["next_cursor"]
                        || structured(&next)["has_more"] == false,
                    "each observation advances or completes delivery"
                );
                result = next;
            }
            assert_eq!(terminal_pages, 1, "pagination must finish");
            assert_eq!(sequences, vec![json!("2")]);
            assert_eq!(emitted, vec![json!("x".repeat(1600))]);
        }
    }
}

async fn call(client: &SdkClient, name: &'static str, arguments: Value) -> CallToolResult {
    let result = client
        .call_tool(CallToolRequestParams::new(name).with_arguments(object(arguments)))
        .await
        .unwrap_or_else(|error| panic!("call {name}: {error}"));
    client
        .outputs
        .check(name, &serde_json::to_value(&result).expect("SDK result"));
    result
}

fn program_error_bytes(result: &CallToolResult) -> usize {
    serde_json::to_vec(
        structured(result)
            .pointer("/failure/error")
            .expect("Program error"),
    )
    .expect("encode Program error")
    .len()
}

fn object(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(object) => object,
        _ => panic!("tool arguments must be an object"),
    }
}

/// A tool failure without its per-call `trace_id`, to compare two calls' failures.
fn untraced(failure: &Value) -> Value {
    let mut failure = failure.clone();
    failure
        .as_object_mut()
        .expect("failure object")
        .remove("trace_id")
        .expect("every tool failure names its trace");
    failure
}

fn structured(result: &CallToolResult) -> &Value {
    result
        .structured_content
        .as_ref()
        .expect("structured tool result")
}

async fn create_workspace(
    workspaces: &WorkspaceModule,
    user: &AuthenticatedUser,
    display_name: &str,
    occurred_at_unix_nanos: i64,
    trace_digit: char,
) -> WorkspaceId {
    workspaces
        .create(
            &change(user.clone(), occurred_at_unix_nanos, trace_digit),
            WorkspaceDisplayName::parse(display_name).expect("Workspace display name"),
        )
        .await
        .expect("create Workspace")
        .id()
        .clone()
}

async fn publish_tools(
    providers: &ProviderModule,
    policies: &ToolPolicyModule,
    user: &AuthenticatedUser,
    workspace_id: &WorkspaceId,
    upstream_url: &str,
) -> coral_provider::ProviderId {
    let tool = tracer_operation;
    let mut private_record = tool("getPrivateRecord", "record");
    private_record.as_object_mut().expect("operation").insert(
        "parameters".to_owned(),
        json!([{"name": "token", "in": "query", "schema": {"type": "string"}}]),
    );
    let document = json!({
        "openapi": "3.1.0",
        "info": {"title": "Weather Tracer", "version": "1"},
        "servers": [{"url": upstream_url}],
        "security": [],
        "paths": {
            "/forecast": {"get": tool("getForecast", "temperatureC")},
            "/disconnected-first": {"get": tool("disconnectedFirst", "first")},
            "/disconnected-second": {"get": tool("disconnectedSecond", "second")},
            "/lost-worker": {"get": tool("lostWorker", "released")},
            "/private-record": {"get": private_record},
            "/search-records": {"get": tool("searchRecords", "")}
        }
    });
    publish_openapi(
        providers,
        policies,
        user,
        workspace_id,
        &Publication {
            namespace: "weather",
            request_id: "54000000-0000-4000-8000-000000000001",
            document,
            tool_keys: &[
                "getForecast",
                "disconnectedFirst",
                "disconnectedSecond",
                "lostWorker",
                "getPrivateRecord",
                "searchRecords",
            ],
            at: 20,
        },
    )
    .await
}

/// An OpenAPI Provider a tracer publishes in a Workspace, with the Tools
/// it enables.
struct Publication<'a> {
    namespace: &'a str,
    request_id: &'a str,
    document: Value,
    tool_keys: &'a [&'a str],
    /// When its setup is prepared. It is published 1 later, and its Tools
    /// are enabled from 10 later.
    at: i64,
}

async fn publish_openapi(
    providers: &ProviderModule,
    policies: &ToolPolicyModule,
    user: &AuthenticatedUser,
    workspace_id: &WorkspaceId,
    publication: &Publication<'_>,
) -> coral_provider::ProviderId {
    let setup = providers
        .prepare_openapi_fixture(
            &change(user.clone(), publication.at, '3'),
            workspace_id,
            OpenApiDocument::parse(&publication.document.to_string()).expect("OpenAPI document"),
        )
        .await
        .expect("create Provider Setup");
    let published = providers
        .publish_workspace_provider(
            &change(user.clone(), publication.at + 1, '4'),
            WorkspaceProviderPublicationRequest::new(
                ManagementRequestId::parse(publication.request_id).expect("management request id"),
                workspace_id.clone(),
                setup.id().clone(),
                ProviderNamespace::parse(publication.namespace).expect("namespace"),
                CredentialRoute::None,
            ),
        )
        .await
        .expect("publish tracer Provider");
    let provider_id = published
        .skip_search()
        .published_provider()
        .expect("successful Provider publication")
        .id()
        .clone();
    for (index, tool_key) in publication.tool_keys.iter().enumerate() {
        policies
            .set_access_state(
                &change(
                    user.clone(),
                    publication.at + 10 + i64::try_from(index).expect("small fixture index"),
                    char::from_digit(u32::try_from(index + 5).expect("trace digit"), 16)
                        .expect("trace digit character"),
                ),
                ToolPolicyTarget::new(
                    workspace_id.clone(),
                    provider_id.clone(),
                    ToolKey::parse(tool_key).expect("Tool Key"),
                ),
                ToolAccessState::Enabled,
            )
            .await
            .expect("enable tracer Tool");
    }
    provider_id
}

/// A tracer operation whose result has one required `property`, or no
/// declared shape when `property` is empty.
fn tracer_operation(id: &str, property: &str) -> Value {
    let schema = if property.is_empty() {
        json!({"type": "object"})
    } else {
        json!({
            "type": "object",
            "properties": {(property): {"type": match property {
                "temperatureC" => "number",
                "record" => "string",
                _ => "boolean",
            }}},
            "required": [property]
        })
    };
    json!({
        "operationId": id,
        "summary": format!("Tracer Tool {id}"),
        "responses": {
            "200": {
                "description": "Tracer response",
                "content": {"application/json": {"schema": schema}}
            }
        }
    })
}

fn change(
    actor: AuthenticatedUser,
    occurred_at_unix_nanos: i64,
    trace_digit: char,
) -> ChangeContext {
    ChangeContext::new(
        actor,
        coral_db::UnixNanos::new(occurred_at_unix_nanos),
        TraceId::parse(&trace_digit.to_string().repeat(32)).expect("trace id"),
    )
}

/// Coral's own MCP Adapter speaks 2026-07-28; Coral's upstream MCP client
/// discovers, materializes, and invokes it directly over that protocol.
#[tokio::test(flavor = "multi_thread")]
async fn coral_upstream_discovers_materializes_and_calls_coral_over_2026_07_28() {
    let tracer = Tracer::start().await;
    let policy =
        DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps);
    let snapshot = coral_upstream::discover_mcp(
        policy,
        &tracer.endpoint(),
        None,
        &coral_catalog::ProviderCredentialContract::NONE,
        &std::collections::BTreeMap::new(),
    )
    .await
    .expect("discover Coral's 2026-07-28 MCP endpoint");
    assert_eq!(snapshot.server_name().as_deref(), Some("Coral"));
    let raw: Value = serde_json::from_str(snapshot.as_str()).expect("snapshot JSON");
    assert_eq!(raw.get("protocolVersion"), Some(&json!("2026-07-28")));

    let coral_catalog::MaterializationOutcome::Ready(prepared) = coral_catalog::materialize(
        policy,
        &coral_catalog::ProviderSetupInput::from(snapshot),
        &[],
    ) else {
        panic!("Coral's 2026-07-28 catalog must materialize");
    };
    let exec_tool = prepared
        .tools()
        .iter()
        .find(|tool| tool.key().as_str() == "exec")
        .expect("exec tool");
    assert_eq!(
        exec_tool.availability(),
        coral_catalog::ToolAvailability::Available
    );

    let dispatch = coral_upstream::ReadyMcpDispatch::plan(
        exec_tool,
        &json!({
            "goal": "Coral to Coral smoke test",
            "intent": "Compute 2 + 2",
            "program": "return 2 + 2;"
        }),
        "coral_peer",
        Arc::new(coral_upstream::McpResources::default()),
        coral_value::ValueLimits::default(),
    )
    .expect("plan exec dispatch");
    let outcome = coral_upstream::McpUpstream::new(policy)
        .expect("upstream client")
        .send(dispatch)
        .await
        .expect("invoke exec over 2026-07-28");
    let structured = outcome
        .tool_result()
        .pointer("/data/structuredContent")
        .expect("structuredContent");
    assert_eq!(structured.get("state"), Some(&json!("succeeded")));
    assert_eq!(
        structured.get("final_value"),
        Some(&json!({"kind": "value", "value": 4}))
    );
}

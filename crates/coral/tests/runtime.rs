//! A composed Coral in the test process, whose local Run Executors are real
//! `coral` children (ADR 0027): the Coral process starts no V8 isolate, and
//! the children execute every Run.
#![allow(
    unused_crate_dependencies,
    missing_docs,
    clippy::indexing_slicing,
    reason = "Integration test: only the composed runtime and its children are under test, and a \
              response that lacks a field fails it."
)]

mod composed;

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use coral_catalog::{AgentArguments, AgentResult, CancelAgentArguments};
use coral_grpc::coral::management::v1::sub_agent_model_service_client::SubAgentModelServiceClient;
use coral_grpc::coral::management::v1::{
    CreateSubAgentModelRequest, GetWorkspaceSubAgentModelRequest, SubAgentModelProtocol,
    SubAgentModelSettings, ToolAccessState, TurnOnSubAgentRequest,
};
use coral_run::{SubAgentCaller, SubAgentError, SubAgentTools};

use composed::{WEB, compose, compose_with, recorded_run_state, run_to_end, spin_a_run};

/// After a Program's admission and its Run, this process never started V8:
/// a local child compiled and ran it. The Run reads the Program Runtime
/// Surface, which must be exactly the globals that the engine's own test
/// lists (#2886).
///
/// Catches: a compile or an execution in the Coral process, or a local Run
/// Executor whose surface differs from the engine's.
#[tokio::test(flavor = "multi_thread")]
async fn the_coral_process_starts_no_v8_and_a_local_child_runs_the_surface() {
    let composed = compose(WEB).await;
    let ended = run_to_end(
        &composed.client,
        include_str!("../../coral-v8/tests/program-runtime-surface/globals-probe.ts"),
    )
    .await;
    assert_eq!(ended["state"], "succeeded", "{ended}");
    let expected: Vec<String> = serde_json::from_str(include_str!(
        "../../coral-v8/tests/program-runtime-surface/globals.json"
    ))
    .expect("parse the Program Runtime Surface globals");
    let actual: Vec<String> = serde_json::from_value(ended["final_value"]["value"].clone())
        .expect("the probe returns the global names");
    assert_eq!(
        actual, expected,
        "a local Run Executor's Program Runtime Surface differs from the engine's"
    );

    composed.client.cancel().await.expect("close MCP client");
    composed
        .runtime
        .shutdown()
        .await
        .expect("stop the composed runtime");
    assert!(!coral_v8::initialized(), "the Coral process started V8");
}

/// A Run started over MCP and cancelled from Reef over gRPC stops at once:
/// the Coral Instance that receives the cancel ends the Run, and the local
/// child's stream learns of it from the Run's head.
#[tokio::test(flavor = "multi_thread")]
async fn a_reef_cancel_stops_a_run_started_over_mcp_promptly() {
    use coral_grpc::coral::management::v1::{
        ActivityRunState, CancelActivityRunRequest, activity_service_client::ActivityServiceClient,
    };
    let composed = compose(WEB).await;
    let run_id = spin_a_run(&composed).await;

    let mut activity = ActivityServiceClient::connect(composed.runtime.endpoint_uri().to_owned())
        .await
        .expect("connect gRPC client");
    let mut request = tonic::Request::new(CancelActivityRunRequest {
        name: format!("workspaces/{}/runs/{run_id}", composed.workspace),
    });
    request
        .metadata_mut()
        .insert("coral-audience", "reef".parse().expect("audience"));
    let started = std::time::Instant::now();
    let cancelled = activity
        .cancel_activity_run(request)
        .await
        .expect("cancel the Run")
        .into_inner();
    let elapsed = started.elapsed();
    assert_eq!(cancelled.state(), ActivityRunState::Canceled);
    assert!(
        elapsed < Duration::from_secs(3),
        "the cancel did not end the Run at once: {elapsed:?}"
    );

    composed.client.cancel().await.expect("close MCP client");
    composed
        .runtime
        .shutdown()
        .await
        .expect("stop the composed runtime");
}

/// Once shutdown begins, every listener reports not ready while it keeps
/// serving for the Shutdown Drain, which a local child's live Run keeps
/// going: the child can reopen its stream only here. At the drain's length
/// the Run ends interrupted.
#[tokio::test(flavor = "multi_thread")]
async fn readiness_reports_not_serving_while_a_local_childs_run_keeps_the_drain() {
    use tonic_health::pb::{
        HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
    };
    let composed = compose(&format!("{WEB}[runtime]\nshutdown_drain_seconds = 3\n")).await;
    let run_id = spin_a_run(&composed).await;
    composed.client.cancel().await.expect("close MCP client");
    let mcp = format!("http://{}", composed.runtime.mcp_http_addr());
    let http = reqwest::Client::new();
    let status = async |path: &str| {
        http.get(format!("{mcp}/{path}"))
            .send()
            .await
            .expect("the MCP listener serves")
            .status()
    };
    let mut health = HealthClient::new(
        tonic::transport::Channel::from_shared(composed.runtime.endpoint_uri().to_owned())
            .expect("the gRPC endpoint")
            .connect()
            .await
            .expect("connect gRPC health"),
    );
    let mut check = async |service: &str| {
        health
            .check(HealthCheckRequest {
                service: service.into(),
            })
            .await
            .expect("the gRPC listener serves")
            .into_inner()
            .status
    };
    assert_eq!(
        check("coral.readiness").await,
        ServingStatus::Serving as i32
    );
    assert_eq!(status("readyz").await, 200);

    let shutdown = tokio::spawn(composed.runtime.shutdown());
    tokio::time::timeout(Duration::from_secs(1), async {
        while check("coral.readiness").await != ServingStatus::NotServing as i32 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("readiness reports not serving once shutdown begins");
    assert_eq!(status("readyz").await, 503);

    shutdown
        .await
        .expect("shutdown task")
        .expect("stop the composed runtime");
    assert_eq!(
        recorded_run_state(composed.state_root.path(), &run_id).await,
        "interrupted"
    );
}

/// A factory that builds a Sub-agent that refuses every call, and keeps the
/// stop signal core hands it.
#[derive(Default)]
struct StopWatch {
    stopping: OnceLock<tokio::sync::watch::Receiver<bool>>,
}

impl coral_app::SubAgentToolsFactory for StopWatch {
    fn build(
        &self,
        dependencies: coral_app::SubAgentDependencies,
    ) -> Result<Arc<dyn SubAgentTools>, Box<dyn std::error::Error + Send + Sync>> {
        self.stopping
            .set(dependencies.stopping.clone())
            .map_err(|_set| "core called the factory twice")?;
        Ok(Arc::new(Refusing))
    }
}

/// `message` as Reef sends it to a local deployment.
fn reef<T>(message: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    let audience = "reef".parse().expect("audience");
    request.metadata_mut().insert("coral-audience", audience);
    request
}

struct Refusing;

#[async_trait::async_trait]
impl SubAgentTools for Refusing {
    async fn agent(
        &self,
        _caller: SubAgentCaller<'_>,
        _arguments: &AgentArguments,
    ) -> Result<AgentResult, SubAgentError> {
        Err(SubAgentError::Unavailable("the test's agent refuses"))
    }

    async fn cancel(
        &self,
        _caller: SubAgentCaller<'_>,
        _arguments: &CancelAgentArguments,
    ) -> Result<AgentResult, SubAgentError> {
        Err(SubAgentError::Unavailable("the test's agent refuses"))
    }
}

/// Catches: a model that leaves `coral.agent` out of a Workspace's catalog, a
/// Tool that is on before its Owner turns it on, or a Sub-agent that bootstrap
/// built and never wired to the Run module.
#[tokio::test(flavor = "multi_thread")]
async fn a_program_reaches_the_sub_agent_that_a_registered_factory_builds() {
    let factory = Arc::new(StopWatch::default());
    let composed = compose_with(WEB, Some(factory)).await;
    let program =
        "try { await coral.agent({ message: 'hello' }); } catch (error) { return error.message; }";
    let mut models =
        SubAgentModelServiceClient::connect(composed.runtime.endpoint_uri().to_owned())
            .await
            .expect("connect gRPC");
    let created = models.create_sub_agent_model(reef(CreateSubAgentModelRequest {
        settings: Some(SubAgentModelSettings {
            protocol: SubAgentModelProtocol::Anthropic.into(),
            base_url: "https://model.example/v1".into(),
            model: "model-1".into(),
            context_window: None,
            request_args_json: String::new(),
        }),
        api_key: None,
    }));
    created.await.expect("set the Sub-agent's model");

    let off = run_to_end(&composed.client, program).await;
    assert_eq!(off["final_value"]["value"], "Tool is disabled", "{off}");

    let workspace = format!("workspaces/{}", composed.workspace);
    let shown = models.get_workspace_sub_agent_model(reef(GetWorkspaceSubAgentModelRequest {
        workspace: workspace.clone(),
    }));
    let shown = shown.await.expect("read the model").into_inner();
    let turned_on = models.turn_on_sub_agent(reef(TurnOnSubAgentRequest {
        workspace,
        model_id: shown.id,
        access_state: ToolAccessState::Enabled.into(),
    }));
    let turned_on = turned_on.await.expect("turn coral.agent on").into_inner();
    assert_eq!(turned_on.access_state(), ToolAccessState::Enabled);

    let refused = run_to_end(&composed.client, program).await;
    assert_eq!(
        refused["final_value"]["value"], "Tool is unavailable: the test's agent refuses",
        "{refused}"
    );
    composed.client.cancel().await.expect("close MCP client");
    let stopped = composed.runtime.shutdown().await;
    stopped.expect("stop the composed runtime");
}

/// Catches: a stop signal that fires only once the Shutdown Drain is over,
/// too late for a Sub-agent to end its own work while the instance serves.
#[tokio::test(flavor = "multi_thread")]
async fn a_factory_is_told_when_shutdown_begins() {
    let factory = Arc::new(StopWatch::default());
    let composed = compose_with(
        &format!("{WEB}[runtime]\nshutdown_drain_seconds = 3\n"),
        Some(factory.clone()),
    )
    .await;
    // A live Run keeps the Shutdown Drain going.
    spin_a_run(&composed).await;
    composed.client.cancel().await.expect("close MCP client");
    let mut stopping = factory
        .stopping
        .get()
        .expect("core called the factory")
        .clone();
    assert!(!*stopping.borrow(), "the instance serves");

    let shutdown = tokio::spawn(composed.runtime.shutdown());
    let began = stopping.wait_for(|stopping| *stopping);
    let began = tokio::time::timeout(Duration::from_secs(1), began).await;
    assert!(began.is_ok_and(|signal| signal.is_ok()), "shutdown began");
    assert!(!shutdown.is_finished(), "the Shutdown Drain still runs");
    shutdown
        .await
        .expect("shutdown task")
        .expect("stop the composed runtime");
}

/// Catches: a Run stream served by a Run module that lacks Reef's origin or
/// the Private Tools, so each Built-in Tool call fails `tool_unavailable`
/// once Runs leave the surface that started them.
#[tokio::test(flavor = "multi_thread")]
async fn a_builtin_tool_call_succeeds_on_a_local_run_executor() {
    let composed = compose(WEB).await;
    let ended = run_to_end(
        &composed.client,
        "const providers = await coral.listProviders(); return providers.length > 0;",
    )
    .await;
    assert_eq!(ended["state"], "succeeded", "{ended}");

    composed.client.cancel().await.expect("close MCP client");
    composed
        .runtime
        .shutdown()
        .await
        .expect("stop the composed runtime");
}

async fn attribution_mcp_server() -> wiremock::MockServer {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .respond_with(|request: &Request| {
            let body: serde_json::Value =
                serde_json::from_slice(&request.body).expect("JSON-RPC body");
            let id = body.get("id").cloned();
            match body
                .get("method")
                .and_then(serde_json::Value::as_str)
                .expect("JSON-RPC method")
            {
                "initialize" => ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": "2025-11-25",
                        "serverInfo": {"name": "fixture", "version": "1"},
                        "capabilities": {"tools": {}}
                    }
                })),
                "notifications/initialized" => ResponseTemplate::new(202),
                "tools/list" => ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "tools": [{
                            "name": "ping",
                            "inputSchema": {"type": "object"},
                            "annotations": {"readOnlyHint": true}
                        }]
                    }
                })),
                "tools/call" => ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {"content": [{"type": "text", "text": "pong"}]}
                })),
                other => panic!("unexpected MCP method: {other}"),
            }
        })
        .mount(&server)
        .await;
    server
}

async fn publish_no_auth_provider(
    endpoint_uri: &str,
    workspace: &str,
    namespace: &str,
    input: coral_grpc::coral::management::v1::create_provider_setup_request::Input,
) {
    use coral_grpc::coral::management::v1 as management;
    use management::provider_service_client::ProviderServiceClient;
    use management::provider_setup_service_client::ProviderSetupServiceClient;

    let parent = format!("workspaces/{workspace}");
    let mut setups = ProviderSetupServiceClient::connect(endpoint_uri.to_owned())
        .await
        .expect("connect setup gRPC");
    let setup = setups
        .create_provider_setup(reef(management::CreateProviderSetupRequest {
            parent: parent.clone(),
            input: Some(input),
            ..Default::default()
        }))
        .await
        .expect("create Provider Setup")
        .into_inner();
    let review = setup
        .configuration
        .as_ref()
        .expect("Setup configuration review");
    let mut configuration = review
        .confirmed
        .clone()
        .or_else(|| review.suggested.clone())
        .unwrap_or_default();
    configuration.authentication =
        Some(management::provider_configuration::Authentication::None(()));
    let confirmed = setups
        .confirm_provider_setup_configuration(reef(
            management::ConfirmProviderSetupConfigurationRequest {
                name: setup.name.clone(),
                expected_revision: review.revision,
                configuration: Some(configuration),
                redirect_uri: "https://reef.example/callback".into(),
            },
        ))
        .await
        .expect("confirm Provider Setup")
        .into_inner();
    let revision = confirmed
        .configuration
        .as_ref()
        .expect("confirmed review")
        .revision;

    let mut providers = ProviderServiceClient::connect(endpoint_uri.to_owned())
        .await
        .expect("connect Provider gRPC");
    providers
        .publish_provider(reef(management::PublishProviderRequest {
            parent,
            setup: setup.name,
            request_id: uuid::Uuid::new_v4().to_string(),
            namespace: namespace.into(),
            configuration_revision: revision,
            allow_incompatible_configuration: true,
            credential_route: Some(management::CredentialRoute {
                kind: management::credential_route::Kind::None.into(),
            }),
            ..Default::default()
        }))
        .await
        .expect("publish Provider");
}

fn assert_attribution_headers(
    request: &wiremock::Request,
    expected: Option<(&str, &str)>,
    context: &str,
) {
    assert_eq!(
        request
            .headers
            .get("coral-run-id")
            .and_then(|value| value.to_str().ok()),
        expected.map(|(run_id, _)| run_id),
        "{context}: coral-run-id"
    );
    assert_eq!(
        request
            .headers
            .get("coral-invocation-id")
            .and_then(|value| value.to_str().ok()),
        expected.map(|(_, invocation_id)| invocation_id),
        "{context}: coral-invocation-id"
    );
}

fn forecast_openapi_document(server_uri: &str) -> Vec<u8> {
    serde_json::json!({
        "openapi": "3.1.0",
        "info": {"title": "Weather", "version": "1"},
        "servers": [{"url": server_uri}],
        "security": [],
        "paths": {
            "/forecast": {
                "get": {
                    "operationId": "getForecast",
                    "responses": {
                        "200": {
                            "description": "Forecast",
                            "content": {"application/json": {"schema": {"type": "object"}}}
                        }
                    }
                }
            }
        }
    })
    .to_string()
    .into_bytes()
}

async fn run_invocation_ids(endpoint: &str, workspace: &str, run_id: &str) -> Vec<String> {
    use coral_grpc::coral::management::v1 as management;
    use management::activity_service_client::ActivityServiceClient;

    let mut activity = ActivityServiceClient::connect(endpoint.to_owned())
        .await
        .expect("connect Activity gRPC");
    let entries = activity
        .browse_run_entries(reef(management::BrowseRunEntriesRequest {
            name: format!("workspaces/{workspace}/runs/{run_id}"),
            page_size: 100,
            ..Default::default()
        }))
        .await
        .expect("browse Run entries")
        .into_inner()
        .entries;
    let prefix = format!("workspaces/{workspace}/invocations/");
    entries
        .into_iter()
        .filter_map(|entry| match entry.record {
            Some(management::activity_run_entry::Record::Invocation(row)) => Some(
                row.name
                    .strip_prefix(&prefix)
                    .expect("Invocation resource name")
                    .to_owned(),
            ),
            _ => None,
        })
        .collect()
}

async fn attribution_http_server() -> wiremock::MockServer {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/forecast"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ok": true})))
        .expect(1)
        .mount(&server)
        .await;
    server
}

async fn assert_configured_outbound_attribution(
    label: &str,
    outbound_toml: &str,
    expected_enabled: bool,
) {
    use coral_grpc::coral::management::v1::create_provider_setup_request::Input;

    let http_server = attribution_http_server().await;
    let mcp_server = attribution_mcp_server().await;

    let composed = compose(&format!("{WEB}{outbound_toml}")).await;
    let endpoint = composed.runtime.endpoint_uri().to_owned();
    publish_no_auth_provider(
        &endpoint,
        &composed.workspace,
        "weather",
        Input::OpenapiDocument(forecast_openapi_document(&http_server.uri())),
    )
    .await;
    publish_no_auth_provider(
        &endpoint,
        &composed.workspace,
        "pinger",
        Input::McpUrl(format!("{}/mcp", mcp_server.uri())),
    )
    .await;

    // MCP discovery during Provider Setup never sends attribution headers.
    let discovery_requests = mcp_server
        .received_requests()
        .await
        .expect("MCP discovery requests");
    assert!(
        !discovery_requests.is_empty(),
        "{label}: expected MCP discovery requests"
    );
    for request in &discovery_requests {
        assert_attribution_headers(request, None, &format!("{label} MCP discovery"));
    }
    let discovery_count = discovery_requests.len();

    let ended = run_to_end(
        &composed.client,
        r#"
        await coral.providers.weather.getForecast({});
        await coral.providers.pinger.ping({});
        return "done";
        "#,
    )
    .await;
    assert_eq!(ended["state"], "succeeded", "{label}: {ended}");
    let run_id = ended["run_id"].as_str().expect("run_id");
    assert!(!run_id.contains('/'), "{label}: bare run_id");

    let invocation_ids = run_invocation_ids(&endpoint, &composed.workspace, run_id).await;
    let [http_invocation_id, mcp_invocation_id] = invocation_ids.as_slice() else {
        panic!("{label}: expected two invocations, got {invocation_ids:?}");
    };
    assert_ne!(http_invocation_id, mcp_invocation_id);

    let http_requests = http_server
        .received_requests()
        .await
        .expect("HTTP requests");
    let [http_request] = http_requests.as_slice() else {
        panic!(
            "{label}: expected one HTTP request, got {}",
            http_requests.len()
        );
    };
    assert_attribution_headers(
        http_request,
        expected_enabled.then_some((run_id, http_invocation_id.as_str())),
        &format!("{label} HTTP invocation"),
    );

    let all_mcp_requests = mcp_server.received_requests().await.expect("MCP requests");
    let invocation_mcp_requests = &all_mcp_requests[discovery_count..];
    assert!(
        invocation_mcp_requests.iter().any(|request| {
            request.body_json::<serde_json::Value>().is_ok_and(|body| {
                body.get("method").and_then(serde_json::Value::as_str) == Some("tools/call")
            })
        }),
        "{label}: expected at least one MCP tools/call request"
    );
    for request in invocation_mcp_requests {
        assert_attribution_headers(
            request,
            expected_enabled.then_some((run_id, mcp_invocation_id.as_str())),
            &format!("{label} MCP invocation"),
        );
    }

    composed.client.cancel().await.expect("close MCP client");
    composed
        .runtime
        .shutdown()
        .await
        .expect("stop the composed runtime");
}

/// Catches: `[outbound] attribution_headers` failing to reach `coral-run` from
/// `config.toml`, leaking headers when omitted or `false`, or sending them
/// during MCP Provider Setup discovery.
#[tokio::test(flavor = "multi_thread")]
async fn outbound_attribution_headers_setting_controls_http_and_mcp_provider_calls() {
    for (label, outbound_toml, expected_enabled) in [
        ("omitted", "", false),
        ("false", "[outbound]\nattribution_headers = false\n", false),
        ("true", "[outbound]\nattribution_headers = true\n", true),
    ] {
        Box::pin(assert_configured_outbound_attribution(
            label,
            outbound_toml,
            expected_enabled,
        ))
        .await;
    }
}

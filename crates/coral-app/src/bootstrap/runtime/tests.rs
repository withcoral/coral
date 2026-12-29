use coral_outbound::DestinationPolicy;
use coral_workspace::{
    ChangeContext, RequestId, TraceId, WorkspaceDisplayName, WorkspaceModule,
    local_organization_owner,
};
use rmcp::ServiceExt as _;
use rmcp::transport::StreamableHttpClientTransport;
use tempfile::TempDir;

use super::{
    AuthServerError, LOCAL_OUTBOUND_DEFAULTS, Launch, McpStartError, RunningRuntime, RuntimeError,
    ServerBuilder, start_prepared, with_local_launch_defaults,
};

mod sub_agent;

const WEB: &str = "\n[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n";

async fn start(builder: ServerBuilder) -> Result<RunningRuntime, RuntimeError> {
    start_prepared(builder.prepare().await?).await
}

/// Whether `error` is the auth-support listener that could not bind
/// `address`, after which the private listener stopped cleanly.
fn auth_bind_refused(error: &RuntimeError, address: std::net::SocketAddr) -> bool {
    matches!(
        error,
        RuntimeError::StartAuthSupport {
            error: AuthServerError::Bind { address: refused, .. },
            cleanup: None,
        } if *refused == address
    )
}

/// Writes an `[auth]` deployment, with its session signing key, into `dir`.
fn write_authenticated_config(dir: &std::path::Path) {
    write_auth_config_with_provider(
        dir,
        "issuer = 'https://accounts.example.test'\n\
         client_id = 'upstream-client'\nclient_secret = 'test-secret'\n",
    );
}

/// Writes an `[auth]` deployment using `provider_toml` under `[auth.provider]`
/// and its session signing key into `dir`.
fn write_auth_config_with_provider(dir: &std::path::Path, provider_toml: &str) {
    std::fs::write(dir.join("session.key"), coral_test_support::p256_pkcs8()).unwrap();
    coral_test_support::write_server_config(
        dir,
        &format!(
            "[listeners.mcp]\npublic_url = 'https://mcp.example.test'\n{WEB}\
             [auth]\n[listeners.auth]\npublic_url = 'https://auth.example.test'\n\
             [auth.session]\nsigning_key_file = 'session.key'\n\
             [auth.provider]\n{provider_toml}"
        ),
    );
}

/// The launcher gives the implicit-user local experience and Desktop local
/// outbound defaults; an authenticated deployment it did not launch from
/// Desktop keeps deny/deny. Desktop's local auth support takes its fixed port.
#[tokio::test]
async fn launch_selects_local_outbound_defaults_for_local_experiences() {
    for (desktop, authenticated, expected, auth_port) in [
        (false, false, LOCAL_OUTBOUND_DEFAULTS, 0),
        (false, true, DestinationPolicy::default(), 0),
        (true, false, LOCAL_OUTBOUND_DEFAULTS, 8779),
        (true, true, LOCAL_OUTBOUND_DEFAULTS, 0),
    ] {
        let temp = TempDir::new().unwrap();
        if authenticated {
            write_authenticated_config(temp.path());
        } else {
            coral_test_support::write_server_config(temp.path(), WEB);
        }
        let launch = Launch {
            desktop,
            ..Launch::default()
        };
        let prepared = ServerBuilder::new()
            .with_launch(launch)
            .with_config_dir(temp.path())
            .prepare()
            .await
            .unwrap();
        let settings = with_local_launch_defaults(prepared)
            .serve_settings()
            .unwrap();
        assert_eq!(
            settings.outbound_policy(),
            expected,
            "desktop {desktop}, authenticated {authenticated}"
        );
        assert_eq!(settings.auth_bind_addr().port(), auth_port);
    }
    assert_ne!(LOCAL_OUTBOUND_DEFAULTS, DestinationPolicy::default());
}

#[tokio::test]
async fn listeners_report_readiness_separately_from_process_liveness() {
    let temp = TempDir::new().unwrap();
    coral_test_support::write_server_config(temp.path(), WEB);
    let server = start(ServerBuilder::new().with_config_dir(temp.path()))
        .await
        .unwrap();
    let client = reqwest::Client::new();
    let mcp = format!("http://{}", server.mcp_http_addr());
    assert_eq!(
        client
            .get(format!("{mcp}/healthz"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        client
            .get(format!("{mcp}/readyz"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let auth = server
        .auth_support
        .as_ref()
        .expect("local deployments also have auth-support");
    let auth_origin = auth.endpoint_uri().to_owned();
    assert_ne!(auth.local_addr(), server.mcp_http_addr());
    assert_eq!(
        client
            .get(format!("{auth_origin}/readyz"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    server.grpc.database().close().await;
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    for origin in [&mcp, &auth_origin] {
        assert_eq!(
            client
                .get(format!("{origin}/healthz"))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
        assert_eq!(
            client
                .get(format!("{origin}/readyz"))
                .send()
                .await
                .unwrap()
                .status(),
            503
        );
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn configured_local_auth_bind_is_honored_without_enabling_oauth() {
    // Between the release of the address and the server's bind of it, any
    // socket on the host can take the port. The server then fails as it does
    // for an occupied address, and the test tries another address. A server
    // that ignored the bind never fails that way: it starts on an address of
    // its own and fails the comparison below.
    const ADDRESSES: usize = 5;
    let temp = TempDir::new().unwrap();
    let mut lost = 0;
    let (server, address) = loop {
        let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = occupied.local_addr().unwrap();
        coral_test_support::write_server_config(
            temp.path(),
            &format!("[listeners.auth]\nbind = '{address}'\n{WEB}"),
        );
        let error = match start(ServerBuilder::new().with_config_dir(temp.path())).await {
            Err(error) => error,
            Ok(server) => {
                server.shutdown().await.unwrap();
                panic!("configured auth bind was ignored");
            }
        };
        assert!(auth_bind_refused(&error, address), "{error}");
        drop(occupied);
        match start(ServerBuilder::new().with_config_dir(temp.path())).await {
            Ok(server) => break (server, address),
            Err(error) => {
                lost += 1;
                assert!(
                    auth_bind_refused(&error, address) && lost < ADDRESSES,
                    "{lost} of {ADDRESSES} released addresses: {error}"
                );
            }
        }
    };
    assert_eq!(server.auth_support.as_ref().unwrap().local_addr(), address);
    let client = reqwest::Client::new();
    assert_eq!(
        client
            .get(format!("http://{address}/readyz"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        client
            .get(format!("http://{address}/oauth/authorize"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    server.shutdown().await.unwrap();
    drop(std::net::TcpListener::bind(address).expect("auth bind released"));
}

#[tokio::test]
async fn an_auth_support_outage_does_not_change_mcp_readiness() {
    let temp = TempDir::new().unwrap();
    coral_test_support::write_server_config(temp.path(), WEB);
    let mut server = start(ServerBuilder::new().with_config_dir(temp.path()))
        .await
        .unwrap();
    let auth = server.auth_support.take().unwrap();
    let auth_address = auth.local_addr();
    auth.shutdown().await.unwrap();
    let client = reqwest::Client::new();
    client
        .get(format!("http://{auth_address}/readyz"))
        .send()
        .await
        .expect_err("stopped auth-support listener cannot answer");
    for path in ["healthz", "readyz"] {
        assert_eq!(
            client
                .get(format!("http://{}/{path}", server.mcp_http_addr()))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn mcp_bind_failure_aborts_startup_and_releases_the_private_listener() {
    let temp = TempDir::new().expect("temporary state root");
    let occupied_mcp = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve MCP port");
    let mcp_addr = occupied_mcp.local_addr().expect("MCP address");
    let grpc_reservation = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve gRPC port");
    let grpc_addr = grpc_reservation.local_addr().expect("gRPC address");
    coral_test_support::write_server_config(
        temp.path(),
        &format!(
            "[listeners.grpc]\nbind = '{grpc_addr}'\n[listeners.mcp]\nbind = '{mcp_addr}'\n{WEB}"
        ),
    );
    drop(grpc_reservation);

    let result =
        start(ServerBuilder::configured_standalone_grpc().with_config_dir(temp.path())).await;
    let error = match result {
        Err(error) => error,
        Ok(server) => {
            server.shutdown().await.expect("stop unexpected server");
            panic!("MCP bind failure must not leave a successful gRPC-only runtime");
        }
    };
    assert!(
        matches!(
            error,
            RuntimeError::StartMcp {
                error: McpStartError::Http(_),
                cleanup: None
            }
        ),
        "{error}"
    );
    let rebound = std::net::TcpListener::bind(grpc_addr).expect("failed startup releases gRPC");
    drop(rebound);
    drop(occupied_mcp);
}

#[tokio::test(flavor = "multi_thread")]
async fn default_startup_exposes_the_mcp_contract_with_explicit_human_destination() {
    let temp = TempDir::new().expect("temporary state root");
    coral_test_support::write_server_config(temp.path(), WEB);
    let server = start(ServerBuilder::new().with_config_dir(temp.path()))
        .await
        .expect("start composed server");
    let workspaces = WorkspaceModule::new(server.grpc.database());
    let workspace = workspaces
        .create(
            &ChangeContext::new(
                local_organization_owner(),
                coral_db::UnixNanos::new(1),
                TraceId::parse("11111111111111111111111111111111").expect("trace id"),
            ),
            WorkspaceDisplayName::parse("MCP contract").expect("display name"),
        )
        .await
        .expect("create Workspace");
    let mcp_addr = server.mcp_http_addr();
    assert!(mcp_addr.ip().is_loopback());
    assert_ne!(mcp_addr.port(), 0);
    let urls = crate::WorkspaceMcpUrls::new(
        crate::CanonicalOauthUrl::parse(&format!("http://{mcp_addr}")).expect("MCP origin"),
    )
    .expect("Workspace URLs");
    let endpoint = urls.resource(workspace.id());
    let client =
        ().serve(StreamableHttpClientTransport::from_uri(endpoint))
            .await
            .expect("connect MCP client");

    let tools = client.list_all_tools().await.expect("list MCP tools");
    // coral-mcp owns the tool contract; composition only has to serve it.
    assert_ne!(tools, [] as [rmcp::model::Tool; 0]);
    client.cancel().await.expect("close MCP client");
    server.shutdown().await.expect("stop composed server");

    let rebound = std::net::TcpListener::bind(mcp_addr).expect("MCP port released after shutdown");
    drop(rebound);
}

/// Starts a composed runtime over `config` and a Workspace, and connects an MCP
/// client to that Workspace.
async fn runtime_with_mcp_client(
    config: &str,
) -> (
    TempDir,
    RunningRuntime,
    coral_workspace::WorkspaceId,
    rmcp::service::RunningService<rmcp::RoleClient, ()>,
) {
    let temp = TempDir::new().expect("temporary state root");
    coral_test_support::write_server_config(temp.path(), config);
    let (server, workspace, client) = serve_with_mcp_client(temp.path()).await;
    (temp, server, workspace, client)
}

/// Starts a composed runtime on the state root `dir`, whose configuration is
/// written already, with a Workspace and an MCP client connected to it.
async fn serve_with_mcp_client(
    dir: &std::path::Path,
) -> (
    RunningRuntime,
    coral_workspace::WorkspaceId,
    rmcp::service::RunningService<rmcp::RoleClient, ()>,
) {
    serve_extended_with_mcp_client(dir, ServerBuilder::new()).await
}

/// As [`serve_with_mcp_client`], in the launch that `builder` describes.
async fn serve_extended_with_mcp_client(
    dir: &std::path::Path,
    builder: ServerBuilder,
) -> (
    RunningRuntime,
    coral_workspace::WorkspaceId,
    rmcp::service::RunningService<rmcp::RoleClient, ()>,
) {
    let server = start(builder.with_config_dir(dir))
        .await
        .expect("start composed server");
    let workspace = WorkspaceModule::new(server.grpc.database())
        .create(
            &ChangeContext::new(
                local_organization_owner(),
                coral_db::UnixNanos::new(1),
                TraceId::parse("22222222222222222222222222222222").expect("trace id"),
            ),
            WorkspaceDisplayName::parse("Shared Runs").expect("display name"),
        )
        .await
        .expect("create Workspace");
    let client = connect_mcp(&server, workspace.id()).await;
    (server, workspace.id().clone(), client)
}

/// A new MCP client of `workspace`, which makes a handshake of its own.
async fn connect_mcp(
    server: &RunningRuntime,
    workspace: &coral_workspace::WorkspaceId,
) -> rmcp::service::RunningService<rmcp::RoleClient, ()> {
    let urls = crate::WorkspaceMcpUrls::new(
        crate::CanonicalOauthUrl::parse(&format!("http://{}", server.mcp_http_addr()))
            .expect("MCP origin"),
    )
    .expect("Workspace URLs");
    let transport = StreamableHttpClientTransport::from_uri(urls.resource(workspace));
    ().serve(transport).await.expect("connect MCP client")
}

/// A connection of its own to the SQLite state database at `dir`.
async fn state_database(dir: &std::path::Path) -> sqlx::SqliteConnection {
    use sqlx::Connection as _;
    sqlx::SqliteConnection::connect_with(
        &sqlx::sqlite::SqliteConnectOptions::new().filename(dir.join("coral.db")),
    )
    .await
    .expect("open the state database")
}

/// The distinct stamps of the search rows in the SQLite state database at
/// `dir`, once the index has written any.
async fn search_row_stamps(dir: &std::path::Path) -> Vec<(i64,)> {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let stamps: Vec<(i64,)> =
                sqlx::query_as("SELECT DISTINCT indexed_at_unix_nanos FROM search_entities")
                    .fetch_all(&mut state_database(dir).await)
                    .await
                    .expect("read the search rows' stamps");
            if !stamps.is_empty() {
                break stamps;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the index writes the Built-in Provider's rows")
}

async fn mcp_tool(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ()>,
    name: &'static str,
    arguments: serde_json::Value,
) -> serde_json::Value {
    let serde_json::Value::Object(arguments) = arguments else {
        panic!("tool arguments must be an object");
    };
    client
        .call_tool(rmcp::model::CallToolRequestParams::new(name).with_arguments(arguments))
        .await
        .unwrap_or_else(|error| panic!("call {name}: {error}"))
        .structured_content
        .unwrap_or_else(|| panic!("{name} returns structured content"))
}

/// The launch's one clock reaches the modules that date a request after the
/// listener admitted it, and the search index. An Agent whose Registration
/// ends an hour after that clock's start, in 2001, ends its Task over MCP,
/// and the private API's modules check the Agent's authority for its Tools
/// and Providers. The index stamps a new Workspace's rows by that clock.
///
/// Catches: bootstrap building the Task, authored Tool or search modules, or
/// the search index, without the launch's clock. Each then reads the host's
/// clock, a quarter of a century later: a module refuses the Agent that the
/// listener admitted, and the index stamps its rows by the host.
#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one launch shows each module that bootstrap hands its clock to"
)]
async fn the_launchs_clock_dates_an_agents_requests_past_the_listener() {
    use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;

    // 2001-01-01.
    let launched_at = coral_db::UnixNanos::new(978_307_200 * 1_000_000_000);
    let a_minute_in = launched_at
        .checked_add(std::time::Duration::from_mins(1))
        .unwrap();
    let clock = coral_test_support::ManualClock::starting_at(launched_at);
    let temp = TempDir::new().expect("temporary state root");
    coral_test_support::write_server_config(temp.path(), WEB);
    let launch = Launch {
        clock: Some(std::sync::Arc::new(clock.clone())),
        ..Launch::default()
    };
    let server = start(
        ServerBuilder::new()
            .with_launch(launch)
            .with_config_dir(temp.path()),
    )
    .await
    .expect("start composed server");
    let owner = local_organization_owner();
    let context = ChangeContext::new(
        owner.clone(),
        launched_at,
        TraceId::parse("33333333333333333333333333333333").expect("trace id"),
    );
    // The modules bootstrap built for the private API.
    let modules = server.grpc.engine().grpc_dependencies();
    let workspace = modules
        .workspace_workflow
        .create_workspace(
            &context,
            &RequestId::generate(),
            WorkspaceDisplayName::parse("Launched in 2001").expect("display name"),
        )
        .await
        .expect("create Workspace");
    // The workflow told the index of the Built-in Provider it installed.
    assert_eq!(search_row_stamps(temp.path()).await, [(launched_at.get(),)]);
    let workspaces = WorkspaceModule::new(server.grpc.database());
    let issued = workspaces
        .create_agent(
            &context,
            &RequestId::generate(),
            workspace.id(),
            coral_workspace::AgentDisplayName::parse("Expiring Agent").expect("Agent name"),
            Some(
                launched_at
                    .checked_add(std::time::Duration::from_hours(1))
                    .unwrap(),
            ),
        )
        .await
        .expect("register the expiring Agent");
    let agent = workspaces
        .authenticate_agent(workspace.id(), issued.credential.expose(), launched_at)
        .await
        .expect("authenticate the Agent");
    let task = modules
        .tasks
        .start(
            &agent,
            workspace.id(),
            coral_task::TaskIntent::parse("Dated by the launch's clock").expect("Task intent"),
            launched_at,
        )
        .await
        .expect("the Task Module reads the launch's clock");

    clock.set(a_minute_in);
    let urls = crate::WorkspaceMcpUrls::new(
        crate::CanonicalOauthUrl::parse(&format!("http://{}", server.mcp_http_addr()))
            .expect("MCP origin"),
    )
    .expect("Workspace URLs");
    let client = ()
        .serve(StreamableHttpClientTransport::from_config(
            StreamableHttpClientTransportConfig::with_uri(urls.resource(workspace.id()))
                .auth_header(issued.credential.expose()),
        ))
        .await
        .expect("connect MCP client as the Agent");
    let ended = mcp_tool(
        &client,
        "end_task",
        serde_json::json!({"task_id": task.id().to_string(), "outcome": "success"}),
    )
    .await;
    assert_eq!(
        ended.get("outcome"),
        Some(&serde_json::json!("success")),
        "{ended}"
    );
    let recorded = modules
        .tasks
        .get(
            &coral_workspace::AuthenticatedPrincipal::user(owner),
            workspace.id(),
            task.id(),
        )
        .await
        .expect("the Owner reads the Agent's Task");
    assert_eq!(recorded.ended_at(), Some(a_minute_in));

    modules
        .private_tools
        .list(
            &agent,
            workspace.id(),
            &coral_test_support::page_request(None, 10),
        )
        .await
        .expect("Private Tool inspection reads the launch's clock");
    modules
        .shared_tools
        .list(
            &agent,
            workspace.id(),
            &coral_test_support::page_request(None, 10),
        )
        .await
        .expect("the Shared Tool Module reads the launch's clock");
    modules
        .provider_readiness
        .searchable_providers(&agent, workspace.id())
        .await
        .expect("the search module reads the launch's clock");
    // Deletion admits the Agent on the launch's clock, and then finds no
    // Private Tool at the path.
    let absent = modules
        .private_tool_workflow
        .delete(
            &coral_tools::PrivateToolChangeContext::new(
                agent.clone(),
                a_minute_in,
                TraceId::current_or_new(),
            ),
            workspace.id(),
            None,
            &coral_tools::PrivateToolPath::parse("absent").expect("path"),
        )
        .await;
    assert!(
        matches!(
            absent,
            Err(coral_tools::Error::NotFound(
                coral_catalog::AuthoredToolKind::Private
            ))
        ),
        "{absent:?}"
    );
    client.cancel().await.expect("close MCP client");
    server.shutdown().await.expect("stop composed server");
}

/// The `[runtime]` section reaches the process's one Run module, which the
/// gRPC server and the MCP companion share.
#[tokio::test(flavor = "multi_thread")]
async fn the_configured_owner_limits_reach_the_shared_run_module() {
    const CAP: usize = 16 << 20;
    const FAN_OUT: usize = 7;
    assert_ne!(CAP, coral_run::AppliedOutputCap::DEFAULT_BYTES);
    assert_ne!(FAN_OUT, coral_run::FanOutLimit::DEFAULT_INVOCATIONS);
    let (_temp, server, _workspace, client) = runtime_with_mcp_client(&format!(
        "{WEB}[runtime]\napplied_output_cap_bytes = {CAP}\nfan_out_limit = {FAN_OUT}\n"
    ))
    .await;
    let runs = server.grpc.engine().grpc_dependencies().runs;
    assert_eq!(runs.applied_output_cap().bytes(), CAP);
    assert_eq!(runs.fan_out_limit().invocations(), FAN_OUT);
    client.cancel().await.expect("close MCP client");
    server.shutdown().await.expect("stop composed server");
}

// Catches: exposing lifecycle routes when `[listeners.lifecycle]` is omitted,
// admitting a loopback `[listeners.lifecycle]` without `token_env`, or failing
// to start and wire the authenticated lifecycle listener when configured.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end composed server check for unconfigured, tokenless-refused, and authenticated lifecycle listeners"
)]
#[expect(
    clippy::disallowed_methods,
    reason = "re-executes this exact test in a child process so token_env can be supplied without mutating process environment"
)]
fn lifecycle_listener_is_unexposed_by_default_and_serves_when_configured() {
    const CHILD_MARKER: &str = "CORAL_LIFECYCLE_RUNTIME_TEST_CHILD";
    const TOKEN_ENV_NAME: &str = "CORAL_TEST_LIFECYCLE_TOKEN";
    const TOKEN_VALUE: &str = "composed-lifecycle-bearer-token-0123456789";
    const TEST_NAME: &str = "bootstrap::runtime::tests::lifecycle_listener_is_unexposed_by_default_and_serves_when_configured";

    if std::env::var_os(CHILD_MARKER).is_none() {
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", TEST_NAME, "--nocapture"])
            .env(CHILD_MARKER, "1")
            .env(TOKEN_ENV_NAME, TOKEN_VALUE)
            .output()
            .expect("spawn child test process");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            stdout.contains("1 passed"),
            "child process did not run {TEST_NAME}:\n{stdout}"
        );
        return;
    }

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let client = reqwest::Client::builder().no_proxy().build().unwrap();

            // 1. Default `[auth]` deployment: no lifecycle listener, and neither MCP nor
            // Auth exposes `/lifecycle/*` routes.
            let unconfigured = TempDir::new().unwrap();
            write_authenticated_config(unconfigured.path());
            let server = start(ServerBuilder::new().with_config_dir(unconfigured.path()))
                .await
                .unwrap();
            assert_eq!(server.lifecycle_http_addr(), None);
            let mcp_addr = server.mcp_http_addr();
            let auth_addr = server.auth_http_addr().unwrap();
            for (addr, host) in [(mcp_addr, Some("mcp.example.test")), (auth_addr, None)] {
                let mut req = client
                    .post(format!("http://{addr}/lifecycle/v1/members/sync"))
                    .json(&serde_json::json!({
                        "idp_iss": "https://accounts.example.test",
                        "idp_sub": "user-1",
                        "upstream_disabled": true
                    }));
                if let Some(host) = host {
                    req = req.header("Host", host);
                }
                let status = req.send().await.unwrap().status();
                assert_eq!(status, 404, "unexpected lifecycle route on {addr}");
            }
            server.shutdown().await.unwrap();

            // 2. Loopback `[listeners.lifecycle]` without `token_env` is refused at prepare.
            let tokenless = TempDir::new().unwrap();
            write_authenticated_config(tokenless.path());
            let existing = std::fs::read_to_string(tokenless.path().join("config.toml")).unwrap();
            std::fs::write(
                tokenless.path().join("config.toml"),
                format!("{existing}\n[listeners.lifecycle]\nbind = '127.0.0.1:0'\n"),
            )
            .unwrap();
            let Err(tokenless_err) = start(ServerBuilder::new().with_config_dir(tokenless.path()))
                .await
            else {
                panic!("loopback lifecycle listener without token_env must be refused");
            };
            assert!(
                tokenless_err
                    .to_string()
                    .contains("listeners.lifecycle.token_env"),
                "unexpected error: {tokenless_err}"
            );

            // 3. Configured loopback `[listeners.lifecycle]` with `token_env`: binds, reports
            // unauthenticated health, rejects unauthenticated writes, and designates/syncs with bearer auth.
            let configured = TempDir::new().unwrap();
            write_authenticated_config(configured.path());
            let existing = std::fs::read_to_string(configured.path().join("config.toml")).unwrap();
            std::fs::write(
                configured.path().join("config.toml"),
                format!(
                    "{existing}\n[listeners.lifecycle]\nbind = '127.0.0.1:0'\ntoken_env = '{TOKEN_ENV_NAME}'\n"
                ),
            )
            .unwrap();
            let server = start(ServerBuilder::new().with_config_dir(configured.path()))
                .await
                .unwrap();
            let addr = server
                .lifecycle_http_addr()
                .expect("configured lifecycle listener");
            let base = format!("http://{addr}");

            assert_eq!(
                client
                    .get(format!("{base}/healthz"))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                200
            );
            assert_eq!(
                client
                    .get(format!("{base}/readyz"))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                200
            );
            assert_eq!(
                client
                    .post(format!("{base}/lifecycle/v1/owners/designate"))
                    .json(&serde_json::json!({ "email": "owner@example.test" }))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                401
            );

            let designated: serde_json::Value = client
                .post(format!("{base}/lifecycle/v1/owners/designate"))
                .bearer_auth(TOKEN_VALUE)
                .json(&serde_json::json!({
                    "idp_iss": "https://accounts.example.test",
                    "idp_sub": "owner-1",
                    "email": "owner@example.test",
                    "name": "Owner One"
                }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(
                designated
                    .get("outcome")
                    .and_then(serde_json::Value::as_str),
                Some("created")
            );
            assert_eq!(
                designated
                    .get("created")
                    .and_then(serde_json::Value::as_bool),
                Some(true)
            );
            assert_eq!(
                designated
                    .get("enabled")
                    .and_then(serde_json::Value::as_bool),
                Some(true)
            );
            let user_id = designated
                .get("user_id")
                .and_then(serde_json::Value::as_str)
                .unwrap()
                .to_owned();

            let suspended: serde_json::Value = client
                .post(format!("{base}/lifecycle/v1/members/sync"))
                .bearer_auth(TOKEN_VALUE)
                .json(&serde_json::json!({
                    "idp_iss": "https://accounts.example.test",
                    "idp_sub": "owner-1",
                    "upstream_disabled": true
                }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(
                suspended,
                serde_json::json!({
                    "outcome": "updated",
                    "user_id": user_id,
                    "enabled": false
                })
            );

            let reactivated: serde_json::Value = client
                .post(format!("{base}/lifecycle/v1/members/sync"))
                .bearer_auth(TOKEN_VALUE)
                .json(&serde_json::json!({
                    "idp_iss": "https://accounts.example.test",
                    "idp_sub": "owner-1",
                    "upstream_disabled": false
                }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(
                reactivated,
                serde_json::json!({
                    "outcome": "updated",
                    "user_id": user_id,
                    "enabled": true
                })
            );

            server.shutdown().await.unwrap();
        });
}

// Catches: bearer verification accepting missing/wrong tokens, rejecting a
// rotated secondary token, reflecting malformed payload values in error bodies,
// or mishandling HTTP status codes across sync and owner designation.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "HTTP contract test covering bearer rotation, redaction, and status mapping"
)]
async fn lifecycle_http_bearer_authentication_rotation_and_status_mapping() {
    use crate::bootstrap::health::EngineReadiness;
    use crate::bootstrap::lifecycle::{
        LifecycleCredentials, LifecycleListener, LifecycleTokenError,
    };
    use std::net::{Ipv4Addr, SocketAddr};
    use std::sync::Arc;
    use zeroize::Zeroizing;

    assert_eq!(
        LifecycleCredentials::from_tokens(std::iter::empty()).unwrap_err(),
        (0, LifecycleTokenError::Missing)
    );

    let db = coral_test_support::TestDatabase::new(coral_db::migration_plan())
        .await
        .unwrap();
    let database = db.database();
    let readiness = EngineReadiness::from_database(Arc::clone(&database));
    let clock: Arc<dyn coral_db::Clock> = Arc::new(coral_test_support::ManualClock::starting_at(
        coral_db::UnixNanos::new(1_800_000_000_000_000_000),
    ));

    let token_primary = "primary-lifecycle-bearer-token-0123456789";
    let token_rotated = "rotated-lifecycle-bearer-token-0123456789";
    let credentials = LifecycleCredentials::from_tokens([
        Zeroizing::new(token_primary.to_owned()),
        Zeroizing::new(token_rotated.to_owned()),
    ])
    .unwrap();
    let listener = LifecycleListener::new(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), credentials)
        .start(database, readiness, clock, None)
        .await
        .unwrap();
    let base = format!("http://{}", listener.local_addr());
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // Unauthenticated, wrong-scheme, wrong-token, and duplicated Authorization headers return 401 with WWW-Authenticate.
    for header_val in [
        None,
        Some("Basic dXNlcjpwYXNz"),
        Some("Bearer wrong-lifecycle-bearer-token-0123456789"),
    ] {
        let mut req = client
            .post(format!("{base}/lifecycle/v1/members/sync"))
            .json(&serde_json::json!({
                "idp_iss": "https://idp.example.test",
                "idp_sub": "sub-1",
                "upstream_disabled": true
            }));
        if let Some(val) = header_val {
            req = req.header("Authorization", val);
        }
        let resp = req.send().await.unwrap();
        assert_eq!(resp.status(), 401, "{header_val:?}");
        assert_eq!(
            resp.headers()
                .get("www-authenticate")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer")
        );
    }
    let duplicate_auth = client
        .post(format!("{base}/lifecycle/v1/owners/designate"))
        .header("Authorization", format!("Bearer {token_primary}"))
        .header("Authorization", format!("Bearer {token_rotated}"))
        .header("Content-Type", "application/json")
        .body(r#"{"email":"unmodified@example.test"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(duplicate_auth.status(), 401);

    // Requests carrying browser `Origin` or `Sec-Fetch-Site` headers are rejected with 403.
    for (route, body) in [
        ("owners/designate", r#"{"email":"unmodified@example.test"}"#),
        (
            "members/sync",
            r#"{"email":"unmodified@example.test","upstream_disabled":true,"removed":true}"#,
        ),
    ] {
        for (header_name, header_val, content_type, with_token) in [
            (
                "Origin",
                "https://app.example.test",
                "text/plain;charset=UTF-8",
                false,
            ),
            (
                "Origin",
                "https://app.example.test",
                "application/json",
                true,
            ),
            ("Origin", "null", "application/json", true),
            ("Sec-Fetch-Site", "cross-site", "text/plain", true),
        ] {
            let mut req = client
                .post(format!("{base}/lifecycle/v1/{route}"))
                .header(header_name, header_val)
                .header("Content-Type", content_type)
                .body(body);
            if with_token {
                req = req.bearer_auth(token_primary);
            }
            let resp = req.send().await.unwrap();
            assert_eq!(
                resp.status(),
                403,
                "{route} {header_name}={header_val} ct={content_type} auth={with_token}"
            );
        }
    }

    // Non-JSON or duplicated `Content-Type` headers are rejected with 415 without mutating state.
    for (route, body) in [
        ("owners/designate", r#"{"email":"unmodified@example.test"}"#),
        (
            "members/sync",
            r#"{"email":"unmodified@example.test","upstream_disabled":true}"#,
        ),
    ] {
        for content_type in [
            None,
            Some("text/plain"),
            Some("text/plain; charset=utf-8"),
            Some("application/x-www-form-urlencoded"),
            Some("multipart/form-data; boundary=x"),
        ] {
            let mut req = client
                .post(format!("{base}/lifecycle/v1/{route}"))
                .bearer_auth(token_primary)
                .body(body);
            if let Some(ct) = content_type {
                req = req.header("Content-Type", ct);
            }
            let resp = req.send().await.unwrap();
            assert_eq!(resp.status(), 415, "{route} content-type={content_type:?}");
        }
        let dup_ct = client
            .post(format!("{base}/lifecycle/v1/{route}"))
            .bearer_auth(token_primary)
            .header("Content-Type", "application/json")
            .header("Content-Type", "application/json")
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(dup_ct.status(), 415, "{route} duplicate content-type");
    }

    // Bodies exceeding 16 KiB are rejected with 413 JSON errors without mutating state.
    let oversized_name = "x".repeat(17 * 1024);
    for (route, oversized_body) in [
        (
            "owners/designate",
            serde_json::json!({
                "email": "unmodified@example.test",
                "name": oversized_name
            }),
        ),
        (
            "members/sync",
            serde_json::json!({
                "idp_iss": "https://idp.example.test",
                "idp_sub": oversized_name,
                "email": "unmodified@example.test",
                "upstream_disabled": true
            }),
        ),
    ] {
        let oversized_resp = client
            .post(format!("{base}/lifecycle/v1/{route}"))
            .bearer_auth(token_primary)
            .json(&oversized_body)
            .send()
            .await
            .unwrap();
        assert_eq!(oversized_resp.status(), 413, "{route} oversized body");
        let error_json: serde_json::Value = oversized_resp.json().await.unwrap();
        assert_eq!(
            error_json.get("error").and_then(serde_json::Value::as_str),
            Some("payload_too_large"),
            "{route} oversized error payload"
        );
    }

    // None of the rejected requests above provisioned `unmodified@example.test`, and
    // `application/json; charset=utf-8` is accepted.
    let untouched: serde_json::Value = client
        .post(format!("{base}/lifecycle/v1/members/sync"))
        .bearer_auth(token_primary)
        .header("Content-Type", "application/json; charset=utf-8")
        .body(r#"{"email":"unmodified@example.test","upstream_disabled":true,"removed":true}"#)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(untouched, serde_json::json!({ "outcome": "not_found" }));

    // Both primary and rotated tokens are admitted. Keep a second enabled
    // Organization Owner on record so removing `invited-owner@example.test`
    // does not fall back to suspension for the last Organization Owner.
    let keeper: serde_json::Value = client
        .post(format!("{base}/lifecycle/v1/owners/designate"))
        .bearer_auth(token_primary)
        .json(&serde_json::json!({
            "email": "keeper-owner@example.test",
            "name": "Keeper Owner"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        keeper.get("outcome").and_then(serde_json::Value::as_str),
        Some("created")
    );

    let created: serde_json::Value = client
        .post(format!("{base}/lifecycle/v1/owners/designate"))
        .bearer_auth(token_primary)
        .json(&serde_json::json!({
            "email": "invited-owner@example.test",
            "name": "Invited Owner"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        created.get("outcome").and_then(serde_json::Value::as_str),
        Some("created")
    );
    let invited_id = created
        .get("user_id")
        .and_then(serde_json::Value::as_str)
        .unwrap()
        .to_owned();

    let removed_invite: serde_json::Value = client
        .post(format!("{base}/lifecycle/v1/members/sync"))
        .bearer_auth(token_rotated)
        .json(&serde_json::json!({
            "email": "invited-owner@example.test",
            "upstream_disabled": true,
            "removed": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        removed_invite,
        serde_json::json!({
            "outcome": "invitation_removed",
            "user_id": invited_id
        })
    );

    let not_found_resp = client
        .post(format!("{base}/lifecycle/v1/members/sync"))
        .bearer_auth(token_primary)
        .json(&serde_json::json!({
            "idp_iss": "https://idp.example.test",
            "idp_sub": "nobody",
            "upstream_disabled": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(not_found_resp.status(), 200);
    let not_found: serde_json::Value = not_found_resp.json().await.unwrap();
    assert_eq!(not_found, serde_json::json!({ "outcome": "not_found" }));

    // Malformed JSON and unknown fields return 400 without reflecting payload secrets.
    for raw_body in [
        "{not-json-canary-body-secret",
        "{\"unexpected_secret\":\"canary-body-secret\"}",
    ] {
        let bad_resp = client
            .post(format!("{base}/lifecycle/v1/owners/designate"))
            .bearer_auth(token_primary)
            .header("content-type", "application/json")
            .body(raw_body)
            .send()
            .await
            .unwrap();
        assert_eq!(bad_resp.status(), 400, "{raw_body}");
        let bad_body = bad_resp.text().await.unwrap();
        assert!(!bad_body.contains("canary-body-secret"), "{raw_body}");
    }

    // Issuer mismatch maps to 409 Conflict.
    client
        .post(format!("{base}/lifecycle/v1/owners/designate"))
        .bearer_auth(token_primary)
        .json(&serde_json::json!({
            "idp_iss": "https://idp-one.example.test",
            "idp_sub": "bound-sub"
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let conflict = client
        .post(format!("{base}/lifecycle/v1/members/sync"))
        .bearer_auth(token_primary)
        .json(&serde_json::json!({
            "idp_iss": "https://idp-two.example.test",
            "idp_sub": "bound-sub",
            "upstream_disabled": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(conflict.status(), 409);

    // Without `[cloud]`, `/lifecycle/v1/cloud/state` is unregistered and returns 404.
    let cloud_unregistered = client
        .post(format!("{base}/lifecycle/v1/cloud/state"))
        .bearer_auth(token_primary)
        .json(&serde_json::json!({
            "edition": "enterprise",
            "features": [],
            "executionsPausedReason": null
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cloud_unregistered.status(), 404);

    listener.shutdown().await.unwrap();
}

#[tokio::test]
async fn lifecycle_cloud_state_push_authenticates_validates_and_updates_live_edition_and_pause() {
    use crate::bootstrap::health::EngineReadiness;
    use crate::bootstrap::lifecycle::{LifecycleCredentials, LifecycleListener};
    use coral_cloud::{CloudModule, CloudToken, ExecutionsPausedReason};
    use coral_edition::{
        Edition, EditionCheck, EnterpriseFeatureId, test_fixtures::SwitchedEdition,
    };
    use coral_outbound::{Configured, DestinationPolicy, EndpointUrl};
    use std::net::{Ipv4Addr, SocketAddr};
    use std::sync::Arc;
    use url::Url;
    use zeroize::Zeroizing;

    let db = coral_test_support::TestDatabase::new(coral_db::migration_plan())
        .await
        .unwrap();
    let database = db.database();
    let readiness = EngineReadiness::from_database(Arc::clone(&database));
    let clock: Arc<dyn coral_db::Clock> = Arc::new(coral_test_support::ManualClock::starting_at(
        coral_db::UnixNanos::new(1_800_000_000_000_000_000),
    ));
    let edition = EditionCheck::new(Arc::new(SwitchedEdition::default()));
    let cloud = CloudModule::boot(coral_cloud::CloudBootConfig {
        database: Arc::clone(&database),
        clock: Arc::clone(&clock),
        policy: DestinationPolicy::default(),
        url: EndpointUrl::<Configured>::parse("https://api.withcoral.com/internal/v1/cell")
            .unwrap(),
        token: CloudToken::new(Zeroizing::new(
            "cell_tok_0123456789abcdef0123456789abcdef".to_owned(),
        ))
        .unwrap(),
        edition: edition.clone(),
        human_interface: Url::parse("https://acme.withcoral.cloud").unwrap(),
    })
    .await
    .unwrap();

    let token = "primary-lifecycle-bearer-token-0123456789";
    let credentials =
        LifecycleCredentials::from_tokens([Zeroizing::new(token.to_owned())]).unwrap();
    let listener = LifecycleListener::new(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), credentials)
        .start(database, readiness, clock, Some(cloud.clone()))
        .await
        .unwrap();
    let endpoint = format!("http://{}/lifecycle/v1/cloud/state", listener.local_addr());
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // Missing or wrong bearer token -> 401.
    let unauth = client
        .post(&endpoint)
        .json(&serde_json::json!({
            "edition": "enterprise",
            "features": ["external-secret-stores"],
            "executionsPausedReason": null
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);

    // Invalid schema / unknown fields -> 400.
    let bad = client
        .post(&endpoint)
        .bearer_auth(token)
        .json(&serde_json::json!({
            "edition": "enterprise",
            "features": [],
            "unexpected": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);

    // Valid push updates EditionCheck, enabled features, and cached pause reason immediately.
    let updated = client
        .post(&endpoint)
        .bearer_auth(token)
        .json(&serde_json::json!({
            "edition": "enterprise",
            "features": ["external-secret-stores"],
            "executionsPausedReason": "payment_required"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(updated.status(), 200);
    let body: serde_json::Value = updated.json().await.unwrap();
    assert_eq!(body, serde_json::json!({ "outcome": "updated" }));
    assert_eq!(edition.current(), Edition::Enterprise);
    assert!(edition.is_enabled(EnterpriseFeatureId::new("external-secret-stores")));
    assert!(!edition.is_enabled(EnterpriseFeatureId::new("saml-sign-in")));
    assert_eq!(
        cloud.paused_reason(),
        Some(ExecutionsPausedReason::PaymentRequired)
    );

    listener.shutdown().await.unwrap();
}

async fn user_identifier_rows(dir: &std::path::Path) -> Vec<(String, String, String)> {
    sqlx::query_as("SELECT kind, value, user_id FROM user_identifiers ORDER BY kind, value")
        .fetch_all(&mut state_database(dir).await)
        .await
        .unwrap()
}

/// Built-in Sign-in starts cleanly on an empty database and keeps starting
/// once Built-in Users (with or without a Sign-in Credential) exist.
#[tokio::test]
async fn built_in_sign_in_starts_when_no_user_holds_a_user_identifier() {
    use coral_auth::UserDirectory;
    use coral_db::UnixNanos;
    use coral_workspace::{AuthenticatedUser, EmailAdmission};

    let now = UnixNanos::new(1_800_000_000_000_000_000);
    let temp = TempDir::new().unwrap();
    write_auth_config_with_provider(temp.path(), "mode = 'built-in'\n");
    let server = start(ServerBuilder::new().with_config_dir(temp.path()))
        .await
        .expect("fresh database starts with built-in");
    assert_eq!(server.sign_in_mode(), Some("built-in"));
    let directory = UserDirectory::new(server.grpc.database());
    let owner = directory
        .create_first_owner(
            "owner@example.test",
            "Owner",
            "correct horse battery",
            now,
            TraceId::parse("44444444444444444444444444444444").unwrap(),
        )
        .await
        .unwrap();
    let owner_actor = AuthenticatedUser::organization_member(owner.user_id().clone(), owner.role());
    directory
        .create_from_email(
            &ChangeContext::new(
                owner_actor,
                UnixNanos::new(now.get() + 1),
                TraceId::parse("55555555555555555555555555555555").unwrap(),
            ),
            &RequestId::generate(),
            "member@example.test",
            EmailAdmission::On,
        )
        .await
        .unwrap();
    server.shutdown().await.unwrap();

    let restarted = start(ServerBuilder::new().with_config_dir(temp.path()))
        .await
        .expect("Built-in Users without User Identifiers still start with built-in");
    assert_eq!(restarted.sign_in_mode(), Some("built-in"));
    restarted.shutdown().await.unwrap();
}

/// Built-in Sign-in refuses to start once any User holds an OIDC Subject or
/// `NameID`, stating why and telling the operator to set the Identity
/// Provider's mode again without changing state.
#[tokio::test]
async fn built_in_sign_in_refuses_to_start_while_a_user_holds_a_user_identifier() {
    use coral_auth::{LoginProvisioning, UserDirectory, VerifiedLogin};
    use coral_db::UnixNanos;

    let now = UnixNanos::new(1_800_000_000_000_000_000);
    for (case, login) in [
        (
            "OIDC Subject",
            VerifiedLogin::oidc("https://accounts.example.test", "ana-sub", None, now),
        ),
        ("NameID", VerifiedLogin::name_id("ana-nameid", None, now)),
    ] {
        let temp = TempDir::new().unwrap();
        write_authenticated_config(temp.path());
        let idp_server = start(ServerBuilder::new().with_config_dir(temp.path()))
            .await
            .unwrap();
        let LoginProvisioning::Provisioned(user_id) =
            UserDirectory::new(idp_server.grpc.database())
                .provision_login(login)
                .await
                .unwrap()
        else {
            panic!("{case}: login must provision a User");
        };
        idp_server.shutdown().await.unwrap();

        let identifiers_before = user_identifier_rows(temp.path()).await;
        let [(_, _, recorded_user_id)] = identifiers_before.as_slice() else {
            panic!("{case}: expected one User Identifier row, got {identifiers_before:?}");
        };
        assert_eq!(recorded_user_id, user_id.as_str(), "{case}");

        write_auth_config_with_provider(temp.path(), "mode = 'built-in'\n");
        let Err(error) = start(ServerBuilder::new().with_config_dir(temp.path())).await else {
            panic!("{case}: built-in must refuse to start while a User holds a User Identifier");
        };
        assert!(
            matches!(
                &error,
                RuntimeError::Prepare(super::AppError::Config { setting, .. })
                if setting == "auth.provider.mode"
            ),
            "{case}: unexpected error variant: {error:?}"
        );
        let message = error.to_string();
        assert!(
            message.contains("Identity Provider") && message.contains("Built-in Sign-in"),
            "{case}: refusal must explain why: {message}"
        );
        assert!(
            message.contains("[auth.provider]") && message.contains("mode"),
            "{case}: refusal must tell the operator to set the Identity Provider's mode again: {message}"
        );

        let identifiers_after = user_identifier_rows(temp.path()).await;
        assert_eq!(identifiers_after, identifiers_before, "{case}");

        // The refused start released its state lock, so restoring the Identity
        // Provider configuration starts cleanly.
        write_authenticated_config(temp.path());
        let recovered = start(ServerBuilder::new().with_config_dir(temp.path()))
            .await
            .unwrap_or_else(|err| panic!("{case}: restoring OIDC must start cleanly: {err}"));
        assert_eq!(recovered.sign_in_mode(), Some("oidc"), "{case}");
        recovered.shutdown().await.unwrap();
    }
}

/// Catches: `RunningRuntime` omitting the claim URL for an unclaimed Built-in
/// Sign-in start, printing one after an Owner exists, or printing one under
/// OIDC or local auth-disabled modes.
#[tokio::test]
async fn runtime_exposes_claim_url_only_for_unclaimed_built_in_sign_in() {
    let local_dir = TempDir::new().unwrap();
    coral_test_support::write_server_config(local_dir.path(), WEB);
    let local = start(ServerBuilder::new().with_config_dir(local_dir.path()))
        .await
        .unwrap();
    assert_eq!(local.first_owner_claim_url(), None);
    local.shutdown().await.unwrap();

    let oidc_dir = TempDir::new().unwrap();
    write_authenticated_config(oidc_dir.path());
    let oidc = start(ServerBuilder::new().with_config_dir(oidc_dir.path()))
        .await
        .unwrap();
    assert_eq!(oidc.first_owner_claim_url(), None);
    oidc.shutdown().await.unwrap();

    let built_in_dir = TempDir::new().unwrap();
    std::fs::write(
        built_in_dir.path().join("session.key"),
        coral_test_support::p256_pkcs8(),
    )
    .unwrap();
    coral_test_support::write_server_config(
        built_in_dir.path(),
        &format!(
            "[listeners.mcp]\npublic_url = 'https://mcp.example.test'\n{WEB}\
             [auth]\n[listeners.auth]\npublic_url = 'https://auth.example.test'\n\
             [auth.session]\nsigning_key_file = 'session.key'\n\
             [auth.provider]\nmode = 'built-in'\n"
        ),
    );
    let unclaimed = start(ServerBuilder::new().with_config_dir(built_in_dir.path()))
        .await
        .unwrap();
    let claim_url = unclaimed
        .first_owner_claim_url()
        .expect("unclaimed built-in runtime exposes claim URL");
    assert!(
        claim_url.starts_with("https://auth.example.test/claim?value="),
        "{claim_url}"
    );
    let query = claim_url.split_once('?').expect("claim query").1;
    let auth_addr = unclaimed.auth_http_addr().expect("auth listener");
    let get = reqwest::Client::new()
        .get(format!("http://{auth_addr}/claim?{query}"))
        .send()
        .await
        .unwrap();
    assert_eq!(get.status(), 200);
    coral_auth::UserDirectory::new(unclaimed.grpc.database())
        .create_first_owner(
            "ada@example.test",
            "Ada",
            "correct horse battery",
            coral_db::UnixNanos::new(1_800_000_000_000_000_000),
            TraceId::current_or_new(),
        )
        .await
        .unwrap();
    unclaimed.shutdown().await.unwrap();

    let claimed = start(ServerBuilder::new().with_config_dir(built_in_dir.path()))
        .await
        .unwrap();
    assert_eq!(claimed.first_owner_claim_url(), None);
    claimed.shutdown().await.unwrap();
}

/// Composed runtime test: a registered `ProvisioningModeFactory` mounts its
/// routes on `[listeners.auth]`, accepts rotated bearer tokens, receives
/// `started(now)` once from the runtime's clock, and reports `is_enabled()`
/// live without caching.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end composed runtime check for unconfigured and registered provisioning modes"
)]
#[expect(
    clippy::disallowed_methods,
    reason = "re-executes this exact test in a child process so token_env can be supplied without mutating process environment"
)]
fn runtime_mounts_registered_provisioning_mode_calls_started_and_reports_live_enabled() {
    const CHILD_MARKER: &str = "CORAL_PROVISIONING_RUNTIME_TEST_CHILD";
    const TOKEN_A_ENV: &str = "CORAL_TEST_PROVISIONING_TOKEN_A";
    const TOKEN_B_ENV: &str = "CORAL_TEST_PROVISIONING_TOKEN_B";
    const TOKEN_A: &str = "composed-provisioning-token-alpha-0123456789";
    const TOKEN_B: &str = "composed-provisioning-token-bravo-0123456789";
    const TEST_NAME: &str = "bootstrap::runtime::tests::runtime_mounts_registered_provisioning_mode_calls_started_and_reports_live_enabled";

    if std::env::var_os(CHILD_MARKER).is_none() {
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", TEST_NAME, "--nocapture"])
            .env(CHILD_MARKER, "1")
            .env(TOKEN_A_ENV, TOKEN_A)
            .env(TOKEN_B_ENV, TOKEN_B)
            .output()
            .expect("spawn child test process");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            stdout.contains("1 passed"),
            "child process did not run {TEST_NAME}:\n{stdout}"
        );
        return;
    }

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            use std::sync::Arc;

            let client = reqwest::Client::builder().no_proxy().build().unwrap();
            let now = coral_db::UnixNanos::new(1_820_000_000_000_000_000);
            let clock = Arc::new(coral_test_support::ManualClock::starting_at(now));

            // 1. Without `[auth.provisioning]`: no provisioning mode, disabled, 404 on auth.
            let plain_dir = TempDir::new().unwrap();
            write_authenticated_config(plain_dir.path());
            let plain = start(ServerBuilder::new().with_config_dir(plain_dir.path()))
                .await
                .unwrap();
            assert_eq!(plain.provisioning_mode(), None);
            assert!(!plain.is_provisioning_enabled());
            let plain_auth = plain.auth_http_addr().unwrap();
            assert_eq!(
                client
                    .get(format!(
                        "http://{plain_auth}{}",
                        coral_provisioning::testing::TEST_STATUS_PATH
                    ))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                404
            );
            plain.shutdown().await.unwrap();

            // 2. With `[auth.provisioning]` and a registered factory: mounts routes on
            // `[listeners.auth]`, calls `started(now)`, honors rotated tokens, and toggles
            // `is_enabled()` live.
            let dir = TempDir::new().unwrap();
            write_auth_config_with_provider(dir.path(), "mode = 'built-in'\n");
            let existing = std::fs::read_to_string(dir.path().join("config.toml")).unwrap();
            std::fs::write(
                dir.path().join("config.toml"),
                format!(
                    "{existing}\n[auth.provisioning]\nmode = 'test-directory'\n\
                     token_env = ['{TOKEN_A_ENV}', '{TOKEN_B_ENV}']\n\
                     allow_owner_invitations = false\n"
                ),
            )
            .unwrap();
            let factory = Arc::new(coral_provisioning::testing::TestProvisioningModeFactory::new());
            let server = start(
                ServerBuilder::new()
                    .with_config_dir(dir.path())
                    .with_clock(clock)
                    .with_extensions(super::Extensions {
                        provisioning_modes: coral_provisioning::ProvisioningModes::default()
                            .with(factory.clone()),
                        ..super::Extensions::default()
                    }),
            )
            .await
            .unwrap();

            assert_eq!(server.provisioning_mode(), Some("test-directory"));
            assert_eq!(server.invite_mode, coral_workspace::InviteMode::None);
            assert_eq!(factory.started_calls(), 1);
            assert_eq!(factory.started_at(), Some(now));
            assert_eq!(
                factory.captured_environment(),
                Some(coral_provisioning::testing::CapturedEnvironment {
                    coral_url: "https://auth.example.test/".to_owned(),
                    token_count: 2,
                    link_by: None,
                    allow_owner_invitations: false,
                })
            );
            assert!(server.is_provisioning_enabled());

            let auth_addr = server.auth_http_addr().unwrap();
            let status_url = format!(
                "http://{auth_addr}{}",
                coral_provisioning::testing::TEST_STATUS_PATH
            );
            assert_eq!(client.get(&status_url).send().await.unwrap().status(), 401);
            assert_eq!(
                client
                    .get(&status_url)
                    .bearer_auth(TOKEN_A)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                200
            );
            assert_eq!(
                client
                    .get(&status_url)
                    .bearer_auth(TOKEN_B)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                200
            );

            factory.set_enabled(false);
            assert!(!server.is_provisioning_enabled());
            assert_eq!(
                client
                    .get(&status_url)
                    .bearer_auth(TOKEN_A)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                403
            );

            factory.set_enabled(true);
            assert!(server.is_provisioning_enabled());
            assert_eq!(
                client
                    .get(format!("http://{auth_addr}/readyz"))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                200
            );

            server.shutdown().await.unwrap();
        });
}

/// Copies the already-migrated, checkpointed SQLite state database and v1 state
/// marker from `from` into `to` so concurrent runtime startups do not repeat
/// the full migration chain or contend on SQLite DDL fsyncs.
fn copy_migrated_state_db(from: &std::path::Path, to: &std::path::Path) {
    std::fs::copy(from.join("state-format"), to.join("state-format")).unwrap();
    std::fs::copy(from.join("coral.db"), to.join("coral.db")).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn runtime_reports_the_configured_sign_in_mode_in_every_mode() {
    use coral_workspace::InviteMode;
    use sqlx::Connection as _;

    // 1. Local mode without `[auth]`. Also seeds a clean migrated `coral.db`
    // with no users so the remaining 5 modes can start concurrently without
    // repeating SQLite migrations.
    let local_dir = TempDir::new().unwrap();
    coral_test_support::write_server_config(local_dir.path(), WEB);
    let local_server = start(ServerBuilder::new().with_config_dir(local_dir.path()))
        .await
        .unwrap();
    assert_eq!(
        (local_server.sign_in_mode(), local_server.invite_mode),
        (None, InviteMode::None)
    );
    local_server.shutdown().await.unwrap();

    // Flush the WAL into `coral.db` so each copy is self-contained without
    // racing on transient `-wal`/`-shm` sidecar files.
    let mut conn = state_database(local_dir.path()).await;
    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();

    let run_auth_case = |provider_toml: &'static str,
                         extensions: super::Extensions,
                         expected_mode: Option<&'static str>,
                         expected_invite: InviteMode| {
        let dir = TempDir::new().unwrap();
        copy_migrated_state_db(local_dir.path(), dir.path());
        write_auth_config_with_provider(dir.path(), provider_toml);
        async move {
            let server = start(
                ServerBuilder::new()
                    .with_config_dir(dir.path())
                    .with_extensions(extensions),
            )
            .await
            .unwrap();
            assert_eq!(
                (server.sign_in_mode(), server.invite_mode),
                (expected_mode, expected_invite),
                "provider_toml:\n{provider_toml}"
            );
            server.shutdown().await.unwrap();
            drop(dir);
        }
    };

    tokio::join!(
        // 2. OIDC with omitted `mode`.
        run_auth_case(
            "issuer = 'https://accounts.example.test'\n\
             client_id = 'upstream-client'\n\
             client_secret = 'test-secret'\n",
            super::Extensions::default(),
            Some("oidc"),
            InviteMode::None,
        ),
        // 3. OIDC with explicit `mode = 'oidc'`.
        run_auth_case(
            "mode = 'oidc'\n\
             issuer = 'https://accounts.example.test'\n\
             client_id = 'upstream-client'\n\
             client_secret = 'test-secret'\n",
            super::Extensions::default(),
            Some("oidc"),
            InviteMode::None,
        ),
        // 4. OIDC with `mode = 'oidc'` + `admission = 'invited'`.
        run_auth_case(
            "mode = 'oidc'\n\
             admission = 'invited'\n\
             issuer = 'https://accounts.example.test'\n\
             client_id = 'upstream-client'\n\
             client_secret = 'test-secret'\n",
            super::Extensions::default(),
            Some("oidc"),
            InviteMode::IdentityProvider,
        ),
        // 5. Registered sign-in mode (`mode = 'test'`).
        run_auth_case(
            "mode = 'test'\n\
             sign_in_url = 'https://idp.example.test/start'\n",
            super::Extensions {
                sign_in_modes: crate::auth::test_config::test_modes(),
                ..super::Extensions::default()
            },
            Some("test"),
            InviteMode::None,
        ),
        // 6. Built-in Sign-in (`mode = 'built-in'`).
        run_auth_case(
            "mode = 'built-in'\n",
            super::Extensions::default(),
            Some("built-in"),
            InviteMode::CredentialLink,
        ),
    );
}

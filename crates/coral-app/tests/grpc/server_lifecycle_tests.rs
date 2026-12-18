//! Pins the server and fresh-state lifecycle contract.

use std::fs;

use coral_app::{AppError, McpHttpServeConfig, ServerBuilder, StateRefusal};
use coral_workspace::{
    ChangeContext, TraceId, WorkspaceDisplayName, WorkspaceModule, local_organization_owner,
};
use tempfile::TempDir;

#[tokio::test]
async fn server_lifecycle_can_repeat_over_the_domain_schema() {
    let temp = TempDir::new().expect("temp dir");
    let config_dir = temp.path().join("coral-config");
    fs::create_dir_all(&config_dir).unwrap();
    coral_test_support::write_server_config(
        &config_dir,
        "[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n",
    );

    let owner = local_organization_owner();
    let mut created = Vec::new();
    for restart in 0..2 {
        let server = ServerBuilder::new()
            .with_config_dir(&config_dir)
            .start()
            .await
            .expect("start server");
        assert!(config_dir.join("coral.db").exists());
        let workspaces = WorkspaceModule::new(server.database());
        // Every Workspace created before a restart is readable after it.
        let listed = workspaces
            .list(&owner)
            .await
            .expect("list Workspaces")
            .iter()
            .map(|workspace| workspace.id().clone())
            .collect::<Vec<_>>();
        assert_eq!(listed, created);
        let workspace = workspaces
            .create(
                &ChangeContext::new(
                    owner.clone(),
                    coral_db::UnixNanos::new(restart),
                    TraceId::current_or_new(),
                ),
                WorkspaceDisplayName::parse("Survives restart").expect("display name"),
            )
            .await
            .expect("create Workspace");
        created.push(workspace.id().clone());
        server.shutdown().await.expect("shutdown server");
    }
}

#[tokio::test]
async fn bootstrap_publishes_the_companion_origin_to_private_workspace_responses() {
    use coral_grpc::coral::management::v1::{
        GetWorkspaceRequest, workspace_service_client::WorkspaceServiceClient,
    };
    let temp = TempDir::new().unwrap();
    coral_test_support::write_server_config(
        temp.path(),
        "[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n",
    );
    let server = ServerBuilder::new()
        .with_config_dir(temp.path())
        .start()
        .await
        .unwrap();
    let workspace = WorkspaceModule::new(server.database())
        .create(
            &ChangeContext::new(
                local_organization_owner(),
                coral_db::UnixNanos::new(1),
                TraceId::current_or_new(),
            ),
            WorkspaceDisplayName::parse("local").unwrap(),
        )
        .await
        .unwrap();
    let mut client = WorkspaceServiceClient::connect(server.endpoint_uri().to_owned())
        .await
        .unwrap();
    server.publish_mcp_origin("http://127.0.0.1:14556".into());
    let mut request = tonic::Request::new(GetWorkspaceRequest {
        name: format!("workspaces/{}", workspace.id()),
    });
    request
        .metadata_mut()
        .insert("coral-audience", "reef".parse().unwrap());
    let view = client.get_workspace(request).await.unwrap().into_inner();
    assert_eq!(
        view.mcp_endpoint,
        format!("http://127.0.0.1:14556/workspaces/{}/mcp", workspace.id())
    );
    assert_eq!(
        view.organization_mcp_endpoint, "",
        "local mode has no sign-in to pick a Workspace at /mcp"
    );
    server.shutdown().await.unwrap();
}

/// A client that keeps its activity stream open, as Reef does, does not hold
/// the process up: shutdown ends the stream, so the listener closes before
/// its grace period runs out.
#[tokio::test]
async fn shutdown_completes_while_a_client_holds_an_activity_stream() {
    use coral_grpc::coral::management::v1::{
        WatchActivityRequest, activity_service_client::ActivityServiceClient,
    };
    let temp = TempDir::new().unwrap();
    coral_test_support::write_server_config(
        temp.path(),
        "[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n",
    );
    let server = ServerBuilder::new()
        .with_config_dir(temp.path())
        .start()
        .await
        .unwrap();
    let mut client = ActivityServiceClient::connect(server.endpoint_uri().to_owned())
        .await
        .unwrap();
    let mut request = tonic::Request::new(WatchActivityRequest {});
    request
        .metadata_mut()
        .insert("coral-audience", "reef".parse().unwrap());
    let mut stream = client.watch_activity(request).await.unwrap().into_inner();
    assert!(stream.message().await.unwrap().unwrap().changed);

    // A shutdown that waited for the stream would run out its grace period
    // and return `AppError::ShutdownTimedOut`, so this needs no timer.
    let stopped = server.shutdown().await;
    assert!(
        matches!(stopped, Ok(())),
        "an open activity stream held the listener: {stopped:?}"
    );
    // A write that shutdown made can reach the stream as a change first.
    let ended = loop {
        match stream.message().await {
            Ok(Some(_change)) => {}
            Ok(None) => panic!("shutdown must not end the stream as if it were complete"),
            Err(status) => break status,
        }
    };
    assert_eq!(ended.code(), tonic::Code::Unavailable);
}

#[tokio::test]
async fn prepared_startup_keeps_its_configuration_after_file_changes() {
    for remove_config in [false, true] {
        let temp = TempDir::new().expect("temp dir");
        let config_dir = temp.path().join("coral-config");
        fs::create_dir_all(&config_dir).expect("config dir");
        let config_file = config_dir.join("config.toml");
        coral_test_support::write_server_config(
            &config_dir,
            "[database]\nbackend = 'sqlite'\npath = 'custom.db'\n\
             [listeners.grpc]\nbind = '127.0.0.1:0'\n\
             [listeners.mcp]\nbind = '127.0.0.1:14556'\n\
             [otel]\nservice_name = 'snapshot-test'\n\
             [listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n",
        );
        let prepared = ServerBuilder::configured_standalone_grpc()
            .with_config_dir(&config_dir)
            .prepare()
            .await
            .expect("prepare server");
        assert!(config_dir.join("custom.db").exists());
        assert!(!config_dir.join("coral.db").exists());

        if remove_config {
            fs::remove_file(&config_file).expect("remove config");
        } else {
            // Valid TOML with unusable settings catches rereads by each loader,
            // rather than relying on a shared TOML syntax error.
            fs::write(
                &config_file,
                "[database]\nbackend = 'unsupported'\n\
                 [listeners.grpc]\nbind = 'invalid'\n\
                 [listeners.mcp]\nbind = 'invalid'\n\
                 [auth]\ninvalid = true\n\
                 [otel]\nservice_name = 42\n",
            )
            .expect("replace config");
        }

        let mut settings = prepared
            .serve_settings()
            .expect("captured listener settings");
        let McpHttpServeConfig::AuthDisabled { bind_addr } = settings.mcp_http() else {
            panic!("captured MCP listener should remain local");
        };
        assert_eq!(*bind_addr, "127.0.0.1:14556".parse().unwrap());
        assert!(settings.take_session_auth().is_none());
        let server = prepared
            .start()
            .await
            .expect("start from captured settings");
        server.shutdown().await.expect("shutdown server");
    }
}

#[tokio::test]
async fn rejected_database_is_unchanged_before_other_settings_are_parsed() {
    let temp = TempDir::new().expect("temp dir");
    let config_dir = temp.path().join("coral-config");
    fs::create_dir_all(&config_dir).expect("config dir");
    let config = "[database]\nbackend = 'sqlite'\npath = 'custom.db'\n\
                  [auth]\ninvalid = true\n[otel]\nservice_name = 42\n";
    fs::write(config_dir.join("config.toml"), config).expect("config");
    let retired = b"retired database bytes";
    fs::write(config_dir.join("custom.db"), retired).expect("retired database");

    let result = ServerBuilder::configured_standalone_grpc()
        .with_config_dir(&config_dir)
        .prepare()
        .await;
    let Err(error) = result else {
        panic!("retired database must be rejected");
    };
    assert!(
        matches!(error, AppError::StateRefused(StateRefusal::PreV1Database)),
        "{error}"
    );
    assert_eq!(fs::read(config_dir.join("custom.db")).unwrap(), retired);
    assert_eq!(
        fs::read_to_string(config_dir.join("config.toml")).unwrap(),
        config
    );
    assert_eq!(fs::read_dir(&config_dir).unwrap().count(), 2);
}

/// `[auth]` whole but for a provider holding one unknown key.
const PROVIDER_UNKNOWN: &str = "[listeners.auth]\npublic_url = 'http://localhost:9080'\n\
    [auth.session]\nsigning_key_file = 'session.key'\n\
    [auth.provider]\nunknown = 'canary-value'";
const PROVIDER_REDIRECT_URI: &str = "[listeners.auth]\npublic_url = 'http://localhost:9080'\n\
    [auth.session]\nsigning_key_file = 'session.key'\n\
    [auth.provider]\nredirect_uri = 'canary-value'";

#[tokio::test]
async fn startup_rejects_unknown_keys_in_every_configuration_section() {
    let temp = TempDir::new().expect("temp dir");
    // A current marker distinguishes configuration errors from retired-state
    // rejection. Both ephemeral and configured startup must reject stale keys.
    fs::write(
        temp.path().join("config.toml"),
        "[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n",
    )
    .unwrap();
    drop(
        ServerBuilder::new()
            .with_config_dir(temp.path())
            .prepare()
            .await
            .unwrap(),
    );
    for (config, field) in [
        ("version = 1", "version"),
        ("unknown = 'canary-value'", "unknown"),
        ("[listners]", "listners"),
        ("[listeners]\nunknown = 'canary-value'", "unknown"),
        ("[listeners.grpc]\nbind_addr = 'canary-value'", "bind_addr"),
        ("[listeners.mcp]\nenabled = false", "enabled"),
        ("[listeners.mcp]\nenabled = true", "enabled"),
        ("[server]\nbind_addr = 'canary-value'", "server"),
        ("[server.mcp_http]\nenabled = true", "server"),
        (
            "[listeners.mcp]\nallow_unauthenticated_non_loopback = false",
            "allow_unauthenticated_non_loopback",
        ),
        ("[listeners.mcp]\nbnid = 'canary-value'", "bnid"),
        (
            "[listeners.mcp]\nresource_url = 'canary-value'",
            "resource_url",
        ),
        ("[server.auth]\ntoken_env = 'canary-value'", "server"),
        ("[otel]\nservice_nmae = 'canary-value'", "service_nmae"),
        (
            "[database]\nbackend = 'sqlite'\npaht = 'canary-value'",
            "paht",
        ),
        ("[auth]\nunknown = 'canary-value'", "unknown"),
        ("[auth]\nhttp_bind_addr = 'canary-value'", "http_bind_addr"),
        ("[web]\npublic_url = 'canary-value'", "web"),
        ("[listeners.auth]\nunknown = 'canary-value'", "unknown"),
        ("[listeners.auth]\nissuer = 'canary-value'", "issuer"),
        (
            "[listeners.auth]\ntrusted_clients = ['canary-value']",
            "trusted_clients",
        ),
        ("[listeners.web]\nunknown = 'canary-value'", "unknown"),
        ("[auth.session]\nunknown = 'canary-value'", "unknown"),
        (
            "[auth.authorization_server]\nissuer = 'canary-value'",
            "authorization_server",
        ),
        // Core reads `[auth.provider]` only once the rest of `[auth]` is
        // whole, since `mode` decides which settings it holds.
        (PROVIDER_UNKNOWN, "unknown"),
        (PROVIDER_REDIRECT_URI, "redirect_uri"),
    ] {
        fs::write(temp.path().join("config.toml"), config).unwrap();
        for builder in [
            ServerBuilder::new(),
            ServerBuilder::configured_standalone_grpc(),
        ] {
            let Err(error) = builder.with_config_dir(temp.path()).prepare().await else {
                panic!("accepted unsupported field {field}");
            };
            let message = error.to_string();
            assert!(message.contains(field), "{message}");
            assert!(!message.contains("canary-value"), "{message}");
        }
    }
}

#[tokio::test]
async fn removed_root_version_is_rejected_without_marking_fresh_state() {
    let temp = TempDir::new().expect("temp dir");
    let config = "version = 1\n[listeners.grpc]\nbind = '127.0.0.1:0'\n";
    fs::write(temp.path().join("config.toml"), config).unwrap();
    let Err(error) = ServerBuilder::new()
        .with_config_dir(temp.path())
        .prepare()
        .await
    else {
        panic!("old configuration must not be accepted as fresh state");
    };
    // The released product's root key is unknown to the current parser, which
    // runs before anything is written.
    assert!(
        matches!(&error, AppError::ConfigDecode(decode)
            if decode.to_string().starts_with("version: unknown field")),
        "{error}"
    );
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
    assert_eq!(
        fs::read_to_string(temp.path().join("config.toml")).unwrap(),
        config
    );
}

/// An unmarked root is fresh unless it holds the released product's state.
/// Current configuration is judged by its own parser, so every current section
/// is accepted and a mistake is reported by key, with the root unchanged.
#[tokio::test]
async fn fresh_state_accepts_current_sections_and_reports_configuration_errors_unchanged() {
    const GRPC: &str = "[listeners.grpc]\nbind = '127.0.0.1:0'\n\
                        [listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n";
    for section in ["[runtime]\n", "[outbound]\nloopback = 'deny'\n"] {
        let temp = TempDir::new().expect("temp dir");
        fs::write(temp.path().join("config.toml"), format!("{GRPC}{section}")).unwrap();
        ServerBuilder::new()
            .with_config_dir(temp.path())
            .prepare()
            .await
            .unwrap_or_else(|error| panic!("{section}: fresh state rejected: {error}"));
        assert!(temp.path().join("state-format").is_file(), "{section}");
    }

    let temp = TempDir::new().expect("temp dir");
    let config = format!("{GRPC}[listners]\n");
    fs::write(temp.path().join("config.toml"), &config).unwrap();
    let Err(error) = ServerBuilder::new()
        .with_config_dir(temp.path())
        .prepare()
        .await
    else {
        panic!("a misspelled section must be rejected");
    };
    assert!(
        matches!(&error, AppError::ConfigDecode(decode)
            if decode.to_string().starts_with("listners: unknown field")),
        "{error}"
    );
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
    assert_eq!(
        fs::read_to_string(temp.path().join("config.toml")).unwrap(),
        config
    );
}

/// A deployment that keeps the credential key in a secret never gets a key
/// file: a missing secret is reported by its variable name, and a key file
/// left beside the setting is refused instead of silently superseded. The
/// successful start with a secret-held key is the `coral` crate's process test.
#[tokio::test]
async fn server_lifecycle_refuses_credentials_key_env_when_unset_or_beside_a_key_file() {
    let unique = uuid::Uuid::new_v4()
        .simple()
        .to_string()
        .to_ascii_uppercase();
    let missing_key_env = format!("CORAL_TEST_CREDENTIALS_KEY_MISSING_{unique}");
    let temp = TempDir::new().expect("temp dir");
    let config_dir = temp.path().join("coral-config");
    fs::create_dir_all(&config_dir).expect("create config dir");
    fs::write(
        config_dir.join("config.toml"),
        format!(
            "[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n[credentials]\nkey_env = \"{missing_key_env}\"\n"
        ),
    )
    .expect("write config");
    let key_file = config_dir.join("credentials.key");

    let refused = ServerBuilder::new()
        .with_config_dir(&config_dir)
        .start()
        .await;
    let Err(AppError::MissingSecret { setting, variable }) = refused else {
        panic!("a missing credential key secret must refuse startup");
    };
    assert_eq!(
        (setting.as_str(), variable.as_str()),
        ("credentials.key_env", missing_key_env.as_str())
    );
    assert!(
        !key_file.exists(),
        "no key file is created for a secret-held key"
    );

    // The file key of an earlier start, or a copied volume, beside the setting.
    fs::write(&key_file, [7_u8; 32]).expect("write key file");
    let refused = ServerBuilder::new()
        .with_config_dir(&config_dir)
        .start()
        .await;
    let Err(AppError::Config { setting, message }) = refused else {
        panic!("a key file beside credentials.key_env must refuse startup");
    };
    assert_eq!(setting, "credentials.key_env");
    // The operator reads what to do about it.
    assert!(message.contains("remove the file"), "{message}");
    assert_eq!(fs::read(&key_file).expect("read key file"), [7_u8; 32]);
}

#[tokio::test]
async fn server_lifecycle_rejects_postgres_config_without_url_env_value() {
    let temp = TempDir::new().expect("temp dir");
    let config_dir = temp.path().join("coral-config");
    let missing_url_env = format!(
        "CORAL_TEST_POSTGRES_URL_MISSING_FOR_SERVER_START_{}",
        uuid::Uuid::new_v4()
            .simple()
            .to_string()
            .to_ascii_uppercase()
    );
    fs::create_dir_all(&config_dir).expect("create config dir");
    fs::write(
        config_dir.join("config.toml"),
        format!("[database]\nbackend = \"postgres\"\nurl_env = \"{missing_url_env}\"\n"),
    )
    .expect("write config");

    let result = ServerBuilder::new()
        .with_config_dir(&config_dir)
        .start()
        .await;
    let error = match result {
        Err(error) => error,
        Ok(server) => {
            server.shutdown().await.expect("shutdown unexpected server");
            panic!("server start should fail without configured Postgres URL env var");
        }
    };

    assert!(
        matches!(&error, AppError::MissingSecret { setting, variable }
            if setting == "database backend 'postgres'" && *variable == missing_url_env),
        "unexpected error: {error}"
    );
}

/// An Edition source whose License has ended: its recheck refuses, naming
/// the date the pass read from the launcher's clock.
struct EndedLicense;

impl coral_edition::EditionSource for EndedLicense {
    fn edition(&self) -> coral_edition::Edition {
        coral_edition::Edition::Enterprise
    }

    fn recheck_license(
        &self,
        today: chrono::NaiveDate,
    ) -> Result<(), coral_edition::LicenseRefusal> {
        Err(coral_edition::LicenseRefusal::new(format!(
            "ended before {today}"
        )))
    }
}

// Catches: a License that ends while Coral runs and leaves it serving, or a
// recheck that reads another clock than the launcher's (ADR 0038).
#[tokio::test]
async fn a_license_that_ends_while_coral_runs_stops_the_server() {
    let temp = TempDir::new().unwrap();
    fs::write(
        temp.path().join("config.toml"),
        "[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n",
    )
    .unwrap();
    // 2026-11-18T12:00:00Z.
    let clock = coral_test_support::ManualClock::starting_at(coral_db::UnixNanos::new(
        1_795_003_200_000_000_000,
    ));
    let server = ServerBuilder::new()
        .with_config_dir(temp.path())
        .with_clock(std::sync::Arc::new(clock))
        .with_extensions(coral_app::Extensions {
            edition: coral_edition::EditionCheck::new(std::sync::Arc::new(EndedLicense)),
            ..coral_app::Extensions::default()
        })
        .start()
        .await
        .expect("start server");
    tokio::time::timeout(std::time::Duration::from_secs(60), server.wait_for_exit())
        .await
        .expect("the License recheck stops the server");
    assert_eq!(
        server.license_lapse().map(|refusal| refusal.to_string()),
        Some("ended before 2026-11-18".to_owned())
    );
    server.shutdown().await.expect("shutdown server");
}

struct RefusingCloudOrigin;

impl coral_edition::EditionSource for RefusingCloudOrigin {
    fn edition(&self) -> coral_edition::Edition {
        coral_edition::Edition::Community
    }

    fn configure_cloud(
        &self,
        url: &url::Url,
        _initial: Option<coral_edition::CloudEdition>,
    ) -> Result<(), coral_edition::LicenseRefusal> {
        Err(coral_edition::LicenseRefusal::new(format!(
            "untrusted cloud origin {}",
            url.host_str().unwrap_or_default()
        )))
    }
}

// Catches: `[license]` + `[cloud]` starting a listener or mutating a fresh
// state root, a `configure_cloud` refusal ignored during composition, dirty
// Execution buckets dropped on `shutdown()`, or a cold restart with the
// Control Plane unreachable losing cached Enterprise features and pause state.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "re-executes in a child process to supply cloud.token_env and verify conflict, origin refusal, shutdown flush, and cold-boot seeding"
)]
#[expect(
    clippy::disallowed_methods,
    reason = "re-executes this exact test in a child process so cloud.token_env can be supplied without mutating process environment"
)]
fn cloud_and_license_conflict_or_cloud_origin_refusal_stops_startup_before_serving() {
    use coral_edition::{
        EditionCheck, EnterpriseFeature, EnterpriseFeatureId, EnterpriseFeatures,
        test_fixtures::SwitchedEdition,
    };
    use coral_grpc::coral::management::v1::edition_service_client::EditionServiceClient;
    use coral_grpc::coral::management::v1::workspace_service_client::WorkspaceServiceClient;
    use coral_grpc::coral::management::v1::{
        CloudExecutionsPausedReason, Edition, EnterpriseFeatureState, GetEditionRequest,
        ListWorkspacesRequest,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, Request as WireRequest, ResponseTemplate};

    const CHILD_MARKER: &str = "CORAL_CLOUD_LIFECYCLE_TEST_CHILD";
    const TOKEN_ENV_NAME: &str = "CORAL_TEST_CLOUD_CONTROL_PLANE_TOKEN";
    const TOKEN_VALUE: &str = "cell_tok_0123456789abcdef0123456789abcdef";
    const TEST_NAME: &str = "server_lifecycle_tests::cloud_and_license_conflict_or_cloud_origin_refusal_stops_startup_before_serving";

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
            let conflict_dir = TempDir::new().unwrap();
            coral_test_support::write_server_config(
                conflict_dir.path(),
                &format!(
                    "[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n\
                     [license]\nkey = 'v4.public.inline'\n\
                     [cloud]\nurl = 'https://api.withcoral.com/internal/v1/cell'\ntoken_env = '{TOKEN_ENV_NAME}'\n"
                ),
            );
            let Err(error) = ServerBuilder::new()
                .with_config_dir(conflict_dir.path())
                .start()
                .await
            else {
                panic!("conflicting [license] and [cloud] must refuse startup");
            };
            assert!(
                matches!(&error, AppError::Config { setting, message }
                    if setting == "cloud" && message.contains("configure [license] or [cloud], not both")),
                "{error:?}"
            );
            assert_eq!(
                fs::read_dir(conflict_dir.path()).unwrap().count(),
                1,
                "refused config leaves fresh state root untouched"
            );

            let origin_dir = TempDir::new().unwrap();
            coral_test_support::write_server_config(
                origin_dir.path(),
                &format!(
                    "[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n\
                     [cloud]\nurl = 'https://cloud.example.test/internal/v1/cell'\ntoken_env = '{TOKEN_ENV_NAME}'\n"
                ),
            );
            let Err(error) = ServerBuilder::new()
                .with_config_dir(origin_dir.path())
                .with_extensions(coral_app::Extensions {
                    edition: EditionCheck::new(Arc::new(RefusingCloudOrigin)),
                    ..coral_app::Extensions::default()
                })
                .start()
                .await
            else {
                panic!("refused cloud origin must abort startup before serving");
            };
            assert!(
                matches!(&error, AppError::Config { setting, message }
                    if setting == "cloud.url" && message.contains("untrusted cloud origin cloud.example.test")),
                "{error:?}"
            );

            // A pooled server can still answer the next boot's sync after drop.
            // Give this test its own listener so dropping it stops the Control Plane.
            let cp = MockServer::builder().start().await;
            let expected_auth = format!("Bearer {TOKEN_VALUE}");
            let pushed_counts: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
            let pushed_capture = Arc::clone(&pushed_counts);
            Mock::given(method("POST"))
                .and(path("/internal/v1/cell/usage"))
                .and(header("authorization", expected_auth.as_str()))
                .respond_with(move |req: &WireRequest| {
                    let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                    if let Some(buckets) = body.get("buckets").and_then(serde_json::Value::as_array) {
                        for entry in buckets {
                            if let Some(c) = entry.get("count").and_then(serde_json::Value::as_i64) {
                                pushed_capture.lock().unwrap().push(c);
                            }
                        }
                    }
                    ResponseTemplate::new(200).set_body_json(json!({
                        "edition": "enterprise",
                        "features": ["external-secret-stores"],
                        "executionsPausedReason": null
                    }))
                })
                .mount(&cp)
                .await;

            let cloud_dir = TempDir::new().unwrap();
            let cp_uri = cp.uri();
            coral_test_support::write_server_config(
                cloud_dir.path(),
                &format!(
                    "[listeners.web]\npublic_url = 'http://127.0.0.1:5173'\n\
                     [outbound]\nloopback = 'http-and-https'\n\
                     [runtime]\nlocal_run_executors = false\n\
                     [listeners.run_executor]\ntoken_env = '{TOKEN_ENV_NAME}'\n\
                     [cloud]\nurl = '{cp_uri}/internal/v1/cell'\ntoken_env = '{TOKEN_ENV_NAME}'\n"
                ),
            );
            let extensions = || coral_app::Extensions {
                edition: EditionCheck::new(Arc::new(SwitchedEdition::default())),
                enterprise_features: EnterpriseFeatures::default().with(EnterpriseFeature::new(
                    EnterpriseFeatureId::new("external-secret-stores"),
                    "External Secret Stores",
                )),
                ..coral_app::Extensions::default()
            };

            let clock = coral_test_support::ManualClock::starting_at(coral_db::UnixNanos::new(
                1_800_000_060_000_000_000,
            ));
            let server = ServerBuilder::new()
                .with_config_dir(cloud_dir.path())
                .with_clock(Arc::new(clock))
                .with_extensions(extensions())
                .start()
                .await
                .expect("start cloud server");
            let owner = local_organization_owner();
            let workspace = WorkspaceModule::new(server.database())
                .create(
                    &ChangeContext::new(
                        owner.clone(),
                        coral_db::UnixNanos::new(1),
                        TraceId::current_or_new(),
                    ),
                    WorkspaceDisplayName::parse("Cloud Boot").unwrap(),
                )
                .await
                .unwrap();

            // Record one dirty execution bucket and verify `shutdown()` flushes it best-effort.
            {
                let db = server.database();
                let mut tx = db.begin().await.unwrap();
                tx.execute_sql(
                    "INSERT INTO cloud_execution_buckets (bucket_start, count, synced_count) VALUES (1800000000000000000, 3, 0)",
                    sea_query::Values(Vec::new()),
                )
                .await
                .unwrap();
                tx.commit().await.unwrap();
            }
            server.shutdown().await.expect("shutdown flushes dirty buckets");
            assert!(
                pushed_counts.lock().unwrap().contains(&3),
                "shutdown() must flush dirty buckets to POST /usage"
            );

            // Drop `cp` so the Control Plane is unreachable and verify a cold restart
            // boots with cached Enterprise features from `cloud_grant`.
            drop(cp);
            let restarted = ServerBuilder::new()
                .with_config_dir(cloud_dir.path())
                .with_extensions(extensions())
                .start()
                .await
                .expect("cold restart while Control Plane is unreachable");
            let mut edition_client =
                EditionServiceClient::connect(restarted.endpoint_uri().to_owned())
                    .await
                    .unwrap();
            let mut edition_req = tonic::Request::new(GetEditionRequest {});
            edition_req
                .metadata_mut()
                .insert("coral-audience", "reef".parse().unwrap());
            let seeded = edition_client
                .get_edition(edition_req)
                .await
                .unwrap()
                .into_inner();
            assert_eq!(seeded.edition, Edition::Enterprise as i32);
            assert!(seeded.cloud_managed);
            assert_eq!(seeded.features.len(), 1);
            assert_eq!(
                seeded.features.first().map(|f| f.state),
                Some(EnterpriseFeatureState::Enabled as i32)
            );

            // Persist `spend_limit_reached` in `cloud_grant` and verify cold restart projects
            // the cached pause state on `GetEdition` while Reef `WorkspaceService` stays live.
            {
                let db = restarted.database();
                let mut tx = db.begin().await.unwrap();
                tx.execute_sql(
                    "UPDATE cloud_grant SET executions_paused_reason = 'spend_limit_reached' WHERE singleton = 1",
                    sea_query::Values(Vec::new()),
                )
                .await
                .unwrap();
                tx.commit().await.unwrap();
            }
            restarted.shutdown().await.unwrap();

            let paused_boot = ServerBuilder::new()
                .with_config_dir(cloud_dir.path())
                .with_extensions(extensions())
                .start()
                .await
                .expect("cold restart with cached pause state");
            let mut paused_editions =
                EditionServiceClient::connect(paused_boot.endpoint_uri().to_owned())
                    .await
                    .unwrap();
            let mut req = tonic::Request::new(GetEditionRequest {});
            req.metadata_mut()
                .insert("coral-audience", "reef".parse().unwrap());
            let paused_report = paused_editions.get_edition(req).await.unwrap().into_inner();
            assert_eq!(
                paused_report.executions_paused_reason,
                CloudExecutionsPausedReason::SpendLimitReached as i32
            );

            let mut workspaces_client =
                WorkspaceServiceClient::connect(paused_boot.endpoint_uri().to_owned())
                    .await
                    .unwrap();
            let mut list_req = tonic::Request::new(ListWorkspacesRequest::default());
            list_req
                .metadata_mut()
                .insert("coral-audience", "reef".parse().unwrap());
            let listed_workspaces = workspaces_client
                .list_workspaces(list_req)
                .await
                .expect("Reef workspace browsing stays live while Executions are paused")
                .into_inner();
            assert!(
                listed_workspaces
                    .workspaces
                    .iter()
                    .any(|w| w.name == format!("workspaces/{}", workspace.id()))
            );
            paused_boot.shutdown().await.unwrap();
        });
}

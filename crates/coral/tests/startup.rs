#![allow(
    unused_crate_dependencies,
    missing_docs,
    reason = "Integration test: only the runtime process and its filesystem effects are under test."
)]

use std::io::{BufRead as _, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use assert_cmd::Command;

mod composed;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
const EXIT_TIMEOUT: Duration = Duration::from_secs(30);
/// `EX_TEMPFAIL`: the exit status launchers retry. Desktop matches this value.
const STATE_LOCKED_EXIT_CODE: i32 = 75;

/// A runtime process started on loopback listeners, killed if a test fails.
struct Runtime {
    child: Child,
    grpc_endpoint: String,
    mcp_origin: String,
    /// The Run Executor listener's address, which a Run Executor dials.
    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "only the unix dialed tests read it")
    )]
    run_executor_address: String,
    /// Operator lines printed to stdout up to the MCP listener line.
    startup_lines: Vec<String>,
}

impl Runtime {
    /// Starts a runtime on `state_root` with stdin piped and waits until its
    /// MCP listener reports ready.
    fn start(state_root: &Path, stop_on_stdin_close: bool) -> Self {
        Self::start_with(state_root, stop_on_stdin_close, |_command| {})
    }

    /// [`Self::start`] with `configure` applied to the command first. Stderr
    /// goes nowhere unless `configure` sends it somewhere.
    fn start_with(
        state_root: &Path,
        stop_on_stdin_close: bool,
        configure: impl FnOnce(&mut std::process::Command),
    ) -> Self {
        Self::try_start_with(state_root, stop_on_stdin_close, false, configure)
            .unwrap_or_else(|stderr| panic!("runtime did not report its MCP listener: {stderr}"))
    }

    /// Starts a runtime like [`Self::start_with`], optionally capturing stderr
    /// so callers can inspect startup failures (such as an ephemeral port
    /// collision) instead of panicking.
    fn try_start_with(
        state_root: &Path,
        stop_on_stdin_close: bool,
        capture_stderr: bool,
        configure: impl FnOnce(&mut std::process::Command),
    ) -> Result<Self, String> {
        let mut command = runtime_command(state_root);
        if stop_on_stdin_close {
            command.env("CORAL_STOP_ON_STDIN_CLOSE", "1");
        }
        command.stderr(if capture_stderr {
            Stdio::piped()
        } else {
            Stdio::null()
        });
        configure(&mut command);
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|error| format!("spawn runtime: {error}"))?;
        let Some(stdout) = child.stdout.take() else {
            return Err("runtime stdout pipe missing".to_owned());
        };
        let stderr_reader = child.stderr.take().map(|mut stderr| {
            std::thread::spawn(move || {
                use std::io::Read as _;
                let mut output = String::new();
                drop(stderr.read_to_string(&mut output));
                output
            })
        });
        let (lines_tx, lines_rx) = mpsc::channel();
        // Keep draining stdout so the runtime never blocks on a full pipe.
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                drop(lines_tx.send(line));
            }
        });
        let mut runtime = Self {
            child,
            grpc_endpoint: String::new(),
            mcp_origin: String::new(),
            run_executor_address: String::new(),
            startup_lines: Vec::new(),
        };
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        runtime.mcp_origin = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let line = match lines_rx.recv_timeout(remaining) {
                Ok(line) => line,
                Err(error) => {
                    if matches!(error, mpsc::RecvTimeoutError::Timeout) {
                        drop(runtime.child.kill());
                    }
                    drop(runtime.child.wait());
                    let stderr = stderr_reader
                        .and_then(|handle| handle.join().ok())
                        .unwrap_or_default();
                    return Err(stderr);
                }
            };
            runtime.startup_lines.push(line.clone());
            if let Some(endpoint) = line.strip_prefix("Coral gRPC server listening on ") {
                endpoint.clone_into(&mut runtime.grpc_endpoint);
            }
            if let Some(address) = line.strip_prefix("Coral Run Executor listener on ") {
                runtime.run_executor_address = format!("http://{address}");
            }
            if let Some(rest) =
                line.strip_prefix("Coral MCP HTTP server serving each Workspace at ")
                && let Some((origin, _route)) = rest.split_once("/workspaces")
            {
                break origin.to_owned();
            }
        };
        // The listener serves before the readiness probe first passes.
        while !runtime.ready() {
            if Instant::now() >= deadline {
                return Err("runtime MCP listener is not ready".to_owned());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        Ok(runtime)
    }

    fn ready(&self) -> bool {
        reqwest::blocking::get(format!("{}/readyz", self.mcp_origin))
            .is_ok_and(|response| response.status() == reqwest::StatusCode::OK)
    }

    fn sign_in_mode_lines(&self) -> Vec<&str> {
        self.startup_lines
            .iter()
            .map(String::as_str)
            .filter(|line| line.starts_with("Coral sign-in mode:"))
            .collect()
    }

    fn first_owner_claim_urls(&self) -> Vec<&str> {
        self.startup_lines
            .iter()
            .filter_map(|line| {
                line.strip_prefix("No organization owner yet. To claim this Coral, open: ")
            })
            .collect()
    }

    fn close_stdin(&mut self) {
        drop(self.child.stdin.take().expect("runtime stdin"));
    }

    /// Returns the exit status once the runtime exits, or `None` if it is
    /// still running after `timeout`.
    fn exit_within(&mut self, timeout: Duration) -> Option<std::process::ExitStatus> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll runtime") {
                return Some(status);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        drop(self.child.kill());
        drop(self.child.wait());
    }
}

/// A runtime command over `state_root` with launch settings cleared, so the
/// test's own environment cannot change the launch.
fn runtime_command(state_root: &Path) -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_coral"));
    command
        .env("CORAL_CONFIG_DIR", state_root)
        .env("CORAL_LOCAL_WEB_URL", "http://127.0.0.1:5173")
        .env_remove("CORAL_DESKTOP")
        .env_remove("CORAL_STOP_ON_STDIN_CLOSE");
    command
}

/// Writes a local-mode state root whose listeners all take ephemeral
/// loopback ports, so runtimes never contend for a fixed port, and whose
/// semantic search is off.
fn local_state_root(temp: &tempfile::TempDir) -> PathBuf {
    local_state_root_with(temp, "")
}

/// [`local_state_root`] with the TOML `extra_toml` appended to its config.
fn local_state_root_with(temp: &tempfile::TempDir, extra_toml: &str) -> PathBuf {
    let state_root = temp.path().join("coral-state");
    std::fs::create_dir(&state_root).expect("create state root");
    coral_test_support::write_server_config(
        &state_root,
        &format!(
            "[listeners.grpc]
bind = '127.0.0.1:0'
         [listeners.mcp]
bind = '127.0.0.1:0'
         [listeners.auth]
bind = '127.0.0.1:0'
{extra_toml}"
        ),
    );
    state_root
}

#[test]
fn process_reports_its_version_without_starting_the_runtime() {
    Command::new(env!("CARGO_BIN_EXE_coral"))
        .arg("--version")
        .assert()
        .success()
        .stdout(format!(
            "coral {}+{}\n",
            env!("CARGO_PKG_VERSION"),
            env!("CORAL_GIT_SHA")
        ));
}

/// Writes an authenticated state root with an ephemeral gRPC/MCP bind, the
/// given auth listener settings, a generated session signing key (if absent),
/// and `[auth.provider]` set to `provider_toml`.
fn write_auth_state_root(
    state_root: &Path,
    auth_bind: &str,
    auth_public_url: &str,
    provider_toml: &str,
) {
    std::fs::create_dir_all(state_root).expect("create state root");
    let key_path = state_root.join("session.key");
    if !key_path.exists() {
        std::fs::write(&key_path, coral_test_support::p256_pkcs8()).expect("write session key");
    }
    coral_test_support::write_server_config(
        state_root,
        &format!(
            "[listeners.grpc]\nbind = '127.0.0.1:0'\n\
             [listeners.mcp]\nbind = '127.0.0.1:0'\n\
             public_url = 'https://mcp.example.test'\n\
             [listeners.auth]\nbind = '{auth_bind}'\n\
             public_url = '{auth_public_url}'\n\
             [listeners.web]\npublic_url = 'https://reef.example.test'\n\
             [auth]\n[auth.session]\nsigning_key_file = 'session.key'\n\
             [auth.provider]\n{provider_toml}"
        ),
    );
}

/// [`write_auth_state_root`] with an ephemeral auth listener bind and the
/// default test `public_url`, for tests that do not dial the auth HTTP server.
fn write_default_auth_state_root(state_root: &Path, provider_toml: &str) {
    write_auth_state_root(
        state_root,
        "127.0.0.1:0",
        "https://auth.example.test",
        provider_toml,
    );
}

/// Reserves a free loopback `host:port` so the auth listener can advertise a
/// concrete loopback `public_url` that tests can reach directly over HTTP.
fn reserve_loopback_addr() -> std::net::SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral loopback");
    listener.local_addr().expect("ephemeral loopback addr")
}

/// Starts an authenticated `coral` binary on `state_root` with stdin-close
/// shutdown enabled and `CORAL_LOCAL_WEB_URL` cleared.
fn start_authenticated_runtime(state_root: &Path) -> Runtime {
    Runtime::start_with(state_root, true, |command| {
        command.env_remove("CORAL_LOCAL_WEB_URL");
    })
}

/// Blocking HTTP client that does not follow redirects, for exercising
/// authorization-server HTML forms directly.
fn no_redirect_http_client() -> reqwest::blocking::Client {
    reqwest::blocking::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("HTTP client")
}

/// Whether `stderr` indicates a transient local port collision when binding
/// the reserved loopback auth address.
fn is_addr_in_use(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    lower.contains("address already in use")
        || lower.contains("only one usage of each socket address")
        || lower.contains("addrinuse")
}

/// Starts a Built-in Sign-in `coral` binary on `state_root` bound to a
/// reachable loopback auth origin, retrying with a fresh ephemeral port if
/// another process claims the reserved port before startup binds it.
fn start_built_in_runtime(state_root: &Path) -> (Runtime, String) {
    const MAX_ATTEMPTS: usize = 5;
    let mut last_stderr = String::new();
    for attempt in 1..=MAX_ATTEMPTS {
        let auth_addr = reserve_loopback_addr();
        let auth_origin = format!("http://{auth_addr}");
        write_auth_state_root(
            state_root,
            &auth_addr.to_string(),
            &auth_origin,
            "mode = 'built-in'\n",
        );
        match Runtime::try_start_with(state_root, true, true, |command| {
            command.env_remove("CORAL_LOCAL_WEB_URL");
        }) {
            Ok(runtime) => return (runtime, auth_origin),
            Err(stderr) if is_addr_in_use(&stderr) && attempt < MAX_ATTEMPTS => {
                last_stderr = stderr;
            }
            Err(stderr) => panic!("built-in runtime failed to start: {stderr}"),
        }
    }
    panic!(
        "built-in runtime could not bind a loopback auth port after {MAX_ATTEMPTS} attempts: {last_stderr}"
    );
}

/// Extracts the hidden `ticket` value from an authorization-server HTML form.
fn extract_hidden_ticket(html: &str) -> String {
    let marker = r#"name="ticket" value=""#;
    let (_, after) = html
        .split_once(marker)
        .unwrap_or_else(|| panic!("missing hidden ticket input in HTML: {html}"));
    let (ticket, _) = after
        .split_once('"')
        .unwrap_or_else(|| panic!("unterminated ticket attribute in HTML: {html}"));
    assert!(!ticket.is_empty(), "empty hidden ticket in HTML: {html}");
    ticket.to_owned()
}

/// Extracts the `name=value` pair from the response's `Set-Cookie` header.
fn first_cookie_pair(headers: &reqwest::header::HeaderMap) -> String {
    let raw = headers
        .get(reqwest::header::SET_COOKIE)
        .expect("Set-Cookie header")
        .to_str()
        .expect("ASCII Set-Cookie");
    raw.split(';')
        .next()
        .expect("cookie pair")
        .trim()
        .to_owned()
}

/// Loads an authorization-server GET form (`page_url`), checks it with
/// `check_form`, then submits `fields` plus the sealed `ticket`, `Origin`, and
/// browser-binding cookie to `post_path`, asserting `expected_heading`.
fn submit_password_form(
    client: &reqwest::blocking::Client,
    page_url: &str,
    post_path: &str,
    expected_heading: &str,
    check_form: impl FnOnce(&str),
    fields: &[(&str, &str)],
) {
    let parsed = url::Url::parse(page_url).expect("parse form URL");
    let origin = parsed.origin().ascii_serialization();
    let get = client
        .get(page_url)
        .send()
        .unwrap_or_else(|error| panic!("GET {page_url}: {error}"));
    assert_eq!(get.status(), reqwest::StatusCode::OK);
    let cookie = first_cookie_pair(get.headers());
    let body = get.text().expect("form HTML");
    check_form(&body);
    let ticket = extract_hidden_ticket(&body);

    let mut form = Vec::with_capacity(fields.len() + 1);
    form.push(("ticket", ticket.as_str()));
    form.extend_from_slice(fields);
    let post = client
        .post(format!("{origin}{post_path}"))
        .header(reqwest::header::ORIGIN, &origin)
        .header(reqwest::header::COOKIE, &cookie)
        .form(&form)
        .send()
        .unwrap_or_else(|error| panic!("POST {origin}{post_path}: {error}"));
    assert_eq!(post.status(), reqwest::StatusCode::OK);
    let completed = post.text().expect("completion HTML");
    assert!(
        completed.contains(expected_heading),
        "unexpected form completion response: {completed}"
    );
}

/// Claims the first Organization Owner through the running authorization
/// server's `/claim` form.
fn claim_first_owner(
    client: &reqwest::blocking::Client,
    claim_url: &str,
    email: &str,
    name: &str,
    password: &str,
) {
    submit_password_form(
        client,
        claim_url,
        "/claim",
        "Your owner account is ready",
        |_| {},
        &[("email", email), ("name", name), ("password", password)],
    );
}

#[test]
fn runtime_prints_one_stdout_line_naming_the_sign_in_mode_at_start() {
    for (case, provider_toml, expected_line) in [
        ("local mode without [auth]", None, None),
        (
            "OIDC with omitted mode",
            Some(
                "issuer = 'https://accounts.example.test'\n\
                 client_id = 'upstream-client'\nclient_secret = 'test-secret'\n",
            ),
            Some("Coral sign-in mode: oidc"),
        ),
        (
            "OIDC with explicit mode",
            Some(
                "mode = 'oidc'\nissuer = 'https://accounts.example.test'\n\
                 client_id = 'upstream-client'\nclient_secret = 'test-secret'\n",
            ),
            Some("Coral sign-in mode: oidc"),
        ),
        (
            "Built-in Sign-in",
            Some("mode = 'built-in'\n"),
            Some("Coral sign-in mode: built-in"),
        ),
    ] {
        let temp = tempfile::tempdir().expect("temp dir");
        let (state_root, is_authenticated) = match provider_toml {
            Some(provider) => {
                let state_root = temp.path().join("coral-state");
                write_default_auth_state_root(&state_root, provider);
                (state_root, true)
            }
            None => (local_state_root(&temp), false),
        };
        let mut runtime = Runtime::start_with(&state_root, true, |command| {
            if is_authenticated {
                command.env_remove("CORAL_LOCAL_WEB_URL");
            }
        });
        let mode_lines = runtime.sign_in_mode_lines();
        match expected_line {
            Some(expected) => assert_eq!(
                mode_lines,
                [expected],
                "{case}: startup stdout: {:?}",
                runtime.startup_lines
            ),
            None => assert!(
                mode_lines.is_empty(),
                "{case}: unexpected sign-in mode line: {mode_lines:?}"
            ),
        }
        runtime.close_stdin();
        let status = runtime
            .exit_within(EXIT_TIMEOUT)
            .expect("runtime stops after stdin closes");
        assert_eq!(status.code(), Some(0), "{case}: {status}");
    }
}

/// Starting the `coral` binary with `mode = "built-in"` prints the sign-in
/// mode line and the first-Owner claim link while unclaimed; once the first
/// Owner claims the deployment, restarting prints the mode line with no claim
/// link (#3608, ADR 0045).
#[test]
fn built_in_sign_in_prints_mode_and_claim_link_until_first_owner_claims() {
    let temp = tempfile::tempdir().expect("temp dir");
    let state_root = temp.path().join("coral-state");
    let client = no_redirect_http_client();

    let (mut unclaimed, auth_origin) = start_built_in_runtime(&state_root);
    assert_eq!(
        unclaimed.sign_in_mode_lines(),
        ["Coral sign-in mode: built-in"]
    );
    let claim_urls = unclaimed.first_owner_claim_urls();
    let &[claim_url] = claim_urls.as_slice() else {
        panic!(
            "expected one first-Owner claim link, got {:?} in {:?}",
            claim_urls, unclaimed.startup_lines
        );
    };
    assert!(
        claim_url.starts_with(&format!("{auth_origin}/claim?value=")),
        "unexpected claim URL: {claim_url}"
    );

    claim_first_owner(
        &client,
        claim_url,
        "owner@example.test",
        "Ada",
        "correct horse battery",
    );
    unclaimed.close_stdin();
    let status = unclaimed
        .exit_within(EXIT_TIMEOUT)
        .expect("unclaimed runtime stops after stdin closes");
    assert_eq!(status.code(), Some(0), "{status}");

    // The claimed restart only inspects stdout, so bind the auth listener
    // ephemerally instead of racing against the prior runtime's closing port.
    write_default_auth_state_root(&state_root, "mode = 'built-in'\n");
    let mut claimed = start_authenticated_runtime(&state_root);
    assert_eq!(
        claimed.sign_in_mode_lines(),
        ["Coral sign-in mode: built-in"]
    );
    let claim_lines = claimed.first_owner_claim_urls();
    assert!(
        claim_lines.is_empty(),
        "claimed deployment must not print a claim link: {claim_lines:?}"
    );
    claimed.close_stdin();
    let status = claimed
        .exit_within(EXIT_TIMEOUT)
        .expect("claimed runtime stops after stdin closes");
    assert_eq!(status.code(), Some(0), "{status}");
}

/// Starting the `coral` binary with `mode = "built-in"` refuses to start before
/// serving when a User holds an Identity Provider User Identifier, leaves the
/// recorded User Identifiers unchanged, and releases the state lock (#3608,
/// ADR 0045). The per-identifier-kind matrix (`Subject` and `NameID`) is owned
/// by `coral-app`.
#[test]
fn built_in_sign_in_refuses_to_start_when_user_holds_idp_identifier() {
    use coral_auth::{LoginProvisioning, UserDirectory, VerifiedLogin};
    use coral_db::{Database, DatabaseOptions, UnixNanos};

    const OIDC_PROVIDER: &str = "mode = 'oidc'\nissuer = 'https://accounts.example.test'\n\
                                 client_id = 'upstream-client'\nclient_secret = 'test-secret'\n";
    let now = UnixNanos::new(1_800_000_000_000_000_000);
    let temp = tempfile::tempdir().expect("temp dir");
    let state_root = temp.path().join("coral-state");
    write_default_auth_state_root(&state_root, OIDC_PROVIDER);
    let mut initial = start_authenticated_runtime(&state_root);
    initial.close_stdin();
    let status = initial
        .exit_within(EXIT_TIMEOUT)
        .expect("initial OIDC runtime stops");
    assert_eq!(status.code(), Some(0), "{status}");

    block_on(async {
        let db = std::sync::Arc::new(
            Database::connect(DatabaseOptions::Sqlite {
                path: state_root.join("coral.db"),
            })
            .await
            .expect("open state database"),
        );
        let LoginProvisioning::Provisioned(_) = UserDirectory::new(std::sync::Arc::clone(&db))
            .provision_login(VerifiedLogin::oidc(
                "https://accounts.example.test",
                "ana-sub",
                None,
                now,
            ))
            .await
            .expect("provision IdP user")
        else {
            panic!("expected login provisioning");
        };
        db.close().await;
    });
    let identifiers_before = block_on(composed::recorded_user_identifiers(&state_root));
    assert_eq!(identifiers_before.len(), 1);

    write_default_auth_state_root(&state_root, "mode = 'built-in'\n");
    let mut command = runtime_command(&state_root);
    command.env_remove("CORAL_LOCAL_WEB_URL");
    let output = Command::from_std(command)
        .timeout(EXIT_TIMEOUT)
        .output()
        .expect("run built-in startup after IdP user");
    assert_eq!(output.status.code(), Some(1), "{:?}", output.status);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        !stdout.contains("Coral gRPC server listening")
            && !stdout.contains("Coral MCP HTTP server"),
        "refused startup must not serve listeners: {stdout}"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Identity Provider")
            && stderr.contains("Built-in Sign-in")
            && stderr.contains("[auth.provider]"),
        "refusal stderr must explain why and how to recover: {stderr}"
    );
    assert_eq!(
        block_on(composed::recorded_user_identifiers(&state_root)),
        identifiers_before
    );

    // Restoring the Identity Provider mode starts cleanly, proving the refused
    // start released its state lock and left the database intact.
    write_default_auth_state_root(&state_root, OIDC_PROVIDER);
    let mut recovered = start_authenticated_runtime(&state_root);
    assert_eq!(recovered.sign_in_mode_lines(), ["Coral sign-in mode: oidc"]);
    recovered.close_stdin();
    let status = recovered
        .exit_within(EXIT_TIMEOUT)
        .expect("recovered OIDC runtime stops");
    assert_eq!(status.code(), Some(0), "{status}");
}

/// Running `coral recover-owner <email>` beside a live running `coral` server
/// succeeds without lock contention and prints a Credential Link that the
/// running server accepts and consumes (#3608, ADR 0045).
#[test]
fn recover_owner_issues_working_credential_link_beside_running_server() {
    let temp = tempfile::tempdir().expect("temp dir");
    let state_root = temp.path().join("coral-state");
    let client = no_redirect_http_client();

    let (mut runtime, auth_origin) = start_built_in_runtime(&state_root);
    let claim_url = runtime
        .first_owner_claim_urls()
        .into_iter()
        .next()
        .expect("claim URL on fresh start")
        .to_owned();
    claim_first_owner(
        &client,
        &claim_url,
        "owner@example.test",
        "Ada",
        "correct horse battery",
    );
    assert!(runtime.ready(), "server stays ready after claim");

    let mut recover = runtime_command(&state_root);
    recover
        .env_remove("CORAL_LOCAL_WEB_URL")
        .args(["recover-owner", "owner@example.test"]);
    let output = Command::from_std(recover)
        .timeout(EXIT_TIMEOUT)
        .output()
        .expect("run coral recover-owner beside running server");
    assert_eq!(
        output.status.code(),
        Some(0),
        "recover-owner failed: status={:?}, stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    let &[link_url, notice] = lines.as_slice() else {
        panic!("unexpected recover-owner stdout: {stdout:?}");
    };
    assert_eq!(notice, "This link works once, for 7 days.");
    assert!(
        link_url.starts_with(&format!("{auth_origin}/credential-link?value=coral_cl_")),
        "unexpected Credential Link URL: {link_url}"
    );
    assert!(runtime.ready(), "server stays ready after recover-owner");

    // The live running server accepts the Credential Link and consumes it once.
    submit_password_form(
        &client,
        link_url,
        "/credential-link",
        "Your password is set",
        |body| {
            assert!(body.contains("Set a new password"), "{body}");
            assert!(body.contains("owner@example.test"), "{body}");
            assert!(body.contains(r#"action="/credential-link""#), "{body}");
        },
        &[
            ("name", "Ada Recovered"),
            ("password", "staple mountain river"),
        ],
    );

    let replay = client
        .get(link_url)
        .send()
        .expect("GET consumed /credential-link");
    assert_eq!(replay.status(), reqwest::StatusCode::BAD_REQUEST);

    runtime.close_stdin();
    let status = runtime
        .exit_within(EXIT_TIMEOUT)
        .expect("runtime stops after stdin closes");
    assert_eq!(status.code(), Some(0), "{status}");
}

#[test]
fn runtime_process_rejects_pre_v1_state_without_mutation() {
    let temp = tempfile::tempdir().expect("temp dir");
    let state_root = temp.path().join("coral-state");
    std::fs::create_dir_all(&state_root).expect("create retired state root");
    let legacy_database = state_root.join("coral.db");
    let legacy_bytes = b"retired Coral database bytes\n";
    std::fs::write(&legacy_database, legacy_bytes).expect("write retired database");
    std::fs::write(
        state_root.join("config.toml"),
        "version = 1\n\n[workspaces.legacy\n",
    )
    .expect("write retired config");

    let assert = Command::new(env!("CARGO_BIN_EXE_coral"))
        .env("CORAL_CONFIG_DIR", &state_root)
        .timeout(Duration::from_secs(10))
        .assert()
        // Only a state root held by another runtime is temporary.
        .code(1);
    let output = assert.get_output();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("pre-v1"), "unexpected stderr: {stderr}");
    assert!(
        stderr.contains("move or remove"),
        "operator recovery is missing: {stderr}"
    );
    assert_eq!(
        std::fs::read(&legacy_database).expect("read rejected database"),
        legacy_bytes
    );
    let mut entries = std::fs::read_dir(&state_root)
        .expect("read rejected state root")
        .map(|entry| entry.expect("read state entry").file_name())
        .collect::<Vec<_>>();
    entries.sort();
    assert_eq!(
        entries,
        [
            std::ffi::OsString::from("config.toml"),
            std::ffi::OsString::from("coral.db"),
        ]
    );
}

/// A cloud deployment hands the credential key to the process as a secret.
/// The runtime serves with it and writes no key file, and a start without the
/// secret names the variable it needs.
#[test]
fn runtime_takes_its_credential_key_from_the_configured_variable() {
    let temp = tempfile::tempdir().expect("temp dir");
    let state_root = local_state_root(&temp);
    let config = state_root.join("config.toml");
    let mut raw = std::fs::read_to_string(&config).expect("read config");
    raw.push_str("[credentials]\nkey_env = 'CORAL_CREDENTIALS_KEY'\n");
    std::fs::write(&config, raw).expect("write config");
    // The standard base64 encoding of 32 bytes, as `openssl rand -base64 32` prints it.
    let key = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

    let mut runtime = Runtime::start_with(&state_root, true, |command| {
        command.env("CORAL_CREDENTIALS_KEY", key);
    });
    assert!(
        !state_root.join("credentials.key").exists(),
        "a secret-held key never reaches the state root"
    );
    runtime.close_stdin();
    let status = runtime
        .exit_within(EXIT_TIMEOUT)
        .expect("runtime stops after stdin closes");
    assert_eq!(status.code(), Some(0), "{status}");

    let mut command = runtime_command(&state_root);
    command.env_remove("CORAL_CREDENTIALS_KEY");
    let output = Command::from_std(command)
        .timeout(EXIT_TIMEOUT)
        .output()
        .expect("run runtime without its secret");
    assert_eq!(output.status.code(), Some(1), "{:?}", output.status);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("CORAL_CREDENTIALS_KEY"),
        "the missing secret is named: {stderr}"
    );
}

/// Closing stdin is a launcher's graceful stop on every platform, but only a
/// launcher that opts in gets it: a container without an attached stdin
/// starts with stdin already closed.
#[test]
fn runtime_stops_gracefully_when_stdin_closes_only_when_its_launcher_opts_in() {
    for stop_on_stdin_close in [true, false] {
        let temp = tempfile::tempdir().expect("temp dir");
        let mut runtime = Runtime::start(&local_state_root(&temp), stop_on_stdin_close);

        runtime.close_stdin();

        if stop_on_stdin_close {
            let status = runtime
                .exit_within(EXIT_TIMEOUT)
                .expect("runtime stops after stdin closes");
            assert_eq!(status.code(), Some(0), "{status}");
        } else {
            assert_eq!(runtime.exit_within(Duration::from_secs(2)), None);
            assert!(runtime.ready(), "runtime keeps serving after stdin closes");
        }
    }
}

/// Catches: a stop that lets the Tokio runtime shut down under a search
/// index write. A new Workspace starts index writes, and a write that still
/// runs then panics at its next timer. The panic leaves the exit status at
/// 0, so the test reads stderr. Not every stop lands in a write, so the test
/// stops three times.
#[test]
fn a_runtime_stopped_while_it_indexes_a_new_workspace_does_not_panic() {
    for _ in 0..3 {
        let temp = tempfile::tempdir().expect("temp dir");
        // Outside the state root, which must hold only the config.
        let stderr_path = temp.path().join("stderr.log");
        let stderr = std::fs::File::create(&stderr_path).expect("create the stderr log");
        let mut runtime = Runtime::start_with(&local_state_root(&temp), true, |command| {
            command.stderr(stderr);
        });

        workspace_mcp_url(&runtime);
        runtime.close_stdin();

        let status = runtime
            .exit_within(EXIT_TIMEOUT)
            .expect("runtime stops after stdin closes");
        assert_eq!(status.code(), Some(0), "{status}");
        let stderr = std::fs::read_to_string(&stderr_path).expect("read the stderr log");
        assert!(!stderr.contains("panicked"), "{stderr}");
    }
}

/// A collector that reports each connection the runtime opens to it, and
/// either closes it at once, which fails the export, or never answers it.
fn collector(answers_nothing: bool) -> (std::net::SocketAddr, mpsc::Receiver<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind collector");
    let address = listener.local_addr().expect("collector address");
    let (connected, connections) = mpsc::channel();
    std::thread::spawn(move || {
        let mut unanswered = Vec::new();
        for stream in listener.incoming().flatten() {
            let _sent = connected.send(());
            if answers_nothing {
                unanswered.push(stream);
            }
        }
    });
    (address, connections)
}

/// Telemetry is best effort. With a collector that fails each export, and with
/// one that never answers, a runtime comes ready, stays ready once it has
/// tried to export, and stops cleanly having lost what it could not flush.
#[test]
fn a_failing_collector_changes_neither_readiness_nor_a_clean_stop() {
    for answers_nothing in [false, true] {
        let (address, connections) = collector(answers_nothing);
        let temp = tempfile::tempdir().expect("temp dir");
        let state_root = local_state_root(&temp);
        let config = state_root.join("config.toml");
        let raw = std::fs::read_to_string(&config).expect("read config");
        std::fs::write(
            &config,
            format!("{raw}[otel]\nendpoint = 'http://{address}'\n"),
        )
        .expect("write config");
        let mut runtime = Runtime::start(&state_root, true);

        // Requests give the exporters spans and metrics to send.
        let client = reqwest::blocking::Client::new();
        let endpoint = format!("{}/workspaces/absent/mcp", runtime.mcp_origin);
        for _ in 0..8 {
            let traced = client.post(&endpoint).send().expect("traced request");
            assert!(traced.status().is_client_error(), "{answers_nothing}");
        }
        connections
            .recv_timeout(EXIT_TIMEOUT)
            .expect("the runtime tries to export");
        assert!(runtime.ready(), "{answers_nothing}: export decides nothing");

        runtime.close_stdin();
        let status = runtime
            .exit_within(EXIT_TIMEOUT)
            .expect("the runtime stops without its collector");
        assert_eq!(status.code(), Some(0), "{answers_nothing}: {status}");
    }
}

/// A relaunch while an earlier runtime still runs must not open the same
/// stores. It exits with `EX_TEMPFAIL` so a launcher can retry it.
#[test]
fn second_runtime_on_a_held_state_root_exits_temporarily() {
    let temp = tempfile::tempdir().expect("temp dir");
    let state_root = local_state_root(&temp);
    let mut first = Runtime::start(&state_root, true);

    // A launcher that stops the runtime by closing its stdin reads this code
    // too: the second runtime's stdin is closed from the start, and it must
    // still report the held state root, not stop as if asked to.
    for stop_on_stdin_close in [false, true] {
        let mut second = runtime_command(&state_root);
        if stop_on_stdin_close {
            second.env("CORAL_STOP_ON_STDIN_CLOSE", "1");
        }
        let output = Command::from_std(second)
            .timeout(EXIT_TIMEOUT)
            .output()
            .expect("run second runtime");

        // coral-app owns the refusal and its message; the process owns the code.
        assert_eq!(
            output.status.code(),
            Some(STATE_LOCKED_EXIT_CODE),
            "stop_on_stdin_close={stop_on_stdin_close}: {:?}",
            output.status
        );
        assert!(
            !output.stderr.is_empty(),
            "stop_on_stdin_close={stop_on_stdin_close}: the process reports why it exited"
        );
    }
    assert!(first.ready(), "the first runtime keeps serving");

    first.close_stdin();
    let status = first
        .exit_within(EXIT_TIMEOUT)
        .expect("first runtime stops after stdin closes");
    assert_eq!(status.code(), Some(0), "{status}");
}

/// Runs `future` to its end on a Tokio runtime of its own.
fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a Tokio runtime")
        .block_on(future)
}

/// Calls the MCP `exec` tool at `url` with `arguments`, a JSON object, and
/// returns the answer's body.
#[cfg(unix)]
fn exec_over_mcp(url: String, arguments: &str) -> String {
    call_over_mcp(url, "exec", arguments)
}

/// Calls the MCP tool `tool` at `url` with `arguments`, a JSON object, and
/// returns the answer's body.
#[cfg(unix)]
fn call_over_mcp(url: String, tool: &str, arguments: &str) -> String {
    let call = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"{tool}","arguments":{arguments}}}}}"#
    );
    let response = reqwest::blocking::Client::builder()
        .timeout(STARTUP_TIMEOUT)
        .build()
        .expect("an HTTP client")
        .post(url)
        .header("Accept", "application/json, text/event-stream")
        .header("Content-Type", "application/json")
        .body(call)
        .send()
        .expect("call exec");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    response.text().expect("the exec answer")
}

/// A Workspace created over the runtime's gRPC listener: its MCP URL.
fn workspace_mcp_url(runtime: &Runtime) -> String {
    use coral_grpc::coral::management::v1::CreateWorkspaceRequest;
    use coral_grpc::coral::management::v1::workspace_service_client::WorkspaceServiceClient;

    let workspace = block_on(async {
        let mut client = WorkspaceServiceClient::connect(runtime.grpc_endpoint.clone())
            .await
            .expect("connect gRPC");
        let mut request = tonic::Request::new(CreateWorkspaceRequest {
            display_name: "Children".into(),
            request_id: uuid::Uuid::new_v4().to_string(),
        });
        request
            .metadata_mut()
            .insert("coral-audience", "reef".parse().expect("metadata"));
        client
            .create_workspace(request)
            .await
            .expect("create a Workspace")
            .into_inner()
    });
    let id = workspace
        .name
        .strip_prefix("workspaces/")
        .expect("a Workspace name");
    format!("{}/workspaces/{id}/mcp", runtime.mcp_origin)
}

/// The ids of `parent`'s child processes that run `coral run-executor`.
#[cfg(unix)]
fn run_executor_children(parent: u32) -> Vec<String> {
    let found = std::process::Command::new("pgrep")
        .args(["-P", &parent.to_string(), "-f", "run-executor"])
        .output()
        .expect("run pgrep");
    String::from_utf8_lossy(&found.stdout)
        .split_whitespace()
        .map(str::to_owned)
        .collect()
}

/// Kills `runtime`, which runs one local child, with SIGKILL, and waits for
/// that child to exit.
#[cfg(unix)]
fn kill_and_outlive_no_child(runtime: &mut Runtime) {
    let children = run_executor_children(runtime.child.id());
    let [child] = children.as_slice() else {
        panic!("one local child: {children:?}");
    };
    runtime.child.kill().expect("kill the runtime");
    runtime.child.wait().expect("reap the runtime");
    let deadline = Instant::now() + EXIT_TIMEOUT;
    while runs(child) {
        assert!(Instant::now() < deadline, "the child outlives the runtime");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Whether process `pid` still runs; a zombie has exited.
#[cfg(unix)]
fn runs(pid: &str) -> bool {
    let status = std::process::Command::new("ps")
        .args(["-o", "stat=", "-p", pid])
        .output()
        .expect("run ps");
    let state = String::from_utf8_lossy(&status.stdout);
    status.status.success() && !state.trim().is_empty() && !state.trim().starts_with('Z')
}

/// A Program run over MCP compiles on a local Run Executor that the runtime
/// starts as its child with no Run Executor configuration, and a runtime
/// killed with SIGKILL leaves no child behind.
#[cfg(unix)]
#[test]
fn a_program_compiles_on_a_local_child_that_exits_when_the_runtime_is_killed() {
    let temp = tempfile::tempdir().expect("temp dir");
    let mut runtime = Runtime::start(&local_state_root(&temp), false);
    let url = workspace_mcp_url(&runtime);
    let body = exec_over_mcp(
        url,
        r#"{"goal":"Compile on a child","intent":"Compile on a child","program":"return 40 + 2;"}"#,
    );
    assert!(
        body.contains(r#""final_value":{"kind":"value","value":42}"#),
        "{body}"
    );

    kill_and_outlive_no_child(&mut runtime);
}

/// Catches: a boot that leaves running the Runs a killed runtime's local
/// children held, or a child that outlives its runtime while it holds a Run.
#[cfg(unix)]
#[test]
fn a_killed_runtimes_run_ends_interrupted_when_the_runtime_starts_again() {
    let temp = tempfile::tempdir().expect("temp dir");
    let state_root = local_state_root(&temp);
    let mut runtime = Runtime::start(&state_root, false);
    let url = workspace_mcp_url(&runtime);
    let body = exec_over_mcp(
        url,
        r#"{"goal":"Spin until stopped","intent":"Spin until stopped","program":"while (true) {}","wait_ms":200}"#,
    );
    let run_id = run_id_in(&body);
    block_on(composed::started_on_a_run_executor(&state_root, &run_id));
    kill_and_outlive_no_child(&mut runtime);
    let state = || block_on(composed::recorded_run_state(&state_root, &run_id));
    assert_eq!(state(), "running");
    // The boot pass runs before the listeners serve.
    let _again = Runtime::start(&state_root, false);
    assert_eq!(state(), "interrupted");
}

/// The id of the Run that an MCP `exec` answer `body` names.
#[cfg(unix)]
fn run_id_in(body: &str) -> String {
    body.split_once(r#""run_id":""#)
        .and_then(|(_, rest)| rest.split_once('"'))
        .map(|(id, _)| id.to_owned())
        .expect("the Run's id")
}

/// The variable that holds the operator token in the dialed tests.
#[cfg(unix)]
const OPERATOR_TOKEN_ENV: &str = "CORAL_TEST_RUN_EXECUTOR_TOKEN";
#[cfg(unix)]
const OPERATOR_TOKEN: &str = "operator-token-for-the-dialed-run-executor-tests";

/// A runtime with its local Run Executors off, admitting the operator token,
/// on a state root in `temp`, with the TOML `extra_toml` appended to its
/// config.
#[cfg(unix)]
fn runtime_with_children_off(temp: &tempfile::TempDir, extra_toml: &str) -> (Runtime, PathBuf) {
    let state_root = local_state_root_with(
        temp,
        &format!(
            "[listeners.run_executor]
bind = '127.0.0.1:0'
token_env = '{OPERATOR_TOKEN_ENV}'
[runtime]
local_run_executors = false
{extra_toml}"
        ),
    );
    let runtime = Runtime::start_with(&state_root, false, |command| {
        command.env(OPERATOR_TOKEN_ENV, OPERATOR_TOKEN);
    });
    (runtime, state_root)
}

/// A `coral run-executor` that `runtime` did not start, dialing it with the
/// operator token and holding at most `max_runs_held` Runs, with only
/// `environment` beside the token.
#[cfg(unix)]
struct Dialed(Child);

#[cfg(unix)]
impl Dialed {
    fn dial(runtime: &Runtime, max_runs_held: u32, environment: &[(&str, &str)]) -> Self {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_coral"));
        command
            .env_clear()
            .envs(environment.iter().copied())
            .env("CORAL_RUN_EXECUTOR_TOKEN", OPERATOR_TOKEN)
            .args(["run-executor", "--coral-address"])
            .arg(&runtime.run_executor_address)
            .args(["--max-runs-held", &max_runs_held.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null());
        Self(command.spawn().expect("spawn the Run Executor"))
    }
}

#[cfg(unix)]
impl Drop for Dialed {
    fn drop(&mut self) {
        drop(self.0.kill());
        drop(self.0.wait());
    }
}

/// Asserts that `runtime` has started no local Run Executor.
#[cfg(unix)]
fn assert_no_child(runtime: &Runtime) {
    let children = run_executor_children(runtime.child.id());
    assert!(children.is_empty(), "local children started: {children:?}");
}

/// Catches: a runtime with its children off that cannot run a Program on a
/// Run Executor it did not start, or that starts a child anyway.
#[cfg(unix)]
#[test]
fn a_dialed_run_executor_compiles_and_runs_with_local_children_off() {
    let temp = tempfile::tempdir().expect("temp dir");
    let (runtime, state_root) = runtime_with_children_off(&temp, "");
    let _dialed = Dialed::dial(&runtime, 128, &[]);
    let body = exec_over_mcp(
        workspace_mcp_url(&runtime),
        r#"{"goal":"Run on a dialed one","intent":"Run on a dialed one","program":"return 40 + 2;"}"#,
    );
    assert!(
        body.contains(r#""final_value":{"kind":"value","value":42}"#),
        "{body}"
    );
    let (kind, _id) = block_on(composed::recorded_run_executor(
        &state_root,
        &run_id_in(&body),
    ));
    assert_eq!(kind.as_deref(), Some("dialed"));
    assert_no_child(&runtime);
}

/// Catches: a full fleet that starts a local child with children off, work
/// that a full Run Executor takes or that never runs once room frees, or a
/// new Program that waits for room to compile instead of waiting as a Run.
#[cfg(unix)]
#[test]
fn a_full_fleet_leaves_work_waiting_and_starts_no_child() {
    let temp = tempfile::tempdir().expect("temp dir");
    let (runtime, state_root) = runtime_with_children_off(&temp, "");
    let _dialed = Dialed::dial(&runtime, 1, &[]);
    let url = workspace_mcp_url(&runtime);
    let spinning = run_id_in(&exec_over_mcp(
        url.clone(),
        r#"{"goal":"Hold the room","intent":"Hold the room","program":"while (true) {}","wait_ms":200}"#,
    ));
    block_on(composed::started_on_a_run_executor(&state_root, &spinning));
    // The new Program compiles on the full fleet, and its Run waits: no
    // wait for room to compile, which would fail it after 30 s (#3409).
    let accepted = exec_over_mcp(
        url.clone(),
        r#"{"goal":"Wait for room","intent":"Wait for room","program":"return 1;","wait_ms":200}"#,
    );
    assert!(accepted.contains(r#""state":"running""#), "{accepted}");
    let waiting = run_id_in(&accepted);
    // Several take periods and the children's request backstop pass.
    let wait = |wait_ms: u32| {
        let arguments = format!(r#"{{"run_id":"{waiting}","wait_ms":{wait_ms}}}"#);
        call_over_mcp(url.clone(), "wait", &arguments)
    };
    let still = wait(3000);
    assert!(
        still.contains(r#""state":"running""#),
        "work ran on a full fleet: {still}"
    );
    assert_no_child(&runtime);

    let cancel = format!(r#"{{"run_id":"{spinning}"}}"#);
    let cancelled = call_over_mcp(url.clone(), "cancel", &cancel);
    assert!(!cancelled.contains(r#""isError":true"#), "{cancelled}");
    let body = wait(30_000);
    assert!(
        body.contains(r#""final_value":{"kind":"value","value":1}"#),
        "{body}"
    );
    assert_no_child(&runtime);
}

/// An OTLP/HTTP collector that keeps every export it receives.
#[cfg(unix)]
struct Sink(wiremock::MockServer);

#[cfg(unix)]
impl Sink {
    fn start() -> Self {
        use wiremock::{Mock, ResponseTemplate, matchers::method};
        block_on(async {
            let server = wiremock::MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200))
                .mount(&server)
                .await;
            Self(server)
        })
    }

    /// The `[otel]` table of a runtime that exports to this sink, with a
    /// header whose value holds a `%`.
    fn otel_toml(&self) -> String {
        format!(
            "[otel]\nendpoint = '{}'\nheaders = 'x-coral-test=a%41'\n",
            self.0.uri()
        )
    }

    /// Waits until `found` holds for one export to `path`, decoded as `M`.
    fn wait_for<M: prost::Message + Default>(
        &self,
        path: &str,
        mut found: impl FnMut(&wiremock::Request, M) -> bool,
    ) {
        let deadline = Instant::now() + EXIT_TIMEOUT;
        loop {
            let requests = block_on(self.0.received_requests()).unwrap_or_default();
            if requests
                .iter()
                .filter(|request| request.url.path() == path)
                .filter_map(|request| Some((request, M::decode(request.body.as_slice()).ok()?)))
                .any(|(request, export)| found(request, export))
            {
                return;
            }
            assert!(Instant::now() < deadline, "no export to {path} matched");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// The string attribute `key` of an exported `resource`.
#[cfg(unix)]
fn resource_attribute<'a>(
    resource: Option<&'a opentelemetry_proto::tonic::resource::v1::Resource>,
    key: &str,
) -> Option<&'a str> {
    string_attribute(&resource?.attributes, key)
}

/// The string attribute `key` among `attributes`.
#[cfg(unix)]
fn string_attribute<'a>(
    attributes: &'a [opentelemetry_proto::tonic::common::v1::KeyValue],
    key: &str,
) -> Option<&'a str> {
    use opentelemetry_proto::tonic::common::v1::any_value::Value;
    let attribute = attributes.iter().find(|attribute| attribute.key == key)?;
    match attribute.value.as_ref()?.value.as_ref()? {
        Value::StringValue(value) => Some(value),
        _ => None,
    }
}

/// A Run on a local child and a Run on a dialed Run Executor each send the
/// Run Executor's CPU time, heap peak, compiler metrics and room gauges to
/// the collector, with its id as `service.instance.id`, `coral` as
/// `service.name`, and the header's value as Coral sends it. Coral's
/// `[otel]` reaches its child, and the operator's variables the dialed one.
///
/// Catches: a Run Executor that starts no exporter, or whose metrics no
/// layer records, a child that decodes the `%` in a header (#3498), and a
/// room gauge that is missing or names the wrong kind (#3544).
#[cfg(unix)]
#[test]
fn a_run_executors_metrics_reach_the_collector_under_its_id() {
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::metrics::v1::metric::Data;

    let sink = Sink::start();
    let endpoint = sink.0.uri();
    for dialed in [false, true] {
        let temp = tempfile::tempdir().expect("temp dir");
        let (runtime, state_root) = if dialed {
            runtime_with_children_off(&temp, &sink.otel_toml())
        } else {
            let state_root = local_state_root_with(&temp, &sink.otel_toml());
            (Runtime::start(&state_root, false), state_root)
        };
        let _dialed = dialed.then(|| {
            Dialed::dial(
                &runtime,
                1,
                &[
                    ("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint),
                    ("OTEL_EXPORTER_OTLP_HEADERS", "x-coral-test=a%2541"),
                ],
            )
        });
        let body = exec_over_mcp(
            workspace_mcp_url(&runtime),
            r#"{"goal":"Export","intent":"Export","program":"return 40 + 2;"}"#,
        );
        assert!(body.contains(r#""value":42"#), "{body}");
        let (kind, id) = block_on(composed::recorded_run_executor(
            &state_root,
            &run_id_in(&body),
        ));
        assert_eq!(
            kind.as_deref(),
            Some(if dialed { "dialed" } else { "local" })
        );
        let id = id.expect("the Run's Run Executor");
        let kind = kind.expect("the Run's Run Executor kind");
        let mut names = std::collections::BTreeSet::new();
        sink.wait_for(
            "/v1/metrics",
            |request, export: ExportMetricsServiceRequest| {
                let header = request.headers.get("x-coral-test");
                if header.and_then(|value| value.to_str().ok()) != Some("a%41") {
                    return false;
                }
                let metrics = export
                    .resource_metrics
                    .iter()
                    .filter(|metrics| {
                        let resource = metrics.resource.as_ref();
                        resource_attribute(resource, "service.instance.id") == Some(&id)
                            && resource_attribute(resource, "service.name") == Some("coral")
                    })
                    .flat_map(|metrics| &metrics.scope_metrics)
                    .flat_map(|scope| &scope.metrics);
                for metric in metrics {
                    // A room gauge counts only with the Run Executor's kind.
                    let kind_shown = !metric.name.starts_with("coral.run_executor.room.")
                        || matches!(&metric.data, Some(Data::Gauge(gauge))
                        if gauge.data_points.iter().any(|point| {
                            string_attribute(&point.attributes, "run_executor.kind")
                                == Some(kind.as_str())
                        }));
                    if kind_shown {
                        names.insert(metric.name.clone());
                    }
                }
                names.contains("coral.program.execution.cpu.duration")
                    && names.contains("coral.program.execution.heap.peak")
                    && names.iter().any(|name| name.starts_with("coral.compiler."))
                    && names.contains("coral.run_executor.room.free")
                    && names.contains("coral.run_executor.room.limit")
            },
        );
    }
}

/// Catches: a default log filter that leaves out the Run Executor
/// listener, so that Coral's refusal of a Run Executor at another protocol
/// level reaches no collector (#3498).
#[cfg(unix)]
#[test]
fn the_listeners_protocol_level_refusal_reaches_the_collector() {
    use coral_run_executor::wire::v1::link_service_client::LinkServiceClient;
    use coral_run_executor::wire::v1::{Hello, PullRequest, pull_request};
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::common::v1::any_value::Value;

    let sink = Sink::start();
    let temp = tempfile::tempdir().expect("temp dir");
    let (runtime, _state_root) = runtime_with_children_off(&temp, &sink.otel_toml());
    let hello = PullRequest {
        message: Some(pull_request::Message::Hello(Hello {
            run_executor_id: uuid::Uuid::new_v4().to_string(),
            protocol_level: coral_run_executor::PROTOCOL_LEVEL + 2,
            free: 1,
            limits: None,
            retiring: false,
        })),
    };
    let refused = block_on(async {
        let mut client = LinkServiceClient::connect(runtime.run_executor_address.clone())
            .await
            .expect("connect to the Run Executor listener");
        let mut request = tonic::Request::new(tonic::codegen::tokio_stream::once(hello));
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {OPERATOR_TOKEN}")
                .parse()
                .expect("metadata"),
        );
        client
            .pull(request)
            .await
            .expect_err("Coral refuses the pull stream")
    });
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    sink.wait_for("/v1/logs", |_request, export: ExportLogsServiceRequest| {
        export
            .resource_logs
            .iter()
            .flat_map(|logs| &logs.scope_logs)
            .flat_map(|scope| &scope.log_records)
            .filter_map(|record| record.body.as_ref()?.value.as_ref())
            .any(|body| matches!(body, Value::StringValue(body) if body.contains("protocol level")))
    });
}

/// ADR 0033 & #3814: the Apache-2.0 `coral` binary stays `Edition::Community`
/// with zero Enterprise Features even when `[cloud]` is configured.
#[test]
fn apache_coral_binary_stays_community_with_no_features_when_cloud_is_configured() {
    use coral_grpc::coral::management::v1::edition_service_client::EditionServiceClient;
    use coral_grpc::coral::management::v1::{
        CloudExecutionsPausedReason, Edition, GetEditionRequest, GetEditionResponse,
    };

    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let mock_cp = block_on(async {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/internal/v1/cell/usage"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                r#"{"plan":"enterprise","features":["external-secret-stores"],"executionsPausedReason":null}"#,
            ))
            .mount(&server)
            .await;
        server
    });
    let temp = tempfile::tempdir().expect("temp dir");
    let state_root = local_state_root_with(
        &temp,
        &format!(
            "[cloud]\nurl = '{}/internal/v1/cell'\ntoken_env = 'CORAL_CONTROL_PLANE_TOKEN'\n",
            mock_cp.uri()
        ),
    );
    let mut runtime = Runtime::start_with(&state_root, true, |command| {
        command.env(
            "CORAL_CONTROL_PLANE_TOKEN",
            "cell_tok_0123456789abcdef0123456789abcdef",
        );
    });

    let response = block_on(async {
        let mut client = EditionServiceClient::connect(runtime.grpc_endpoint.clone())
            .await
            .expect("connect gRPC");
        let mut request = tonic::Request::new(GetEditionRequest {});
        request
            .metadata_mut()
            .insert("coral-audience", "reef".parse().expect("metadata"));
        client
            .get_edition(request)
            .await
            .expect("get edition")
            .into_inner()
    });
    assert_eq!(
        response,
        GetEditionResponse {
            edition: Edition::Community.into(),
            features: vec![],
            cloud_managed: true,
            executions_paused_reason: CloudExecutionsPausedReason::Unspecified.into(),
            organization_name: "127".into(),
        }
    );

    runtime.close_stdin();
    let status = runtime
        .exit_within(EXIT_TIMEOUT)
        .expect("runtime stops after stdin closes");
    assert_eq!(status.code(), Some(0), "{status}");
}

/// ADR 0033 & #3969: the Apache-2.0 `coral` binary registers no provisioning
/// modes, so any `[auth.provisioning]` configuration refuses startup before
/// initializing state or binding listeners, naming a valid unavailable mode
/// while never echoing malformed values or tokens.
#[test]
fn apache_coral_binary_refuses_provisioning_configuration_at_startup() {
    const TOKEN_ENV: &str = "CORAL_TEST_PROVISIONING_TOKEN";
    const TOKEN_CANARY: &str = "canary-plain-binary-provisioning-token-0123456789";
    const SECRET_MODE: &str = "Sk_Live_Secret_Mode_Canary";

    for (case, mode, expected_stderr) in [
        (
            "named unavailable mode",
            "directory",
            "auth.provisioning.mode: this build has no provisioning mode `directory`",
        ),
        (
            "malformed secret mode",
            SECRET_MODE,
            "auth.provisioning.mode: this build has no such provisioning mode",
        ),
    ] {
        let temp = tempfile::tempdir().expect("temp dir");
        let state_root = temp.path().join("coral-state");
        write_default_auth_state_root(
            &state_root,
            &format!(
                "issuer = 'https://accounts.example.test'\n\
                 client_id = 'upstream-client'\n\
                 client_secret = 'test-secret'\n\
                 [auth.provisioning]\n\
                 mode = '{mode}'\n\
                 token_env = '{TOKEN_ENV}'\n\
                 link_by = 'external_id'\n"
            ),
        );

        let mut command = runtime_command(&state_root);
        command
            .env_remove("CORAL_LOCAL_WEB_URL")
            .env(TOKEN_ENV, TOKEN_CANARY);
        let output = Command::from_std(command)
            .timeout(EXIT_TIMEOUT)
            .output()
            .expect("run plain coral binary with [auth.provisioning]");
        assert_eq!(output.status.code(), Some(1), "{case}: {:?}", output.status);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            !stdout.contains("Coral gRPC server listening")
                && !stdout.contains("Coral MCP HTTP server"),
            "{case}: refused startup must not serve listeners: {stdout}"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(expected_stderr),
            "{case}: expected `{expected_stderr}`, got stderr: {stderr}"
        );
        assert!(
            !stderr.contains(TOKEN_CANARY) && !stderr.contains(SECRET_MODE),
            "{case}: refusal stderr leaked secret: {stderr}"
        );
        assert!(
            !state_root.join("coral.db").exists(),
            "{case}: refused startup must leave fresh state root uninitialized"
        );
    }
}

use super::request::WorkspaceAuthentication;
use crate::auth::test_config::loopback_policy;
use crate::{CanonicalOauthUrl, WorkspaceMcpUrls};
use coral_auth::{PrincipalAuthentication, SessionTokenIssuer};
use coral_mcp::{McpEndpoint, McpModules, WorkspaceAuthenticator};
use coral_provider::ProviderModule;
use coral_workspace::{
    AgentDisplayName, AgentState, AuthenticatedUser, ChangeContext, IfMatch, OrganizationModule,
    OrganizationRole, PrincipalKind, RequestId, TraceId, UserId, WorkspaceDisplayName, WorkspaceId,
    WorkspaceModule, WorkspaceRole,
};
use std::sync::Arc;

#[tokio::test]
async fn http_oauth_requests_use_current_user_authority_not_sessions_or_metadata() {
    let fixture = Fixture::new().await;
    let token = fixture
        .issuer
        .issue_access_token(
            "owner",
            "untrusted-client",
            &fixture.urls.resource(&fixture.workspace),
            coral_db::UnixNanos::new(coral_test_support::now_unix_nanos()),
        )
        .unwrap();
    let missing = fixture.request(&fixture.workspace).send().await.unwrap();
    assert_eq!(missing.status(), 401);
    assert!(
        missing.headers()["www-authenticate"]
            .to_str()
            .unwrap()
            .contains(&fixture.urls.metadata_url(&fixture.workspace))
    );
    let accepted = fixture
        .request(&fixture.workspace)
        .bearer_auth(&token.access_token)
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 200);
    assert_no_session(&accepted);
    let principal = fixture
        .auth
        .authenticate(
            &McpEndpoint::Workspace(fixture.workspace.clone()),
            Some(&token.access_token),
        )
        .await
        .map(|(principal, _workspace, _now)| principal)
        .unwrap();
    assert_eq!(principal.principal().id().as_str(), "owner");
    assert_eq!(principal.principal().kind(), PrincipalKind::User);
    fixture
        .assert_task_principal(&token.access_token, &principal)
        .await;
    // A session header grants nothing: the token alone names the Principal.
    let other_token = fixture
        .issuer
        .issue_access_token(
            "other",
            "same-client",
            &fixture.urls.resource(&fixture.workspace),
            coral_db::UnixNanos::new(coral_test_support::now_unix_nanos()),
        )
        .unwrap();
    let other = coral_workspace::AuthenticatedPrincipal::user(fixture.other.actor().clone());
    fixture
        .assert_task_principal(&other_token.access_token, &other)
        .await;
    assert_eq!(
        fixture
            .request(&fixture.other_workspace)
            .bearer_auth(&token.access_token)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    fixture
        .organization
        .set_enabled(
            &fixture.other,
            fixture.owner.actor().user_id(),
            &IfMatch::any(),
            false,
        )
        .await
        .unwrap();
    let denied = fixture
        .request(&fixture.workspace)
        .bearer_auth(&token.access_token)
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 401);
    assert!(!denied.text().await.unwrap().contains(&token.access_token));
    let metadata = reqwest::get(format!(
        "http://{}{}",
        fixture.server.local_addr(),
        fixture.urls.metadata_path(&fixture.workspace)
    ))
    .await
    .unwrap();
    assert_eq!(metadata.status(), 200);
    assert_eq!(
        metadata
            .json::<serde_json::Value>()
            .await
            .unwrap()
            .get("resource")
            .and_then(serde_json::Value::as_str),
        Some(fixture.urls.resource(&fixture.workspace).as_str())
    );
    fixture.server.shutdown().await.unwrap();
}

/// Only POST is served, so a GET or DELETE answers 405 before any credential is read.
#[tokio::test]
async fn http_get_and_delete_answer_405_before_any_credential_is_read() {
    let fixture = Fixture::new().await;
    for base in [fixture.url(&fixture.workspace), fixture.organization_url()] {
        for query in ["", "?x=1"] {
            let url = format!("{base}{query}");
            for method in [reqwest::Method::GET, reqwest::Method::DELETE] {
                for bearer in [None, Some("not-a-token")] {
                    let mut request = reqwest::Client::new().request(method.clone(), &url);
                    if let Some(bearer) = bearer {
                        request = request.bearer_auth(bearer);
                    }
                    let response = request.send().await.unwrap();
                    assert_eq!(
                        response.status(),
                        405,
                        "{method} {url} (bearer: {bearer:?})"
                    );
                    assert_eq!(response.headers()["allow"], "POST");
                    assert!(response.headers().get("www-authenticate").is_none());
                }
            }
        }
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one HTTP contract follows the same credential and identity through lifecycle changes"
)]
async fn http_agent_credentials_fix_workspace_identity_and_recheck_every_lifecycle_change() {
    let fixture = Fixture::new().await;
    let issued = fixture
        .workspaces
        .create_agent(
            &fixture.owner,
            &RequestId::generate(),
            &fixture.workspace,
            AgentDisplayName::parse("Worker").unwrap(),
            None,
        )
        .await
        .unwrap();
    let credential = issued.credential.expose();
    let actor = fixture
        .auth
        .authenticate(
            &McpEndpoint::Workspace(fixture.workspace.clone()),
            Some(credential),
        )
        .await
        .map(|(principal, _workspace, _now)| principal)
        .unwrap();
    assert_eq!(actor.principal(), issued.agent.principal());
    assert_eq!(actor.agent_workspace_id(), Some(&fixture.workspace));
    let accepted = fixture
        .request(&fixture.workspace)
        .bearer_auth(credential)
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 200);
    assert_no_session(&accepted);
    fixture.assert_task_principal(credential, &actor).await;
    let before = fixture
        .workspaces
        .list_lifecycle_events(fixture.owner.actor(), &fixture.workspace)
        .await
        .unwrap()
        .len();
    assert_eq!(
        fixture
            .request(&fixture.other_workspace)
            .bearer_auth(credential)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    // Signed Agent-kind JWT rejection is covered at the coral-auth Interface.
    for bad in ["coral_agent_invalid", "not-a-token"] {
        let rejected = fixture
            .request(&fixture.workspace)
            .bearer_auth(bad)
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), 401);
        assert!(!rejected.text().await.unwrap().contains(bad));
    }
    assert_eq!(
        fixture
            .workspaces
            .list_lifecycle_events(fixture.owner.actor(), &fixture.workspace)
            .await
            .unwrap()
            .len(),
        before
    );
    // Disabling the provisioning human does not disable the Workspace's Agent.
    fixture
        .organization
        .set_enabled(
            &fixture.other,
            fixture.owner.actor().user_id(),
            &IfMatch::any(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .request(&fixture.workspace)
            .bearer_auth(credential)
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let rotated = fixture
        .workspaces
        .rotate_agent_credential(
            &fixture.other,
            &RequestId::generate(),
            &fixture.workspace,
            issued.registration.id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .request(&fixture.workspace)
            .bearer_auth(credential)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        fixture
            .auth
            .authenticate(
                &McpEndpoint::Workspace(fixture.workspace.clone()),
                Some(rotated.credential.expose())
            )
            .await
            .unwrap()
            .0
            .principal(),
        actor.principal()
    );
    fixture
        .workspaces
        .set_agent_state(
            &fixture.other,
            &fixture.workspace,
            actor.principal().id(),
            &IfMatch::any(),
            AgentState::Disabled,
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .request(&fixture.workspace)
            .bearer_auth(rotated.credential.expose())
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    fixture
        .workspaces
        .set_agent_state(
            &fixture.other,
            &fixture.workspace,
            actor.principal().id(),
            &IfMatch::any(),
            AgentState::Enabled,
        )
        .await
        .unwrap();
    for (enabled, expiry) in [(false, None), (true, Some(1))] {
        fixture
            .workspaces
            .update_agent_registration(
                &fixture.other,
                &fixture.workspace,
                issued.registration.id(),
                &IfMatch::any(),
                enabled,
                expiry.map(coral_db::UnixNanos::new),
            )
            .await
            .unwrap();
        assert_eq!(
            fixture
                .request(&fixture.workspace)
                .bearer_auth(rotated.credential.expose())
                .send()
                .await
                .unwrap()
                .status(),
            401
        );
    }
    assert_eq!(
        fixture
            .workspaces
            .get_agent_registration(
                fixture.other.actor(),
                &fixture.workspace,
                actor.principal().id()
            )
            .await
            .unwrap()
            .id(),
        issued.registration.id()
    );
    fixture.server.shutdown().await.unwrap();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one HTTP contract follows each credential kind to the Workspace it fixes at /mcp"
)]
async fn http_organization_endpoint_serves_only_the_workspace_the_credential_fixes() {
    let fixture = Fixture::new().await;
    let organization = fixture.urls.endpoint_resource(&McpEndpoint::Organization);
    let scoped = |user: &str, workspace: &WorkspaceId| {
        fixture
            .issuer
            .issue_workspace_access_token(
                user,
                "untrusted-client",
                &organization,
                workspace,
                coral_db::UnixNanos::new(coral_test_support::now_unix_nanos()),
            )
            .unwrap()
            .access_token
    };
    let challenge = |response: &reqwest::Response| {
        response
            .headers()
            .get("www-authenticate")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned()
    };

    let missing = fixture.organization_request().send().await.unwrap();
    assert_eq!(missing.status(), 401);
    assert_eq!(
        challenge(&missing),
        format!(
            "Bearer resource_metadata=\"{}\"",
            fixture
                .urls
                .endpoint_metadata_url(&McpEndpoint::Organization)
        )
    );

    let token = scoped("owner", &fixture.other_workspace);
    let accepted = fixture
        .organization_request()
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 200);
    assert_no_session(&accepted);
    assert_eq!(
        response_message(accepted)
            .await
            .pointer("/result/serverInfo/title")
            .and_then(serde_json::Value::as_str),
        Some("Coral · Other"),
        "the client can show the Workspace the sign-in chose"
    );
    let principal = coral_workspace::AuthenticatedPrincipal::user(fixture.owner.actor().clone());
    fixture
        .assert_task_principal_at(
            &fixture.organization_url(),
            &fixture.other_workspace,
            &token,
            &principal,
        )
        .await;
    let organization_token = scoped("owner", &fixture.workspace);
    let elsewhere = fixture
        .organization_request()
        .bearer_auth(&organization_token)
        .send()
        .await
        .unwrap();
    assert_eq!(elsewhere.status(), 200);
    assert_eq!(
        response_message(elsewhere)
            .await
            .pointer("/result/serverInfo/title")
            .and_then(serde_json::Value::as_str),
        Some("Coral · Workspace"),
        "each request is served in the Workspace its own token fixes"
    );

    let workspace_url_token = fixture
        .issuer
        .issue_access_token(
            "owner",
            "untrusted-client",
            &fixture.urls.resource(&fixture.workspace),
            coral_db::UnixNanos::new(coral_test_support::now_unix_nanos()),
        )
        .unwrap()
        .access_token;
    let unscoped = fixture
        .issuer
        .issue_access_token(
            "owner",
            "untrusted-client",
            &organization,
            coral_db::UnixNanos::new(coral_test_support::now_unix_nanos()),
        )
        .unwrap()
        .access_token;
    for (case, token) in [
        ("a Workspace URL token", workspace_url_token.as_str()),
        ("an unscoped token", unscoped.as_str()),
    ] {
        let rejected = fixture
            .organization_request()
            .bearer_auth(token)
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), 401, "{case}");
        assert_eq!(
            challenge(&rejected),
            format!(
                "Bearer error=\"invalid_token\", resource_metadata=\"{}\"",
                fixture
                    .urls
                    .endpoint_metadata_url(&McpEndpoint::Organization)
            ),
            "{case}: a refused token asks the client to sign in again"
        );
    }
    let misplaced = fixture
        .request(&fixture.workspace)
        .bearer_auth(scoped("owner", &fixture.workspace))
        .send()
        .await
        .unwrap();
    assert_eq!(
        misplaced.status(),
        401,
        "a /mcp token does not work at a Workspace URL"
    );
    assert_eq!(
        challenge(&misplaced),
        format!(
            "Bearer error=\"invalid_token\", resource_metadata=\"{}\"",
            fixture.urls.metadata_url(&fixture.workspace)
        )
    );

    let private = fixture
        .workspaces
        .create(
            &fixture.other,
            WorkspaceDisplayName::parse("Private").unwrap(),
        )
        .await
        .unwrap();
    fixture
        .workspaces
        .archive(&fixture.owner, &fixture.other_workspace, &IfMatch::any())
        .await
        .unwrap();
    for (case, workspace) in [
        ("no Membership", private.id()),
        ("an archived Workspace", &fixture.other_workspace),
    ] {
        let denied = fixture
            .organization_request()
            .bearer_auth(scoped("owner", workspace))
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), 401, "{case}");
        assert_eq!(
            challenge(&denied),
            format!(
                "Bearer error=\"invalid_token\", resource_metadata=\"{}\"",
                fixture
                    .urls
                    .endpoint_metadata_url(&McpEndpoint::Organization)
            ),
            "{case}: the client signs in again and picks another Workspace"
        );
    }

    let issued = fixture
        .workspaces
        .create_agent(
            &fixture.owner,
            &RequestId::generate(),
            &fixture.workspace,
            AgentDisplayName::parse("Worker").unwrap(),
            None,
        )
        .await
        .unwrap();
    let credential = issued.credential.expose();
    let accepted = fixture
        .organization_request()
        .bearer_auth(credential)
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 200);
    assert_no_session(&accepted);
    let agent = fixture
        .auth
        .authenticate(
            &McpEndpoint::Workspace(fixture.workspace.clone()),
            Some(credential),
        )
        .await
        .map(|(principal, _workspace, _now)| principal)
        .unwrap();
    fixture
        .assert_task_principal_at(
            &fixture.organization_url(),
            &fixture.workspace,
            credential,
            &agent,
        )
        .await;
    for (endpoint, valid_user, misplaced_user) in [
        (
            McpEndpoint::Organization,
            organization_token.as_str(),
            workspace_url_token.as_str(),
        ),
        (
            McpEndpoint::Workspace(fixture.workspace.clone()),
            workspace_url_token.as_str(),
            organization_token.as_str(),
        ),
    ] {
        fixture
            .assert_query_changes_no_authentication(
                &endpoint,
                valid_user,
                misplaced_user,
                credential,
                &agent,
            )
            .await;
    }

    let metadata = reqwest::get(format!(
        "http://{}/.well-known/oauth-protected-resource/mcp",
        fixture.server.local_addr()
    ))
    .await
    .unwrap();
    assert_eq!(metadata.status(), 200);
    assert_eq!(
        metadata
            .json::<serde_json::Value>()
            .await
            .unwrap()
            .get("resource")
            .and_then(serde_json::Value::as_str),
        Some("https://coral.example/mcp")
    );
    fixture.server.shutdown().await.unwrap();
}

/// The one JSON-RPC message of a JSON or SSE response.
async fn response_message(response: reqwest::Response) -> serde_json::Value {
    let text = response.text().await.unwrap();
    serde_json::from_str(&text)
        .or_else(|_error| {
            serde_json::from_str(
                text.lines()
                    .filter_map(|line| line.strip_prefix("data: "))
                    .find(|data| !data.is_empty())
                    .expect("SSE response"),
            )
        })
        .unwrap()
}

struct Fixture {
    /// Serves the Runs on a Run Executor in this process.
    _serving: coral_run::testing::Serving,
    _database: coral_test_support::TestDatabase,
    organization: OrganizationModule,
    workspaces: WorkspaceModule,
    tasks: coral_task::TaskModule,
    owner: ChangeContext,
    other: ChangeContext,
    workspace: WorkspaceId,
    other_workspace: WorkspaceId,
    urls: WorkspaceMcpUrls,
    issuer: SessionTokenIssuer,
    auth: WorkspaceAuthentication,
    server: coral_mcp::RunningMcpHttpServer,
}
impl Fixture {
    async fn new() -> Self {
        let fixture = coral_test_support::TestDatabase::new(coral_db::migration_plan())
            .await
            .unwrap();
        let database = fixture.database();
        let organization = OrganizationModule::new(database.clone());
        let workspaces = WorkspaceModule::new(database.clone());
        let owner = change("owner", OrganizationRole::Owner);
        let other = change("other", OrganizationRole::Owner);
        organization.provision_login(&owner).await.unwrap();
        organization.provision_login(&other).await.unwrap();
        let workspace = workspaces
            .create(&owner, WorkspaceDisplayName::parse("Workspace").unwrap())
            .await
            .unwrap()
            .id()
            .clone();
        // A second designated Owner administers the Workspace once the first is disabled.
        workspaces
            .set_membership(&owner, &workspace, other.actor(), WorkspaceRole::Owner)
            .await
            .unwrap();
        let other_workspace = workspaces
            .create(&owner, WorkspaceDisplayName::parse("Other").unwrap())
            .await
            .unwrap()
            .id()
            .clone();
        let urls =
            WorkspaceMcpUrls::new(CanonicalOauthUrl::parse("https://coral.example").unwrap())
                .unwrap();
        let issuer = SessionTokenIssuer::new(
            Some("https://auth.example"),
            coral_test_support::p256_pkcs8(),
            std::time::Duration::from_mins(1),
        )
        .unwrap();
        let auth = WorkspaceAuthentication::new(
            PrincipalAuthentication::new(
                &issuer,
                organization.clone(),
                workspaces.clone(),
                Arc::new(coral_db::SystemClock),
            ),
            urls.clone(),
            "https://auth.example".into(),
        );
        let tasks = coral_task::TaskModule::new(database.clone(), workspaces.clone());
        let runs = coral_run::RunModule::new(
            loopback_policy(),
            database.clone(),
            workspaces.clone(),
            ProviderModule::new(
                loopback_policy(),
                database.clone(),
                workspaces.clone(),
                coral_catalog::BuiltinCatalog::running().expect("the built-in catalog prepares"),
                coral_catalog::SchemaGraphCache::with_default_budget(),
            ),
            coral_run::RuntimeLimits::default()
                .with_compilation_timeout(coral_test_support::TEST_COMPILATION_TIMEOUT),
            coral_run::CoralInstanceId::generate(),
        )
        .unwrap();
        let (runs, serving) = coral_run::testing::serve_on_run_executor(runs).await;
        let search = coral_search::UniversalSearchModule::new(database.clone(), workspaces.clone());
        let commands = coral_task::TaskCommands::new(tasks.clone(), search.clone(), runs.clone());
        let modules = McpModules::new(
            workspaces.clone(),
            tasks.clone(),
            commands,
            runs,
            search,
            coral_mcp::HumanInterfaceUrl::parse("https://reef.example.test").unwrap(),
        );
        let server = coral_mcp::start_authenticated(
            "127.0.0.1:0".parse().unwrap(),
            vec!["127.0.0.1".into()],
            modules,
            Arc::new(auth.clone()),
            crate::ListenerReadiness::from_database(fixture.database()).probe(),
        )
        .await
        .unwrap();
        Self {
            _database: fixture,
            _serving: serving,
            organization,
            workspaces,
            tasks,
            owner,
            other,
            workspace,
            other_workspace,
            urls,
            issuer,
            auth,
            server,
        }
    }
    async fn assert_task_principal(
        &self,
        credential: &str,
        actor: &coral_workspace::AuthenticatedPrincipal,
    ) {
        self.assert_task_principal_at(
            &self.url(&self.workspace),
            &self.workspace,
            credential,
            actor,
        )
        .await;
    }

    /// Starts a Task through the MCP endpoint at `url` and checks that it
    /// belongs to `actor` in `workspace`. The requests carry a made-up session
    /// id, which Coral ignores: the credential alone names the Principal.
    async fn assert_task_principal_at(
        &self,
        url: &str,
        workspace: &WorkspaceId,
        credential: &str,
        actor: &coral_workspace::AuthenticatedPrincipal,
    ) {
        let client = reqwest::Client::new();
        let request = || {
            client
                .post(url)
                .bearer_auth(credential)
                .header("Accept", "application/json, text/event-stream")
                .header("mcp-session-id", "forged-by-the-client")
        };
        let response = request()
            .json(&serde_json::json!({"jsonrpc":"2.0", "method":"notifications/initialized"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 202);
        let response = request().json(&serde_json::json!({"jsonrpc":"2.0", "id":2, "method":"tools/call", "params":{"name":"exec", "arguments":{"goal":"HTTP Principal attribution", "intent":"Start the Task", "program":"return null;"}}})).send().await.unwrap();
        assert_eq!(response.status(), 200);
        let message = response_message(response).await;
        let id = coral_task::TaskId::parse(
            message
                .pointer("/result/structuredContent/task_id")
                .and_then(serde_json::Value::as_str)
                .expect("Task result"),
        )
        .unwrap();
        // A User inspects their own Task; an Owner may inspect Workspace Agent
        // work. Agent access to a Task identifier is attribution, not browsing.
        let inspector = if actor.principal().kind() == PrincipalKind::User {
            actor.clone()
        } else {
            coral_workspace::AuthenticatedPrincipal::user(self.owner.actor().clone())
        };
        let task = self.tasks.get(&inspector, workspace, &id).await.unwrap();
        assert_eq!(task.principal(), actor.principal());
    }

    /// Checks that a URL query on `endpoint` changes neither accepted answers
    /// nor `401` challenges, and that a token whose `aud` carries the query is
    /// refused against the configured query-free resource.
    async fn assert_query_changes_no_authentication(
        &self,
        endpoint: &McpEndpoint,
        valid_user: &str,
        misplaced_user: &str,
        agent_credential: &str,
        agent: &coral_workspace::AuthenticatedPrincipal,
    ) {
        let url = self.endpoint_url(endpoint);
        let resource = self.urls.endpoint_resource(endpoint);
        let metadata_url = self.urls.endpoint_metadata_url(endpoint);
        let now = coral_db::UnixNanos::new(coral_test_support::now_unix_nanos());
        let query_audience = format!("{resource}?x=1");
        let query_aud_token = match endpoint {
            McpEndpoint::Organization => self.issuer.issue_workspace_access_token(
                "owner",
                "untrusted-client",
                &query_audience,
                &self.workspace,
                now,
            ),
            McpEndpoint::Workspace(_) => {
                self.issuer
                    .issue_access_token("owner", "untrusted-client", &query_audience, now)
            }
        }
        .unwrap()
        .access_token;

        let user = coral_workspace::AuthenticatedPrincipal::user(self.owner.actor().clone());
        for (kind, bearer, actor) in [
            ("user", valid_user, &user),
            ("agent", agent_credential, agent),
        ] {
            let baseline = initialize_request(&url)
                .bearer_auth(bearer)
                .send()
                .await
                .unwrap();
            assert_eq!(baseline.status(), 200, "{endpoint:?} {kind}");
            assert_no_session(&baseline);
            let baseline_body = response_message(baseline).await;
            for query in ["?x=1", "?second", "?"] {
                let queried = initialize_request(&format!("{url}{query}"))
                    .bearer_auth(bearer)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(queried.status(), 200, "{endpoint:?} {kind} {query}");
                assert_no_session(&queried);
                assert_eq!(
                    response_message(queried).await,
                    baseline_body,
                    "{endpoint:?} {kind} {query}"
                );
            }
            self.assert_task_principal_at(&format!("{url}?x=1"), &self.workspace, bearer, actor)
                .await;
        }

        for (case, bearer) in [
            ("missing credential", None),
            ("malformed token", Some("not-a-token")),
            ("misplaced endpoint token", Some(misplaced_user)),
            ("query in token audience", Some(query_aud_token.as_str())),
        ] {
            let send = |target: String| {
                let mut req = initialize_request(&target);
                if let Some(token) = bearer {
                    req = req.bearer_auth(token);
                }
                req
            };
            let plain = send(url.clone()).send().await.unwrap();
            let queried = send(format!("{url}?x=1")).send().await.unwrap();
            assert_eq!(plain.status(), 401, "{endpoint:?} {case}");
            assert_eq!(queried.status(), plain.status(), "{endpoint:?} {case}");
            let expected_challenge = if bearer.is_some() {
                format!("Bearer error=\"invalid_token\", resource_metadata=\"{metadata_url}\"")
            } else {
                format!("Bearer resource_metadata=\"{metadata_url}\"")
            };
            assert_eq!(
                plain.headers()["www-authenticate"],
                expected_challenge,
                "{endpoint:?} {case}"
            );
            assert_eq!(
                queried.headers()["www-authenticate"],
                plain.headers()["www-authenticate"],
                "{endpoint:?} {case}"
            );
            assert!(
                !format!("{:?}", queried.headers()).contains("x=1"),
                "{endpoint:?} {case}"
            );
            let plain_body = plain.text().await.unwrap();
            let queried_body = queried.text().await.unwrap();
            assert_eq!(queried_body, plain_body, "{endpoint:?} {case}");
            assert!(!queried_body.contains("x=1"), "{endpoint:?} {case}");
        }
    }

    fn endpoint_url(&self, endpoint: &McpEndpoint) -> String {
        format!("http://{}{}", self.server.local_addr(), endpoint.path())
    }
    fn url(&self, workspace: &WorkspaceId) -> String {
        format!(
            "http://{}/workspaces/{workspace}/mcp",
            self.server.local_addr()
        )
    }
    fn organization_url(&self) -> String {
        format!("http://{}/mcp", self.server.local_addr())
    }
    fn organization_request(&self) -> reqwest::RequestBuilder {
        initialize_request(&self.organization_url())
    }
    fn request(&self, workspace: &WorkspaceId) -> reqwest::RequestBuilder {
        initialize_request(&self.url(workspace))
    }
}
/// Coral keeps no MCP session, so any Coral Instance can serve the next request.
fn assert_no_session(response: &reqwest::Response) {
    assert!(
        response.headers().get("mcp-session-id").is_none(),
        "initialize issues no session id"
    );
}

fn initialize_request(url: &str) -> reqwest::RequestBuilder {
    reqwest::Client::new().post(url).header("Accept", "application/json, text/event-stream").json(&serde_json::json!({
        "jsonrpc":"2.0", "id":1, "method":"initialize", "params":{"protocolVersion":"2025-03-26", "capabilities":{}, "clientInfo":{"name":"organization_owner", "version":"1"}}
    }))
}

fn change(id: &str, role: OrganizationRole) -> ChangeContext {
    ChangeContext::new(
        AuthenticatedUser::organization_member(UserId::parse(id).unwrap(), role),
        coral_db::UnixNanos::new(1),
        TraceId::parse(&"a".repeat(32)).unwrap(),
    )
}

//! RFC 8628 device-code authorization tests: configuration, polling, redaction,
//! reconnection, busy-writer durability, recovery scheduling, and MCP discovery.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use coral_catalog::{
    AuthenticationConfiguration, AuthenticationKind, OAuthClientBootstrap, OAuthClientPolicy,
    OAuthPkcePolicy, OAuthScopeFormat, ProviderConfiguration,
};
use coral_credentials::Secret;
use coral_db::UnixNanos;
use coral_telemetry::testing::{ExportCapture, MetricCapture};
use coral_test_support::{EVENTUALLY, ManualClock};
use coral_workspace::{AuthenticatedUser, WorkspaceId};
use sea_query::{Expr, ExprTrait as _, Iden, Order, Query};
use serde_json::{Value, json};
use tokio::sync::Notify;
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

use super::super::account::device::LEASE;
use super::super::account::device_repository::{self, RECOVERY_PAGE};
use super::super::account::device_schedule::Timing;
use super::super::account::{
    AccountModule, AccountScope, AccountState, Authorization, AuthorizationId, AuthorizationState,
    OAuthClientAuthentication, OAuthClientConfiguration, ProviderAccountId, SetupAuthentication,
    SetupAuthorizationState, SetupOAuthClient, SetupPublication,
};
use super::super::account_tests::authorization_request;
use super::super::setup_tests::{credential_for, user_principal, workspace_owner};
use super::super::tests::{Harness, change_context, publication_request};
use super::super::{
    Error, ManagementRequestId, OpenApiDocument, ProviderId, ProviderNamespace,
    ProviderPublicationOutcome, ProviderSetup, ProviderSetupId,
};
use super::{ACCESS, OAuthMcp, explicit, harness};
use crate::access::CredentialRoute;

const SECOND: i64 = 1_000_000_000;
const LEASE_NANOS: i64 = 45 * SECOND;

#[derive(Iden)]
enum DeviceJobs {
    #[iden = "provider_device_jobs"]
    Table,
    Id,
    WorkspaceId,
    LeaseUntil,
}

/// Minimal mock authorization server for OpenAPI device-code tests.
struct DeviceApi {
    server: MockServer,
}

impl DeviceApi {
    async fn start() -> Self {
        Self {
            server: MockServer::start().await,
        }
    }

    fn uri(&self) -> String {
        self.server.uri()
    }

    fn device_url(&self) -> String {
        format!("{}/device", self.server.uri())
    }

    fn token_url(&self) -> String {
        format!("{}/token", self.server.uri())
    }

    fn verify_url(&self) -> String {
        format!("{}/verify", self.server.uri())
    }

    fn document(&self, title: &str) -> OpenApiDocument {
        let uri = self.server.uri();
        OpenApiDocument::parse(
            &json!({
                "openapi": "3.1.0",
                "info": {"title": title, "version": "1"},
                "servers": [{"url": uri}],
                "security": [{"account": ["read", "write"]}],
                "components": {"securitySchemes": {"account": {"type": "oauth2", "flows": {
                    "authorizationCode": {
                        "authorizationUrl": format!("{uri}/authorize"),
                        "tokenUrl": format!("{uri}/token"),
                        "scopes": {"read": "Read", "write": "Write"}
                    }
                }}}},
                "paths": {"/data": {"get": {
                    "operationId": "getData",
                    "responses": {"200": {"description": "Data"}}
                }}}
            })
            .to_string(),
        )
        .unwrap()
    }
}

fn device_auth(device_url: String, token_url: String) -> AuthenticationConfiguration {
    AuthenticationConfiguration::OAuthDeviceCode {
        device_authorization_url: device_url,
        token_url,
        scopes: vec!["read".into()],
        scope_format: OAuthScopeFormat::Space,
        resource: None,
        issuer: None,
        client: None,
    }
}

fn device_grant(
    verify_url: &str,
    device_code: &str,
    user_code: &str,
    expires_in: u64,
    interval: u64,
) -> Value {
    json!({
        "device_code": device_code,
        "user_code": user_code,
        "verification_uri": verify_url,
        "expires_in": expires_in,
        "interval": interval,
    })
}

fn bearer_token(scope: &str) -> Value {
    json!({
        "access_token": ACCESS,
        "token_type": "Bearer",
        "scope": scope,
        "expires_at": "2026-09-23T12:00:00Z",
    })
}

fn accounts_reading(h: &Harness, clock: &ManualClock) -> AccountModule {
    h.restarted_accounts().with_clock(Arc::new(clock.clone()))
}

/// Polls `check` immediately, yielding once, then at 1ms intervals until `Some`
/// or `EVENTUALLY`. Never call while Tokio time is paused.
async fn wait_until<T>(mut check: impl AsyncFnMut() -> Option<T>) -> T {
    if let Some(value) = check().await {
        return value;
    }
    tokio::task::yield_now().await;
    tokio::time::timeout(EVENTUALLY, async {
        loop {
            if let Some(value) = check().await {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("condition did not hold within EVENTUALLY")
}

async fn stored_timings(database: &coral_db::Database, scope: &WorkspaceId) -> Vec<Timing> {
    let mut tx = database.begin_read_snapshot().await.unwrap();
    let timings = device_repository::stored_timings(&mut tx, scope)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    timings
}

async fn wait_timings(database: &coral_db::Database, scope: &WorkspaceId, expected: &[Timing]) {
    wait_until(async || {
        let actual = stored_timings(database, scope).await;
        (actual == expected).then_some(())
    })
    .await;
}

async fn wait_no_jobs(database: &coral_db::Database, scope: &WorkspaceId) {
    wait_timings(database, scope, &[]).await;
}

async fn job_leases(database: &coral_db::Database, scope: &WorkspaceId) -> Vec<i64> {
    let mut tx = database.begin_read_snapshot().await.unwrap();
    let rows: Vec<(i64,)> = tx
        .fetch_all(
            Query::select()
                .column(DeviceJobs::LeaseUntil)
                .from(DeviceJobs::Table)
                .and_where(Expr::col(DeviceJobs::WorkspaceId).eq(scope.to_string()))
                .order_by(DeviceJobs::Id, Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    rows.into_iter().map(|(lease,)| lease).collect()
}

/// Waits for a setup authorization to leave `Pending`, waking immediately on
/// observable database commits (`execute_change` from lifecycle events).
async fn wait_setup_settled(
    h: &Harness,
    owner: &AuthenticatedUser,
    scope: &WorkspaceId,
    setup_id: &ProviderSetupId,
    now: UnixNanos,
) -> SetupAuthentication {
    let mut changes = h.database.subscribe_changes().unwrap();
    tokio::time::timeout(EVENTUALLY, async {
        loop {
            let auth = h
                .providers
                .setup_authentication(owner, scope, setup_id, now)
                .await
                .unwrap();
            if auth.authorization.as_ref().is_none_or(|a| {
                !matches!(
                    a.state,
                    SetupAuthorizationState::Pending | SetupAuthorizationState::Exchanging
                )
            }) {
                return auth;
            }
            tokio::select! {
                _ = changes.changed() => {}
                () = tokio::time::sleep(Duration::from_millis(5)) => {}
            }
        }
    })
    .await
    .expect("setup authorization did not settle within EVENTUALLY")
}

/// Waits for a setup authorization to persist its `user_code`.
async fn wait_setup_user_code(
    h: &Harness,
    owner: &AuthenticatedUser,
    scope: &WorkspaceId,
    setup_id: &ProviderSetupId,
    now: UnixNanos,
) -> SetupAuthentication {
    wait_until(async || {
        let auth = h
            .providers
            .setup_authentication(owner, scope, setup_id, now)
            .await
            .unwrap();
        auth.authorization
            .as_ref()
            .is_some_and(|a| a.user_code.as_deref().is_some_and(|code| !code.is_empty()))
            .then_some(auth)
    })
    .await
}

/// Waits for an account authorization to leave `Pending`, waking immediately on
/// observable database commits.
async fn wait_account_settled(
    h: &Harness,
    accounts: &AccountModule,
    owner: &AuthenticatedUser,
    scope: &WorkspaceId,
    auth_id: AuthorizationId,
    now: i64,
) -> Authorization {
    let mut changes = h.database.subscribe_changes().unwrap();
    tokio::time::timeout(EVENTUALLY, async {
        loop {
            let view = accounts
                .get_authorization(&change_context(owner.clone(), now, 'a'), scope, auth_id)
                .await
                .unwrap();
            if !matches!(
                view.state,
                AuthorizationState::Pending | AuthorizationState::Exchanging
            ) {
                return view;
            }
            tokio::select! {
                _ = changes.changed() => {}
                () = tokio::time::sleep(Duration::from_millis(5)) => {}
            }
        }
    })
    .await
    .expect("account authorization did not settle within EVENTUALLY")
}

/// Waits for an account authorization to persist its `user_code`.
async fn wait_account_user_code(
    accounts: &AccountModule,
    owner: &AuthenticatedUser,
    scope: &WorkspaceId,
    auth_id: AuthorizationId,
    now: i64,
) -> Authorization {
    wait_until(async || {
        let view = accounts
            .get_authorization(&change_context(owner.clone(), now, 'b'), scope, auth_id)
            .await
            .unwrap();
        view.user_code
            .as_deref()
            .is_some_and(|code| !code.is_empty())
            .then_some(view)
    })
    .await
}

/// Prepares an OpenAPI Setup and confirms device-code authentication with the
/// given endpoints and client.
async fn prepare_device_setup_at(
    h: &Harness,
    accounts: &AccountModule,
    owner: &AuthenticatedUser,
    scope: &WorkspaceId,
    document: OpenApiDocument,
    endpoints: (String, String),
    client: Option<SetupOAuthClient>,
) -> (ProviderSetup, i64, crate::SetupConfigurationReview) {
    let ctx = change_context(owner.clone(), 10, '1');
    let setup = h
        .providers
        .prepare_openapi_fixture(&ctx, scope, document)
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(owner, scope, setup.id())
        .await
        .unwrap();
    let mut values = review.document.unwrap().suggested;
    values.authentication = Some(device_auth(endpoints.0, endpoints.1));
    let confirmed = accounts
        .confirm_setup_configuration(&ctx, scope, setup.id(), review.revision, values, client)
        .await
        .unwrap();
    assert!(
        confirmed.errors.is_empty(),
        "unexpected confirmation errors: {:?}",
        confirmed.errors
    );
    let rev = confirmed.revision;
    (setup, rev, confirmed)
}

async fn prepare_device_setup(
    h: &Harness,
    accounts: &AccountModule,
    owner: &AuthenticatedUser,
    scope: &WorkspaceId,
    api: &DeviceApi,
    client: Option<SetupOAuthClient>,
) -> (ProviderSetup, i64, crate::SetupConfigurationReview) {
    prepare_device_setup_at(
        h,
        accounts,
        owner,
        scope,
        api.document("Device"),
        (api.device_url(), api.token_url()),
        client,
    )
    .await
}

/// Starts a setup device authorization at `issued` with `explicit("manual-client")`,
/// waits for the initial 1s poll schedule, and stops the worker so recovery can
/// advance immediately with zero wall-clock sleep.
async fn start_and_pause_setup(
    h: &Harness,
    owner: &AuthenticatedUser,
    scope: &WorkspaceId,
    api: &DeviceApi,
    clock: &ManualClock,
    issued: i64,
) -> (ProviderSetup, crate::SetupConfigurationReview) {
    let accounts = accounts_reading(h, clock);
    let (setup, rev, confirmed) = prepare_device_setup(
        h,
        &accounts,
        owner,
        scope,
        api,
        Some(explicit("manual-client")),
    )
    .await;
    accounts
        .start_setup_authorization(
            &change_context(owner.clone(), issued, '2'),
            scope,
            setup.id(),
            rev,
            explicit("manual-client"),
        )
        .await
        .unwrap();
    wait_timings(
        &h.database,
        scope,
        &[Timing {
            interval: Duration::from_secs(1),
            next_poll_at: UnixNanos::new(issued + SECOND),
        }],
    )
    .await;
    accounts.stop_device_authorizations().await.unwrap();
    (setup, confirmed)
}

/// Starts a reconnect at `reconnect_at`, waits for its 1s poll timing, and
/// stops the worker so recovery can resume immediately with zero sleep.
async fn start_and_pause_reconnect(
    h: &Harness,
    owner: &AuthenticatedUser,
    scope: &WorkspaceId,
    provider: &ProviderId,
    account: ProviderAccountId,
    clock: &ManualClock,
    reconnect_at: i64,
) -> Authorization {
    let accounts = accounts_reading(h, clock);
    let pending = accounts
        .start_reconnect(
            &change_context(owner.clone(), reconnect_at, '5'),
            scope,
            provider,
            account,
            authorization_request(),
            None,
        )
        .await
        .unwrap();
    wait_timings(
        &h.database,
        scope,
        &[Timing {
            interval: Duration::from_secs(1),
            next_poll_at: UnixNanos::new(reconnect_at + SECOND),
        }],
    )
    .await;
    accounts.stop_device_authorizations().await.unwrap();
    pending
}

/// Publishes a device-code Provider in zero wall-clock wait time using
/// `ManualClock` + `recover_device_authorizations`.
async fn published_device_provider(
    h: &Harness,
    owner: &AuthenticatedUser,
    scope: &WorkspaceId,
    api: &DeviceApi,
    clock: &ManualClock,
) -> (ProviderId, ProviderAccountId) {
    let (setup, _) = start_and_pause_setup(h, owner, scope, api, clock, 10).await;

    let resumed = accounts_reading(h, clock);
    resumed
        .recover_device_authorizations(UnixNanos::new(10 + SECOND))
        .await
        .unwrap();
    let completed =
        wait_setup_settled(h, owner, scope, setup.id(), UnixNanos::new(10 + SECOND)).await;
    assert!(completed.authorized);
    wait_no_jobs(&h.database, scope).await;
    resumed.stop_device_authorizations().await.unwrap();

    let grant_id = completed.provisional_grant_id.unwrap();
    let publication = h
        .providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 20, '3'),
            publication_request(
                scope,
                setup.id(),
                "device",
                CredentialRoute::Fixed,
                "d1000000-0000-4000-8000-000000000001",
            )
            .with_account_grant(grant_id),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(publication.outcome(), ProviderPublicationOutcome::Succeeded);
    let provider = publication.published_provider().unwrap().id().clone();
    let account = h
        .accounts
        .get_account(
            &change_context(owner.clone(), 21, '4'),
            scope,
            &provider,
            &AccountScope::Shared,
        )
        .await
        .unwrap()
        .account
        .unwrap()
        .id;
    (provider, account)
}

/// Deterministic `/token` responder that holds one designated call (1-indexed)
/// until released, while serving scripted responses for every call and counting
/// total token requests.
struct HeldTokenResponder {
    calls: Arc<AtomicUsize>,
    hold_on: usize,
    arrived: Arc<Notify>,
    release: Mutex<mpsc::Receiver<()>>,
    answers: Vec<ResponseTemplate>,
}

struct HeldTokenHandle {
    calls: Arc<AtomicUsize>,
    arrived: Arc<Notify>,
    release: Option<mpsc::Sender<()>>,
}

impl HeldTokenHandle {
    async fn arrived(&self) {
        if self.calls.load(Ordering::SeqCst) == 0 {
            tokio::time::timeout(EVENTUALLY, self.arrived.notified())
                .await
                .expect("held token request did not arrive within EVENTUALLY");
        }
    }

    async fn arrived_at(&self, expected_calls: usize) {
        wait_until(async || (self.calls.load(Ordering::SeqCst) >= expected_calls).then_some(()))
            .await;
    }

    fn release(&mut self) {
        if let Some(tx) = self.release.take() {
            let _ignored = tx.send(());
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Drop for HeldTokenHandle {
    fn drop(&mut self) {
        self.release();
    }
}

impl Respond for HeldTokenResponder {
    fn respond(&self, _request: &Request) -> ResponseTemplate {
        let index = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if index == self.hold_on {
            self.arrived.notify_waiters();
            // Wiremock runs on its own thread, so blocking here only holds this
            // HTTP reply without stalling the test runtime.
            let _ignored = self.release.lock().unwrap().recv();
        }
        self.answers
            .get(index - 1)
            .or_else(|| self.answers.last())
            .cloned()
            .unwrap_or_else(|| ResponseTemplate::new(200).set_body_json(bearer_token("read")))
    }
}

fn held_token_answers(
    hold_on: usize,
    answers: Vec<ResponseTemplate>,
) -> (HeldTokenResponder, HeldTokenHandle) {
    let calls = Arc::new(AtomicUsize::new(0));
    let arrived = Arc::new(Notify::new());
    let (tx, rx) = mpsc::channel();
    let responder = HeldTokenResponder {
        calls: Arc::clone(&calls),
        hold_on,
        arrived: Arc::clone(&arrived),
        release: Mutex::new(rx),
        answers,
    };
    let handle = HeldTokenHandle {
        calls,
        arrived,
        release: Some(tx),
    };
    (responder, handle)
}

/// Watches SQLite writer contention and `writer_busy` transaction failures via
/// `coral-db` metrics.
struct Writers {
    metrics: MetricCapture,
    _guard: tracing::subscriber::DefaultGuard,
}

impl Writers {
    fn watch() -> Self {
        let metrics = MetricCapture::default();
        let guard = tracing::subscriber::set_default(metrics.subscriber());
        Self {
            metrics,
            _guard: guard,
        }
    }

    fn waiting(&self) -> f64 {
        self.metrics
            .named("coral.persistence.acquisition.waiters")
            .into_iter()
            .filter(|point| {
                point.attributes.get("operation").map(String::as_str) == Some("begin_write")
            })
            .map(|point| point.value)
            .sum()
    }

    fn refused(&self) -> f64 {
        self.metrics
            .named("coral.persistence.transaction.failures")
            .into_iter()
            .filter(|point| {
                point.attributes.get("failure.code").map(String::as_str) == Some("writer_busy")
            })
            .map(|point| point.value)
            .sum()
    }
}

/// Holds SQLite's write lock while a resumed worker's held `/token` reply
/// arrives, expires `busy_timeout` under paused Tokio time, and asserts that
/// the worker records `writer_busy` once and stops without another write.
async fn force_busy_writer_on_poll(
    h: &Harness,
    clock: &ManualClock,
    resume_at: i64,
    held: &mut HeldTokenHandle,
    expected_calls: usize,
) -> AccountModule {
    let writers = Writers::watch();
    let resumed = accounts_reading(h, clock);
    resumed
        .recover_device_authorizations(UnixNanos::new(resume_at))
        .await
        .unwrap();
    held.arrived_at(expected_calls).await;

    let holder = h.database.begin().await.unwrap();
    held.release();
    wait_until(async || (writers.waiting() >= 1.0).then_some(())).await;

    tokio::time::pause();
    while writers.refused() < 1.0 {
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    tokio::time::resume();
    tokio::task::yield_now().await;
    assert_eq!(writers.refused(), 1.0);
    assert_eq!(writers.waiting(), 0.0);
    holder.rollback().await.unwrap();
    drop(writers);
    resumed
}

/// Wakes a live worker sleeping in `Polling::run` without keeping Tokio time
/// paused while any HTTP request or database query is in flight. Advances in
/// `<= 2s` bursts so no single pause can approach SQLite's 5s busy timeout.
async fn wake_worker_until(total: Duration, mut condition: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    let max_chunk = Duration::from_secs(2);
    loop {
        if condition().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "worker did not advance within EVENTUALLY"
        );
        let mut remaining = total;
        while !remaining.is_zero() {
            let chunk = remaining.min(max_chunk);
            remaining = remaining.saturating_sub(chunk);
            tokio::time::pause();
            tokio::time::advance(chunk).await;
            tokio::time::resume();
        }
        if tokio::time::timeout(Duration::from_millis(10), async {
            loop {
                if condition().await {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .is_ok()
        {
            return;
        }
    }
}

fn mcp_device_values(
    upstream: &OAuthMcp,
    review: &crate::SetupConfigurationReview,
    device_url: String,
) -> ProviderConfiguration {
    let mut values = review
        .confirmed
        .clone()
        .or_else(|| review.document.as_ref().map(|doc| doc.suggested.clone()))
        .unwrap();
    values.authentication = Some(AuthenticationConfiguration::OAuthDeviceCode {
        device_authorization_url: device_url,
        token_url: format!("{}/token", upstream.server.uri()),
        scopes: vec!["read".into(), "write".into()],
        scope_format: OAuthScopeFormat::Space,
        resource: Some(upstream.resource()),
        issuer: Some(upstream.server.uri()),
        client: None,
    });
    values
}

// ============================================================================
// Group A: Device-Code Configuration, Validation & Publication Contracts
// ============================================================================

#[tokio::test]
async fn device_publication_requires_a_client_even_when_everyone_connects_later() {
    let api = DeviceApi::start().await;
    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-client-required").await;
    let scope = workspace.id().clone();
    let ctx = change_context(owner.clone(), 10, '1');
    let setup = h
        .providers
        .prepare_openapi_fixture(&ctx, &scope, api.document("Device"))
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(&owner, &scope, setup.id())
        .await
        .unwrap();
    let mut values = review.document.unwrap().suggested;
    values.authentication = Some(AuthenticationConfiguration::OAuthDeviceCode {
        device_authorization_url: api.device_url(),
        token_url: api.token_url(),
        scopes: Vec::new(),
        scope_format: OAuthScopeFormat::Space,
        resource: None,
        issuer: None,
        client: None,
    });
    let confirmation = h
        .accounts
        .confirm_setup_configuration(&ctx, &scope, setup.id(), review.revision, values, None)
        .await
        .unwrap();
    assert!(confirmation.errors.is_empty(), "{:?}", confirmation.errors);

    let err = h
        .providers
        .publish_workspace_provider(
            &change_context(owner, 20, '2'),
            publication_request(
                &scope,
                setup.id(),
                "device",
                CredentialRoute::Caller,
                "d2000000-0000-4000-8000-000000000001",
            ),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::OAuthClientConfiguration), "{err:?}");
}

#[tokio::test]
async fn device_configuration_reports_all_invalid_fields_together() {
    let api = DeviceApi::start().await;
    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-invalid-fields").await;
    let scope = workspace.id().clone();
    let ctx = change_context(owner.clone(), 10, '1');
    let setup = h
        .providers
        .prepare_setup(
            &ctx,
            &scope,
            crate::ProviderSetupSource::OpenApiDocument(api.document("Device")),
            None,
        )
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(&owner, &scope, setup.id())
        .await
        .unwrap();
    let mut values = review.document.unwrap().suggested;
    values.authentication = Some(AuthenticationConfiguration::OAuthDeviceCode {
        device_authorization_url: "invalid device URL".into(),
        token_url: "invalid token URL".into(),
        scopes: vec!["invalid scope".into()],
        scope_format: OAuthScopeFormat::Space,
        resource: None,
        issuer: None,
        client: Some(OAuthClientPolicy::public(
            OAuthClientBootstrap::Manual,
            "client".into(),
        )),
    });
    let confirmation = h
        .accounts
        .confirm_setup_configuration(&ctx, &scope, setup.id(), review.revision, values, None)
        .await
        .unwrap();
    assert!(!confirmation.configuration_confirmed);
    let fields: BTreeSet<&str> = confirmation
        .errors
        .iter()
        .map(|error| error.field.as_str())
        .collect();
    assert_eq!(
        fields,
        BTreeSet::from([
            "authentication.device_authorization_url",
            "authentication.token_url",
            "authentication.scopes",
            "application",
        ])
    );
}

#[tokio::test]
async fn device_configuration_replay_ignores_inapplicable_pkce() {
    let api = DeviceApi::start().await;
    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-replay-pkce").await;
    let scope = workspace.id().clone();
    let ctx = change_context(owner.clone(), 10, '1');
    let setup = h
        .providers
        .prepare_openapi_fixture(&ctx, &scope, api.document("Device"))
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(&owner, &scope, setup.id())
        .await
        .unwrap();
    let mut values = review.document.unwrap().suggested;
    values.authentication = Some(device_auth(api.device_url(), api.token_url()));
    let app = || {
        SetupOAuthClient::application(
            "https://reef.example/callback".into(),
            OAuthClientConfiguration::new("manual-client".into(), OAuthClientAuthentication::None),
        )
        .unwrap()
    };
    let first = h
        .accounts
        .confirm_setup_configuration(
            &ctx,
            &scope,
            setup.id(),
            review.revision,
            values.clone(),
            Some(app()),
        )
        .await
        .unwrap();
    assert!(first.errors.is_empty(), "{:?}", first.errors);

    let replay = h
        .accounts
        .confirm_setup_configuration(
            &change_context(owner, 11, '2'),
            &scope,
            setup.id(),
            review.revision,
            values,
            Some(app()),
        )
        .await
        .unwrap();
    assert!(replay.errors.is_empty(), "{:?}", replay.errors);
    assert_eq!(replay.revision, first.revision);
    assert_eq!(replay.confirmed, first.confirmed);
}

#[tokio::test]
async fn device_code_configuration_accepts_a_public_application_without_pkce() {
    let api = DeviceApi::start().await;
    Mock::given(method("POST"))
        .and(path("/device"))
        .and(body_string_contains("client_id=manual-client"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "private-device-canary",
            "ABCD-EFGH",
            60,
            1,
        )))
        .expect(1)
        .mount(&api.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains("device_code=private-device-canary"))
        .respond_with(ResponseTemplate::new(200).set_body_json(bearer_token("read")))
        .expect(1)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-public-app").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let (setup, confirmed) = start_and_pause_setup(&h, &owner, &scope, &api, &clock, 10).await;
    let auth = confirmed
        .confirmed
        .as_ref()
        .unwrap()
        .authentication
        .as_ref()
        .unwrap();
    assert_eq!(auth.kind().name(), "oauth_device_code");
    let policy = auth.oauth_client().unwrap();
    assert_eq!(policy.client_id, "manual-client");
    assert_eq!(policy.pkce, OAuthPkcePolicy::Disabled);
    assert!(policy.authorization_parameters.is_empty());

    let resumed = accounts_reading(&h, &clock);
    resumed
        .recover_device_authorizations(UnixNanos::new(10 + SECOND))
        .await
        .unwrap();
    let completed =
        wait_setup_settled(&h, &owner, &scope, setup.id(), UnixNanos::new(10 + SECOND)).await;
    assert!(completed.authorized);
    assert!(
        completed
            .authorization
            .as_ref()
            .unwrap()
            .failure_code
            .is_none()
    );
    assert_eq!(completed.granted_scope, "read");
    wait_no_jobs(&h.database, &scope).await;
    resumed.stop_device_authorizations().await.unwrap();

    let grant_id = completed.provisional_grant_id.unwrap();
    let publication = h
        .providers
        .publish_workspace_provider(
            &change_context(owner.clone(), 20, '3'),
            publication_request(
                &scope,
                setup.id(),
                "device",
                CredentialRoute::Fixed,
                "d3000000-0000-4000-8000-000000000001",
            )
            .with_account_grant(grant_id),
        )
        .await
        .unwrap()
        .skip_search();
    assert_eq!(publication.outcome(), ProviderPublicationOutcome::Succeeded);
    let provider = publication.published_provider().unwrap();
    let secret = credential_for(
        &h,
        &scope,
        provider.id(),
        "device",
        "getData",
        &user_principal(&owner),
        50,
    )
    .await
    .unwrap();
    assert_eq!(
        secret
            .get(coral_credentials::CredentialValues::TOKEN)
            .unwrap()
            .expose(),
        ACCESS
    );
    api.server.verify().await;
}

#[tokio::test]
async fn device_authorization_sends_comma_scopes_as_independent_requested_tokens() {
    let api = DeviceApi::start().await;
    Mock::given(method("POST"))
        .and(path("/device"))
        .and(body_string_contains("scope=read%2Cwrite"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "comma-device-code",
            "COMM-CODE",
            60,
            5,
        )))
        .expect(1)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-comma-scopes").await;
    let scope = workspace.id().clone();
    let ctx = change_context(owner.clone(), 10, '1');
    let setup = h
        .providers
        .prepare_openapi_fixture(&ctx, &scope, api.document("Device"))
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(&owner, &scope, setup.id())
        .await
        .unwrap();
    let mut values = review.document.unwrap().suggested;
    values.authentication = Some(AuthenticationConfiguration::OAuthDeviceCode {
        device_authorization_url: api.device_url(),
        token_url: api.token_url(),
        scopes: vec!["write".into(), "read".into()],
        scope_format: OAuthScopeFormat::Comma,
        resource: None,
        issuer: None,
        client: None,
    });
    let confirmed = h
        .accounts
        .confirm_setup_configuration(
            &ctx,
            &scope,
            setup.id(),
            review.revision,
            values,
            Some(explicit("manual-client")),
        )
        .await
        .unwrap();
    assert!(confirmed.errors.is_empty(), "{:?}", confirmed.errors);

    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let accounts = accounts_reading(&h, &clock);
    let started = accounts
        .start_setup_authorization(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            setup.id(),
            confirmed.revision,
            explicit("manual-client"),
        )
        .await
        .unwrap();
    assert_eq!(
        started.authorization.unwrap().requested_scopes,
        ["read", "write"]
    );
    wait_setup_user_code(&h, &owner, &scope, setup.id(), UnixNanos::new(11)).await;
    accounts.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn device_authorization_with_publication_publishes_without_browser_submission() {
    let api = DeviceApi::start().await;
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "private-device-canary",
            "PUBS-CODE",
            60,
            1,
        )))
        .expect(1)
        .mount(&api.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains("device_code=private-device-canary"))
        .respond_with(ResponseTemplate::new(200).set_body_json(bearer_token("read")))
        .expect(1)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-auto-publish").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let accounts = accounts_reading(&h, &clock);
    let (setup, rev, _) = prepare_device_setup(
        &h,
        &accounts,
        &owner,
        &scope,
        &api,
        Some(explicit("manual-client")),
    )
    .await;

    let publish = SetupPublication::new(
        ManagementRequestId::parse("d4000000-0000-4000-8000-000000000001").unwrap(),
        ProviderNamespace::parse("device").unwrap(),
        CredentialRoute::Caller,
    )
    .unwrap();
    let started = accounts
        .start_setup_authorization(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            setup.id(),
            rev,
            explicit("manual-client").publishing(publish.clone()),
        )
        .await
        .unwrap();
    assert_eq!(started.authorization.unwrap().publish, Some(publish));

    wait_timings(
        &h.database,
        &scope,
        &[Timing {
            interval: Duration::from_secs(1),
            next_poll_at: UnixNanos::new(10 + SECOND),
        }],
    )
    .await;
    accounts.stop_device_authorizations().await.unwrap();

    let resumed = accounts_reading(&h, &clock);
    resumed
        .recover_device_authorizations(UnixNanos::new(10 + SECOND))
        .await
        .unwrap();
    wait_no_jobs(&h.database, &scope).await;
    resumed.stop_device_authorizations().await.unwrap();

    let inspected = h
        .providers
        .inspect_setup(&owner, &scope, setup.id(), UnixNanos::new(10 + 2 * SECOND))
        .await
        .unwrap();
    let publication = inspected.publication.expect("automatic publication");
    assert_eq!(publication.outcome(), ProviderPublicationOutcome::Succeeded);
    let provider = publication.published_provider().unwrap();
    assert_eq!(provider.call_root().as_str(), "coral.providers.device");

    let account = h
        .accounts
        .get_account(
            &change_context(owner, 10 + 2 * SECOND, '3'),
            &scope,
            provider.id(),
            &AccountScope::User,
        )
        .await
        .unwrap()
        .account
        .unwrap();
    assert_eq!(account.state, AccountState::Ready);
    api.server.verify().await;
}

// ============================================================================
// Group B: Polling Protocol, Secret Redaction, Cancellation, Errors & Expiry
// ============================================================================

fn confidential_device_client(client_id: &str, secret: &str) -> SetupOAuthClient {
    SetupOAuthClient::application(
        "https://reef.example/callback".into(),
        OAuthClientConfiguration::new(
            client_id.into(),
            OAuthClientAuthentication::ClientSecretPost {
                secret: Some(Secret::new(secret.into()).unwrap()),
            },
        ),
    )
    .unwrap()
}

#[tokio::test]
async fn device_confidential_client_polls_pending_and_slows_down_without_exposing_secrets() {
    let api = DeviceApi::start().await;
    let polls = Arc::new(AtomicUsize::new(0));
    Mock::given(method("POST"))
        .and(path("/device"))
        .and(body_string_contains("client_secret=device-secret-canary"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "device-private-canary",
            "ABCD-EFGH",
            60,
            1,
        )))
        .expect(1)
        .mount(&api.server)
        .await;
    let counter = Arc::clone(&polls);
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(move |request: &Request| {
            let body = String::from_utf8_lossy(&request.body);
            assert!(
                body.contains("client_secret=device-secret-canary"),
                "{body}"
            );
            assert!(
                !body.contains("code_verifier") && !body.contains("redirect_uri"),
                "{body}"
            );
            match counter.fetch_add(1, Ordering::SeqCst) {
                0 => ResponseTemplate::new(400)
                    .set_body_json(json!({"error": "authorization_pending"})),
                1 => ResponseTemplate::new(400).set_body_json(json!({"error": "slow_down"})),
                _ => ResponseTemplate::new(200).set_body_json(json!({
                    "access_token": ACCESS, "token_type": "Bearer", "scope": "read",
                })),
            }
        })
        .expect(3)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-confidential-poll").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let accounts = accounts_reading(&h, &clock);
    let confidential = confidential_device_client("confidential-client", "device-secret-canary");
    let (setup, rev, _) =
        prepare_device_setup(&h, &accounts, &owner, &scope, &api, Some(confidential)).await;

    let issued = 10_i64;
    accounts
        .start_setup_authorization(
            &change_context(owner.clone(), issued, '2'),
            &scope,
            setup.id(),
            rev,
            explicit("confidential-client"),
        )
        .await
        .unwrap();
    let timing = |secs, at| Timing {
        interval: Duration::from_secs(secs),
        next_poll_at: UnixNanos::new(issued + at * SECOND),
    };
    wait_timings(&h.database, &scope, &[timing(1, 1)]).await;
    assert_eq!(polls.load(Ordering::SeqCst), 0);

    // Same worker polls on pending (1s -> 2s), slow_down (2s -> 8s, +5s), then succeeds at 8s.
    for (advance_secs, expected_polls, expected_timing) in [
        (1, 1, Some(timing(1, 2))),
        (1, 2, Some(timing(6, 8))),
        (6, 3, None),
    ] {
        let span = Duration::from_secs(advance_secs);
        clock.advance(span);
        wake_worker_until(span, async || {
            polls.load(Ordering::SeqCst) >= expected_polls
        })
        .await;
        assert_eq!(polls.load(Ordering::SeqCst), expected_polls);
        if let Some(expected) = expected_timing {
            wait_timings(&h.database, &scope, &[expected]).await;
        }
    }

    let progress = wait_setup_settled(
        &h,
        &owner,
        &scope,
        setup.id(),
        UnixNanos::new(issued + 8 * SECOND),
    )
    .await;
    assert!(progress.authorized);
    let debug = format!("{progress:?}");
    for secret in ["device-secret-canary", "device-private-canary", ACCESS] {
        assert!(!debug.contains(secret), "{secret} leaked in {debug}");
    }
    wait_no_jobs(&h.database, &scope).await;
    accounts.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn canceling_device_setup_discards_a_late_token() {
    let api = DeviceApi::start().await;
    let (responder, mut held) = held_token_answers(
        1,
        vec![ResponseTemplate::new(200).set_body_json(bearer_token("read"))],
    );
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "cancel-device-code",
            "CANC-CODE",
            60,
            1,
        )))
        .expect(1)
        .mount(&api.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(responder)
        .expect(1)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-cancel-late").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let (setup, _) = start_and_pause_setup(&h, &owner, &scope, &api, &clock, 10).await;

    let resumed = accounts_reading(&h, &clock);
    resumed
        .recover_device_authorizations(UnixNanos::new(10 + SECOND))
        .await
        .unwrap();
    held.arrived().await;

    // Cancel while /token is in flight, then release the late 200 token response.
    resumed
        .cancel_setup(
            &change_context(owner.clone(), 10 + 2 * SECOND, '3'),
            &scope,
            setup.id(),
        )
        .await
        .unwrap();
    held.release();
    wait_no_jobs(&h.database, &scope).await;
    resumed.stop_device_authorizations().await.unwrap();

    let progress = h
        .providers
        .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(10 + 3 * SECOND))
        .await
        .unwrap();
    assert!(!progress.authorized);
    assert_eq!(
        progress.authorization.unwrap().state,
        SetupAuthorizationState::Canceled
    );
    api.server.verify().await;
}

#[tokio::test]
async fn a_device_start_that_the_service_refuses_fails_with_a_stored_cause() {
    let api = DeviceApi::start().await;
    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-start-refused").await;
    let scope = workspace.id().clone();
    let cases = [
        ("invalid_client", "oauth_client_configuration"),
        ("authorization_pending", "oauth_request_rejected"),
        ("slow_down", "oauth_request_rejected"),
    ];
    for (idx, (refusal, expected)) in cases.into_iter().enumerate() {
        let device_path = format!("/device-{idx}");
        Mock::given(method("POST"))
            .and(path(device_path.as_str()))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": refusal,
                "error_description": "private-application-canary",
            })))
            .expect(1)
            .mount(&api.server)
            .await;

        let (setup, rev, _) = prepare_device_setup_at(
            &h,
            &h.accounts,
            &owner,
            &scope,
            api.document("Device"),
            (format!("{}{device_path}", api.uri()), api.token_url()),
            Some(explicit("manual-client")),
        )
        .await;
        h.accounts
            .start_setup_authorization(
                &change_context(owner.clone(), 10, '2'),
                &scope,
                setup.id(),
                rev,
                explicit("manual-client"),
            )
            .await
            .unwrap();
        let failed = wait_setup_settled(&h, &owner, &scope, setup.id(), UnixNanos::new(11)).await;
        assert!(!failed.authorized, "{refusal}");
        let auth = failed.authorization.as_ref().unwrap();
        assert_eq!(auth.state, SetupAuthorizationState::Failed, "{refusal}");
        assert_eq!(auth.failure_code.as_deref(), Some(expected), "{refusal}");
        assert!(
            !format!("{failed:?}").contains("private-application-canary"),
            "{refusal} leaked upstream description"
        );
        wait_no_jobs(&h.database, &scope).await;
    }
    h.accounts.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn a_device_token_answer_with_no_usable_token_fails_with_its_cause() {
    let api = DeviceApi::start().await;
    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-token-unusable").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let cases = [
        (
            "access_denied",
            ResponseTemplate::new(400).set_body_json(json!({
                "error": "access_denied",
                "error_description": "private-answer-canary",
            })),
            "oauth_access_denied",
        ),
        (
            "non_bearer_mac",
            ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "private-answer-canary",
                "token_type": "mac",
            })),
            "oauth_token_response_invalid",
        ),
    ];

    for (idx, (label, response, expected)) in cases.into_iter().enumerate() {
        let device_path = format!("/device-{idx}");
        let token_path = format!("/token-{idx}");
        Mock::given(method("POST"))
            .and(path(device_path.as_str()))
            .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
                &api.verify_url(),
                "private-device-canary",
                "FAIL-CODE",
                60,
                1,
            )))
            .expect(1)
            .mount(&api.server)
            .await;
        Mock::given(method("POST"))
            .and(path(token_path.as_str()))
            .respond_with(response)
            .expect(1)
            .mount(&api.server)
            .await;

        let accounts = accounts_reading(&h, &clock);
        let (setup, rev, _) = prepare_device_setup_at(
            &h,
            &accounts,
            &owner,
            &scope,
            api.document("Device"),
            (
                format!("{}{device_path}", api.uri()),
                format!("{}{token_path}", api.uri()),
            ),
            Some(explicit("manual-client")),
        )
        .await;
        accounts
            .start_setup_authorization(
                &change_context(owner.clone(), 10, '2'),
                &scope,
                setup.id(),
                rev,
                explicit("manual-client"),
            )
            .await
            .unwrap();
        wait_timings(
            &h.database,
            &scope,
            &[Timing {
                interval: Duration::from_secs(1),
                next_poll_at: UnixNanos::new(10 + SECOND),
            }],
        )
        .await;
        accounts.stop_device_authorizations().await.unwrap();

        let resumed = accounts_reading(&h, &clock);
        resumed
            .recover_device_authorizations(UnixNanos::new(10 + SECOND))
            .await
            .unwrap();
        let progress =
            wait_setup_settled(&h, &owner, &scope, setup.id(), UnixNanos::new(10 + SECOND)).await;
        assert!(!progress.authorized, "{label}");
        let auth = progress.authorization.as_ref().unwrap();
        assert_eq!(auth.state, SetupAuthorizationState::Failed, "{label}");
        assert_eq!(auth.failure_code.as_deref(), Some(expected), "{label}");
        assert!(auth.user_code.is_none(), "{label} must clear user_code");
        let debug = format!("{progress:?}");
        for canary in ["private-device-canary", "private-answer-canary"] {
            assert!(!debug.contains(canary), "{label} leaked {canary}");
        }
        wait_no_jobs(&h.database, &scope).await;
        resumed.stop_device_authorizations().await.unwrap();
    }
    api.server.verify().await;
}

#[tokio::test]
async fn device_authorization_expires_locally_and_when_the_service_rejects_the_code() {
    for upstream_expiry in [false, true] {
        let api = DeviceApi::start().await;
        let (expires_in, interval, expected_polls, expected_code) = if upstream_expiry {
            (60, 1, 1, Some("oauth_device_expired"))
        } else {
            (1, 2, 0, None)
        };
        Mock::given(method("POST"))
            .and(path("/device"))
            .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
                &api.verify_url(),
                "expiring-device-code",
                "EXPR-CODE",
                expires_in,
                interval,
            )))
            .expect(1)
            .mount(&api.server)
            .await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(
                ResponseTemplate::new(400).set_body_json(json!({"error": "expired_token"})),
            )
            .expect(expected_polls)
            .mount(&api.server)
            .await;

        let h = harness(None).await;
        let (owner, workspace) = workspace_owner(&h, "user:device-expiry").await;
        let scope = workspace.id().clone();
        let clock = ManualClock::starting_at(UnixNanos::new(0));
        let accounts = accounts_reading(&h, &clock);
        let (setup, rev, _) = prepare_device_setup(
            &h,
            &accounts,
            &owner,
            &scope,
            &api,
            Some(explicit("manual-client")),
        )
        .await;

        let issued = 10_i64;
        accounts
            .start_setup_authorization(
                &change_context(owner.clone(), issued, '2'),
                &scope,
                setup.id(),
                rev,
                explicit("manual-client"),
            )
            .await
            .unwrap();
        wait_timings(
            &h.database,
            &scope,
            &[Timing {
                interval: Duration::from_secs(interval),
                next_poll_at: UnixNanos::new(issued + i64::try_from(interval).unwrap() * SECOND),
            }],
        )
        .await;

        let progress = if upstream_expiry {
            accounts.stop_device_authorizations().await.unwrap();
            let resumed = accounts_reading(&h, &clock);
            resumed
                .recover_device_authorizations(UnixNanos::new(issued + SECOND))
                .await
                .unwrap();
            let settled = wait_setup_settled(
                &h,
                &owner,
                &scope,
                setup.id(),
                UnixNanos::new(issued + SECOND),
            )
            .await;
            wait_no_jobs(&h.database, &scope).await;
            resumed.stop_device_authorizations().await.unwrap();
            settled
        } else {
            // Advance live worker clock to local expiry so Polling::run hits
            // Step::Expired without issuing any /token call.
            clock.advance(Duration::from_secs(1));
            wake_worker_until(Duration::from_secs(1), async || {
                stored_timings(&h.database, &scope).await.is_empty()
            })
            .await;
            accounts.stop_device_authorizations().await.unwrap();
            h.providers
                .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(issued + SECOND))
                .await
                .unwrap()
        };
        assert!(!progress.authorized);
        let auth = progress.authorization.as_ref().unwrap();
        assert_eq!(auth.state, SetupAuthorizationState::Expired);
        assert!(auth.user_code.is_none());
        assert_eq!(auth.failure_code.as_deref(), expected_code);
        api.server.verify().await;
    }
}

#[tokio::test]
async fn malformed_device_instructions_fail_before_any_token_request() {
    let api = DeviceApi::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(bearer_token("read")))
        .expect(0)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-malformed").await;
    let scope = workspace.id().clone();
    let verify = api.verify_url();
    let cases: [(&str, Value); 7] = [
        (
            "empty_device_code",
            device_grant(&verify, "", "ABCD-EFGH", 60, 1),
        ),
        (
            "control_char_user_code",
            device_grant(&verify, "private-device-canary", "ABCD\nEFGH", 60, 1),
        ),
        (
            "javascript_verification_uri",
            device_grant(
                "javascript:private-uri-canary",
                "private-device-canary",
                "ABCD-EFGH",
                60,
                1,
            ),
        ),
        (
            "zero_expires_in",
            device_grant(&verify, "private-device-canary", "ABCD-EFGH", 0, 1),
        ),
        (
            "overflow_expires_in",
            device_grant(&verify, "private-device-canary", "ABCD-EFGH", u64::MAX, 1),
        ),
        (
            "zero_interval",
            device_grant(&verify, "private-device-canary", "ABCD-EFGH", 60, 0),
        ),
        (
            "excessive_interval",
            device_grant(&verify, "private-device-canary", "ABCD-EFGH", 60, 3601),
        ),
    ];

    for (idx, (label, payload)) in cases.into_iter().enumerate() {
        let device_path = format!("/device-{idx}");
        Mock::given(method("POST"))
            .and(path(device_path.as_str()))
            .respond_with(ResponseTemplate::new(200).set_body_json(payload))
            .expect(1)
            .mount(&api.server)
            .await;

        let (setup, rev, _) = prepare_device_setup_at(
            &h,
            &h.accounts,
            &owner,
            &scope,
            api.document("Device"),
            (format!("{}{device_path}", api.uri()), api.token_url()),
            Some(explicit("manual-client")),
        )
        .await;
        h.accounts
            .start_setup_authorization(
                &change_context(owner.clone(), 10, '2'),
                &scope,
                setup.id(),
                rev,
                explicit("manual-client"),
            )
            .await
            .unwrap();
        let progress = wait_setup_settled(&h, &owner, &scope, setup.id(), UnixNanos::new(11)).await;
        assert!(!progress.authorized, "{label}");
        let auth = progress.authorization.as_ref().unwrap();
        assert_eq!(auth.state, SetupAuthorizationState::Failed, "{label}");
        assert_eq!(
            auth.failure_code.as_deref(),
            Some("oauth_token_response_invalid"),
            "{label}"
        );
        assert!(auth.user_code.is_none(), "{label} must clear user_code");
        let debug = format!("{progress:?}");
        for canary in ["private-device-canary", "private-uri-canary"] {
            assert!(!debug.contains(canary), "{label} leaked {canary}");
        }
        wait_no_jobs(&h.database, &scope).await;
    }
    h.accounts.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

// ============================================================================
// Group C: Account Reconnection, Restart Replay & Busy-Writer Durability
// ============================================================================

#[tokio::test]
async fn expired_account_device_poll_preserves_oauth_device_expired_failure_code() {
    let api = DeviceApi::start().await;
    let token_calls = Arc::new(AtomicUsize::new(0));
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "account-device-code",
            "ACCT-CODE",
            60,
            1,
        )))
        .expect(2)
        .mount(&api.server)
        .await;
    let calls = Arc::clone(&token_calls);
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(move |_request: &Request| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                ResponseTemplate::new(200).set_body_json(bearer_token("read"))
            } else {
                ResponseTemplate::new(400).set_body_json(json!({"error": "expired_token"}))
            }
        })
        .expect(2)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-reconnect-expired").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let (provider, account) = published_device_provider(&h, &owner, &scope, &api, &clock).await;

    let reconnect_at = 100_i64;
    let accounts = accounts_reading(&h, &clock);
    let pending = accounts
        .start_reconnect(
            &change_context(owner.clone(), reconnect_at, '5'),
            &scope,
            &provider,
            account,
            authorization_request(),
            None,
        )
        .await
        .unwrap();
    wait_timings(
        &h.database,
        &scope,
        &[Timing {
            interval: Duration::from_secs(1),
            next_poll_at: UnixNanos::new(reconnect_at + SECOND),
        }],
    )
    .await;
    accounts.stop_device_authorizations().await.unwrap();

    let resumed = accounts_reading(&h, &clock);
    resumed
        .recover_device_authorizations(UnixNanos::new(reconnect_at + SECOND))
        .await
        .unwrap();
    let settled = wait_account_settled(
        &h,
        &resumed,
        &owner,
        &scope,
        pending.id,
        reconnect_at + SECOND,
    )
    .await;
    assert_eq!(settled.state, AuthorizationState::Expired);
    assert_eq!(settled.failure_code(), Some("oauth_device_expired"));
    wait_no_jobs(&h.database, &scope).await;
    resumed.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn device_reconnect_replays_the_same_authorization_across_a_restart() {
    let api = DeviceApi::start().await;
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "replay-device-code",
            "RPLY-CODE",
            60,
            1,
        )))
        .expect(2)
        .mount(&api.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(bearer_token("read")))
        .expect(2)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-reconnect-replay").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let (provider, account) = published_device_provider(&h, &owner, &scope, &api, &clock).await;

    let reconnect_at = 100_i64;
    let request_id = authorization_request();
    let accounts = accounts_reading(&h, &clock);
    let pending = accounts
        .start_reconnect(
            &change_context(owner.clone(), reconnect_at, '5'),
            &scope,
            &provider,
            account,
            request_id.clone(),
            None,
        )
        .await
        .unwrap();
    let shown = wait_account_user_code(&accounts, &owner, &scope, pending.id, reconnect_at).await;
    assert_eq!(shown.user_code.as_deref(), Some("RPLY-CODE"));
    accounts.stop_device_authorizations().await.unwrap();

    let restarted = accounts_reading(&h, &clock);
    restarted
        .recover_device_authorizations(UnixNanos::new(reconnect_at + SECOND))
        .await
        .unwrap();
    let replay = restarted
        .start_reconnect(
            &change_context(owner.clone(), reconnect_at + SECOND, '6'),
            &scope,
            &provider,
            account,
            request_id,
            None,
        )
        .await
        .unwrap();
    assert_eq!(pending.id, replay.id);

    let settled = wait_account_settled(
        &h,
        &restarted,
        &owner,
        &scope,
        pending.id,
        reconnect_at + SECOND,
    )
    .await;
    assert_eq!(settled.state, AuthorizationState::Succeeded);
    assert_eq!(settled.failure_code(), None);
    assert_eq!(settled.account_id, Some(account));
    wait_no_jobs(&h.database, &scope).await;
    restarted.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn a_busy_writer_during_a_device_poll_leaves_the_reconnection_to_recovery() {
    coral_test_support::database_only!(Sqlite);
    let api = DeviceApi::start().await;
    let (responder, mut held) = held_token_answers(
        2,
        vec![
            ResponseTemplate::new(200).set_body_json(bearer_token("read")),
            ResponseTemplate::new(400).set_body_json(json!({"error": "authorization_pending"})),
            ResponseTemplate::new(200).set_body_json(bearer_token("read")),
        ],
    );
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "busy-reconnect-code",
            "BUSY-ACCT",
            120,
            1,
        )))
        .expect(2)
        .mount(&api.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(responder)
        .expect(3)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-busy-reconnect").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let (provider, account) = published_device_provider(&h, &owner, &scope, &api, &clock).await;

    let reconnect_at = 100_i64;
    let accounts = accounts_reading(&h, &clock);
    let pending = accounts
        .start_reconnect(
            &change_context(owner.clone(), reconnect_at, '5'),
            &scope,
            &provider,
            account,
            authorization_request(),
            None,
        )
        .await
        .unwrap();
    wait_timings(
        &h.database,
        &scope,
        &[Timing {
            interval: Duration::from_secs(1),
            next_poll_at: UnixNanos::new(reconnect_at + SECOND),
        }],
    )
    .await;
    accounts.stop_device_authorizations().await.unwrap();

    let resumed = force_busy_writer_on_poll(&h, &clock, reconnect_at + SECOND, &mut held, 2).await;

    let still_pending = h
        .accounts
        .get_authorization(
            &change_context(owner.clone(), reconnect_at + 2 * SECOND, '6'),
            &scope,
            pending.id,
        )
        .await
        .unwrap();
    assert_eq!(
        (still_pending.state, still_pending.failure_code()),
        (AuthorizationState::Pending, None)
    );
    assert_eq!(held.calls(), 2);

    // After the abandoned worker's lease lapses, recovery finishes the reconnect.
    let recovered = accounts_reading(&h, &clock);
    recovered
        .recover_device_authorizations(UnixNanos::new(reconnect_at + 60 * SECOND))
        .await
        .unwrap();
    let settled = wait_account_settled(
        &h,
        &recovered,
        &owner,
        &scope,
        pending.id,
        reconnect_at + 60 * SECOND,
    )
    .await;
    assert_eq!(settled.state, AuthorizationState::Succeeded);
    assert_eq!(settled.account_id, Some(account));
    assert_eq!(held.calls(), 3);
    wait_no_jobs(&h.database, &scope).await;
    resumed.stop_device_authorizations().await.unwrap();
    recovered.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn a_busy_writer_during_a_device_poll_leaves_the_setup_authorization_to_recovery() {
    coral_test_support::database_only!(Sqlite);
    let api = DeviceApi::start().await;
    let (responder, mut held) = held_token_answers(
        1,
        vec![
            ResponseTemplate::new(400).set_body_json(json!({"error": "authorization_pending"})),
            ResponseTemplate::new(200).set_body_json(bearer_token("read")),
        ],
    );
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "busy-setup-code",
            "BUSY-SETP",
            120,
            1,
        )))
        .expect(1)
        .mount(&api.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(responder)
        .expect(2)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-busy-setup").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let issued = 10_i64;
    let (setup, _) = start_and_pause_setup(&h, &owner, &scope, &api, &clock, issued).await;
    let resumed = force_busy_writer_on_poll(&h, &clock, issued + SECOND, &mut held, 1).await;

    let still_pending = h
        .providers
        .setup_authentication(
            &owner,
            &scope,
            setup.id(),
            UnixNanos::new(issued + 2 * SECOND),
        )
        .await
        .unwrap();
    let auth = still_pending.authorization.as_ref().unwrap();
    assert_eq!(
        (auth.state, auth.failure_code.as_deref()),
        (SetupAuthorizationState::Pending, None)
    );
    assert_eq!(held.calls(), 1);

    let recovered = accounts_reading(&h, &clock);
    recovered
        .recover_device_authorizations(UnixNanos::new(issued + 60 * SECOND))
        .await
        .unwrap();
    let completed = wait_setup_settled(
        &h,
        &owner,
        &scope,
        setup.id(),
        UnixNanos::new(issued + 60 * SECOND),
    )
    .await;
    assert!(completed.authorized);
    assert!(
        completed
            .authorization
            .as_ref()
            .unwrap()
            .failure_code
            .is_none()
    );
    assert_eq!(held.calls(), 2);
    wait_no_jobs(&h.database, &scope).await;
    resumed.stop_device_authorizations().await.unwrap();
    recovered.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

// ============================================================================
// Group D: Recovery Scheduling, Cooldown, Authority, Lease, Pagination & Faults
// ============================================================================

#[tokio::test]
async fn device_recovery_keeps_the_code_and_slow_down_schedule_with_one_poller() {
    let api = DeviceApi::start().await;
    let polls = Arc::new(AtomicUsize::new(0));
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "recover-code",
            "KEEP-CODE",
            120,
            1,
        )))
        .expect(1)
        .mount(&api.server)
        .await;
    let counter = Arc::clone(&polls);
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(
            move |_request: &Request| match counter.fetch_add(1, Ordering::SeqCst) {
                0 => ResponseTemplate::new(400).set_body_json(json!({"error": "slow_down"})),
                1 => ResponseTemplate::new(400)
                    .set_body_json(json!({"error": "authorization_pending"})),
                _ => ResponseTemplate::new(200).set_body_json(bearer_token("read")),
            },
        )
        .expect(3)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-recovery-slowdown").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let issued = 10_i64;
    let (setup, _) = start_and_pause_setup(&h, &owner, &scope, &api, &clock, issued).await;

    // 1st poll gets slow_down -> interval becomes 6s, next_poll_at = issued + 7s.
    let timing = |secs, at| Timing {
        interval: Duration::from_secs(secs),
        next_poll_at: UnixNanos::new(issued + at * SECOND),
    };
    let first = accounts_reading(&h, &clock);
    first
        .recover_device_authorizations(UnixNanos::new(issued + SECOND))
        .await
        .unwrap();
    wait_timings(&h.database, &scope, &[timing(6, 7)]).await;
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    first.stop_device_authorizations().await.unwrap();

    // Two competing servers race recovery at issued + 7s; only one claims and polls,
    // retaining the 6s slow_down interval and keeping the original user_code.
    let server_a = accounts_reading(&h, &clock);
    let server_b = accounts_reading(&h, &clock);
    let at_seven = UnixNanos::new(issued + 7 * SECOND);
    let (res_a, res_b) = tokio::join!(
        server_a.recover_device_authorizations(at_seven),
        server_b.recover_device_authorizations(at_seven),
    );
    res_a.unwrap();
    res_b.unwrap();
    wait_timings(&h.database, &scope, &[timing(6, 13)]).await;
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    let shown = h
        .providers
        .setup_authentication(&owner, &scope, setup.id(), at_seven)
        .await
        .unwrap();
    assert_eq!(
        shown.authorization.unwrap().user_code.as_deref(),
        Some("KEEP-CODE")
    );
    server_a.stop_device_authorizations().await.unwrap();
    server_b.stop_device_authorizations().await.unwrap();

    // 3rd poll at issued + 13s authorizes the setup.
    let server_c = accounts_reading(&h, &clock);
    let at_thirteen = UnixNanos::new(issued + 13 * SECOND);
    server_c
        .recover_device_authorizations(at_thirteen)
        .await
        .unwrap();
    let completed = wait_setup_settled(&h, &owner, &scope, setup.id(), at_thirteen).await;
    assert!(completed.authorized);
    assert_eq!(polls.load(Ordering::SeqCst), 3);
    wait_no_jobs(&h.database, &scope).await;
    server_c.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn recovery_does_not_repeat_an_interrupted_token_request_immediately() {
    let api = DeviceApi::start().await;
    let (responder, mut held) = held_token_answers(
        1,
        vec![
            ResponseTemplate::new(400).set_body_json(json!({"error": "authorization_pending"})),
            ResponseTemplate::new(200).set_body_json(bearer_token("read")),
        ],
    );
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "cooldown-device-code",
            "COOL-CODE",
            120,
            1,
        )))
        .expect(1)
        .mount(&api.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(responder)
        .expect(2)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-interrupted-cooldown").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let issued = 10_i64;
    let (setup, _) = start_and_pause_setup(&h, &owner, &scope, &api, &clock, issued).await;

    // Resume at polled_at: 1st token request leaves Coral with conservative
    // pre-request timing (interval=6s, next_poll_at = polled_at + 36s).
    let polled_at = issued + SECOND;
    let interrupted = accounts_reading(&h, &clock);
    interrupted
        .recover_device_authorizations(UnixNanos::new(polled_at))
        .await
        .unwrap();
    held.arrived_at(1).await;
    assert_eq!(
        stored_timings(&h.database, &scope).await,
        [Timing {
            interval: Duration::from_secs(6),
            next_poll_at: UnixNanos::new(polled_at + 36 * SECOND),
        }]
    );
    interrupted.stop_device_authorizations().await.unwrap();
    held.release();

    // Recovery 1s later must respect the 36s cooldown and NOT poll again.
    let early_at = polled_at + SECOND;
    let early = accounts_reading(&h, &clock);
    early
        .recover_device_authorizations(UnixNanos::new(early_at))
        .await
        .unwrap();
    wait_until(async || {
        (job_leases(&h.database, &scope).await == [early_at + LEASE_NANOS]).then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(held.calls(), 1);
    early.stop_device_authorizations().await.unwrap();

    // Recovery at polled_at + 36s polls immediately.
    let due_at = polled_at + 36 * SECOND;
    let due = accounts_reading(&h, &clock);
    due.recover_device_authorizations(UnixNanos::new(due_at))
        .await
        .unwrap();
    let completed =
        wait_setup_settled(&h, &owner, &scope, setup.id(), UnixNanos::new(due_at)).await;
    assert!(completed.authorized);
    assert_eq!(held.calls(), 2);
    wait_no_jobs(&h.database, &scope).await;
    due.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn recovery_never_completes_for_an_initiator_who_lost_organization_access() {
    let api = DeviceApi::start().await;
    let polls = Arc::new(AtomicUsize::new(0));
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "gone-user-code",
            "GONE-USER",
            600,
            50,
        )))
        .expect(1)
        .mount(&api.server)
        .await;
    let counter = Arc::clone(&polls);
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(move |_request: &Request| {
            counter.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(200).set_body_json(bearer_token("read"))
        })
        .expect(1)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-lost-access").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let accounts = accounts_reading(&h, &clock);
    let (setup, rev, _) = prepare_device_setup(
        &h,
        &accounts,
        &owner,
        &scope,
        &api,
        Some(explicit("manual-client")),
    )
    .await;

    accounts
        .start_setup_authorization(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            setup.id(),
            rev,
            explicit("manual-client"),
        )
        .await
        .unwrap();
    let shown = wait_setup_user_code(&h, &owner, &scope, setup.id(), UnixNanos::new(11)).await;
    assert_eq!(
        shown.authorization.unwrap().user_code.as_deref(),
        Some("GONE-USER")
    );
    accounts.stop_device_authorizations().await.unwrap();

    // Disable initiator, run recovery past the 50s interval, and wait for the
    // spawned worker to hit PermissionDenied and stop cleanly without polling.
    coral_test_support::set_upstream_disabled(&h.database, owner.user_id(), true).await;
    let logs = ExportCapture::default();
    let guard = tracing::subscriber::set_default(logs.log_subscriber());
    let while_disabled = accounts_reading(&h, &clock);
    while_disabled
        .recover_device_authorizations(UnixNanos::new(60 * SECOND))
        .await
        .unwrap();
    wait_until(async || {
        (!logs
            .log_records_with("a device sign-in worker failed to record the sign-in's result")
            .is_empty())
        .then_some(())
    })
    .await;
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    drop(guard);

    // Re-enable initiator: nothing was sealed while disabled.
    coral_test_support::set_upstream_disabled(&h.database, owner.user_id(), false).await;
    let inspected = h
        .providers
        .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(60 * SECOND))
        .await
        .unwrap();
    assert!(!inspected.authorized);
    assert_eq!(
        inspected.authorization.unwrap().state,
        SetupAuthorizationState::Pending
    );

    // Control: once the abandoned lease lapses at 110s, recovery completes.
    let restored = accounts_reading(&h, &clock);
    restored
        .recover_device_authorizations(UnixNanos::new(110 * SECOND))
        .await
        .unwrap();
    let completed =
        wait_setup_settled(&h, &owner, &scope, setup.id(), UnixNanos::new(110 * SECOND)).await;
    assert!(completed.authorized);
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    wait_no_jobs(&h.database, &scope).await;
    while_disabled.stop_device_authorizations().await.unwrap();
    restored.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn recovery_waits_for_an_abandoned_lease_and_keeps_the_original_deadline() {
    let api = DeviceApi::start().await;
    let polls = Arc::new(AtomicUsize::new(0));
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "abandoned-lease-code",
            "SAME-CODE",
            600,
            50,
        )))
        .expect(1)
        .mount(&api.server)
        .await;
    let counter = Arc::clone(&polls);
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(move |_request: &Request| {
            counter.fetch_add(1, Ordering::SeqCst);
            ResponseTemplate::new(200).set_body_json(bearer_token("read"))
        })
        .expect(1)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-abandoned-lease").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let accounts = accounts_reading(&h, &clock);
    let (setup, rev, _) = prepare_device_setup(
        &h,
        &accounts,
        &owner,
        &scope,
        &api,
        Some(explicit("manual-client")),
    )
    .await;

    accounts
        .start_setup_authorization(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            setup.id(),
            rev,
            explicit("manual-client"),
        )
        .await
        .unwrap();
    let before = wait_setup_user_code(&h, &owner, &scope, setup.id(), UnixNanos::new(11)).await;
    let before_auth = before.authorization.unwrap();
    assert_eq!(before_auth.user_code.as_deref(), Some("SAME-CODE"));
    let deadline = before_auth.expires_at;

    // Simulate a crash leaving the lease row behind and pin lease_until = 10 + LEASE.
    accounts.abort_device_authorizations();
    let pinned_lease = UnixNanos::new(10).saturating_add(LEASE).get();
    let pinned = h
        .fixture
        .execute_fixture_sql(&format!(
            "UPDATE provider_device_jobs SET lease_until = {pinned_lease} WHERE workspace_id = '{scope}'"
        ))
        .await
        .unwrap();
    assert_eq!(pinned, 1);

    // Recovery before lease end must not reclaim the job.
    let early = accounts_reading(&h, &clock);
    early
        .recover_device_authorizations(UnixNanos::new(20 * SECOND + 10))
        .await
        .unwrap();
    assert_eq!(job_leases(&h.database, &scope).await, [pinned_lease]);
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    let mid = h
        .providers
        .setup_authentication(&owner, &scope, setup.id(), UnixNanos::new(20 * SECOND + 10))
        .await
        .unwrap();
    assert!(!mid.authorized);
    assert_eq!(mid.authorization.unwrap().expires_at, deadline);

    // Recovery past both the 45s lease and 50s interval completes and preserves deadline.
    let after = accounts_reading(&h, &clock);
    after
        .recover_device_authorizations(UnixNanos::new(60 * SECOND))
        .await
        .unwrap();
    let completed =
        wait_setup_settled(&h, &owner, &scope, setup.id(), UnixNanos::new(60 * SECOND)).await;
    assert!(completed.authorized);
    assert_eq!(completed.authorization.unwrap().expires_at, deadline);
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    wait_no_jobs(&h.database, &scope).await;
    early.stop_device_authorizations().await.unwrap();
    after.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn recovery_resumes_a_sign_in_behind_pages_of_jobs_that_do_not_decode() {
    let api = DeviceApi::start().await;
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "healthy-behind-pages",
            "GOOD-CODE",
            600,
            50,
        )))
        .expect(1)
        .mount(&api.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(bearer_token("read")))
        .expect(1)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-corrupt-pages").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));

    let first_pass = 60 * SECOND;
    let deferred = first_pass + LEASE_NANOS;
    let mut rows = Vec::with_capacity(usize::try_from(RECOVERY_PAGE * 2).unwrap());
    for i in 0..RECOVERY_PAGE {
        rows.push(format!(
            "('z-corrupt-{i:03}', '{scope}', '{}', 'corrupt', NULL, 5, 0, 0)",
            owner.user_id()
        ));
        rows.push(format!(
            "('00000000-0000-4000-8000-{i:012}', '{scope}', '{}', 'corrupt', NULL, 5, 0, {})",
            owner.user_id(),
            deferred + 1
        ));
    }
    let insert_sql = format!(
        "INSERT INTO provider_device_jobs (id, workspace_id, actor_user_id, trace_id, setup_id, interval_seconds, next_poll_at, lease_until) VALUES {}",
        rows.join(", ")
    );
    let inserted = h.fixture.execute_fixture_sql(&insert_sql).await.unwrap();
    assert_eq!(inserted, RECOVERY_PAGE * 2);

    // First pass defers all RECOVERY_PAGE rows in first_page to `deferred`.
    let pass_one = accounts_reading(&h, &clock);
    pass_one
        .recover_device_authorizations(UnixNanos::new(first_pass))
        .await
        .unwrap();

    // Start a real device sign-in and pin its lease to `deferred`, so ordering by
    // (lease_until, id) places its UUID ahead of `z-corrupt-*` (same lease) and
    // ahead of `00000000-...` (lease `deferred + 1`).
    let accounts = accounts_reading(&h, &clock);
    let (setup, rev, _) = prepare_device_setup(
        &h,
        &accounts,
        &owner,
        &scope,
        &api,
        Some(explicit("manual-client")),
    )
    .await;
    accounts
        .start_setup_authorization(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            setup.id(),
            rev,
            explicit("manual-client"),
        )
        .await
        .unwrap();
    let shown = wait_setup_user_code(&h, &owner, &scope, setup.id(), UnixNanos::new(11)).await;
    assert_eq!(
        shown.authorization.unwrap().user_code.as_deref(),
        Some("GOOD-CODE")
    );
    accounts.stop_device_authorizations().await.unwrap();

    let pinned = h
        .fixture
        .execute_fixture_sql(&format!(
            "UPDATE provider_device_jobs SET lease_until = {deferred} WHERE workspace_id = '{scope}' AND trace_id != 'corrupt'"
        ))
        .await
        .unwrap();
    assert_eq!(pinned, 1);

    let pass_two = accounts_reading(&h, &clock);
    let after = UnixNanos::new(deferred + 5 * SECOND);
    pass_two.recover_device_authorizations(after).await.unwrap();
    let completed = wait_setup_settled(&h, &owner, &scope, setup.id(), after).await;
    assert!(completed.authorized);
    pass_one.stop_device_authorizations().await.unwrap();
    pass_two.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn recovery_goes_on_to_the_next_job_when_a_failed_job_cannot_be_moved() {
    let api = DeviceApi::start().await;
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "healthy-after-unmovable",
            "NEXT-CODE",
            600,
            50,
        )))
        .expect(1)
        .mount(&api.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(bearer_token("read")))
        .expect(1)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-unmovable-job").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let accounts = accounts_reading(&h, &clock);
    let (setup, rev, _) = prepare_device_setup(
        &h,
        &accounts,
        &owner,
        &scope,
        &api,
        Some(explicit("manual-client")),
    )
    .await;
    accounts
        .start_setup_authorization(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            setup.id(),
            rev,
            explicit("manual-client"),
        )
        .await
        .unwrap();
    let shown = wait_setup_user_code(&h, &owner, &scope, setup.id(), UnixNanos::new(11)).await;
    assert_eq!(
        shown.authorization.unwrap().user_code.as_deref(),
        Some("NEXT-CODE")
    );
    accounts.stop_device_authorizations().await.unwrap();

    let pass = 60 * SECOND;
    let deferred = pass + LEASE_NANOS;
    let insert_sql = format!(
        "INSERT INTO provider_device_jobs (id, workspace_id, actor_user_id, trace_id, setup_id, interval_seconds, next_poll_at, lease_until) \
         VALUES ('unmovable', '{scope}', '{}', 'corrupt', NULL, 5, 0, -1), \
                ('in-the-way', '{scope}', '{}', 'corrupt', NULL, 5, 0, {deferred})",
        owner.user_id(),
        owner.user_id(),
    );
    assert_eq!(h.fixture.execute_fixture_sql(&insert_sql).await.unwrap(), 2);
    h.fixture
        .execute_fixture_sql(
            "CREATE UNIQUE INDEX refuse_the_move ON provider_device_jobs (lease_until) WHERE trace_id = 'corrupt'",
        )
        .await
        .unwrap();

    let logs = ExportCapture::default();
    let guard = tracing::subscriber::set_default(logs.log_subscriber());
    let recovered = accounts_reading(&h, &clock);
    recovered
        .recover_device_authorizations(UnixNanos::new(pass))
        .await
        .unwrap();
    let records = logs.log_records_with("failed to move a device sign-in job");
    assert_eq!(records.len(), 1, "{records:?}");
    let record = records.first().unwrap();
    assert!(record.contains("\"error.type\""), "{record}");
    assert!(record.contains("\"database\""), "{record}");
    assert!(record.contains(&scope.to_string()), "{record}");
    drop(guard);

    let completed = wait_setup_settled(&h, &owner, &scope, setup.id(), UnixNanos::new(pass)).await;
    assert!(completed.authorized);
    recovered.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[derive(Clone, Copy)]
enum ReconnectFault {
    CorruptAuthorization,
    MissingAuthorityTable,
}

impl ReconnectFault {
    fn sql_and_code(
        self,
        auth: AuthorizationId,
        provider: &ProviderId,
    ) -> (String, String, &'static str) {
        match self {
            Self::CorruptAuthorization => (
                format!("UPDATE provider_account_authorizations SET provider_id = 'corrupt' WHERE id = '{auth}'"),
                format!("UPDATE provider_account_authorizations SET provider_id = '{provider}' WHERE id = '{auth}'"),
                "corrupt_data",
            ),
            Self::MissingAuthorityTable => (
                "ALTER TABLE organization_authority_records RENAME TO organization_authority_records_away".to_owned(),
                "ALTER TABLE organization_authority_records_away RENAME TO organization_authority_records".to_owned(),
                "workspace",
            ),
        }
    }
}

async fn assert_reconnect_recovery_retries_after_fault(fault: ReconnectFault) {
    let api = DeviceApi::start().await;
    let (responder, mut held) = held_token_answers(
        2,
        vec![
            ResponseTemplate::new(200).set_body_json(bearer_token("read")),
            ResponseTemplate::new(400).set_body_json(json!({"error": "authorization_pending"})),
            ResponseTemplate::new(200).set_body_json(bearer_token("read")),
        ],
    );
    Mock::given(method("POST"))
        .and(path("/device"))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &api.verify_url(),
            "fault-reconnect-code",
            "FALT-CODE",
            600,
            1,
        )))
        .expect(2)
        .mount(&api.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(responder)
        .expect(3)
        .mount(&api.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:device-fault-retry").await;
    let scope = workspace.id().clone();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let (provider, account) = published_device_provider(&h, &owner, &scope, &api, &clock).await;

    let reconnect_at = 100_i64;
    let pending =
        start_and_pause_reconnect(&h, &owner, &scope, &provider, account, &clock, reconnect_at)
            .await;

    // Interrupt while the reconnect's 1st /token poll (overall 2nd) is in flight.
    let interrupted = accounts_reading(&h, &clock);
    interrupted
        .recover_device_authorizations(UnixNanos::new(reconnect_at + SECOND))
        .await
        .unwrap();
    held.arrived_at(2).await;
    interrupted.stop_device_authorizations().await.unwrap();
    held.release();

    let (break_sql, repair_sql, expected_code) = fault.sql_and_code(pending.id, &provider);
    h.fixture.execute_fixture_sql(&break_sql).await.unwrap();

    let logs = ExportCapture::default();
    let guard = tracing::subscriber::set_default(logs.log_subscriber());
    let recover = accounts_reading(&h, &clock);
    let first_pass = 20 * SECOND;
    for (at, expected_warnings) in [
        (first_pass, 1),
        (first_pass + LEASE_NANOS - 1, 1),
        (first_pass + LEASE_NANOS, 2),
    ] {
        recover
            .recover_device_authorizations(UnixNanos::new(at))
            .await
            .unwrap();
        let warnings = logs.log_records_with("failed to recover a device sign-in job");
        assert_eq!(
            warnings.len(),
            expected_warnings,
            "{expected_code}: {warnings:?}"
        );
        for record in &warnings {
            assert!(record.contains("\"error.type\""), "{record}");
            assert!(record.contains(expected_code), "{record}");
            assert!(record.contains(&scope.to_string()), "{record}");
        }
    }
    drop(guard);

    h.fixture.execute_fixture_sql(&repair_sql).await.unwrap();
    let repaired_at = first_pass + 2 * LEASE_NANOS;
    recover
        .recover_device_authorizations(UnixNanos::new(repaired_at))
        .await
        .unwrap();
    let settled = wait_account_settled(&h, &recover, &owner, &scope, pending.id, repaired_at).await;
    assert_eq!(
        settled.state,
        AuthorizationState::Succeeded,
        "{expected_code}"
    );
    assert_eq!(settled.account_id, Some(account), "{expected_code}");
    assert_eq!(held.calls(), 3, "{expected_code}");
    wait_no_jobs(&h.database, &scope).await;
    recover.stop_device_authorizations().await.unwrap();
    api.server.verify().await;
}

#[tokio::test]
async fn recovery_passes_over_a_reconnection_that_fails_and_tries_it_again_after_each_lease() {
    for fault in [
        ReconnectFault::CorruptAuthorization,
        ReconnectFault::MissingAuthorityTable,
    ] {
        assert_reconnect_recovery_retries_after_fault(fault).await;
    }
}

// ============================================================================
// Group E: MCP Device-Code Discovery, Endpoint Pinning & Resource Indicator
// ============================================================================

#[tokio::test]
async fn mcp_offers_device_code_only_when_discovered() {
    let run_case = |advertised: bool| async move {
        let upstream = OAuthMcp::start().await;
        upstream.knobs.device.store(advertised, Ordering::SeqCst);
        let h = harness(None).await;
        let (owner, workspace) =
            workspace_owner(&h, &format!("user:mcp-device-offered-{advertised}")).await;
        let scope = workspace.id().clone();
        let ctx = change_context(owner.clone(), 10, '1');
        let setup = h
            .accounts
            .prepare_remote_fixture(
                &ctx,
                &scope,
                crate::tests::mcp_url(upstream.mcp_url()),
                None,
            )
            .await
            .unwrap();
        let review = h
            .providers
            .review_setup_configuration(&owner, &scope, setup.id())
            .await
            .unwrap();
        assert_eq!(
            review
                .authentication_methods
                .contains(&AuthenticationKind::OAuthDeviceCode),
            advertised
        );

        let values = mcp_device_values(
            &upstream,
            &review,
            format!("{}/device", upstream.server.uri()),
        );
        let confirmed = h
            .accounts
            .confirm_setup_configuration(
                &ctx,
                &scope,
                setup.id(),
                review.revision,
                values,
                Some(explicit("manual-client")),
            )
            .await
            .unwrap();
        assert_eq!(
            confirmed.errors.is_empty(),
            advertised,
            "{:?}",
            confirmed.errors
        );
        if advertised {
            let auth = confirmed
                .confirmed
                .as_ref()
                .unwrap()
                .authentication
                .as_ref()
                .unwrap();
            assert_eq!(auth.kind(), AuthenticationKind::OAuthDeviceCode);
            assert_eq!(auth.oauth_client().unwrap().pkce, OAuthPkcePolicy::Disabled);
        }
    };
    tokio::join!(run_case(false), run_case(true));
}

#[tokio::test]
async fn mcp_device_code_pins_the_discovered_endpoints() {
    let upstream = OAuthMcp::start().await;
    upstream.knobs.device.store(true, Ordering::SeqCst);
    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:mcp-device-pins").await;
    let scope = workspace.id().clone();
    let ctx = change_context(owner.clone(), 10, '1');
    let setup = h
        .providers
        .prepare_setup(
            &ctx,
            &scope,
            crate::tests::mcp_url(upstream.mcp_url()),
            None,
        )
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(&owner, &scope, setup.id())
        .await
        .unwrap();
    let values = mcp_device_values(&upstream, &review, "https://other.example/device".into());
    let confirmed = h
        .accounts
        .confirm_setup_configuration(
            &ctx,
            &scope,
            setup.id(),
            review.revision,
            values,
            Some(explicit("manual-client")),
        )
        .await
        .unwrap();
    assert!(!confirmed.configuration_confirmed);
    let actual: Vec<(&str, &str)> = confirmed
        .errors
        .iter()
        .map(|error| (error.field.as_str(), error.message.as_str()))
        .collect();
    assert_eq!(
        actual,
        [(
            "authentication",
            "Choose a supported method. MCP OAuth endpoints are read-only.",
        )]
    );
}

#[tokio::test]
async fn mcp_device_authorization_sends_the_resource_to_device_and_token_endpoints() {
    let upstream = OAuthMcp::start().await;
    upstream.knobs.device.store(true, Ordering::SeqCst);
    let encoded_resource = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("resource", &upstream.resource())
        .finish();
    Mock::given(method("POST"))
        .and(path("/device"))
        .and(body_string_contains(encoded_resource.as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_json(device_grant(
            &format!("{}/verify", upstream.server.uri()),
            "mcp-device-code",
            "MCP-CODE",
            60,
            1,
        )))
        .expect(1)
        .mount(&upstream.server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains("device_code=mcp-device-code"))
        .and(body_string_contains(encoded_resource.as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_json(bearer_token("read write")))
        .with_priority(1)
        .expect(1)
        .mount(&upstream.server)
        .await;

    let h = harness(None).await;
    let (owner, workspace) = workspace_owner(&h, "user:mcp-device-resource").await;
    let scope = workspace.id().clone();
    let ctx = change_context(owner.clone(), 10, '1');
    let setup = h
        .accounts
        .prepare_remote_fixture(
            &ctx,
            &scope,
            crate::tests::mcp_url(upstream.mcp_url()),
            None,
        )
        .await
        .unwrap();
    let review = h
        .providers
        .review_setup_configuration(&owner, &scope, setup.id())
        .await
        .unwrap();
    let values = mcp_device_values(
        &upstream,
        &review,
        format!("{}/device", upstream.server.uri()),
    );
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let accounts = accounts_reading(&h, &clock);
    let confirmed = accounts
        .confirm_setup_configuration(
            &ctx,
            &scope,
            setup.id(),
            review.revision,
            values,
            Some(explicit("manual-client")),
        )
        .await
        .unwrap();
    assert!(confirmed.errors.is_empty(), "{:?}", confirmed.errors);

    accounts
        .start_setup_authorization(
            &change_context(owner.clone(), 10, '2'),
            &scope,
            setup.id(),
            confirmed.revision,
            explicit("manual-client"),
        )
        .await
        .unwrap();
    let poll_at = UnixNanos::new(10 + SECOND);
    wait_timings(
        &h.database,
        &scope,
        &[Timing {
            interval: Duration::from_secs(1),
            next_poll_at: poll_at,
        }],
    )
    .await;
    accounts.stop_device_authorizations().await.unwrap();

    let resumed = accounts_reading(&h, &clock);
    resumed
        .recover_device_authorizations(poll_at)
        .await
        .unwrap();
    let completed = wait_setup_settled(&h, &owner, &scope, setup.id(), poll_at).await;
    assert!(completed.authorized);
    assert!(completed.authorization.unwrap().failure_code.is_none());
    assert_eq!(completed.granted_scope, "read write");
    wait_no_jobs(&h.database, &scope).await;
    resumed.stop_device_authorizations().await.unwrap();
    upstream.server.verify().await;
}

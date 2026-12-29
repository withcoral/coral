// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::http::{HeaderValue, Method, Request, StatusCode, header};
use axum::routing::{get, post};
use coral_db::{Clock as _, UnixNanos};
use coral_edition::test_fixtures::SwitchedEdition;
use coral_edition::{CloudEdition, Edition, EditionCheck, EditionSource};
use coral_provisioning::{
    DirectoryLinkAttribute, ProvisioningCredentials, ProvisioningEnvironment, ProvisioningMode,
    ProvisioningModeFactory as _, ProvisioningSettings, ProvisioningSignInTarget,
};
use coral_test_support::{ManualClock, TestDatabase};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use url::Url;
use zeroize::Zeroizing;

use super::protocol::{MAX_BODY_BYTES, ScimJson};
use super::{SCIM_PROVISIONING, ScimProvisioningFactory, ScimState, scim_base_url, scim_router};

const TOKEN_A: &str = "canary-scim-token-alpha-0123456789";
const TOKEN_B: &str = "canary-scim-token-bravo-0123456789";
const WRONG_TOKEN: &str = "wrong-scim-token-charlie-0123456789";
const SCIM_MEDIA_TYPE: &str = "application/scim+json";
const ERROR_SCHEMA: &str = "urn:ietf:params:scim:api:messages:2.0:Error";

struct TrackingBody {
    polled: Arc<AtomicBool>,
    advertised_len: u64,
}

impl http_body::Body for TrackingBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        self.polled.store(true, Ordering::SeqCst);
        Poll::Ready(None)
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(self.advertised_len)
    }
}

fn unpolled_oversized_body() -> (Body, Arc<AtomicBool>) {
    let polled = Arc::new(AtomicBool::new(false));
    let body = Body::new(TrackingBody {
        polled: Arc::clone(&polled),
        advertised_len: 128 * 1024,
    });
    (body, polled)
}

fn field<'a>(json: &'a Value, key: &str) -> &'a Value {
    json.get(key)
        .unwrap_or_else(|| panic!("missing JSON field `{key}` in {json}"))
}

async fn scim_json_body(
    response: axum::response::Response,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let status = response.status();
    let headers = response.headers().clone();
    assert_eq!(
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some(SCIM_MEDIA_TYPE),
        "expected {SCIM_MEDIA_TYPE} content-type on {status}: {headers:?}"
    );
    let bytes = to_bytes(response.into_body(), 256 * 1024)
        .await
        .expect("read response body");
    let json: Value = serde_json::from_slice(&bytes).expect("valid JSON response body");
    (status, headers, json)
}

fn assert_scim_error(json: &Value, expected_status: &str, expected_scim_type: Option<&str>) {
    assert_eq!(field(json, "schemas"), &json!([ERROR_SCHEMA]), "{json}");
    assert_eq!(field(json, "status"), expected_status, "{json}");
    assert!(
        field(json, "detail")
            .as_str()
            .is_some_and(|detail| !detail.is_empty()),
        "expected non-empty detail: {json}"
    );
    match expected_scim_type {
        Some(scim_type) => assert_eq!(field(json, "scimType"), scim_type, "{json}"),
        None => assert!(json.get("scimType").is_none(), "{json}"),
    }
}

struct ScimHarness {
    db: TestDatabase,
    clock: Arc<ManualClock>,
    switch: Arc<SwitchedEdition>,
    check: EditionCheck,
    mode: Arc<dyn ProvisioningMode>,
    router: Router,
}

impl ScimHarness {
    async fn new(coral_url: &str, tokens: &[&str]) -> Self {
        Self::with_link(coral_url, tokens, None, None).await
    }

    async fn with_link(
        coral_url: &str,
        tokens: &[&str],
        link_by: Option<DirectoryLinkAttribute>,
        sign_in_target: Option<ProvisioningSignInTarget>,
    ) -> Self {
        let switch = Arc::new(SwitchedEdition::default());
        let check = EditionCheck::new(Arc::clone(&switch) as Arc<dyn EditionSource>);
        let (db, clock, env) =
            test_environment_with(coral_url, tokens, link_by, sign_in_target).await;
        let mode = ScimProvisioningFactory::new(check.clone())
            .build(&ProvisioningSettings::default(), env)
            .expect("build SCIM mode");
        let router = mode.router();
        Self {
            db,
            clock,
            switch,
            check,
            mode,
            router,
        }
    }

    async fn send(&self, request: Request<Body>) -> axum::response::Response {
        self.router
            .clone()
            .oneshot(request)
            .await
            .expect("router is infallible")
    }

    async fn get_authorized(&self, uri: &str) -> axum::response::Response {
        self.send(
            Request::builder()
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
    }

    async fn send_raw_json(
        &self,
        method: Method,
        uri: &str,
        raw_body: &str,
    ) -> axum::response::Response {
        self.send(
            Request::builder()
                .method(method)
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"))
                .header(header::CONTENT_TYPE, SCIM_MEDIA_TYPE)
                .body(Body::from(raw_body.to_owned()))
                .unwrap(),
        )
        .await
    }

    async fn send_json(&self, method: Method, uri: &str, body: &Value) -> axum::response::Response {
        self.send_raw_json(method, uri, &body.to_string()).await
    }

    async fn post_user(&self, body: &Value) -> (StatusCode, axum::http::HeaderMap, Value) {
        scim_json_body(self.send_json(Method::POST, "/scim/v2/Users", body).await).await
    }

    async fn put_user(&self, id: &str, body: &Value) -> (StatusCode, axum::http::HeaderMap, Value) {
        scim_json_body(
            self.send_json(Method::PUT, &format!("/scim/v2/Users/{id}"), body)
                .await,
        )
        .await
    }

    async fn patch_user(
        &self,
        id: &str,
        body: &Value,
    ) -> (StatusCode, axum::http::HeaderMap, Value) {
        scim_json_body(
            self.send_json(Method::PATCH, &format!("/scim/v2/Users/{id}"), body)
                .await,
        )
        .await
    }

    async fn delete_user(&self, id: &str) -> axum::response::Response {
        self.send(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/scim/v2/Users/{id}"))
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
    }
}

fn instant() -> UnixNanos {
    UnixNanos::new(1_800_000_000_000_000_000)
}

async fn test_environment(
    coral_url: &str,
    tokens: &[&str],
) -> (TestDatabase, ProvisioningEnvironment) {
    let (db, _clock, env) = test_environment_with(coral_url, tokens, None, None).await;
    (db, env)
}

async fn test_environment_with(
    coral_url: &str,
    tokens: &[&str],
    link_by: Option<DirectoryLinkAttribute>,
    sign_in_target: Option<ProvisioningSignInTarget>,
) -> (TestDatabase, Arc<ManualClock>, ProvisioningEnvironment) {
    let credentials = ProvisioningCredentials::from_tokens(
        tokens
            .iter()
            .map(|token| Zeroizing::new((*token).to_owned())),
    )
    .expect("valid test credentials");
    let db = TestDatabase::new(coral_db::migration_plan())
        .await
        .expect("test database");
    let clock = Arc::new(ManualClock::starting_at(instant()));
    let environment = ProvisioningEnvironment {
        coral_url: Url::parse(coral_url).expect("valid coral_url"),
        credentials,
        link_by,
        sign_in_target,
        allow_owner_invitations: false,
        database: db.database(),
        clock: clock.clone(),
    };
    (db, clock, environment)
}

fn settings(raw: &str) -> ProvisioningSettings {
    ProvisioningSettings::new(toml::from_str(raw).expect("valid TOML"))
}

fn assert_warns(mode: &dyn ProvisioningMode, now: UnixNanos, expected: &[&str]) {
    use tracing_subscriber::layer::SubscriberExt as _;

    let exported = coral_telemetry::testing::ExportCapture::default();
    {
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(exported.log_layer()),
        );
        mode.started(now);
    }
    let records = exported.log_records();
    assert_eq!(records.len(), expected.len(), "{records:?}");
    for warning in expected {
        assert_eq!(
            records
                .iter()
                .filter(|record| record.contains(warning) && record.contains("Warn"))
                .count(),
            1,
            "{warning}: {records:?}"
        );
    }
}

#[tokio::test]
async fn factory_registers_scim_rejects_extra_settings_and_follows_edition_live() {
    let switch = Arc::new(SwitchedEdition::default());
    let check = EditionCheck::new(Arc::clone(&switch) as Arc<dyn EditionSource>);
    let factory = ScimProvisioningFactory::new(check.clone());

    assert_eq!(factory.name().as_str(), "scim");
    assert_eq!(SCIM_PROVISIONING.id().as_str(), "scim-provisioning");
    assert_eq!(SCIM_PROVISIONING.display_name(), "SCIM provisioning");

    // Empty settings pass; unknown keys fail both validate and build without echoing values.
    factory
        .validate(&ProvisioningSettings::default())
        .expect("empty settings accepted");
    let extra = settings("unexpected = 'secret-canary-value'");
    let validate_err = factory
        .validate(&extra)
        .expect_err("validate must reject extra keys");
    assert!(validate_err.is_unknown());
    assert_eq!(validate_err.field(), "unexpected");
    assert!(!validate_err.to_string().contains("secret-canary-value"));

    let (_db, env) = test_environment("https://auth.example.test", &[TOKEN_A]).await;
    let build_err = factory
        .build(&extra, env.clone())
        .err()
        .expect("build must reject extra keys");
    assert!(build_err.is_unknown());
    assert_eq!(build_err.field(), "unexpected");
    assert!(!build_err.to_string().contains("secret-canary-value"));

    let mode = factory
        .build(&ProvisioningSettings::default(), env)
        .expect("build succeeds with empty settings");

    // Live Edition toggling: Community -> Enterprise (other features only) -> Enterprise (scim) -> Community.
    assert!(!mode.is_enabled());
    assert_warns(
        mode.as_ref(),
        instant(),
        &["SCIM provisioning needs the Enterprise Edition, so each request is refused"],
    );

    check.set_cloud_edition(CloudEdition::new(
        Edition::Enterprise,
        ["saml-sign-in", "external-secret-stores"],
    ));
    assert!(!mode.is_enabled());
    assert_warns(
        mode.as_ref(),
        instant(),
        &["SCIM provisioning needs the Enterprise Edition, so each request is refused"],
    );

    check.set_cloud_edition(CloudEdition::new(
        Edition::Enterprise,
        [SCIM_PROVISIONING.id()],
    ));
    assert!(mode.is_enabled());
    assert_warns(mode.as_ref(), instant(), &[]);

    switch.set(Edition::Enterprise);
    assert!(mode.is_enabled());
    assert_warns(mode.as_ref(), instant(), &[]);

    switch.set(Edition::Community);
    assert!(!mode.is_enabled());
}

#[tokio::test]
async fn live_edition_gate_refuses_before_body_read_and_toggles_without_rebuild() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;

    // Community and Enterprise-without-scim-provisioning fail closed before polling body.
    for (case, setup) in [
        ("community", None),
        (
            "enterprise_without_scim_feature",
            Some(CloudEdition::new(
                Edition::Enterprise,
                ["saml-sign-in", "external-secret-stores"],
            )),
        ),
    ] {
        if let Some(cloud) = setup {
            harness.check.set_cloud_edition(cloud);
        } else {
            harness.switch.set(Edition::Community);
        }
        let (body, polled) = unpolled_oversized_body();
        let exported = coral_telemetry::testing::ExportCapture::default();
        let subscriber = tracing_subscriber::registry().with(exported.log_layer());
        let response = harness
            .send(
                Request::builder()
                    .method(Method::POST)
                    .uri("/scim/v2/ServiceProviderConfig")
                    .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"))
                    .header("x-canary-secret", "secret-canary-header-value")
                    .body(body)
                    .unwrap(),
            )
            .with_subscriber(subscriber)
            .await;
        assert!(!polled.load(Ordering::SeqCst), "{case}: must not poll body");
        let (status, _headers, json) = scim_json_body(response).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{case}: {json}");
        assert_scim_error(&json, "403", None);
        assert_eq!(
            field(&json, "detail"),
            "SCIM provisioning requires the Enterprise Edition.",
            "{case}"
        );
        let records = exported.log_records();
        let [record] = records.as_slice() else {
            panic!("{case}: expected one warning, got {records:?}");
        };
        assert!(record.contains("scim_needs_enterprise"), "{record}");
        assert!(!record.contains(TOKEN_A), "{record}");
        assert!(!record.contains("secret-canary-header-value"), "{record}");
    }

    // Live toggle to CloudEdition granting scim-provisioning enables discovery without rebuild.
    harness.check.set_cloud_edition(CloudEdition::new(
        Edition::Enterprise,
        [SCIM_PROVISIONING.id()],
    ));
    assert!(harness.mode.is_enabled());
    let (status, _headers, json) = scim_json_body(
        harness
            .get_authorized("/scim/v2/ServiceProviderConfig")
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{json}");

    // Live toggle to Enterprise enables the same router without rebuilding.
    harness.switch.set(Edition::Enterprise);
    assert!(harness.mode.is_enabled());
    let (status, _headers, json) =
        scim_json_body(harness.get_authorized("/scim/v2/unknown").await).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{json}");
    assert_scim_error(&json, "404", None);

    // Live toggle back to Community immediately refuses discovery again.
    harness.switch.set(Edition::Community);
    assert!(!harness.mode.is_enabled());
    let (status, _headers, json) = scim_json_body(
        harness
            .get_authorized("/scim/v2/ServiceProviderConfig")
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{json}");
    assert_scim_error(&json, "403", None);
}

#[tokio::test]
async fn request_guards_run_in_order_edition_then_browser_then_bearer() {
    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;

    // 1. Community + Origin + missing Authorization -> Edition 403 wins over browser & bearer.
    let response = harness
        .send(
            Request::builder()
                .uri("/scim/v2/ServiceProviderConfig")
                .header(header::ORIGIN, "https://evil.example.test")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    let (status, _headers, json) = scim_json_body(response).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{json}");
    assert_eq!(
        field(&json, "detail"),
        "SCIM provisioning requires the Enterprise Edition."
    );

    // 2. Enterprise + Origin + missing Authorization -> Browser 403 wins over bearer 401.
    harness.switch.set(Edition::Enterprise);
    let response = harness
        .send(
            Request::builder()
                .uri("/scim/v2/ServiceProviderConfig")
                .header(header::ORIGIN, "https://evil.example.test")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    let (status, _headers, json) = scim_json_body(response).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{json}");
    assert_eq!(
        field(&json, "detail"),
        "Browser requests are not permitted for SCIM provisioning."
    );

    // 3. Enterprise + no browser headers + missing Authorization -> Bearer 401.
    let response = harness
        .send(
            Request::builder()
                .uri("/scim/v2/ServiceProviderConfig")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    let (status, headers, json) = scim_json_body(response).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{json}");
    assert_eq!(
        headers
            .get(header::WWW_AUTHENTICATE)
            .and_then(|value| value.to_str().ok()),
        Some("Bearer")
    );
    assert_scim_error(&json, "401", None);
}

#[tokio::test]
async fn browser_headers_are_rejected_with_403_before_body_read() {
    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    harness.switch.set(Edition::Enterprise);

    for (name, value) in [
        ("origin", "https://evil.example.test"),
        ("Origin", "https://auth.example.test"),
        ("sec-fetch-site", "cross-site"),
        ("Sec-Fetch-Site", "same-origin"),
        ("sec-fetch-site", "none"),
    ] {
        let (body, polled) = unpolled_oversized_body();
        let response = harness
            .send(
                Request::builder()
                    .method(Method::POST)
                    .uri("/scim/v2/unknown")
                    .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"))
                    .header(name, value)
                    .body(body)
                    .unwrap(),
            )
            .await;
        assert!(
            !polled.load(Ordering::SeqCst),
            "{name}={value}: must not poll body"
        );
        let (status, _headers, json) = scim_json_body(response).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{name}={value}: {json}");
        assert_scim_error(&json, "403", None);
    }
}

#[tokio::test]
async fn bearer_auth_enforces_single_header_and_supports_two_token_rotation() {
    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A, TOKEN_B]).await;
    harness.switch.set(Edition::Enterprise);

    let bad_cases: [(&str, Vec<HeaderValue>); 9] = [
        ("missing", vec![]),
        ("empty", vec![HeaderValue::from_static("")]),
        ("scheme_only", vec![HeaderValue::from_static("Bearer")]),
        ("empty_token", vec![HeaderValue::from_static("Bearer ")]),
        (
            "basic_scheme",
            vec![HeaderValue::from_str(&format!("Basic {TOKEN_A}")).unwrap()],
        ),
        (
            "wrong_token",
            vec![HeaderValue::from_str(&format!("Bearer {WRONG_TOKEN}")).unwrap()],
        ),
        (
            "duplicate_valid_headers",
            vec![
                HeaderValue::from_str(&format!("Bearer {TOKEN_A}")).unwrap(),
                HeaderValue::from_str(&format!("Bearer {TOKEN_B}")).unwrap(),
            ],
        ),
        (
            "duplicate_mixed_headers",
            vec![
                HeaderValue::from_str(&format!("Bearer {WRONG_TOKEN}")).unwrap(),
                HeaderValue::from_str(&format!("Bearer {TOKEN_A}")).unwrap(),
            ],
        ),
        (
            "non_utf8",
            vec![HeaderValue::from_bytes(b"Bearer \xff\xfe").unwrap()],
        ),
    ];

    for (case, auth_headers) in bad_cases {
        let (body, polled) = unpolled_oversized_body();
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri("/scim/v2/unknown");
        for header_value in auth_headers {
            builder = builder.header(header::AUTHORIZATION, header_value);
        }
        let response = harness.send(builder.body(body).unwrap()).await;
        assert!(!polled.load(Ordering::SeqCst), "{case}: must not poll body");
        let (status, headers, json) = scim_json_body(response).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{case}: {json}");
        assert_eq!(
            headers
                .get(header::WWW_AUTHENTICATE)
                .and_then(|value| value.to_str().ok()),
            Some("Bearer"),
            "{case}: missing WWW-Authenticate"
        );
        assert_scim_error(&json, "401", None);
    }

    for header_value in [
        format!("Bearer {TOKEN_A}"),
        format!("bearer {TOKEN_A}"),
        format!("BEARER {TOKEN_B}"),
    ] {
        let response = harness
            .send(
                Request::builder()
                    .uri("/scim/v2/unknown")
                    .header(header::AUTHORIZATION, &header_value)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await;
        let (status, _headers, json) = scim_json_body(response).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{header_value}: {json}");
        assert_scim_error(&json, "404", None);
    }
}

#[tokio::test]
async fn scim_router_merges_cleanly_without_hijacking_other_auth_routes() {
    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    let merged = Router::new()
        .route("/oauth/token", get(|| async { "oauth-ok" }))
        .merge(harness.mode.router());

    let oauth = merged
        .clone()
        .oneshot(
            Request::builder()
                .uri("/oauth/token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(oauth.status(), StatusCode::OK);

    // Sibling auth route's 405 is not replaced by SCIM's method_not_allowed_fallback.
    let oauth_wrong_method = merged
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/oauth/token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(oauth_wrong_method.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert!(
        oauth_wrong_method
            .headers()
            .get(header::CONTENT_TYPE)
            .is_none(),
        "sibling route 405 must not carry SCIM content-type"
    );

    let sibling_prefix = merged
        .clone()
        .oneshot(
            Request::builder()
                .uri("/scim/v2evil")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sibling_prefix.status(), StatusCode::NOT_FOUND);
    assert!(sibling_prefix.headers().get(header::CONTENT_TYPE).is_none());

    for path in ["/scim/v2", "/scim/v2/", "/scim/v2/Groups"] {
        let response = merged
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let (status, _headers, json) = scim_json_body(response).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {json}");
        assert_scim_error(&json, "403", None);
    }
}

struct ChunkedBody {
    chunks: std::collections::VecDeque<Bytes>,
}

impl http_body::Body for ChunkedBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Poll::Ready(
            self.chunks
                .pop_front()
                .map(|chunk| Ok(http_body::Frame::data(chunk))),
        )
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::default()
    }
}

fn json_payload_of_exact_size(target_bytes: usize) -> Vec<u8> {
    let prefix = br#"{"v":""#;
    let suffix = br#""}"#;
    let fill = target_bytes
        .checked_sub(prefix.len() + suffix.len())
        .expect("target size fits JSON wrapper");
    let mut bytes = Vec::with_capacity(target_bytes);
    bytes.extend_from_slice(prefix);
    bytes.resize(prefix.len() + fill, b'a');
    bytes.extend_from_slice(suffix);
    assert_eq!(bytes.len(), target_bytes);
    bytes
}

async fn echo_router() -> (TestDatabase, Arc<SwitchedEdition>, Router) {
    async fn echo(ScimJson(body): ScimJson<Value>) -> ScimJson<Value> {
        ScimJson(body)
    }

    let switch = Arc::new(SwitchedEdition::default());
    let check = EditionCheck::new(Arc::clone(&switch) as Arc<dyn EditionSource>);
    let (db, env) = test_environment("https://auth.example.test", &[TOKEN_A]).await;
    let state = ScimState {
        edition: check,
        credentials: env.credentials,
        scim_base_url: scim_base_url(&env.coral_url),
        workflow: coral_administration::DirectoryProvisioningWorkflow::new(env.database),
        clock: env.clock,
    };
    let router = scim_router(state, Router::new().route("/echo", post(echo)));
    (db, switch, router)
}

#[tokio::test]
async fn scim_json_extractor_enforces_media_types_before_reading_body() {
    let (_dir, switch, router) = echo_router().await;
    switch.set(Edition::Enterprise);

    for content_type in [
        "application/scim+json",
        "application/json",
        "APPLICATION/SCIM+JSON",
        "Application/Json",
        "application/scim+json; charset=utf-8",
        "application/scim+json; charset=UTF-8",
        "application/scim+json; charset=\"utf-8\"",
        "application/json; charset=utf-8",
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/scim/v2/echo")
                    .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"))
                    .header(header::CONTENT_TYPE, content_type)
                    .body(Body::from(r#"{"ok":true}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        let (status, _headers, json) = scim_json_body(response).await;
        assert_eq!(status, StatusCode::OK, "{content_type}: {json}");
        assert_eq!(json, json!({"ok": true}), "{content_type}");
    }

    let bad_media_types: [(&str, Vec<HeaderValue>); 10] = [
        ("missing", vec![]),
        ("empty", vec![HeaderValue::from_static("")]),
        ("plain_text", vec![HeaderValue::from_static("text/plain")]),
        ("xml", vec![HeaderValue::from_static("application/xml")]),
        (
            "non_utf8_charset",
            vec![HeaderValue::from_static(
                "application/scim+json; charset=iso-8859-1",
            )],
        ),
        (
            "empty_charset",
            vec![HeaderValue::from_static("application/scim+json; charset=")],
        ),
        (
            "trailing_semicolon",
            vec![HeaderValue::from_static("application/scim+json;")],
        ),
        (
            "malformed_param",
            vec![HeaderValue::from_static("application/scim+json; foo")],
        ),
        (
            "duplicate_headers",
            vec![
                HeaderValue::from_static("application/scim+json"),
                HeaderValue::from_static("application/json"),
            ],
        ),
        (
            "non_ascii_header",
            vec![HeaderValue::from_bytes(b"application/scim+json; charset=\xff").unwrap()],
        ),
    ];
    for (case, ct_headers) in bad_media_types {
        let (body, polled) = unpolled_oversized_body();
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri("/scim/v2/echo")
            .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"));
        for ct in ct_headers {
            builder = builder.header(header::CONTENT_TYPE, ct);
        }
        let response = router
            .clone()
            .oneshot(builder.body(body).unwrap())
            .await
            .unwrap();
        assert!(!polled.load(Ordering::SeqCst), "{case}: must not poll body");
        let (status, _headers, json) = scim_json_body(response).await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{case}: {json}");
        assert_scim_error(&json, "415", None);
    }
}

#[tokio::test]
async fn scim_json_extractor_enforces_64kib_body_limit_and_json_syntax() {
    let (_dir, switch, router) = echo_router().await;

    // Edition gate runs before body limit even on oversized POST.
    let (body, polled) = unpolled_oversized_body();
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/scim/v2/echo")
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"))
                .header(header::CONTENT_TYPE, SCIM_MEDIA_TYPE)
                .body(body)
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(!polled.load(Ordering::SeqCst));
    let (status, _headers, json) = scim_json_body(response).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{json}");

    switch.set(Edition::Enterprise);

    // Exact 64 KiB body succeeds.
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/scim/v2/echo")
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"))
                .header(header::CONTENT_TYPE, SCIM_MEDIA_TYPE)
                .body(Body::from(json_payload_of_exact_size(MAX_BODY_BYTES)))
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, _headers, _json) = scim_json_body(response).await;
    assert_eq!(status, StatusCode::OK);

    // 64 KiB + 1 byte (fixed and chunked streaming) returns 413 SCIM Error.
    let chunked = ChunkedBody {
        chunks: [
            Bytes::from(vec![b'a'; 32 * 1024]),
            Bytes::from(vec![b'b'; 32 * 1024]),
            Bytes::from_static(b"x"),
        ]
        .into_iter()
        .collect(),
    };
    for (case, body) in [
        (
            "fixed",
            Body::from(json_payload_of_exact_size(MAX_BODY_BYTES + 1)),
        ),
        ("chunked", Body::new(chunked)),
    ] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/scim/v2/echo")
                    .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"))
                    .header(header::CONTENT_TYPE, SCIM_MEDIA_TYPE)
                    .body(body)
                    .unwrap(),
            )
            .await
            .unwrap();
        let (status, _headers, json) = scim_json_body(response).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{case}: {json}");
        assert_scim_error(&json, "413", None);
    }

    // Malformed JSON returns 400 invalidSyntax SCIM Error without echoing payload.
    for malformed in ["", "{not-json-canary-secret"] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/scim/v2/echo")
                    .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"))
                    .header(header::CONTENT_TYPE, SCIM_MEDIA_TYPE)
                    .body(Body::from(malformed))
                    .unwrap(),
            )
            .await
            .unwrap();
        let (status, _headers, json) = scim_json_body(response).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{malformed}: {json}");
        assert_scim_error(&json, "400", Some("invalidSyntax"));
        assert!(!json.to_string().contains("canary-secret"), "{json}");
    }
}

#[tokio::test]
async fn service_provider_config_advertises_coral_capabilities_and_location() {
    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    harness.switch.set(Edition::Enterprise);

    let (status, _headers, json) = scim_json_body(
        harness
            .get_authorized("/scim/v2/ServiceProviderConfig")
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{json}");
    assert_eq!(
        field(&json, "schemas"),
        &json!(["urn:ietf:params:scim:schemas:core:2.0:ServiceProviderConfig"])
    );
    assert_eq!(field(&json, "patch"), &json!({"supported": true}));
    assert_eq!(
        field(&json, "bulk"),
        &json!({"supported": false, "maxOperations": 0, "maxPayloadSize": 0})
    );
    assert_eq!(
        field(&json, "filter"),
        &json!({"supported": true, "maxResults": 200})
    );
    assert_eq!(field(&json, "changePassword"), &json!({"supported": false}));
    assert_eq!(field(&json, "sort"), &json!({"supported": false}));
    assert_eq!(field(&json, "etag"), &json!({"supported": false}));
    assert_eq!(
        field(&json, "meta"),
        &json!({
            "resourceType": "ServiceProviderConfig",
            "location": "https://auth.example.test/scim/v2/ServiceProviderConfig"
        })
    );
    let schemes = field(&json, "authenticationSchemes")
        .as_array()
        .expect("authenticationSchemes array");
    let [scheme] = schemes.as_slice() else {
        panic!("expected one authenticationScheme: {json}");
    };
    assert_eq!(field(scheme, "type"), "oauthbearertoken");
    assert_eq!(field(scheme, "primary"), true);
    assert!(
        field(scheme, "name")
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );
    assert!(
        field(scheme, "description")
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );

    let method_not_allowed = harness
        .send(
            Request::builder()
                .method(Method::POST)
                .uri("/scim/v2/ServiceProviderConfig")
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN_A}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    let (status, headers, json) = scim_json_body(method_not_allowed).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{json}");
    assert!(
        headers.contains_key(header::ALLOW),
        "405 response should include Allow header: {headers:?}"
    );
    assert_scim_error(&json, "405", None);
}

#[tokio::test]
async fn schemas_endpoints_advertise_only_core_user_schema_and_404_unknown() {
    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    harness.switch.set(Edition::Enterprise);

    let (status, _headers, list_json) =
        scim_json_body(harness.get_authorized("/scim/v2/Schemas").await).await;
    assert_eq!(status, StatusCode::OK, "{list_json}");
    assert_eq!(
        field(&list_json, "schemas"),
        &json!(["urn:ietf:params:scim:api:messages:2.0:ListResponse"])
    );
    assert_eq!(field(&list_json, "totalResults"), 1);
    assert_eq!(field(&list_json, "startIndex"), 1);
    assert_eq!(field(&list_json, "itemsPerPage"), 1);
    let resources = field(&list_json, "Resources")
        .as_array()
        .expect("Resources array");
    let [user_schema] = resources.as_slice() else {
        panic!("expected one schema resource: {list_json}");
    };

    for path in [
        "/scim/v2/Schemas/urn:ietf:params:scim:schemas:core:2.0:User",
        "/scim/v2/Schemas/urn%3Aietf%3Aparams%3Ascim%3Aschemas%3Acore%3A2.0%3AUser",
    ] {
        let (status, _headers, json) = scim_json_body(harness.get_authorized(path).await).await;
        assert_eq!(status, StatusCode::OK, "{path}: {json}");
        assert_eq!(&json, user_schema, "{path}");
    }

    assert_eq!(
        field(user_schema, "id"),
        "urn:ietf:params:scim:schemas:core:2.0:User"
    );
    assert_eq!(field(user_schema, "name"), "User");
    assert_eq!(
        field(user_schema, "meta"),
        &json!({
            "resourceType": "Schema",
            "location": "https://auth.example.test/scim/v2/Schemas/urn:ietf:params:scim:schemas:core:2.0:User"
        })
    );
    let attrs = field(user_schema, "attributes")
        .as_array()
        .expect("attributes array");
    let attr_names: Vec<&str> = attrs
        .iter()
        .map(|attr| field(attr, "name").as_str().expect("attribute name"))
        .collect();
    assert_eq!(
        attr_names,
        vec!["userName", "name", "displayName", "emails", "active"]
    );
    let [_, name_attr, _, emails_attr, _] = attrs.as_slice() else {
        panic!("expected 5 User attributes: {user_schema}");
    };
    let name_subs: Vec<&str> = field(name_attr, "subAttributes")
        .as_array()
        .expect("name subAttributes")
        .iter()
        .map(|sub| field(sub, "name").as_str().expect("subAttribute name"))
        .collect();
    assert_eq!(name_subs, vec!["formatted", "familyName", "givenName"]);
    let email_subs: Vec<&str> = field(emails_attr, "subAttributes")
        .as_array()
        .expect("emails subAttributes")
        .iter()
        .map(|sub| field(sub, "name").as_str().expect("subAttribute name"))
        .collect();
    assert_eq!(email_subs, vec!["value", "type", "primary"]);
    assert_eq!(field(emails_attr, "multiValued"), true);

    for unknown_id in [
        "urn:ietf:params:scim:schemas:core:2.0:Group",
        "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User",
        "unknown",
    ] {
        let (status, _headers, json) = scim_json_body(
            harness
                .get_authorized(&format!("/scim/v2/Schemas/{unknown_id}"))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{unknown_id}: {json}");
        assert_scim_error(&json, "404", None);
    }
}

#[tokio::test]
async fn resource_types_endpoints_advertise_only_user_and_404_unknown() {
    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    harness.switch.set(Edition::Enterprise);

    let (status, _headers, list_json) =
        scim_json_body(harness.get_authorized("/scim/v2/ResourceTypes").await).await;
    assert_eq!(status, StatusCode::OK, "{list_json}");
    assert_eq!(
        field(&list_json, "schemas"),
        &json!(["urn:ietf:params:scim:api:messages:2.0:ListResponse"])
    );
    assert_eq!(field(&list_json, "totalResults"), 1);
    assert_eq!(field(&list_json, "startIndex"), 1);
    assert_eq!(field(&list_json, "itemsPerPage"), 1);
    let resources = field(&list_json, "Resources")
        .as_array()
        .expect("Resources array");
    let [user_type] = resources.as_slice() else {
        panic!("expected one resource type: {list_json}");
    };

    let (status, _headers, get_json) =
        scim_json_body(harness.get_authorized("/scim/v2/ResourceTypes/User").await).await;
    assert_eq!(status, StatusCode::OK, "{get_json}");
    assert_eq!(&get_json, user_type);
    assert_eq!(
        field(user_type, "schemas"),
        &json!(["urn:ietf:params:scim:schemas:core:2.0:ResourceType"])
    );
    assert_eq!(field(user_type, "id"), "User");
    assert_eq!(field(user_type, "name"), "User");
    assert_eq!(field(user_type, "endpoint"), "/Users");
    assert_eq!(
        field(user_type, "schema"),
        "urn:ietf:params:scim:schemas:core:2.0:User"
    );
    assert_eq!(field(user_type, "schemaExtensions"), &json!([]));
    assert_eq!(
        field(user_type, "meta"),
        &json!({
            "resourceType": "ResourceType",
            "location": "https://auth.example.test/scim/v2/ResourceTypes/User"
        })
    );

    for unknown_id in ["Group", "user", "unknown"] {
        let (status, _headers, json) = scim_json_body(
            harness
                .get_authorized(&format!("/scim/v2/ResourceTypes/{unknown_id}"))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{unknown_id}: {json}");
        assert_scim_error(&json, "404", None);
    }
}

#[tokio::test]
async fn discovery_meta_locations_normalize_coral_url_trailing_slashes_and_subpaths() {
    for (coral_url, expected_prefix) in [
        (
            "https://auth.example.test",
            "https://auth.example.test/scim/v2",
        ),
        (
            "https://auth.example.test/",
            "https://auth.example.test/scim/v2",
        ),
        (
            "https://auth.example.test/coral",
            "https://auth.example.test/coral/scim/v2",
        ),
        (
            "https://auth.example.test/coral/",
            "https://auth.example.test/coral/scim/v2",
        ),
    ] {
        let harness = ScimHarness::new(coral_url, &[TOKEN_A]).await;
        harness.switch.set(Edition::Enterprise);

        for (uri, suffix) in [
            ("/scim/v2/ServiceProviderConfig", "/ServiceProviderConfig"),
            (
                "/scim/v2/Schemas/urn:ietf:params:scim:schemas:core:2.0:User",
                "/Schemas/urn:ietf:params:scim:schemas:core:2.0:User",
            ),
            ("/scim/v2/ResourceTypes/User", "/ResourceTypes/User"),
        ] {
            let (status, _headers, json) = scim_json_body(harness.get_authorized(uri).await).await;
            assert_eq!(status, StatusCode::OK, "{coral_url} {uri}: {json}");
            assert_eq!(
                field(field(&json, "meta"), "location"),
                &json!(format!("{expected_prefix}{suffix}")),
                "{coral_url} {uri}"
            );
        }
    }
}

#[tokio::test]
async fn discovery_endpoints_reject_filter_query_parameter_with_403() {
    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    harness.switch.set(Edition::Enterprise);

    for uri in [
        "/scim/v2/ServiceProviderConfig?filter=patch.supported%20eq%20true",
        "/scim/v2/Schemas?filter=id%20eq%20%22User%22",
        "/scim/v2/Schemas/urn:ietf:params:scim:schemas:core:2.0:User?Filter=name%20pr",
        "/scim/v2/ResourceTypes?filter=id%20eq%20%22User%22",
        "/scim/v2/ResourceTypes/User?filter=",
    ] {
        let (status, _headers, json) = scim_json_body(harness.get_authorized(uri).await).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {json}");
        assert_scim_error(&json, "403", None);
    }
}

#[tokio::test]
async fn malformed_utf8_path_segments_return_400_scim_error_json() {
    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    harness.switch.set(Edition::Enterprise);

    for uri in [
        "/scim/v2/Schemas/%FF",
        "/scim/v2/ResourceTypes/%FF",
        "/scim/v2/Users/%FF",
    ] {
        let (status, _headers, json) = scim_json_body(harness.get_authorized(uri).await).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {json}");
        assert_scim_error(&json, "400", Some("invalidSyntax"));
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies Okta and Entra POST/GET payloads, name fallbacks, unadvertised attributes, 404s, and POST lifecycle events"
)]
async fn users_post_and_get_contract_covers_okta_entra_names_emails_and_unadvertised_attrs() {
    use coral_workspace::{OrganizationModule, OrganizationRole};

    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    harness.switch.set(Edition::Enterprise);
    let owner = coral_test_support::provision_user(
        harness.db.database(),
        "user:owner",
        OrganizationRole::Owner,
    )
    .await;

    // 1. Okta payload: structured name + explicit displayName + primary email + unadvertised fields.
    let okta_payload = json!({
        "schemas": [
            "urn:ietf:params:scim:schemas:core:2.0:User",
            "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User"
        ],
        "userName": "Ada.Lovelace@Example.Test",
        "externalId": "okta-00u1234",
        "name": {
            "givenName": "Ada",
            "familyName": "Lovelace",
            "middleName": "Augusta"
        },
        "displayName": "Ada L.",
        "emails": [
            { "value": "ada@example.test", "type": "work", "primary": true },
            { "type": "home", "primary": false }
        ],
        "active": true,
        "locale": "en-US",
        "groups": [],
        "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User": { "department": "Eng" }
    });
    let (status, headers, created) = harness.post_user(&okta_payload).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let ada_id = field(&created, "id")
        .as_str()
        .expect("id string")
        .to_owned();
    let expected_location = format!("https://auth.example.test/scim/v2/Users/{ada_id}");
    assert_eq!(
        headers
            .get(header::LOCATION)
            .and_then(|value| value.to_str().ok()),
        Some(expected_location.as_str())
    );
    assert_eq!(
        created,
        json!({
            "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"],
            "id": ada_id,
            "externalId": "okta-00u1234",
            "userName": "Ada.Lovelace@Example.Test",
            "name": {
                "formatted": "Ada L.",
                "familyName": "Lovelace",
                "givenName": "Ada"
            },
            "displayName": "Ada L.",
            "emails": [{ "value": "ada@example.test", "type": "work", "primary": true }],
            "active": true,
            "meta": {
                "resourceType": "User",
                "created": "2027-01-15T08:00:00Z",
                "lastModified": "2027-01-15T08:00:00Z",
                "location": expected_location
            }
        })
    );
    let (status, _headers, fetched) = scim_json_body(
        harness
            .get_authorized(&format!("/scim/v2/Users/{ada_id}"))
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched, created);

    // 2. Microsoft Entra ID payload: string boolean active ("False"), sole email without primary,
    //    blank displayName falling back to "givenName familyName", unadvertised title/phoneNumbers.
    let entra_payload = json!({
        "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"],
        "userName": "bea@example.test",
        "externalId": "entra-guid-2",
        "displayName": "   ",
        "name": { "givenName": "Bea", "familyName": "Hopper", "formatted": "  " },
        "emails": [{ "value": "bea@example.test", "type": "work" }],
        "active": "False",
        "title": "Engineer",
        "phoneNumbers": [{ "value": "+1-555-0100", "type": "work" }]
    });
    let (status, _headers, bea) = harness.post_user(&entra_payload).await;
    assert_eq!(status, StatusCode::CREATED, "{bea}");
    assert_eq!(field(&bea, "active"), false);
    assert_eq!(field(&bea, "displayName"), "Bea Hopper");
    assert_eq!(
        field(&bea, "name"),
        &json!({ "formatted": "Bea Hopper", "familyName": "Hopper", "givenName": "Bea" })
    );

    // 3. Fallback to name.formatted when displayName omitted; omitted active defaults to true;
    //    empty externalId treated as absent; omitted name omits `name` and `displayName`.
    let formatted_payload = json!({
        "userName": "cam@example.test",
        "externalId": "",
        "name": { "formatted": "Dr. Cam" },
        "emails": [{ "value": "cam@example.test", "primary": false }]
    });
    let (status, _headers, cam) = harness.post_user(&formatted_payload).await;
    assert_eq!(status, StatusCode::CREATED, "{cam}");
    assert_eq!(field(&cam, "active"), true);
    assert!(cam.get("externalId").is_none(), "{cam}");
    assert_eq!(field(&cam, "displayName"), "Dr. Cam");
    assert_eq!(field(&cam, "name"), &json!({ "formatted": "Dr. Cam" }));

    let minimal_payload = json!({
        "userName": "dan@example.test",
        "emails": [{ "value": "dan@example.test" }]
    });
    let (status, _headers, dan) = harness.post_user(&minimal_payload).await;
    assert_eq!(status, StatusCode::CREATED, "{dan}");
    assert!(dan.get("name").is_none(), "{dan}");
    assert!(dan.get("displayName").is_none(), "{dan}");
    assert!(dan.get("externalId").is_none(), "{dan}");

    // Unknown, malformed, and non-Directory User IDs return 404 SCIM Error.
    for missing in [
        "00000000-0000-4000-8000-000000000099",
        "not-a-user",
        owner.user_id().as_str(),
    ] {
        let (status, _headers, json) = scim_json_body(
            harness
                .get_authorized(&format!("/scim/v2/Users/{missing}"))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{missing}: {json}");
        assert_scim_error(&json, "404", None);
    }

    // Lifecycle events record channel="scim" and request_method="POST".
    let events = OrganizationModule::new(harness.db.database())
        .list_lifecycle_events(&owner)
        .await
        .expect("list lifecycle events");
    let ada_event = events
        .iter()
        .find(|event| {
            event.target_user_id.as_str() == ada_id && event.action.channel() == Some("scim")
        })
        .expect("SCIM POST lifecycle event for Ada");
    assert_eq!(ada_event.action.request_method(), Some("POST"));
}

fn scim_user_body(user_name: &str, external_id: Option<&str>, email: &str) -> Value {
    let mut obj = json!({
        "userName": user_name,
        "emails": [{ "value": email, "primary": true }],
    });
    if let Some(ext) = external_id {
        obj.as_object_mut()
            .unwrap()
            .insert("externalId".to_owned(), json!(ext));
    }
    obj
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "table test covering POST 400 invalidValue, matching-issuer adoption, and 409 uniqueness conflicts"
)]
async fn users_post_rejects_invalid_payloads_and_maps_uniqueness_conflicts_without_partial_writes()
{
    use coral_auth::{UserDirectory, VerifiedLogin};
    use coral_workspace::VerifiedUserProfile;

    let harness = ScimHarness::with_link(
        "https://auth.example.test",
        &[TOKEN_A],
        Some(DirectoryLinkAttribute::ExternalId),
        Some(ProvisioningSignInTarget::OidcSubject {
            issuer: "https://idp.example.test".to_owned(),
        }),
    )
    .await;
    harness.switch.set(Edition::Enterprise);

    // Invalid payloads -> 400 invalidValue (or invalidSyntax for non-object) without echoing secrets.
    let invalid_cases: [(&str, Value, &str); 14] = [
        ("non_object_array", json!([]), "invalidSyntax"),
        (
            "schemas_missing_core",
            json!({"schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group"], "userName": "x@example.test", "emails": [{"value": "x@example.test", "primary": true}]}),
            "invalidValue",
        ),
        (
            "schemas_empty",
            json!({"schemas": [], "userName": "x@example.test", "emails": [{"value": "x@example.test", "primary": true}]}),
            "invalidValue",
        ),
        (
            "missing_user_name",
            json!({"emails": [{"value": "x@example.test", "primary": true}]}),
            "invalidValue",
        ),
        (
            "blank_user_name",
            scim_user_body("   ", None, "x@example.test"),
            "invalidValue",
        ),
        (
            "missing_emails",
            json!({"userName": "x@example.test"}),
            "invalidValue",
        ),
        (
            "empty_emails",
            json!({"userName": "x@example.test", "emails": []}),
            "invalidValue",
        ),
        (
            "invalid_email",
            json!({"userName": "x@example.test", "emails": [{"value": "not-an-email-secret"}]}),
            "invalidValue",
        ),
        (
            "two_primary_emails",
            json!({"userName": "x@example.test", "emails": [{"value": "a@example.test", "primary": true}, {"value": "b@example.test", "primary": true}]}),
            "invalidValue",
        ),
        (
            "multiple_no_primary",
            json!({"userName": "x@example.test", "emails": [{"value": "a@example.test"}, {"value": "b@example.test", "primary": false}]}),
            "invalidValue",
        ),
        (
            "invalid_active_str",
            json!({"userName": "x@example.test", "emails": [{"value": "x@example.test"}], "active": "maybe-secret"}),
            "invalidValue",
        ),
        (
            "invalid_active_null",
            json!({"userName": "x@example.test", "emails": [{"value": "x@example.test"}], "active": null}),
            "invalidValue",
        ),
        (
            "blank_external_id",
            scim_user_body("x@example.test", Some("   "), "x@example.test"),
            "invalidValue",
        ),
        (
            "ctrl_display_name",
            json!({"userName": "x@example.test", "displayName": "Bad\nName", "emails": [{"value": "x@example.test"}]}),
            "invalidValue",
        ),
    ];
    for (case, payload, expected_scim_type) in invalid_cases {
        let (status, _headers, json) = harness.post_user(&payload).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{case}: {json}");
        assert_scim_error(&json, "400", Some(expected_scim_type));
        assert!(!json.to_string().contains("secret"), "{case}: {json}");
    }

    // Duplicate JSON object keys (both exact-case and case-variant) -> 400 invalidSyntax.
    for (case, raw_body) in [
        (
            "exact_dup_user_name",
            r#"{"userName":"a@example.test","userName":"b@example.test","emails":[{"value":"a@example.test"}]}"#,
        ),
        (
            "exact_dup_active",
            r#"{"userName":"a@example.test","active":true,"active":false,"emails":[{"value":"a@example.test"}]}"#,
        ),
        (
            "exact_dup_nested_name",
            r#"{"userName":"a@example.test","name":{"givenName":"A","givenName":"B"},"emails":[{"value":"a@example.test"}]}"#,
        ),
        (
            "case_variant_dup_user_name",
            r#"{"userName":"a@example.test","USERNAME":"b@example.test","emails":[{"value":"a@example.test"}]}"#,
        ),
    ] {
        let (status, _headers, json) = scim_json_body(
            harness
                .send_raw_json(Method::POST, "/scim/v2/Users", raw_body)
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{case}: {json}");
        assert_scim_error(&json, "400", Some("invalidSyntax"));
    }

    // Seed one Directory User + one matching-issuer OIDC User + one foreign-issuer OIDC User.
    let (status, _, first) = harness
        .post_user(&scim_user_body(
            "ada@example.test",
            Some("ext-ada"),
            "ada@example.test",
        ))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{first}");

    let dir = UserDirectory::new(harness.db.database());
    let provision_oidc = |iss: &'static str, sub: &'static str, email: &'static str| {
        let dir = dir.clone();
        async move {
            let coral_auth::LoginProvisioning::Provisioned(id) = dir
                .provision_login(
                    VerifiedLogin::oidc(iss, sub, Some(sub), instant()).with_profile(
                        VerifiedUserProfile::new(Some(sub), Some(email), Some(true), None),
                    ),
                )
                .await
                .unwrap()
            else {
                panic!("expected provisioned {sub}");
            };
            id
        }
    };
    let oidc_same = provision_oidc(
        "https://idp.example.test",
        "sub-adopt-me",
        "pre@example.test",
    )
    .await;
    let _oidc_foreign = provision_oidc(
        "https://foreign-idp.example.test",
        "sub-foreign",
        "foreign@example.test",
    )
    .await;

    // Matching-issuer OIDC User is adopted cleanly with 201 Created on preserved UserId.
    let (status, headers, adopted) = harness
        .post_user(&scim_user_body(
            "adopted@example.test",
            Some("sub-adopt-me"),
            "adopted@example.test",
        ))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{adopted}");
    assert_eq!(field(&adopted, "id"), oidc_same.as_str());
    assert_eq!(
        headers.get(header::LOCATION).and_then(|v| v.to_str().ok()),
        Some(format!("https://auth.example.test/scim/v2/Users/{oidc_same}").as_str())
    );

    // 409 uniqueness conflicts: duplicate userName (CI), externalId, primary email (CI),
    // foreign OIDC issuer, and case-mismatched OIDC subject — each leaves zero partial writes.
    let ada_id = field(&first, "id").as_str().unwrap().to_owned();
    let before_ada = scim_json_body(
        harness
            .get_authorized(&format!("/scim/v2/Users/{ada_id}"))
            .await,
    )
    .await
    .2;
    let before_adopted = scim_json_body(
        harness
            .get_authorized(&format!("/scim/v2/Users/{oidc_same}"))
            .await,
    )
    .await
    .2;
    for (case, payload) in [
        (
            "dup_user_name_ci",
            scim_user_body("ADA@EXAMPLE.TEST", Some("ext-new-1"), "u1@example.test"),
        ),
        (
            "dup_external_id",
            scim_user_body("u2@example.test", Some("ext-ada"), "u2@example.test"),
        ),
        (
            "dup_email_ci",
            scim_user_body("u3@example.test", Some("ext-new-3"), "ADA@EXAMPLE.TEST"),
        ),
        (
            "foreign_oidc_issuer",
            scim_user_body(
                "foreign-try@example.test",
                Some("sub-foreign"),
                "foreign-try@example.test",
            ),
        ),
        (
            "case_mismatch_oidc_sub",
            scim_user_body(
                "case-try@example.test",
                Some("SUB-ADOPT-ME"),
                "case-try@example.test",
            ),
        ),
    ] {
        let (status, _, json) = harness.post_user(&payload).await;
        assert_eq!(status, StatusCode::CONFLICT, "{case}: {json}");
        assert_scim_error(&json, "409", Some("uniqueness"));
    }
    let db = harness.db.database();
    let listed = coral_administration::DirectoryProvisioningWorkflow::new(db.clone())
        .list_users(&coral_administration::DirectoryUserFilter::default(), 0, 20)
        .await
        .unwrap();
    assert_eq!(
        listed.total_results, 2,
        "no conflict created a Directory User"
    );
    let mut tx = db.begin_read_snapshot().await.unwrap();
    for rejected_user_name in [
        "u2@example.test",
        "u3@example.test",
        "foreign-try@example.test",
        "case-try@example.test",
    ] {
        assert!(
            UserDirectory::find_by_directory_user_name_in_transaction(&mut tx, rejected_user_name)
                .await
                .unwrap()
                .is_none(),
            "{rejected_user_name} must not be written partially"
        );
    }
    for rejected_ext in ["ext-new-1", "ext-new-3", "sub-foreign", "SUB-ADOPT-ME"] {
        assert!(
            UserDirectory::find_by_directory_external_id_in_transaction(&mut tx, rejected_ext)
                .await
                .unwrap()
                .is_none(),
            "{rejected_ext} must not be written partially"
        );
    }
    tx.commit().await.unwrap();
    assert_eq!(
        scim_json_body(
            harness
                .get_authorized(&format!("/scim/v2/Users/{ada_id}"))
                .await,
        )
        .await
        .2,
        before_ada
    );
    assert_eq!(
        scim_json_body(
            harness
                .get_authorized(&format!("/scim/v2/Users/{oidc_same}"))
                .await,
        )
        .await
        .2,
        before_adopted
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "table test covering GET /Users pagination, supported eq/and filters, contradictions, and 400 invalidFilter cases"
)]
async fn users_list_pagination_and_rfc7644_filters_cover_supported_and_rejected_cases() {
    use coral_workspace::OrganizationRole;

    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    harness.switch.set(Edition::Enterprise);
    // Non-Directory Owner must never appear in SCIM /Users list.
    let _owner = coral_test_support::provision_user(
        harness.db.database(),
        "user:owner",
        OrganizationRole::Owner,
    )
    .await;

    let mut created_ids = Vec::new();
    for payload in [
        json!({
            "userName": "Ada@Example.Test",
            "externalId": "Ext-Case",
            "emails": [{ "value": "ada@example.test", "primary": true }],
            "active": true
        }),
        json!({
            "userName": "bea@example.test",
            "externalId": "ext-bea",
            "emails": [{ "value": "bea@example.test", "primary": true }],
            "active": false
        }),
        json!({
            "userName": "quote\"slash\\@example.test",
            "externalId": "ext-cam",
            "emails": [{ "value": "cam@example.test", "primary": true }],
            "active": true
        }),
    ] {
        let (status, _headers, created) = harness.post_user(&payload).await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        created_ids.push(field(&created, "id").as_str().unwrap().to_owned());
    }
    let [ada_id, bea_id, cam_id] = <[String; 3]>::try_from(created_ids).unwrap();
    let mut sorted_ids = vec![ada_id.clone(), bea_id.clone(), cam_id.clone()];
    sorted_ids.sort();
    let [first_sorted, second_sorted, _] = <[String; 3]>::try_from(sorted_ids.clone()).unwrap();

    let list_ids = |json: &Value| -> Vec<String> {
        field(json, "Resources")
            .as_array()
            .expect("Resources array")
            .iter()
            .map(|item| field(item, "id").as_str().unwrap().to_owned())
            .collect()
    };
    let get_list = |query: &str| {
        let uri = if query.is_empty() {
            "/scim/v2/Users".to_owned()
        } else {
            format!("/scim/v2/Users?{query}")
        };
        let harness_ref = &harness;
        async move { scim_json_body(harness_ref.get_authorized(&uri).await).await }
    };

    // Default pagination returns all 3 in UserId byte order.
    let (status, _headers, all) = get_list("").await;
    assert_eq!(status, StatusCode::OK, "{all}");
    assert_eq!(
        field(&all, "schemas"),
        &json!(["urn:ietf:params:scim:api:messages:2.0:ListResponse"])
    );
    assert_eq!(field(&all, "totalResults"), 3);
    assert_eq!(field(&all, "startIndex"), 1);
    assert_eq!(field(&all, "itemsPerPage"), 3);
    assert_eq!(list_ids(&all), sorted_ids);

    // Offset, startIndex < 1 clamping, count=0 / negative clamping, and count capping.
    let (status, _, page2) = get_list("startIndex=2&count=1").await;
    assert_eq!(status, StatusCode::OK, "{page2}");
    assert_eq!(field(&page2, "totalResults"), 3);
    assert_eq!(field(&page2, "startIndex"), 2);
    assert_eq!(field(&page2, "itemsPerPage"), 1);
    assert_eq!(list_ids(&page2), vec![second_sorted]);

    for query in ["startIndex=0&count=1", "startIndex=-5&count=1"] {
        let (status, _, clamped) = get_list(query).await;
        assert_eq!(status, StatusCode::OK, "{query}: {clamped}");
        assert_eq!(field(&clamped, "startIndex"), 1, "{query}");
        assert_eq!(list_ids(&clamped), vec![first_sorted.clone()], "{query}");
    }
    for query in ["count=0", "count=-3"] {
        let (status, _, empty_page) = get_list(query).await;
        assert_eq!(status, StatusCode::OK, "{query}: {empty_page}");
        assert_eq!(field(&empty_page, "totalResults"), 3, "{query}");
        assert_eq!(field(&empty_page, "itemsPerPage"), 0, "{query}");
        assert_eq!(list_ids(&empty_page), Vec::<String>::new(), "{query}");
    }
    let (status, _, capped) = get_list("count=500").await;
    assert_eq!(status, StatusCode::OK, "{capped}");
    assert_eq!(field(&capped, "itemsPerPage"), 3);

    // Invalid pagination query parameters -> 400 invalidValue.
    for bad_query in [
        "startIndex=abc",
        "startIndex=",
        "count=abc",
        "count=",
        "startIndex=1&startIndex=2",
        "count=1&count=2",
    ] {
        let (status, _, json) = get_list(bad_query).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_query}: {json}");
        assert_scim_error(&json, "400", Some("invalidValue"));
    }

    // Supported filters: eq, parenthesized/top-level and, schema prefix, escapes, contradictions.
    let mut active_true_ids = vec![ada_id.clone(), cam_id.clone()];
    active_true_ids.sort();
    let filter_cases: [(&str, String, Vec<String>); 22] = [
        (
            "userName_ci",
            r#"userName eq "ada@example.test""#.into(),
            vec![ada_id.clone()],
        ),
        (
            "userName_upper_op",
            r#"USERNAME EQ "ADA@EXAMPLE.TEST""#.into(),
            vec![ada_id.clone()],
        ),
        (
            "schema_prefixed_userName",
            r#"urn:ietf:params:scim:schemas:core:2.0:User:userName eq "ada@example.test""#.into(),
            vec![ada_id.clone()],
        ),
        (
            "emails_value_ci",
            r#"emails.value eq "BEA@EXAMPLE.TEST""#.into(),
            vec![bea_id.clone()],
        ),
        (
            "externalId_exact_hit",
            r#"externalId eq "Ext-Case""#.into(),
            vec![ada_id.clone()],
        ),
        (
            "externalId_exact_miss_case",
            r#"externalId eq "ext-case""#.into(),
            vec![],
        ),
        (
            "id_exact_hit",
            format!(r#"id eq "{ada_id}""#),
            vec![ada_id.clone()],
        ),
        ("id_non_uuid_miss", r#"id eq "not-a-uuid""#.into(), vec![]),
        (
            "active_true_bool",
            "active eq true".into(),
            active_true_ids.clone(),
        ),
        (
            "active_false_bool",
            "active eq false".into(),
            vec![bea_id.clone()],
        ),
        (
            "active_true_entra_str",
            r#"active eq "True""#.into(),
            active_true_ids,
        ),
        (
            "active_false_entra_str",
            r#"active eq "False""#.into(),
            vec![bea_id.clone()],
        ),
        (
            "parenthesized_and",
            r#"(userName eq "ada@example.test") and (active eq true)"#.into(),
            vec![ada_id.clone()],
        ),
        (
            "escaped_string",
            r#"userName eq "quote\"slash\\@example.test""#.into(),
            vec![cam_id.clone()],
        ),
        (
            "consistent_duplicate_and",
            r#"userName eq "ada@example.test" and userName eq "ADA@EXAMPLE.TEST""#.into(),
            vec![ada_id.clone()],
        ),
        (
            "contradiction_id",
            format!(r#"id eq "{ada_id}" and id eq "{bea_id}""#),
            vec![],
        ),
        (
            "contradiction_active",
            "active eq true and active eq false".into(),
            vec![],
        ),
        (
            "contradiction_external_id_case",
            r#"externalId eq "Ext-Case" and externalId eq "ext-case""#.into(),
            vec![],
        ),
        (
            "nul_byte_user_name",
            r#"userName eq "ada\u0000""#.into(),
            vec![],
        ),
        (
            "nul_byte_email",
            r#"emails.value eq "ada\u0000@example.test""#.into(),
            vec![],
        ),
        (
            "nul_byte_external_id",
            r#"externalId eq "Ext-Case\u0000""#.into(),
            vec![],
        ),
        ("nul_byte_id", r#"id eq "id\u0000""#.into(), vec![]),
    ];
    for (case, filter_expr, expected_ids) in filter_cases {
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("filter", &filter_expr)
            .finish();
        let (status, _, json) = get_list(&query).await;
        assert_eq!(status, StatusCode::OK, "{case} ({filter_expr}): {json}");
        assert_eq!(
            field(&json, "totalResults"),
            expected_ids.len(),
            "{case}: {json}"
        );
        assert_eq!(list_ids(&json), expected_ids, "{case}: {json}");
    }

    // Unsupported operators, unsupported attributes, wrong value types, and syntax errors -> 400 invalidFilter.
    let deep_parens = format!("{}active eq true{}", "(".repeat(40), ")".repeat(40));
    let bad_filters: [(&str, &str); 26] = [
        ("empty", ""),
        ("whitespace", "   "),
        ("op_ne", r#"userName ne "ada@example.test""#),
        ("op_co", r#"userName co "ada""#),
        ("op_sw", r#"userName sw "ada""#),
        ("op_ew", r#"userName ew "test""#),
        ("op_pr", "userName pr"),
        ("op_gt", r#"userName gt "a""#),
        ("op_ge", r#"userName ge "a""#),
        ("op_lt", r#"userName lt "z""#),
        ("op_le", r#"userName le "z""#),
        ("op_or", r#"userName eq "a" or active eq true"#),
        ("op_not", "not (active eq true)"),
        ("value_path", r#"emails[type eq "work"]"#),
        ("unsupported_attr_displayName", r#"displayName eq "Ada""#),
        ("unsupported_attr_groups", r#"groups.display eq "Eng""#),
        (
            "unsupported_schema_prefix",
            r#"urn:ietf:params:scim:schemas:extension:enterprise:2.0:User:department eq "Eng""#,
        ),
        ("non_string_for_userName", "userName eq true"),
        ("non_string_for_id", "id eq 123"),
        ("invalid_active_value", r#"active eq "maybe""#),
        ("unclosed_paren", r#"(userName eq "a""#),
        ("extra_close_paren", r#"userName eq "a")"#),
        ("trailing_and", r#"userName eq "a" and"#),
        (
            "contradiction_followed_by_invalid",
            r#"id eq "a" and id eq "b" and displayName eq "x""#,
        ),
        (
            "nul_byte_followed_by_invalid",
            r#"userName eq "ada\u0000" and displayName eq "x""#,
        ),
        ("excessive_nesting", &deep_parens),
    ];
    for (case, filter_expr) in bad_filters {
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("filter", filter_expr)
            .finish();
        let (status, _, json) = get_list(&query).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{case} ({filter_expr}): {json}"
        );
        assert_scim_error(&json, "400", Some("invalidFilter"));
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers PUT /Users/{id} replacement, mutability, 404/never-adopt, 409 uniqueness, and lifecycle method"
)]
async fn users_put_replaces_attributes_checks_mutability_never_adopts_and_records_put_event() {
    use std::time::Duration;

    use coral_auth::{LoginProvisioning, UserDirectory, VerifiedLogin};
    use coral_workspace::{OrganizationModule, OrganizationRole, VerifiedUserProfile};

    let harness = ScimHarness::with_link(
        "https://auth.example.test",
        &[TOKEN_A],
        Some(DirectoryLinkAttribute::ExternalId),
        Some(ProvisioningSignInTarget::NameId),
    )
    .await;
    harness.switch.set(Edition::Enterprise);
    let owner = coral_test_support::provision_user(
        harness.db.database(),
        "user:owner",
        OrganizationRole::Owner,
    )
    .await;

    let (status, _, created) = harness
        .post_user(&json!({
            "userName": "ada@example.test",
            "externalId": "ext-ada-1",
            "displayName": "Ada L.",
            "name": { "givenName": "Ada", "familyName": "Lovelace" },
            "emails": [{ "value": "ada@example.test", "primary": true }],
            "active": true
        }))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let ada_id = field(&created, "id").as_str().unwrap().to_owned();
    let created_ts = field(field(&created, "meta"), "created")
        .as_str()
        .unwrap()
        .to_owned();

    let (status, _, other) = harness
        .post_user(&scim_user_body(
            "bea@example.test",
            Some("ext-bea"),
            "bea@example.test",
        ))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{other}");

    // Advance clock and PUT full replacement: matching id, clears omitted externalId/name/displayName, suspends.
    harness.clock.advance(Duration::from_secs(10));
    let (status, _, replaced) = harness
        .put_user(
            &ada_id,
            &json!({
                "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"],
                "id": ada_id,
                "userName": "ada.renamed@example.test",
                "emails": [{ "value": "ada.new@example.test", "primary": true }],
                "active": "False"
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{replaced}");
    assert_eq!(field(&replaced, "id"), ada_id.as_str());
    assert_eq!(field(&replaced, "userName"), "ada.renamed@example.test");
    assert_eq!(field(&replaced, "active"), false);
    assert!(replaced.get("externalId").is_none(), "{replaced}");
    assert!(replaced.get("name").is_none(), "{replaced}");
    assert!(replaced.get("displayName").is_none(), "{replaced}");
    assert_eq!(
        field(&replaced, "emails"),
        &json!([{ "value": "ada.new@example.test", "type": "work", "primary": true }])
    );
    assert_eq!(
        field(field(&replaced, "meta"), "created"),
        created_ts.as_str()
    );
    assert_eq!(
        field(field(&replaced, "meta"), "lastModified"),
        "2027-01-15T08:00:10Z"
    );

    // Omitted `active` defaults to true, reactivating the User and restoring structured names.
    harness.clock.advance(Duration::from_secs(5));
    let (status, _, reactivated) = harness
        .put_user(
            &ada_id,
            &json!({
                "userName": "ada.renamed@example.test",
                "externalId": "ext-ada-2",
                "name": { "givenName": "Ada", "familyName": "Byron" },
                "emails": [{ "value": "ada.new@example.test" }]
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{reactivated}");
    assert_eq!(field(&reactivated, "active"), true);
    assert_eq!(field(&reactivated, "externalId"), "ext-ada-2");
    assert_eq!(field(&reactivated, "displayName"), "Ada Byron");

    // Mismatched body `id` -> 400 mutability.
    let (status, _, mutability) = harness
        .put_user(
            &ada_id,
            &json!({
                "id": "00000000-0000-4000-8000-000000000001",
                "userName": "ada.renamed@example.test",
                "emails": [{ "value": "ada.new@example.test" }]
            }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{mutability}");
    assert_scim_error(&mutability, "400", Some("mutability"));

    // Collisions on userName, externalId, or email -> 409 uniqueness.
    for (case, payload) in [
        (
            "userName",
            scim_user_body("BEA@EXAMPLE.TEST", None, "ada.new@example.test"),
        ),
        (
            "externalId",
            scim_user_body(
                "ada.renamed@example.test",
                Some("ext-bea"),
                "ada.new@example.test",
            ),
        ),
        (
            "email",
            scim_user_body("ada.renamed@example.test", None, "BEA@EXAMPLE.TEST"),
        ),
    ] {
        let (status, _, conflict) = harness.put_user(&ada_id, &payload).await;
        assert_eq!(status, StatusCode::CONFLICT, "{case}: {conflict}");
        assert_scim_error(&conflict, "409", Some("uniqueness"));
    }

    // PUT on unknown ID or unadopted NameID User returns 404 (never adopts).
    let unadopted_id = match UserDirectory::new(harness.db.database())
        .provision_login(
            VerifiedLogin::name_id("unadopted-name-id", Some("Unadopted"), instant()).with_profile(
                VerifiedUserProfile::new(
                    Some("Unadopted"),
                    Some("unadopted@example.test"),
                    Some(true),
                    None,
                ),
            ),
        )
        .await
        .unwrap()
    {
        LoginProvisioning::Provisioned(id) => id,
        other => panic!("unexpected {other:?}"),
    };
    let read_unadopted = || {
        let db = harness.db.database();
        let owner = owner.clone();
        let unadopted_id = unadopted_id.clone();
        async move {
            let mut tx = db.begin_read_snapshot().await.unwrap();
            let page = OrganizationModule::list_memberships_page_in_transaction(
                &mut tx,
                &owner,
                &coral_db::PageRequest {
                    size: coral_db::PageSize::new(50).unwrap(),
                    after: None,
                },
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
            page.items
                .into_iter()
                .find(|(membership, _)| membership.user_id() == &unadopted_id)
                .expect("unadopted user membership present")
        }
    };
    let before_unadopted = read_unadopted().await;
    for missing_id in [
        "00000000-0000-4000-8000-000000000099",
        "not-a-user",
        unadopted_id.as_str(),
    ] {
        let (status, _, not_found) = harness
            .put_user(
                missing_id,
                &json!({
                    "userName": "try@example.test",
                    "externalId": "unadopted-name-id",
                    "emails": [{ "value": "try@example.test" }]
                }),
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{missing_id}: {not_found}");
        assert_scim_error(&not_found, "404", None);
    }
    // Confirm PUT neither adopted nor mutated the unadopted NameID User.
    let (get_status, _, get_missing) = scim_json_body(
        harness
            .get_authorized(&format!("/scim/v2/Users/{unadopted_id}"))
            .await,
    )
    .await;
    assert_eq!(get_status, StatusCode::NOT_FOUND, "{get_missing}");
    let after_unadopted = read_unadopted().await;
    assert_eq!(after_unadopted.0, before_unadopted.0);
    assert_eq!(after_unadopted.1, before_unadopted.1);
    let db = harness.db.database();
    let mut tx = db.begin_read_snapshot().await.unwrap();
    assert!(
        UserDirectory::find_by_directory_user_name_in_transaction(&mut tx, "try@example.test")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        UserDirectory::find_by_directory_external_id_in_transaction(&mut tx, "unadopted-name-id")
            .await
            .unwrap()
            .is_none()
    );
    tx.commit().await.unwrap();

    let events = OrganizationModule::new(harness.db.database())
        .list_lifecycle_events(&owner)
        .await
        .unwrap();
    assert!(
        events.iter().any(|event| {
            event.target_user_id.as_str() == ada_id
                && event.action.channel() == Some("scim")
                && event.action.request_method() == Some("PUT")
        }),
        "expected SCIM PUT lifecycle event: {events:?}"
    );
}

#[tokio::test]
async fn users_list_enforces_default_100_and_max_200_count_caps() {
    use coral_administration::{
        DirectoryProvisioningWorkflow, DirectoryRequestContext, DirectoryUserInput,
    };
    use coral_workspace::TraceId;

    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    harness.switch.set(Edition::Enterprise);
    let workflow = DirectoryProvisioningWorkflow::new(harness.db.database());
    let trace_id = TraceId::current_or_new();
    let ctx = DirectoryRequestContext {
        channel: "scim",
        request_method: Some("POST"),
        occurred_at: harness.clock.now(),
        trace_id: &trace_id,
    };
    for i in 0..205 {
        let email = format!("user-{i:03}@example.test");
        workflow
            .create_user(
                DirectoryUserInput {
                    user_name: &email,
                    external_id: None,
                    display_name: None,
                    given_name: None,
                    family_name: None,
                    email: Some(&email),
                    active: true,
                },
                ctx,
            )
            .await
            .unwrap();
    }

    let (status, _, default_page) =
        scim_json_body(harness.get_authorized("/scim/v2/Users").await).await;
    assert_eq!(status, StatusCode::OK, "{default_page}");
    assert_eq!(field(&default_page, "totalResults"), 205);
    assert_eq!(field(&default_page, "startIndex"), 1);
    assert_eq!(field(&default_page, "itemsPerPage"), 100);
    assert_eq!(
        field(&default_page, "Resources").as_array().unwrap().len(),
        100
    );

    let (status, _, capped_page) =
        scim_json_body(harness.get_authorized("/scim/v2/Users?count=500").await).await;
    assert_eq!(status, StatusCode::OK, "{capped_page}");
    assert_eq!(field(&capped_page, "totalResults"), 205);
    assert_eq!(field(&capped_page, "startIndex"), 1);
    assert_eq!(field(&capped_page, "itemsPerPage"), 200);
    assert_eq!(
        field(&capped_page, "Resources").as_array().unwrap().len(),
        200
    );

    let (status, _, tail_page) = scim_json_body(
        harness
            .get_authorized("/scim/v2/Users?startIndex=201&count=50")
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tail_page}");
    assert_eq!(field(&tail_page, "totalResults"), 205);
    assert_eq!(field(&tail_page, "startIndex"), 201);
    assert_eq!(field(&tail_page, "itemsPerPage"), 5);
    assert_eq!(field(&tail_page, "Resources").as_array().unwrap().len(), 5);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies DELETE suspension, readable active: false, Owner-removed 404s, and POST re-add onto preserved UserId"
)]
async fn users_delete_suspends_keeps_readable_and_owner_removed_readds_on_preserved_id() {
    use std::time::Duration;

    use coral_administration::AccessLifecycleModule;
    use coral_workspace::{
        DirectoryProvisioning, IfMatch, OrganizationModule, OrganizationRole, UserId,
        WorkspaceModule,
    };

    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    harness.switch.set(Edition::Enterprise);
    let db = harness.db.database();
    let owner =
        coral_test_support::provision_user(db.clone(), "user:owner", OrganizationRole::Owner).await;

    let (status, _, created) = harness
        .post_user(&json!({
            "userName": "ada@example.test",
            "externalId": "ext-ada",
            "displayName": "Ada Lovelace",
            "emails": [{ "value": "ada@example.test", "primary": true }],
            "active": true
        }))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let ada_id = field(&created, "id").as_str().unwrap().to_owned();
    let ada_user_id = UserId::parse(&ada_id).unwrap();

    // DELETE suspends Ada (204 No Content) while leaving GET /Users/{id} readable with active: false.
    harness.clock.advance(Duration::from_secs(30));
    let response = harness.delete_user(&ada_id).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    assert!(body.is_empty());

    let (status, _, fetched) = scim_json_body(
        harness
            .get_authorized(&format!("/scim/v2/Users/{ada_id}"))
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(field(&fetched, "id"), ada_id.as_str());
    assert_eq!(field(&fetched, "active"), false);

    // Second DELETE is idempotent (204). Unknown / non-Directory DELETE returns 404.
    assert_eq!(
        harness.delete_user(&ada_id).await.status(),
        StatusCode::NO_CONTENT
    );
    for missing in [
        "00000000-0000-4000-8000-000000000099",
        owner.user_id().as_str(),
    ] {
        let (status, _, json) = scim_json_body(harness.delete_user(missing).await).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{missing}: {json}");
        assert_scim_error(&json, "404", None);
    }

    let events = OrganizationModule::new(db.clone())
        .list_lifecycle_events(&owner)
        .await
        .unwrap();
    assert!(
        events.iter().any(|event| {
            event.target_user_id == ada_user_id
                && event.action.channel() == Some("scim")
                && event.action.request_method() == Some("DELETE")
        }),
        "expected SCIM DELETE lifecycle event: {events:?}"
    );

    // Organization Owner removes suspended Ada (removed = 1).
    harness.clock.advance(Duration::from_secs(10));
    AccessLifecycleModule::new(db.clone(), WorkspaceModule::new(db.clone()))
        .with_directory_provisioning(DirectoryProvisioning::Configured)
        .remove_organization_member(
            &coral_test_support::change(owner.clone(), harness.clock.now().get(), '4'),
            &ada_user_id,
            &IfMatch::any(),
            None,
        )
        .await
        .unwrap();

    // Owner-removed User returns 404 on GET/PUT/DELETE and is omitted from GET /Users.
    let (status, _, get_404) = scim_json_body(
        harness
            .get_authorized(&format!("/scim/v2/Users/{ada_id}"))
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{get_404}");
    let (status, _, put_404) = harness
        .put_user(
            &ada_id,
            &json!({
                "userName": "ada@example.test",
                "externalId": "ext-ada",
                "emails": [{ "value": "ada@example.test" }]
            }),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{put_404}");
    let (status, _, del_404) = scim_json_body(harness.delete_user(&ada_id).await).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{del_404}");
    let (status, _, listed) = scim_json_body(harness.get_authorized("/scim/v2/Users").await).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(field(&listed, "totalResults"), 0);

    // Subsequent POST matching preserved identifier returns 201 Created on preserved UserId!
    harness.clock.advance(Duration::from_secs(60));
    let (status, headers, readded) = harness
        .post_user(&json!({
            "userName": "ada@example.test",
            "externalId": "ext-ada",
            "displayName": "Ada Returned",
            "emails": [{ "value": "ada@example.test", "primary": true }],
            "active": true
        }))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{readded}");
    assert_eq!(field(&readded, "id"), ada_id.as_str());
    assert_eq!(field(&readded, "active"), true);
    assert_eq!(field(&readded, "displayName"), "Ada Returned");
    assert_eq!(
        headers.get(header::LOCATION).and_then(|v| v.to_str().ok()),
        Some(format!("https://auth.example.test/scim/v2/Users/{ada_id}").as_str())
    );
    let (status, _, fetched_again) = scim_json_body(
        harness
            .get_authorized(&format!("/scim/v2/Users/{ada_id}"))
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched_again}");
    assert_eq!(field(&fetched_again, "id"), ada_id.as_str());
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "re-executes this exact test in a child process so token_env can be supplied without mutating process environment"
)]
#[expect(
    clippy::too_many_lines,
    reason = "end-to-end AuthorizationServer + ScimProvisioningFactory test verifying live SwitchedEdition join enable/pause/resume"
)]
fn scim_authorization_server_end_to_end_sign_in_joins_when_enabled_and_pauses_when_disabled() {
    const CHILD_MARKER: &str = "CORAL_SCIM_E2E_AUTH_TEST_CHILD";
    const TOKEN_ENV: &str = "CORAL_TEST_SCIM_E2E_TOKEN";
    const TEST_NAME: &str = "tests::scim_authorization_server_end_to_end_sign_in_joins_when_enabled_and_pauses_when_disabled";

    if std::env::var_os(CHILD_MARKER).is_none() {
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", TEST_NAME, "--nocapture"])
            .env(CHILD_MARKER, "1")
            .env(TOKEN_ENV, TOKEN_A)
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
            use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
            use sha2::{Digest as _, Sha256};

            const CALLBACK: &str = "http://127.0.0.1:55557/callback";
            const RESOURCE: &str = "https://resource.example.test";
            const VERIFIER: &str = "scim-e2e-pkce-verifier-0123456789abcdefghijk";

            let dir = tempfile::TempDir::new().unwrap();
            std::fs::write(dir.path().join("session.key"), coral_test_support::p256_pkcs8())
                .unwrap();
            coral_test_support::write_server_config(
                dir.path(),
                &format!(
                    "[listeners.auth]\nbind = '127.0.0.1:0'\npublic_url = 'http://localhost:9080'\n\
                     [listeners.mcp]\npublic_url = 'https://mcp.example.test'\n\
                     [listeners.web]\npublic_url = 'https://reef.example.test'\n\
                     [auth]\nallowed_audiences = ['{RESOURCE}']\n\
                     [auth.session]\nsigning_key_file = 'session.key'\n\
                     [auth.provider]\nmode = 'test'\nsign_in_url = 'https://idp.example.test/start'\n\
                     [auth.provisioning]\nmode = 'scim'\ntoken_env = '{TOKEN_ENV}'\nlink_by = 'external_id'\n"
                ),
            );

            let switch = Arc::new(SwitchedEdition::default());
            switch.set(Edition::Enterprise);
            let check = EditionCheck::new(Arc::clone(&switch) as Arc<dyn EditionSource>);
            let clock = Arc::new(ManualClock::starting_at(instant()));
            let mut grpc = coral_app::ServerBuilder::ephemeral_grpc()
                .with_config_dir(dir.path())
                .with_clock(clock)
                .with_extensions(coral_app::Extensions {
                    edition: check.clone(),
                    sign_in_modes: coral_sign_in::SignInModes::default()
                        .with(Arc::new(coral_sign_in::testing::TestModeFactory)),
                    provisioning_modes: coral_provisioning::ProvisioningModes::default()
                        .with(Arc::new(ScimProvisioningFactory::new(check))),
                    enterprise_features: coral_edition::EnterpriseFeatures::default()
                        .with(SCIM_PROVISIONING),
                    ..coral_app::Extensions::default()
                })
                .start()
                .await
                .unwrap();
            let auth_server = grpc
                .take_authorization_server()
                .expect("authorization server")
                .start()
                .await
                .unwrap();
            let endpoint = auth_server.endpoint_uri().to_owned();
            let http = reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap();

            let registered: Value = http
                .post(format!("{endpoint}/oauth/register"))
                .json(&json!({
                    "redirect_uris": [CALLBACK],
                    "grant_types": ["authorization_code", "refresh_token"]
                }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let client_id = registered
                .get("client_id")
                .and_then(Value::as_str)
                .unwrap()
                .to_owned();
            let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(VERIFIER.as_bytes()));

            let create_scim_user = |user_name: &str, ext_id: &str, email: &str| {
                let http = http.clone();
                let endpoint = endpoint.clone();
                let payload = json!({
                    "userName": user_name,
                    "externalId": ext_id,
                    "displayName": format!("SCIM {ext_id}"),
                    "emails": [{ "value": email, "primary": true }],
                    "active": true
                });
                async move {
                    let resp = http
                        .post(format!("{endpoint}/scim/v2/Users"))
                        .bearer_auth(TOKEN_A)
                        .header(reqwest::header::CONTENT_TYPE, SCIM_MEDIA_TYPE)
                        .body(payload.to_string())
                        .send()
                        .await
                        .unwrap();
                    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
                    let json: Value = resp.json().await.unwrap();
                    field(&json, "id").as_str().unwrap().to_owned()
                }
            };

            let cookie_pair = |resp: &reqwest::Response, prefix: &str| -> String {
                resp.headers()
                    .get_all(reqwest::header::SET_COOKIE)
                    .iter()
                    .filter_map(|v| v.to_str().ok().and_then(|s| s.split(';').next()))
                    .find(|p| p.starts_with(prefix))
                    .unwrap()
                    .to_owned()
            };
            let redirect_param = |resp: &reqwest::Response, key: &str| -> String {
                let loc = resp.headers().get(reqwest::header::LOCATION).unwrap();
                Url::parse(loc.to_str().unwrap())
                    .unwrap()
                    .query_pairs()
                    .find(|(k, _)| k == key)
                    .unwrap()
                    .1
                    .into_owned()
            };

            let sign_in_as = |person: &str| {
                let (http, endpoint, client_id, challenge, person) = (
                    http.clone(),
                    endpoint.clone(),
                    client_id.clone(),
                    challenge.clone(),
                    person.to_owned(),
                );
                async move {
                    let page = http
                        .get(format!("{endpoint}/oauth/authorize"))
                        .query(&[
                            ("client_id", client_id.as_str()),
                            ("redirect_uri", CALLBACK),
                            ("response_type", "code"),
                            ("code_challenge_method", "S256"),
                            ("code_challenge", challenge.as_str()),
                            ("resource", RESOURCE),
                        ])
                        .send()
                        .await
                        .unwrap();
                    let approval_cookie = cookie_pair(&page, "coral_oauth_approval=");
                    let html = page.text().await.unwrap();
                    let ticket = html
                        .split("name=\"ticket\" value=\"")
                        .nth(1)
                        .and_then(|tail| tail.split('"').next())
                        .unwrap()
                        .to_owned();
                    let begin = http
                        .post(format!("{endpoint}/oauth/authorize"))
                        .header(reqwest::header::ORIGIN, "http://localhost:9080")
                        .header(reqwest::header::COOKIE, &approval_cookie)
                        .header(reqwest::header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                        .body(format!("ticket={ticket}&decision=continue"))
                        .send()
                        .await
                        .unwrap();
                    let sign_in = redirect_param(&begin, "sign_in");
                    let sign_in_cookie = cookie_pair(&begin, "coral_oauth_signin_");
                    let answer = http
                        .get(format!("{endpoint}/auth/test/answer"))
                        .header(reqwest::header::COOKIE, &sign_in_cookie)
                        .query(&[("sign_in", sign_in.as_str()), ("person", person.as_str())])
                        .send()
                        .await
                        .unwrap();
                    let code = redirect_param(&answer, "code");
                    let token_json: Value = http
                        .post(format!("{endpoint}/oauth/token"))
                        .form(&[
                            ("grant_type", "authorization_code"),
                            ("code", code.as_str()),
                            ("client_id", client_id.as_str()),
                            ("redirect_uri", CALLBACK),
                            ("code_verifier", VERIFIER),
                            ("resource", RESOURCE),
                        ])
                        .send()
                        .await
                        .unwrap()
                        .json()
                        .await
                        .unwrap();
                    let payload_b64 = token_json
                        .get("access_token")
                        .and_then(Value::as_str)
                        .unwrap()
                        .split('.')
                        .nth(1)
                        .unwrap();
                    let claims: Value =
                        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload_b64).unwrap())
                            .unwrap();
                    (
                        claims.get("sub").and_then(Value::as_str).unwrap().to_owned(),
                        token_json
                            .get("refresh_token")
                            .and_then(Value::as_str)
                            .unwrap()
                            .to_owned(),
                    )
                }
            };

            // 1. Enterprise enabled: POST /Users provisions Ada and Bea; Ada joins cleanly on sign-in,
            //    and PATCH deactivation immediately retires Ada's live Refresh Grant.
            let ada_id = create_scim_user("ada@example.test", "scim-e2e-ada", "ada@example.test").await;
            let bea_id = create_scim_user("bea@example.test", "scim-e2e-bea", "bea@example.test").await;
            let (ada_sub, ada_rt) = sign_in_as("scim-e2e-ada").await;
            assert_eq!(ada_sub, ada_id);
            let patch_resp = http
                .patch(format!("{endpoint}/scim/v2/Users/{ada_id}"))
                .bearer_auth(TOKEN_A)
                .header(reqwest::header::CONTENT_TYPE, SCIM_MEDIA_TYPE)
                .body(patch_op(json!([{ "op": "replace", "value": { "active": false } }])).to_string())
                .send()
                .await
                .unwrap();
            assert_eq!(patch_resp.status(), reqwest::StatusCode::OK);
            let retired = http
                .post(format!("{endpoint}/oauth/token"))
                .form(&[
                    ("grant_type", "refresh_token"),
                    ("refresh_token", ada_rt.as_str()),
                    ("client_id", client_id.as_str()),
                ])
                .send()
                .await
                .unwrap();
            assert_eq!(retired.status(), reqwest::StatusCode::BAD_REQUEST);
            let retired_json: Value = retired.json().await.unwrap();
            assert_eq!(field(&retired_json, "error"), "invalid_grant");

            // 2. Disable SCIM_PROVISIONING live via SwitchedEdition: SCIM endpoint refuses 403
            //    and new Directory join for Bea pauses.
            switch.set(Edition::Community);
            assert!(!auth_server.is_provisioning_enabled());
            let refused = http
                .get(format!("{endpoint}/scim/v2/Users"))
                .bearer_auth(TOKEN_A)
                .send()
                .await
                .unwrap();
            assert_eq!(refused.status(), reqwest::StatusCode::FORBIDDEN);
            assert_ne!(sign_in_as("scim-e2e-bea").await.0, bea_id);

            // 3. Re-enable live: Cam provisions and joins immediately; sign-in-first Dan adopts cleanly.
            switch.set(Edition::Enterprise);
            assert!(auth_server.is_provisioning_enabled());
            let cam_id = create_scim_user("cam@example.test", "scim-e2e-cam", "cam@example.test").await;
            assert_eq!(sign_in_as("scim-e2e-cam").await.0, cam_id);
            let dan_sign_in_id = sign_in_as("scim-e2e-dan").await.0;
            let dan_scim_id = create_scim_user("dan@example.test", "scim-e2e-dan", "dan@example.test").await;
            assert_eq!(dan_scim_id, dan_sign_in_id);

            auth_server.shutdown().await.unwrap();
            grpc.shutdown().await.unwrap();
        });
}

fn patch_op(operations: Value) -> Value {
    Value::Object(serde_json::Map::from_iter([
        (
            "schemas".to_owned(),
            json!(["urn:ietf:params:scim:api:messages:2.0:PatchOp"]),
        ),
        ("Operations".to_owned(), operations),
    ]))
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers Okta/Entra PATCH deactivation/reactivation, dotted pathless keys, email filters, optional clearing/recomputation, unadvertised tolerance, and PATCH lifecycle events"
)]
async fn users_patch_applies_okta_entra_shapes_clears_fields_and_ignores_unadvertised() {
    use std::time::Duration;

    use coral_workspace::{OrganizationModule, OrganizationRole};

    let harness = ScimHarness::new("https://auth.example.test", &[TOKEN_A]).await;
    harness.switch.set(Edition::Enterprise);
    let db = harness.db.database();
    let owner =
        coral_test_support::provision_user(db.clone(), "user:owner", OrganizationRole::Owner).await;

    let (status, _, created) = harness
        .post_user(&json!({
            "userName": "ada@example.test",
            "externalId": "ext-ada-1",
            "displayName": "Ada L.",
            "name": { "givenName": "Ada", "familyName": "Lovelace" },
            "emails": [{ "value": "ada@example.test", "type": "work", "primary": true }],
            "active": true
        }))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let ada_id = field(&created, "id").as_str().unwrap().to_owned();

    // 1. Okta pathless deactivation records PATCH lifecycle event with `active` changed field.
    harness.clock.advance(Duration::from_secs(10));
    let (status, _, deactivated) = harness
        .patch_user(
            &ada_id,
            &patch_op(json!([{ "op": "replace", "value": { "active": false } }])),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{deactivated}");
    assert_eq!(field(&deactivated, "active"), false);
    let events = OrganizationModule::new(db.clone())
        .list_lifecycle_events(&owner)
        .await
        .unwrap();
    let deactivate_event = events
        .iter()
        .find(|e| e.target_user_id.as_str() == ada_id && e.action.request_method() == Some("PATCH"))
        .expect("PATCH lifecycle event");
    assert_eq!(deactivate_event.action.channel(), Some("scim"));
    assert_eq!(
        deactivate_event.action.changed_field_paths(),
        vec!["active"]
    );

    // 2. Entra ID pathless "Add" with dotted & value-filtered keys, string boolean, core schema
    //    prefix, matching id, sequential value-filter seeing op 1's email, and name merge.
    harness.clock.advance(Duration::from_secs(10));
    let (status, _, patched) = harness
        .patch_user(
            &ada_id,
            &patch_op(json!([
                {
                    "op": "Add",
                    "value": {
                        "id": ada_id,
                        "active": "True",
                        "name.givenName": "Augusta",
                        "emails[type eq \"work\"].value": "augusta@example.test",
                        "emails[type eq \"home\"].value": "ignored-home@example.test",
                        "urn:ietf:params:scim:schemas:core:2.0:User:externalId": "ext-ada-2",
                        "title": "Mathematician",
                        "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User": { "department": "Eng" }
                    }
                },
                {
                    "op": "Replace",
                    "path": "emails[value eq \"AUGUSTA@EXAMPLE.TEST\"].value",
                    "value": "ada.byron@example.test"
                },
                { "op": "Add", "path": "name", "value": { "familyName": "Byron", "middleName": "King" } }
            ])),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(field(&patched, "active"), true);
    assert_eq!(field(&patched, "externalId"), "ext-ada-2");
    assert_eq!(field(&patched, "displayName"), "Ada L.");
    assert_eq!(
        field(&patched, "name"),
        &json!({ "formatted": "Ada L.", "givenName": "Augusta", "familyName": "Byron" })
    );
    assert_eq!(
        field(&patched, "emails"),
        &json!([{ "value": "ada.byron@example.test", "type": "work", "primary": true }])
    );

    // 3. Optional-field clearing & derived display-name recomputation sequence.
    let set = |p: &str, v: Value| json!({ "op": "replace", "path": p, "value": v });
    let s = |p: &str, v: &str| set(p, json!(v));
    let rm = |p: &str| json!({ "op": "remove", "path": p });
    let ada_name = json!({ "givenName": "Ada", "familyName": "Lovelace" });
    let lady =
        json!({ "givenName": "Ada", "familyName": "Lovelace", "formatted": "Lady Lovelace" });
    let name_steps: [(Value, [Option<&str>; 3]); 7] = [
        (
            json!([{ "op": "Remove", "path": "displayName" }, rm("externalId")]),
            [Some("Augusta Byron"), Some("Augusta"), Some("Byron")],
        ),
        (
            json!([rm("name.givenName")]),
            [Some("Byron"), None, Some("Byron")],
        ),
        (json!([s("name.familyName", "")]), [None, None, None]),
        (
            json!([set("name", lady)]),
            [Some("Lady Lovelace"), Some("Ada"), Some("Lovelace")],
        ),
        (json!([rm("name")]), [Some("Lady Lovelace"), None, None]),
        (
            json!([set("name", ada_name), rm("name.formatted")]),
            [Some("Ada Lovelace"), Some("Ada"), Some("Lovelace")],
        ),
        (json!([set("name", Value::Null)]), [None, None, None]),
    ];
    for (ops, [exp_display, exp_given, exp_family]) in name_steps {
        let (status, _, body) = harness.patch_user(&ada_id, &patch_op(ops)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body.get("displayName").and_then(Value::as_str), exp_display);
        let name = body.get("name");
        assert_eq!(
            name.and_then(|n| n.get("givenName"))
                .and_then(Value::as_str),
            exp_given
        );
        assert_eq!(
            name.and_then(|n| n.get("familyName"))
                .and_then(Value::as_str),
            exp_family
        );
        assert!(body.get("externalId").is_none());
    }

    // 4. userName, externalId, active, and email update shapes.
    let (status, _, body) = harness
        .patch_user(
            &ada_id,
            &patch_op(json!([
                s("userName", "ada.renamed@example.test"),
                s("externalId", "ext-ada-3"),
                { "op": "Replace", "path": "active", "value": "False" }
            ])),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(field(&body, "userName"), "ada.renamed@example.test");
    assert_eq!(field(&body, "externalId"), "ext-ada-3");
    assert_eq!(field(&body, "active"), false);

    let (status, _, body) = harness
        .patch_user(
            &ada_id,
            &patch_op(json!([s("externalId", ""), { "op": "Replace", "path": "active", "value": "True" }])),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.get("externalId").is_none());
    assert_eq!(field(&body, "active"), true);

    let home = json!({ "value": "home@example.test", "type": "home", "primary": false });
    let email_steps: [(Value, &str); 6] = [
        (
            json!([s("emails[primary eq true].value", "p1@example.test")]),
            "p1@example.test",
        ),
        (
            json!([{ "op": "Replace", "path": r#"emails[(type eq "WORK") and (primary eq "True")].value"#, "value": "p2@example.test" }]),
            "p2@example.test",
        ),
        (
            json!([set(
                r#"emails[type eq "work"]"#,
                json!({ "value": "p3@example.test", "type": "work", "primary": true })
            )]),
            "p3@example.test",
        ),
        (
            json!([{ "op": "add", "path": "emails", "value": { "value": "p4@example.test", "type": "work" } }, { "op": "add", "path": "emails", "value": [home.clone()] }]),
            "p4@example.test",
        ),
        (
            json!([set(
                "emails",
                json!([home, { "value": "p5@example.test", "type": "work", "primary": true }])
            )]),
            "p5@example.test",
        ),
        (
            json!([s("emails.value", "p6@example.test")]),
            "p6@example.test",
        ),
    ];
    for (ops, exp_email) in email_steps {
        let (status, _, body) = harness.patch_user(&ada_id, &patch_op(ops)).await;
        assert_eq!(status, StatusCode::OK, "{exp_email}: {body}");
        assert_eq!(
            field(&body, "emails"),
            &json!([{ "value": exp_email, "type": "work", "primary": true }]),
            "{exp_email}"
        );
    }

    // 5. Unadvertised attributes & secondary email filters alone succeed with zero lifecycle events.
    let org = OrganizationModule::new(db);
    let events_before = org.list_lifecycle_events(&owner).await.unwrap().len();
    let mut unadvertised: Vec<Value> = [
        "title",
        "locale",
        "timezone",
        "nickName",
        "userType",
        "preferredLanguage",
        r#"phoneNumbers[type eq "work"].value"#,
        "name.middleName",
        r#"emails[type eq "home"].value"#,
        "emails[primary eq false].value",
        r#"emails[value eq "other@example.test"].value"#,
        "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User:department",
    ]
    .into_iter()
    .map(|path| s(path, "ignored"))
    .collect();
    unadvertised.extend([
        rm("addresses"),
        set("roles", json!([])),
        set("groups", json!([])),
        rm(r#"emails[type eq "home"]"#),
        rm("urn:ietf:params:scim:schemas:extension:enterprise:2.0:User"),
    ]);
    let (status, _, unchanged) = harness
        .patch_user(&ada_id, &patch_op(Value::Array(unadvertised)))
        .await;
    assert_eq!(status, StatusCode::OK, "{unchanged}");
    assert_eq!(
        field(&unchanged, "emails"),
        &json!([{ "value": "p6@example.test", "type": "work", "primary": true }])
    );
    assert_eq!(
        org.list_lifecycle_events(&owner).await.unwrap().len(),
        events_before
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "table test covering PATCH 400 validation/mutability/noTarget/invalidPath/invalidSyntax, 404 invisible targets, and 409 atomic rollback"
)]
async fn users_patch_rejects_invalid_requests_missing_targets_and_rolls_back_atomically() {
    use std::time::Duration;

    use coral_administration::AccessLifecycleModule;
    use coral_auth::{LoginProvisioning, UserDirectory, VerifiedLogin};
    use coral_workspace::{
        DirectoryProvisioning, IfMatch, OrganizationModule, OrganizationRole, UserId,
        VerifiedUserProfile, WorkspaceModule,
    };

    let harness = ScimHarness::with_link(
        "https://auth.example.test",
        &[TOKEN_A],
        Some(DirectoryLinkAttribute::ExternalId),
        Some(ProvisioningSignInTarget::NameId),
    )
    .await;
    harness.switch.set(Edition::Enterprise);
    let db = harness.db.database();
    let owner =
        coral_test_support::provision_user(db.clone(), "user:owner", OrganizationRole::Owner).await;

    let (status, _, ada_created) = harness
        .post_user(&json!({
            "userName": "ada@example.test",
            "externalId": "ext-ada",
            "displayName": "Ada Original",
            "name": { "givenName": "Ada", "familyName": "Lovelace" },
            "emails": [{ "value": "ada@example.test", "type": "work", "primary": true }],
            "active": true
        }))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{ada_created}");
    let ada_id = field(&ada_created, "id").as_str().unwrap().to_owned();

    let (status, _, bea_created) = harness
        .post_user(&scim_user_body(
            "bea@example.test",
            Some("ext-bea"),
            "bea@example.test",
        ))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{bea_created}");
    let bea_id = field(&bea_created, "id").as_str().unwrap().to_owned();
    let bea_user_id = UserId::parse(&bea_id).unwrap();

    // Every bad op follows valid mutations so any partial write fails the final equality check.
    let set = |path: &str, val: Value| json!({ "op": "replace", "path": path, "value": val });
    let rm = |path: &str| json!({ "op": "remove", "path": path });
    let pre = |bad_op: Value| {
        patch_op(json!([
            set("displayName", json!("Must Roll Back")),
            set("active", json!(false)),
            bad_op
        ]))
    };
    let assert_400 = |case: &str, status: StatusCode, err: &Value, scim_type: &str| {
        assert_eq!(status, StatusCode::BAD_REQUEST, "{case}: {err}");
        assert_scim_error(err, "400", Some(scim_type));
    };

    for payload in [json!([]), patch_op(json!(["bad"]))] {
        let (status, _, err) = harness.patch_user(&ada_id, &payload).await;
        assert_400("syntax_envelope", status, &err, "invalidSyntax");
    }
    for payload in [
        json!({ "Operations": [set("active", json!(false))] }),
        json!({ "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"], "Operations": [set("active", json!(false))] }),
        json!({ "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"] }),
        patch_op(json!([])),
    ] {
        let (status, _, err) = harness.patch_user(&ada_id, &payload).await;
        assert_400("invalid_envelope", status, &err, "invalidValue");
    }

    let deep = format!(
        "emails[{}type eq \"work\"{}].value",
        "(".repeat(40),
        ")".repeat(40)
    );
    for path in [
        r#"emails[type eq "work""#,
        r#"emails[type co "work"].value"#,
        r#"emails[type eq "x].value"#,
        r#"emails[primary eq "maybe"].value"#,
        r#"userName[value eq "ada"]"#,
        "userName.sub",
        "urn:ietf:params:scim:schemas:core:2.0:User",
        &deep,
    ] {
        let (status, _, err) = harness
            .patch_user(&ada_id, &pre(set(path, json!("x"))))
            .await;
        assert_400(path, status, &err, "invalidPath");
    }

    for path in [
        "id",
        "userName",
        "active",
        "emails",
        "emails.value",
        r#"emails[type eq "work"]"#,
        r#"emails[type eq "work"].value"#,
        r#"emails[primary eq "True"]"#,
        r#"emails[value eq "ada@example.test"].value"#,
    ] {
        let (status, _, err) = harness.patch_user(&ada_id, &pre(rm(path))).await;
        assert_400(path, status, &err, "mutability");
    }

    let s = |p: &str, v: &str| set(p, json!(v));
    for bad_op in [json!({ "op": "remove" }), rm(""), rm("   ")] {
        let (status, _, err) = harness.patch_user(&ada_id, &pre(bad_op)).await;
        assert_400("no_target", status, &err, "noTarget");
    }
    let id_bad = pre(s("id", "00000000-0000-4000-8000-000000000001"));
    let (status, _, err) = harness.patch_user(&ada_id, &id_bad).await;
    assert_400("id_mismatch", status, &err, "mutability");
    for bad_op in [
        json!({ "op": "merge", "path": "displayName", "value": "X" }),
        json!({ "op": "add", "path": "displayName" }),
        json!({ "op": "replace", "path": "displayName" }),
        json!({ "op": "replace", "value": "bad" }),
        set("userName", Value::Null),
        s("userName", "   "),
        s("active", "maybe"),
        s(r#"emails[type eq "work"].value"#, "bad"),
        s("displayName", "  \n  "),
    ] {
        let (status, _, err) = harness.patch_user(&ada_id, &pre(bad_op)).await;
        assert_400("invalid_value", status, &err, "invalidValue");
    }

    // Raw JSON duplicate / case-variant duplicate keys + canary non-echo check.
    let raw_op = |tail: &str| {
        format!(r#"{{"schemas":["urn:ietf:params:scim:api:messages:2.0:PatchOp"],{tail}}}"#)
    };
    for tail in [
        r#""Operations":[{"op":"replace","path":"active","value":false,"value":true}]"#,
        r#""Operations":[{"op":"replace","path":"active","value":false}],"operations":[]"#,
        r#""Operations":[{"op":"replace","OP":"add","path":"active","value":false}]"#,
        r#""Operations":[{"op":"replace","value":{"active":false,"ACTIVE":true}}]"#,
    ] {
        let (status, _, err) = scim_json_body(
            harness
                .send_raw_json(
                    Method::PATCH,
                    &format!("/scim/v2/Users/{ada_id}"),
                    &raw_op(tail),
                )
                .await,
        )
        .await;
        assert_400(tail, status, &err, "invalidSyntax");
    }
    let canary_raw = raw_op(
        r#""Operations":[{"op":"replace","path":"emails[type eq \"canary-secret\"","value":"x"}]"#,
    );
    let (status, _, err) = scim_json_body(
        harness
            .send_raw_json(
                Method::PATCH,
                &format!("/scim/v2/Users/{ada_id}"),
                &canary_raw,
            )
            .await,
    )
    .await;
    assert_400("canary", status, &err, "invalidPath");
    assert!(!err.to_string().contains("canary-secret"), "{err}");

    // Multi-operation 409 uniqueness collisions roll back op 1 completely.
    for (case, op) in [
        ("userName", s("userName", "BEA@EXAMPLE.TEST")),
        ("externalId", s("externalId", "ext-bea")),
        (
            "email",
            s(r#"emails[type eq "work"].value"#, "BEA@EXAMPLE.TEST"),
        ),
    ] {
        let (status, _, conflict) = harness.patch_user(&ada_id, &pre(op)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{case}: {conflict}");
        assert_scim_error(&conflict, "409", Some("uniqueness"));
    }

    // Ada is completely untouched after every 400 and 409 failure.
    let (status, _, ada_after) = scim_json_body(
        harness
            .get_authorized(&format!("/scim/v2/Users/{ada_id}"))
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ada_after}");
    assert_eq!(ada_after, ada_created);

    // 404 on unknown, malformed, non-Directory, unadopted NameID, and Owner-removed Users (zero writes).
    let unadopted_id = match UserDirectory::new(db.clone())
        .provision_login(
            VerifiedLogin::name_id("unadopted-patch-id", Some("Unadopted"), instant())
                .with_profile(VerifiedUserProfile::new(
                    Some("Unadopted"),
                    Some("unadopted-patch@example.test"),
                    Some(true),
                    None,
                )),
        )
        .await
        .unwrap()
    {
        LoginProvisioning::Provisioned(id) => id,
        other => panic!("unexpected {other:?}"),
    };
    harness.clock.advance(Duration::from_secs(10));
    assert_eq!(
        harness.delete_user(&bea_id).await.status(),
        StatusCode::NO_CONTENT
    );
    harness.clock.advance(Duration::from_secs(10));
    AccessLifecycleModule::new(db.clone(), WorkspaceModule::new(db.clone()))
        .with_directory_provisioning(DirectoryProvisioning::Configured)
        .remove_organization_member(
            &coral_test_support::change(owner.clone(), harness.clock.now().get(), '5'),
            &bea_user_id,
            &IfMatch::any(),
            None,
        )
        .await
        .unwrap();

    let org = OrganizationModule::new(db);
    let events_before_404 = org.list_lifecycle_events(&owner).await.unwrap().len();
    for missing in [
        "00000000-0000-4000-8000-000000000099",
        "not-a-user",
        owner.user_id().as_str(),
        unadopted_id.as_str(),
        bea_id.as_str(),
    ] {
        let (status, _, not_found) = harness
            .patch_user(missing, &patch_op(json!([set("active", json!(true))])))
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{missing}: {not_found}");
        assert_scim_error(&not_found, "404", None);
    }
    assert_eq!(
        org.list_lifecycle_events(&owner).await.unwrap().len(),
        events_before_404
    );
}

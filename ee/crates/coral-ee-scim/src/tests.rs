// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::http::{HeaderValue, Method, Request, StatusCode, header};
use axum::routing::{get, post};
use coral_db::UnixNanos;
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

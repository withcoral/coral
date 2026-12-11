use std::sync::{Arc, Mutex};

use aws_lc_rs::aead::{AES_128_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use aws_lc_rs::agreement::{self, ECDH_P256, PrivateKey, UnparsedPublicKey};
use aws_lc_rs::hkdf::{HKDF_SHA256, KeyType, Salt};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use coral_credentials::CredentialVault;
use coral_db::UnixNanos;
use coral_outbound::{EndpointUrl, PushEndpoint, PushError, PushHost, PushResponse};
use coral_test_support::{TestDatabase, provision_user};
use coral_workspace::{AuthenticatedUser, Denial, OrganizationModule, OrganizationRole};
use http::{HeaderMap, StatusCode};
use tracing::instrument::WithSubscriber as _;
use url::Url;
use zeroize::Zeroizing;

use crate::{
    Error, NotificationModule, PushEndpointRefusal, PushTransport, TEST_NOTIFICATION_BODY,
    TEST_NOTIFICATION_PATH, TEST_NOTIFICATION_TAG, TEST_NOTIFICATION_TITLE, WebPushConfig,
    WebPushSubscriptionInput,
};

const WEB_PUBLIC_URL: &str = "https://coral.example.test/";
const OPERATOR_PUSH_HOST: &str = "push.operator.test";
const OPERATOR_ENDPOINT: &str = "https://push.operator.test/sub/one";
const BUILTIN_ENDPOINT: &str = "https://fcm.googleapis.com/fcm/send/token-1";

#[derive(Clone, Debug)]
struct RecordedPush {
    endpoint: String,
    headers: HeaderMap,
    body: Vec<u8>,
}

struct FakePushTransport {
    sent: Mutex<Vec<RecordedPush>>,
    next_response: Mutex<Result<PushResponse, ()>>,
}

impl FakePushTransport {
    fn ok() -> Arc<Self> {
        Arc::new(Self {
            sent: Mutex::new(Vec::new()),
            next_response: Mutex::new(Ok(PushResponse {
                status: StatusCode::CREATED,
                retry_after: None,
                reason: None,
            })),
        })
    }

    fn set_status(&self, status: StatusCode, reason: Option<&str>) {
        *self.next_response.lock().expect("lock") = Ok(PushResponse {
            status,
            retry_after: None,
            reason: reason.map(str::to_owned),
        });
    }

    fn recorded(&self) -> Vec<RecordedPush> {
        self.sent.lock().expect("lock").clone()
    }
}

#[async_trait::async_trait]
impl PushTransport for FakePushTransport {
    async fn post(
        &self,
        endpoint: &EndpointUrl<PushEndpoint>,
        headers: HeaderMap,
        body: Vec<u8>,
    ) -> Result<PushResponse, PushError> {
        self.sent.lock().expect("lock").push(RecordedPush {
            endpoint: endpoint.as_url().as_str().to_owned(),
            headers,
            body,
        });
        match &*self.next_response.lock().expect("lock") {
            Ok(response) => Ok(response.clone()),
            Err(()) => Err(PushError::TimedOut),
        }
    }
}

struct BrowserKeys {
    private_key: PrivateKey,
    p256dh: String,
    auth_bytes: [u8; 16],
    auth: String,
}

impl BrowserKeys {
    fn generate() -> Self {
        let private_key = PrivateKey::generate(&ECDH_P256).expect("browser key");
        let public = private_key.compute_public_key().expect("public key");
        let mut auth_bytes = [0_u8; 16];
        aws_lc_rs::rand::fill(&mut auth_bytes).expect("random auth");
        Self {
            private_key,
            p256dh: URL_SAFE_NO_PAD.encode(public.as_ref()),
            auth_bytes,
            auth: URL_SAFE_NO_PAD.encode(auth_bytes),
        }
    }

    fn input(&self, endpoint: &str) -> WebPushSubscriptionInput {
        WebPushSubscriptionInput {
            endpoint: endpoint.to_owned(),
            p256dh: self.p256dh.clone(),
            auth: Zeroizing::new(self.auth.clone()),
        }
    }

    fn decrypt_aes128gcm(&self, body: &[u8]) -> Vec<u8> {
        struct Len(usize);
        impl KeyType for Len {
            fn len(&self) -> usize {
                self.0
            }
        }
        let salt: [u8; 16] = body.get(..16).expect("salt").try_into().expect("salt");
        let id_len = usize::from(*body.get(20).expect("idlen"));
        assert_eq!(id_len, 65, "uncompressed P-256 sender key");
        let sender_pub = body.get(21..21 + id_len).expect("sender key");
        let mut ciphertext = body.get(21 + id_len..).expect("ciphertext").to_vec();

        let own_pub = self.private_key.compute_public_key().expect("own pub");
        let mut ikm = [0_u8; 32];
        agreement::agree(
            &self.private_key,
            UnparsedPublicKey::new(&ECDH_P256, sender_pub),
            (),
            |ecdh| {
                Salt::new(HKDF_SHA256, &self.auth_bytes)
                    .extract(ecdh)
                    .expand(&[b"WebPush: info\0", own_pub.as_ref(), sender_pub], Len(32))
                    .expect("ikm")
                    .fill(&mut ikm)
                    .expect("fill");
                Ok(())
            },
        )
        .expect("agree");
        let prk = Salt::new(HKDF_SHA256, &salt).extract(&ikm);
        let mut cek = [0_u8; 16];
        prk.expand(&[b"Content-Encoding: aes128gcm\0"], Len(16))
            .expect("cek")
            .fill(&mut cek)
            .expect("fill cek");
        let mut nonce = [0_u8; 12];
        prk.expand(&[b"Content-Encoding: nonce\0"], Len(12))
            .expect("nonce")
            .fill(&mut nonce)
            .expect("fill nonce");
        let plaintext = LessSafeKey::new(UnboundKey::new(&AES_128_GCM, &cek).expect("key"))
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::empty(),
                &mut ciphertext,
            )
            .expect("decrypt");
        // Strip trailing 0x02 final-record delimiter and any trailing zero padding.
        let end = plaintext
            .iter()
            .rposition(|byte| *byte != 0)
            .expect("delimiter");
        assert_eq!(plaintext.get(end), Some(&2), "final record delimiter");
        plaintext.get(..end).expect("payload").to_vec()
    }
}

struct Fixture {
    db: TestDatabase,
    vault_dir: tempfile::TempDir,
    vault: CredentialVault,
    organization: OrganizationModule,
    transport: Arc<FakePushTransport>,
    owner: AuthenticatedUser,
    member: AuthenticatedUser,
}

impl Fixture {
    async fn new() -> Self {
        let db = TestDatabase::new(coral_db::migration_plan())
            .await
            .expect("test database");
        let owner = provision_user(db.database(), "owner", OrganizationRole::Owner).await;
        let member = provision_user(db.database(), "member", OrganizationRole::Member).await;
        let organization = OrganizationModule::new(db.database());
        let vault_dir = tempfile::tempdir().expect("vault dir");
        let vault = CredentialVault::open(&vault_dir.path().join("key")).expect("vault");
        Self {
            db,
            vault_dir,
            vault,
            organization,
            transport: FakePushTransport::ok(),
            owner,
            member,
        }
    }

    fn module(&self, config: WebPushConfig) -> NotificationModule {
        NotificationModule::new(
            self.db.database(),
            self.organization.clone(),
            self.vault.clone(),
            config,
            Arc::clone(&self.transport) as Arc<dyn PushTransport>,
        )
    }

    fn default_config() -> WebPushConfig {
        WebPushConfig {
            enabled: true,
            push_hosts: vec![PushHost::parse(OPERATOR_PUSH_HOST).expect("host")],
            web_public_url: Some(Url::parse(WEB_PUBLIC_URL).expect("url")),
        }
    }
}

fn at(seconds: i64) -> UnixNanos {
    UnixNanos::new(seconds * 1_000_000_000)
}

#[derive(Default)]
struct WarningRecorder {
    warnings: Arc<Mutex<Vec<String>>>,
}

struct MessageVisitor(Option<String>);

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = Some(format!("{value:?}"));
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.0 = Some(value.to_owned());
        }
    }
}

impl tracing::Subscriber for WarningRecorder {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= tracing::Level::WARN
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() != tracing::Level::WARN {
            return;
        }
        let mut visitor = MessageVisitor(None);
        event.record(&mut visitor);
        if let Some(message) = visitor.0 {
            self.warnings.lock().expect("lock").push(message);
        }
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[tokio::test]
async fn vapid_key_is_created_on_first_request_reused_and_replaced_when_undecryptable() {
    let f = Fixture::new().await;
    let module = f.module(Fixture::default_config());

    let first = module
        .web_push_settings(&f.member, at(1_765_000_000))
        .await
        .expect("settings");
    assert!(first.available);
    let first_key = first.vapid_public_key.expect("public key");
    assert_eq!(
        URL_SAFE_NO_PAD.decode(&first_key).expect("base64url").len(),
        65
    );

    let second = module
        .web_push_settings(&f.owner, at(1_765_000_010))
        .await
        .expect("settings");
    assert_eq!(second.vapid_public_key.as_deref(), Some(first_key.as_str()));

    // Rotate the `[credentials]` key so the stored VAPID private key can no longer decrypt.
    let new_vault =
        CredentialVault::open(&f.vault_dir.path().join("rotated.key")).expect("rotated vault");
    let rotated = NotificationModule::new(
        f.db.database(),
        f.organization.clone(),
        new_vault,
        Fixture::default_config(),
        Arc::clone(&f.transport) as Arc<dyn PushTransport>,
    );
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let subscriber = WarningRecorder {
        warnings: Arc::clone(&warnings),
    };
    let replaced = rotated
        .web_push_settings(&f.member, at(1_765_000_020))
        .with_subscriber(subscriber)
        .await
        .expect("replaced key");
    let replaced_key = replaced.vapid_public_key.expect("new public key");
    assert_ne!(replaced_key, first_key);
    let recorded_warnings = warnings.lock().expect("lock").clone();
    assert!(
        recorded_warnings
            .iter()
            .any(|msg| msg.contains("VAPID private key could not be decrypted")),
        "expected logged warning on VAPID replacement, got {recorded_warnings:?}"
    );

    // Subsequent calls reuse the newly generated key.
    let stable = rotated
        .web_push_settings(&f.member, at(1_765_000_030))
        .await
        .expect("stable key");
    assert_eq!(
        stable.vapid_public_key.as_deref(),
        Some(replaced_key.as_str())
    );
}

#[tokio::test]
async fn web_push_requires_enabled_config_and_https_web_public_url() {
    let f = Fixture::new().await;
    let keys = BrowserKeys::generate();

    // First save a subscription while enabled so we also verify `web_push = false`
    // keeps existing rows intact while refusing new subscriptions and test sends.
    let enabled = f.module(Fixture::default_config());
    enabled
        .save_web_push_subscription(&f.member, keys.input(OPERATOR_ENDPOINT), at(100))
        .await
        .expect("initial save");

    let unavailable_configs = [
        WebPushConfig {
            enabled: false,
            push_hosts: vec![PushHost::parse(OPERATOR_PUSH_HOST).expect("host")],
            web_public_url: Some(Url::parse(WEB_PUBLIC_URL).expect("url")),
        },
        WebPushConfig {
            enabled: true,
            push_hosts: vec![PushHost::parse(OPERATOR_PUSH_HOST).expect("host")],
            web_public_url: None,
        },
        WebPushConfig {
            enabled: true,
            push_hosts: vec![PushHost::parse(OPERATOR_PUSH_HOST).expect("host")],
            web_public_url: Some(Url::parse("http://127.0.0.1:8787").expect("url")),
        },
    ];

    for config in unavailable_configs {
        let module = f.module(config);
        let settings = module
            .web_push_settings(&f.member, at(110))
            .await
            .expect("settings");
        assert!(!settings.available);
        assert!(settings.vapid_public_key.is_none());

        let save_err = module
            .save_web_push_subscription(&f.member, keys.input(BUILTIN_ENDPOINT), at(110))
            .await
            .expect_err("save refused");
        assert!(matches!(save_err, Error::WebPushUnavailable));

        let send_err = module
            .send_test_web_push(&f.member, OPERATOR_ENDPOINT, at(110))
            .await
            .expect_err("test refused");
        assert!(matches!(send_err, Error::WebPushUnavailable));
    }
    assert!(f.transport.recorded().is_empty());

    // Turning web_push back on still finds the kept row and delivers a test push.
    enabled
        .send_test_web_push(&f.member, OPERATOR_ENDPOINT, at(120))
        .await
        .expect("existing row survived");
    assert_eq!(f.transport.recorded().len(), 1);
}

#[tokio::test]
async fn subscribing_refuses_disallowed_or_non_https_push_hosts() {
    let f = Fixture::new().await;
    let module = f.module(Fixture::default_config());
    let keys = BrowserKeys::generate();

    for (endpoint, expected) in [
        (
            "http://fcm.googleapis.com/fcm/send/token",
            PushEndpointRefusal::HttpsRequired,
        ),
        (
            "https://evil.example.test/push/token",
            PushEndpointRefusal::HostNotAllowed,
        ),
        ("not-a-url", PushEndpointRefusal::InvalidUrl),
    ] {
        let error = module
            .save_web_push_subscription(&f.member, keys.input(endpoint), at(200))
            .await
            .expect_err(endpoint);
        assert!(
            matches!(error, Error::InvalidPushEndpoint(refusal) if refusal == expected),
            "{endpoint}: {error:?}"
        );
    }
}

#[tokio::test]
async fn subscription_renews_last_seen_and_moves_to_another_user_on_same_endpoint() {
    let f = Fixture::new().await;
    let module = f.module(Fixture::default_config());
    let keys = BrowserKeys::generate();

    let created = module
        .save_web_push_subscription(&f.owner, keys.input(OPERATOR_ENDPOINT), at(100))
        .await
        .expect("owner subscribes");
    assert_eq!(created.created_at, at(100));
    assert_eq!(created.last_seen_at, at(100));

    // Same User reloading renews last_seen_at without changing id or created_at.
    let renewed = module
        .save_web_push_subscription(&f.owner, keys.input(OPERATOR_ENDPOINT), at(200))
        .await
        .expect("owner renews");
    assert_eq!(renewed.id, created.id);
    assert_eq!(renewed.created_at, at(100));
    assert_eq!(renewed.last_seen_at, at(200));

    // An out-of-order older timestamp must not move last_seen_at backwards.
    let stale_touch = module
        .save_web_push_subscription(&f.owner, keys.input(OPERATOR_ENDPOINT), at(150))
        .await
        .expect("stale touch");
    assert_eq!(stale_touch.id, created.id);
    assert_eq!(stale_touch.last_seen_at, at(200));

    let rotated_keys = BrowserKeys::generate();
    let stale_key_update = module
        .save_web_push_subscription(&f.owner, rotated_keys.input(OPERATOR_ENDPOINT), at(150))
        .await
        .expect("stale key update");
    assert_eq!(stale_key_update.id, created.id);
    assert_eq!(stale_key_update.last_seen_at, at(200));

    // Another User in the same browser profile takes over the endpoint.
    let moved = module
        .save_web_push_subscription(&f.member, keys.input(OPERATOR_ENDPOINT), at(300))
        .await
        .expect("member takes over");
    assert_ne!(moved.id, created.id);
    assert_eq!(moved.created_at, at(300));

    // A test sent for the first User finds no subscription and sends nothing.
    let err = module
        .send_test_web_push(&f.owner, OPERATOR_ENDPOINT, at(310))
        .await
        .expect_err("first user no longer owns subscription");
    assert!(matches!(err, Error::SubscriptionNotFound));
    assert!(f.transport.recorded().is_empty());

    // The first User cannot delete the second User's subscription either.
    assert!(
        !module
            .remove_web_push_subscription(&f.owner, OPERATOR_ENDPOINT)
            .await
            .expect("owner remove")
    );

    // The second User owns it and receives the test push.
    module
        .send_test_web_push(&f.member, OPERATOR_ENDPOINT, at(320))
        .await
        .expect("member receives test");
    assert_eq!(f.transport.recorded().len(), 1);
}

#[tokio::test]
async fn send_test_web_push_encrypts_declarative_payload_and_signs_vapid_token() {
    let f = Fixture::new().await;
    let module = f.module(Fixture::default_config());
    let keys = BrowserKeys::generate();

    let vapid_public = module
        .web_push_settings(&f.member, at(1_765_000_000))
        .await
        .expect("settings")
        .vapid_public_key
        .expect("vapid key");
    module
        .save_web_push_subscription(&f.member, keys.input(OPERATOR_ENDPOINT), at(1_765_000_010))
        .await
        .expect("subscribe");
    module
        .send_test_web_push(&f.member, OPERATOR_ENDPOINT, at(1_765_000_020))
        .await
        .expect("send test");

    let recorded = f.transport.recorded();
    assert_eq!(recorded.len(), 1);
    let push = recorded.first().expect("one push");
    assert_eq!(push.endpoint, OPERATOR_ENDPOINT);
    assert_eq!(
        push.headers
            .get("content-encoding")
            .and_then(|v| v.to_str().ok()),
        Some("aes128gcm")
    );
    assert_eq!(
        push.headers.get("urgency").and_then(|v| v.to_str().ok()),
        Some("high")
    );
    let auth = push
        .headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .expect("authorization header");
    let (token, key) = auth
        .strip_prefix("vapid t=")
        .and_then(|value| value.split_once(", k="))
        .expect("vapid header");
    assert_eq!(key, vapid_public);

    let key_bytes = URL_SAFE_NO_PAD.decode(key).expect("decode key");
    let (x, y) = key_bytes.get(1..).expect("coords").split_at(32);
    let decoding = jsonwebtoken::DecodingKey::from_ec_components(
        &URL_SAFE_NO_PAD.encode(x),
        &URL_SAFE_NO_PAD.encode(y),
    )
    .expect("decoding key");
    let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::ES256);
    validation.set_audience(&["https://push.operator.test"]);
    validation.validate_exp = false;
    let claims = jsonwebtoken::decode::<serde_json::Value>(token, &decoding, &validation)
        .expect("valid VAPID JWT")
        .claims;
    assert_eq!(
        claims.get("sub").and_then(serde_json::Value::as_str),
        Some(WEB_PUBLIC_URL)
    );

    let decrypted = keys.decrypt_aes128gcm(&push.body);
    let payload: serde_json::Value = serde_json::from_slice(&decrypted).expect("JSON payload");
    assert_eq!(
        payload,
        serde_json::json!({
            "web_push": 8030,
            "notification": {
                "title": TEST_NOTIFICATION_TITLE,
                "body": TEST_NOTIFICATION_BODY,
                "navigate": TEST_NOTIFICATION_PATH,
                "tag": TEST_NOTIFICATION_TAG,
            }
        })
    );

    // Non-2xx from the push service reports PushDeliveryRejected with HTTP status only
    // (never echoing untrusted upstream response-body text into errors or logs).
    f.transport
        .set_status(StatusCode::GONE, Some("subscription expired"));
    let rejected = module
        .send_test_web_push(&f.member, OPERATOR_ENDPOINT, at(1_765_000_030))
        .await
        .expect_err("rejected");
    assert!(matches!(
        rejected,
        Error::PushDeliveryRejected { status: 410 }
    ));
    assert!(!rejected.to_string().contains("subscription expired"));
}

#[tokio::test]
async fn disabled_organization_member_is_denied() {
    let f = Fixture::new().await;
    let module = f.module(Fixture::default_config());
    let keys = BrowserKeys::generate();

    // Save a subscription before disabling so we can prove denied writes change nothing.
    module
        .save_web_push_subscription(&f.member, keys.input(OPERATOR_ENDPOINT), at(490))
        .await
        .expect("initial save");

    // Disable `member`'s Organization Membership.
    let context = coral_workspace::ChangeContext::new(
        f.owner.clone(),
        at(500),
        coral_workspace::TraceId::current_or_new(),
    );
    f.organization
        .set_enabled(
            &context,
            f.member.user_id(),
            &coral_workspace::IfMatch::any(),
            false,
        )
        .await
        .expect("disable member");

    let assert_membership_required = |err: Error| {
        assert!(
            matches!(
                err,
                Error::Workspace(coral_workspace::Error::PermissionDenied(
                    Denial::OrganizationMembershipRequired
                ))
            ),
            "expected OrganizationMembershipRequired, got {err:?}"
        );
    };

    assert_membership_required(
        module
            .web_push_settings(&f.member, at(510))
            .await
            .expect_err("disabled member denied"),
    );
    assert_membership_required(
        module
            .save_web_push_subscription(&f.member, keys.input(BUILTIN_ENDPOINT), at(510))
            .await
            .expect_err("disabled member denied"),
    );
    assert_membership_required(
        module
            .save_web_push_subscription(&f.member, keys.input("not-a-url"), at(510))
            .await
            .expect_err("disabled member denied before input validation"),
    );
    let unavailable = f.module(WebPushConfig {
        enabled: false,
        push_hosts: Vec::new(),
        web_public_url: None,
    });
    assert_membership_required(
        unavailable
            .save_web_push_subscription(&f.member, keys.input(BUILTIN_ENDPOINT), at(510))
            .await
            .expect_err("disabled member denied before availability check"),
    );
    assert_membership_required(
        module
            .remove_web_push_subscription(&f.member, OPERATOR_ENDPOINT)
            .await
            .expect_err("disabled member denied"),
    );
    assert_membership_required(
        module
            .send_test_web_push(&f.member, OPERATOR_ENDPOINT, at(510))
            .await
            .expect_err("disabled member denied"),
    );
    assert!(f.transport.recorded().is_empty());

    // Re-enable `member`: the original subscription survived and the denied save did not land.
    let reenable_context = coral_workspace::ChangeContext::new(
        f.owner.clone(),
        at(520),
        coral_workspace::TraceId::current_or_new(),
    );
    f.organization
        .set_enabled(
            &reenable_context,
            f.member.user_id(),
            &coral_workspace::IfMatch::any(),
            true,
        )
        .await
        .expect("re-enable member");

    module
        .send_test_web_push(&f.member, OPERATOR_ENDPOINT, at(530))
        .await
        .expect("original subscription survived denied remove");
    assert_eq!(f.transport.recorded().len(), 1);
    let unsaved = module
        .send_test_web_push(&f.member, BUILTIN_ENDPOINT, at(530))
        .await
        .expect_err("denied save did not persist");
    assert!(matches!(unsaved, Error::SubscriptionNotFound));
}

#[derive(Default)]
struct FakeRequiredActionSource {
    actions: Mutex<Vec<coral_run::UserRequiredAction>>,
    non_terminal: Mutex<std::collections::HashSet<coral_run::RequiredActionRequest>>,
}

impl FakeRequiredActionSource {
    fn set(
        &self,
        actions: Vec<coral_run::UserRequiredAction>,
        non_terminal: impl IntoIterator<Item = coral_run::RequiredActionRequest>,
    ) {
        *self.actions.lock().expect("lock") = actions;
        *self.non_terminal.lock().expect("lock") = non_terminal.into_iter().collect();
    }
}

#[async_trait::async_trait]
impl crate::RequiredActionSource for FakeRequiredActionSource {
    async fn required_actions_for_users_in_transaction(
        &self,
        _tx: &mut coral_db::Transaction<'_>,
        users: &[coral_workspace::UserId],
    ) -> Result<Vec<coral_run::UserRequiredAction>, Error> {
        let allowed: std::collections::HashSet<&coral_workspace::UserId> = users.iter().collect();
        Ok(self
            .actions
            .lock()
            .expect("lock")
            .iter()
            .filter(|action| allowed.contains(&action.user_id))
            .cloned()
            .collect())
    }

    async fn non_terminal_required_actions_in_transaction(
        &self,
        _tx: &mut coral_db::Transaction<'_>,
        requests: &[coral_run::RequiredActionRequest],
    ) -> Result<std::collections::HashSet<coral_run::RequiredActionRequest>, Error> {
        let non_terminal = self.non_terminal.lock().expect("lock");
        Ok(requests
            .iter()
            .filter(|request| non_terminal.contains(*request))
            .cloned()
            .collect())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ShownNotification {
    subscription_id: String,
    summary: crate::NotificationSummary,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ClearedNotification {
    subscription_id: String,
    notification_id: String,
}

struct FakeChannel {
    shown: Mutex<Vec<ShownNotification>>,
    cleared: Mutex<Vec<ClearedNotification>>,
    fail_next_show: Mutex<Option<u16>>,
    fail_next_clear: Mutex<bool>,
    pause_next_show: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
}

impl FakeChannel {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            shown: Mutex::new(Vec::new()),
            cleared: Mutex::new(Vec::new()),
            fail_next_show: Mutex::new(None),
            fail_next_clear: Mutex::new(false),
            pause_next_show: Mutex::new(None),
        })
    }

    fn shown(&self) -> Vec<ShownNotification> {
        self.shown.lock().expect("lock").clone()
    }

    fn cleared(&self) -> Vec<ClearedNotification> {
        self.cleared.lock().expect("lock").clone()
    }

    fn fail_next_show(&self, status: u16) {
        *self.fail_next_show.lock().expect("lock") = Some(status);
    }

    fn fail_next_clear(&self) {
        *self.fail_next_clear.lock().expect("lock") = true;
    }

    fn pause_next_show(&self) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        *self.pause_next_show.lock().expect("lock") =
            Some((Arc::clone(&entered), Arc::clone(&release)));
        (entered, release)
    }
}

#[async_trait::async_trait]
impl crate::NotificationChannel for FakeChannel {
    fn channel_kind(&self) -> &'static str {
        "web_push"
    }

    async fn show(
        &self,
        subscription: &crate::SubscriptionTarget,
        notification: &crate::NotificationSummary,
        _now: UnixNanos,
    ) -> Result<(), Error> {
        let pause = self.pause_next_show.lock().expect("lock").take();
        if let Some((entered, release)) = pause {
            entered.notify_one();
            release.notified().await;
        }
        self.shown.lock().expect("lock").push(ShownNotification {
            subscription_id: subscription.subscription_id.clone(),
            summary: notification.clone(),
        });
        if let Some(status) = self.fail_next_show.lock().expect("lock").take() {
            return Err(Error::PushDeliveryRejected { status });
        }
        Ok(())
    }

    async fn clear(
        &self,
        subscription: &crate::SubscriptionTarget,
        notification_id: &str,
        _now: UnixNanos,
    ) -> Result<(), Error> {
        if std::mem::replace(&mut *self.fail_next_clear.lock().expect("lock"), false) {
            return Err(Error::PushDeliveryRejected { status: 503 });
        }
        self.cleared
            .lock()
            .expect("lock")
            .push(ClearedNotification {
                subscription_id: subscription.subscription_id.clone(),
                notification_id: notification_id.to_owned(),
            });
        Ok(())
    }
}

fn sample_approval(
    user: &AuthenticatedUser,
    uuid_suffix: &str,
    invoker: coral_run::RequiredActionInvoker,
    deadline: UnixNanos,
) -> coral_run::UserRequiredAction {
    let request = coral_run::RequiredActionRequest::parse(&format!(
        "approval/00000000-0000-4000-8000-000000000{uuid_suffix}"
    ))
    .expect("approval request");
    let id = request.id();
    coral_run::UserRequiredAction {
        user_id: user.user_id().clone(),
        request,
        provider_label: Some("GitHub".to_owned()),
        call_path: Some("coral.providers.github.createIssue".to_owned()),
        invoker,
        workspace_label: "Platform".to_owned(),
        deadline,
        action_path: format!("/workspaces/ws-1/approvals/{id}"),
    }
}

fn sample_connection(
    user: &AuthenticatedUser,
    uuid_suffix: &str,
    deadline: UnixNanos,
) -> coral_run::UserRequiredAction {
    let id = coral_provider::account::ConnectionRequestId::parse(&format!(
        "00000000-0000-4000-8000-000000000{uuid_suffix}"
    ))
    .expect("connection id");
    coral_run::UserRequiredAction {
        user_id: user.user_id().clone(),
        request: coral_run::RequiredActionRequest::AccountConnection(id),
        provider_label: Some("Linear".to_owned()),
        call_path: None,
        invoker: coral_run::RequiredActionInvoker::User,
        workspace_label: "Engineering".to_owned(),
        deadline,
        action_path: "/workspaces/ws-1/accounts/prov-linear".to_owned(),
    }
}

async fn notification_row_count(db: &coral_db::Database) -> usize {
    let mut tx = db.begin_read_snapshot().await.expect("read");
    let rows = crate::repository::list_all_notifications(&mut tx)
        .await
        .expect("list notifications");
    tx.commit().await.expect("commit");
    rows.len()
}

/// Catches: a Required Action that leaves a User's queue and returns sending a
/// second notification, or deleting the row before the underlying request is
/// terminal.
#[tokio::test]
async fn required_action_that_leaves_and_returns_sends_nothing_more_until_terminal() {
    let f = Fixture::new().await;
    let channel = FakeChannel::new();
    let module = f.module(Fixture::default_config()).with_channels(vec![
        Arc::clone(&channel) as Arc<dyn crate::NotificationChannel>
    ]);
    let keys = BrowserKeys::generate();
    let sub = module
        .save_web_push_subscription(&f.owner, keys.input(OPERATOR_ENDPOINT), at(100))
        .await
        .expect("subscribe");

    let action = sample_approval(
        &f.owner,
        "001",
        coral_run::RequiredActionInvoker::Agent {
            label: Some("Triage".to_owned()),
        },
        at(500),
    );
    let source = FakeRequiredActionSource::default();

    // First sighting delivers once.
    source.set(vec![action.clone()], [action.request.clone()]);
    module
        .deliver_required_actions(&source, at(110))
        .await
        .expect("pass 1");
    let shown = channel.shown();
    let [first_shown] = shown.as_slice() else {
        panic!("expected one shown notification: {shown:?}");
    };
    assert_eq!(first_shown.subscription_id, sub.id);
    assert_eq!(first_shown.summary.action_path, action.action_path);
    assert_eq!(channel.cleared(), Vec::new());
    assert_eq!(notification_row_count(&f.db.database()).await, 1);

    // Leaves the User's queue while still non-terminal: cleared, row kept.
    source.set(vec![], [action.request.clone()]);
    module
        .deliver_required_actions(&source, at(120))
        .await
        .expect("pass 2");
    let cleared = channel.cleared();
    let [first_cleared] = cleared.as_slice() else {
        panic!("expected one cleared notification: {cleared:?}");
    };
    assert_eq!(
        first_cleared.notification_id,
        first_shown.summary.notification_id
    );
    assert_eq!(
        notification_row_count(&f.db.database()).await,
        1,
        "non-terminal row stays in table so returning sends nothing more"
    );

    // Returns to the User's queue: sends nothing more.
    source.set(vec![action.clone()], [action.request.clone()]);
    module
        .deliver_required_actions(&source, at(130))
        .await
        .expect("pass 3");
    assert_eq!(channel.shown().len(), 1);
    assert_eq!(channel.cleared().len(), 1);

    // Leaves again and is now terminal: row is deleted, clear is not repeated.
    source.set(vec![], []);
    module
        .deliver_required_actions(&source, at(140))
        .await
        .expect("pass 4");
    assert_eq!(channel.shown().len(), 1);
    assert_eq!(channel.cleared().len(), 1);
    assert_eq!(notification_row_count(&f.db.database()).await, 0);
}

/// Catches: a Notification Subscription turned on after a Required Action's
/// first sighting retroactively receiving that earlier Required Action.
#[tokio::test]
async fn subscription_turned_on_after_first_sighting_gets_nothing_for_it() {
    let f = Fixture::new().await;
    let channel = FakeChannel::new();
    let module = f.module(Fixture::default_config()).with_channels(vec![
        Arc::clone(&channel) as Arc<dyn crate::NotificationChannel>
    ]);

    let sub1 = module
        .save_web_push_subscription(
            &f.owner,
            BrowserKeys::generate().input(OPERATOR_ENDPOINT),
            at(100),
        )
        .await
        .expect("sub1");

    let first_action = sample_approval(
        &f.owner,
        "010",
        coral_run::RequiredActionInvoker::User,
        at(500),
    );
    let source = FakeRequiredActionSource::default();
    source.set(vec![first_action.clone()], [first_action.request.clone()]);
    module
        .deliver_required_actions(&source, at(110))
        .await
        .expect("first sighting");
    let initial = channel.shown();
    let [first_shown] = initial.as_slice() else {
        panic!("expected one shown notification: {initial:?}");
    };
    assert_eq!(first_shown.subscription_id, sub1.id);

    // Turn on a second subscription after the first sighting.
    let sub2 = module
        .save_web_push_subscription(
            &f.owner,
            BrowserKeys::generate().input(BUILTIN_ENDPOINT),
            at(120),
        )
        .await
        .expect("sub2");

    // Next pass sends nothing to sub2 for first_action.
    module
        .deliver_required_actions(&source, at(125))
        .await
        .expect("pass after sub2");
    assert_eq!(channel.shown().len(), 1);

    // A later Required Action first seen after sub2 was turned on reaches both.
    let second_action = sample_connection(&f.owner, "011", at(600));
    source.set(
        vec![first_action.clone(), second_action.clone()],
        [first_action.request.clone(), second_action.request.clone()],
    );
    module
        .deliver_required_actions(&source, at(130))
        .await
        .expect("second action pass");

    let shown = channel.shown();
    assert_eq!(shown.len(), 3);
    let second_deliveries: Vec<&ShownNotification> = shown
        .iter()
        .filter(|item| item.summary.action_path == second_action.action_path)
        .collect();
    let [second_a, second_b] = second_deliveries.as_slice() else {
        panic!("expected two deliveries for second action: {second_deliveries:?}");
    };
    assert_eq!(
        second_a.summary.notification_id,
        second_b.summary.notification_id
    );
    let recipients: std::collections::HashSet<&str> = second_deliveries
        .iter()
        .map(|item| item.subscription_id.as_str())
        .collect();
    assert!(recipients.contains(sub1.id.as_str()));
    assert!(recipients.contains(sub2.id.as_str()));
}

/// Catches: two concurrent senders racing the same delivery mark and sending
/// twice.
#[tokio::test(flavor = "multi_thread")]
async fn two_senders_that_race_one_delivery_mark_send_once() {
    let f = Fixture::new().await;
    let channel = FakeChannel::new();
    let sender_a = f.module(Fixture::default_config()).with_channels(vec![
        Arc::clone(&channel) as Arc<dyn crate::NotificationChannel>
    ]);
    let sender_b = f.module(Fixture::default_config()).with_channels(vec![
        Arc::clone(&channel) as Arc<dyn crate::NotificationChannel>
    ]);

    sender_a
        .save_web_push_subscription(
            &f.owner,
            BrowserKeys::generate().input(OPERATOR_ENDPOINT),
            at(100),
        )
        .await
        .expect("subscribe");

    let action = sample_approval(
        &f.owner,
        "020",
        coral_run::RequiredActionInvoker::Agent {
            label: Some("Runner".to_owned()),
        },
        at(500),
    );
    let source = Arc::new(FakeRequiredActionSource::default());
    source.set(vec![action.clone()], [action.request.clone()]);

    // Pause sender_a inside channel.show while sender_b runs a full pass.
    let (entered, release) = channel.pause_next_show();
    let task_a = {
        let sender_a = sender_a.clone();
        let source = Arc::clone(&source);
        tokio::spawn(async move {
            sender_a
                .deliver_required_actions(source.as_ref(), at(110))
                .await
        })
    };
    entered.notified().await;

    sender_b
        .deliver_required_actions(source.as_ref(), at(110))
        .await
        .expect("racing sender_b");

    release.notify_one();
    task_a.await.expect("join").expect("sender_a");
    assert_eq!(channel.shown().len(), 1, "racing senders must send once");

    // Also race two senders directly with tokio::join! on a fresh action.
    let action_2 = sample_connection(&f.owner, "021", at(600));
    source.set(
        vec![action.clone(), action_2.clone()],
        [action.request.clone(), action_2.request.clone()],
    );
    let (res_a, res_b) = tokio::join!(
        sender_a.deliver_required_actions(source.as_ref(), at(120)),
        sender_b.deliver_required_actions(source.as_ref(), at(120)),
    );
    res_a.expect("concurrent a");
    res_b.expect("concurrent b");
    assert_eq!(
        channel.shown().len(),
        2,
        "concurrent passes must deliver the new action once"
    );
}

/// Catches: losing a delivery after a channel error or crashed sender, or
/// changing `notification_id` on a retry.
#[tokio::test]
async fn failed_send_and_lapsed_claim_retry_with_same_notification_id() {
    let f = Fixture::new().await;
    let channel = FakeChannel::new();
    let module = f.module(Fixture::default_config()).with_channels(vec![
        Arc::clone(&channel) as Arc<dyn crate::NotificationChannel>
    ]);

    let sub = module
        .save_web_push_subscription(
            &f.owner,
            BrowserKeys::generate().input(OPERATOR_ENDPOINT),
            at(100),
        )
        .await
        .expect("subscribe");

    let action = sample_approval(
        &f.owner,
        "030",
        coral_run::RequiredActionInvoker::User,
        at(500),
    );
    let source = FakeRequiredActionSource::default();
    source.set(vec![action.clone()], [action.request.clone()]);

    // First send fails -> claim is released, next pass retries with the same notification_id.
    channel.fail_next_show(503);
    module
        .deliver_required_actions(&source, at(110))
        .await
        .expect("pass with channel failure");
    let after_fail = channel.shown();
    let [first_attempt] = after_fail.as_slice() else {
        panic!("expected first failed attempt: {after_fail:?}");
    };
    let first_id = first_attempt.summary.notification_id.clone();

    module
        .deliver_required_actions(&source, at(115))
        .await
        .expect("retry pass");
    let after_retry = channel.shown();
    let [_, second_attempt] = after_retry.as_slice() else {
        panic!("expected two attempts after retry: {after_retry:?}");
    };
    assert_eq!(second_attempt.summary.notification_id, first_id);

    // Once marked sent, subsequent passes do not resend.
    module
        .deliver_required_actions(&source, at(120))
        .await
        .expect("steady pass");
    assert_eq!(channel.shown().len(), 2);

    // Simulate a crashed sender that claimed a fresh notification and never marked it sent.
    let crashed_action = sample_connection(&f.owner, "031", at(600));
    source.set(
        vec![action.clone(), crashed_action.clone()],
        [action.request.clone(), crashed_action.request.clone()],
    );
    let crashed_notification_id = "00000000-0000-4000-8000-0000000000cc".to_owned();
    {
        let db = f.db.database();
        let mut tx = db.begin().await.expect("begin");
        crate::repository::insert_notification_if_absent(
            &mut tx,
            &crate::repository::RequiredActionNotification {
                notification_id: crashed_notification_id.clone(),
                user_id: f.owner.user_id().clone(),
                request: crashed_action.request.clone(),
                first_seen_at: at(130),
                cleared_at: None,
            },
        )
        .await
        .expect("insert notification");
        assert!(
            crate::repository::try_claim_delivery(
                &mut tx,
                &crashed_notification_id,
                &sub.id,
                "crashed-token",
                at(130).saturating_add(crate::DELIVERY_CLAIM_TTL),
                at(130),
            )
            .await
            .expect("claim")
        );
        tx.commit().await.expect("commit");
    }

    // Before the claim lapses, another pass does not double-send.
    module
        .deliver_required_actions(&source, at(140))
        .await
        .expect("pass before claim expiry");
    assert_eq!(channel.shown().len(), 2);

    // After the claim lapses, the pass reclaims and sends with the exact same notification_id.
    module
        .deliver_required_actions(&source, at(130).saturating_add(crate::DELIVERY_CLAIM_TTL))
        .await
        .expect("pass after claim expiry");
    let after_reclaim = channel.shown();
    let [_, _, reclaimed] = after_reclaim.as_slice() else {
        panic!("expected reclaimed delivery: {after_reclaim:?}");
    };
    assert_eq!(reclaimed.summary.notification_id, crashed_notification_id);
}

/// Catches: `WebPushChannel` omitting `Urgency: high` or `TTL`, skipping host
/// re-validation at send time, or sending a push on `clear`.
#[tokio::test]
async fn web_push_channel_encrypts_declarative_payload_sets_ttl_rechecks_host_and_never_clears_by_push()
 {
    let f = Fixture::new().await;
    let module = f.module(Fixture::default_config());
    let keys = BrowserKeys::generate();
    module
        .save_web_push_subscription(&f.owner, keys.input(OPERATOR_ENDPOINT), at(100))
        .await
        .expect("subscribe");

    let agent_approval = sample_approval(
        &f.owner,
        "040",
        coral_run::RequiredActionInvoker::Agent {
            label: Some("Deployer".to_owned()),
        },
        at(230),
    );
    let source = FakeRequiredActionSource::default();
    source.set(
        vec![agent_approval.clone()],
        [agent_approval.request.clone()],
    );

    module
        .deliver_required_actions(&source, at(110))
        .await
        .expect("deliver via WebPushChannel");

    let pushes = f.transport.recorded();
    let [push] = pushes.as_slice() else {
        panic!("expected one recorded push: {pushes:?}");
    };
    assert_eq!(push.endpoint, OPERATOR_ENDPOINT);
    assert_eq!(push.headers.get("urgency").unwrap(), "high");
    assert_eq!(push.headers.get("ttl").unwrap(), "120");
    let plaintext = keys.decrypt_aes128gcm(&push.body);
    assert!(plaintext.len() < crate::MAX_DECLARATIVE_PAYLOAD_BYTES);
    let parsed: serde_json::Value = serde_json::from_slice(&plaintext).expect("json");
    assert_eq!(
        parsed.get("web_push").and_then(serde_json::Value::as_u64),
        Some(8030)
    );
    let notification = parsed
        .get("notification")
        .and_then(serde_json::Value::as_object)
        .expect("notification object");
    assert_eq!(
        notification
            .get("title")
            .and_then(serde_json::Value::as_str),
        Some("Deployer needs approval")
    );
    assert_eq!(
        notification.get("body").and_then(serde_json::Value::as_str),
        Some("GitHub: coral.providers.github.createIssue · Platform")
    );
    assert_eq!(
        notification
            .get("navigate")
            .and_then(serde_json::Value::as_str),
        Some(agent_approval.action_path.as_str())
    );
    assert!(
        notification
            .get("tag")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|tag| !tag.is_empty())
    );
    assert!(!notification.contains_key("requireInteraction"));

    // Clearing sends no push.
    source.set(vec![], []);
    module
        .deliver_required_actions(&source, at(120))
        .await
        .expect("clear pass");
    assert_eq!(f.transport.recorded().len(), 1);

    // Removing the operator push host prevents any later send to that stored subscription.
    let restricted = f.module(WebPushConfig {
        enabled: true,
        push_hosts: Vec::new(),
        web_public_url: Some(Url::parse(WEB_PUBLIC_URL).expect("url")),
    });
    let next_action = sample_connection(&f.owner, "041", at(300));
    source.set(vec![next_action.clone()], [next_action.request.clone()]);
    restricted
        .deliver_required_actions(&source, at(130))
        .await
        .expect("restricted host pass");
    assert_eq!(
        f.transport.recorded().len(),
        1,
        "disallowed host must not receive a push at send time"
    );
}

/// Catches: deleting a terminal notification before `clear` succeeds on a live
/// subscription, or reclaiming a lapsed claim after the notification was cleared.
#[tokio::test]
async fn failed_clear_retries_before_deletion_and_cleared_claim_cannot_be_reclaimed() {
    let f = Fixture::new().await;
    let channel = FakeChannel::new();
    let module = f.module(Fixture::default_config()).with_channels(vec![
        Arc::clone(&channel) as Arc<dyn crate::NotificationChannel>
    ]);
    let sub = module
        .save_web_push_subscription(
            &f.owner,
            BrowserKeys::generate().input(OPERATOR_ENDPOINT),
            at(100),
        )
        .await
        .expect("subscribe");

    let action = sample_approval(
        &f.owner,
        "050",
        coral_run::RequiredActionInvoker::User,
        at(500),
    );
    let source = FakeRequiredActionSource::default();
    source.set(vec![action.clone()], [action.request.clone()]);
    module
        .deliver_required_actions(&source, at(110))
        .await
        .expect("deliver");
    assert_eq!(channel.shown().len(), 1);

    // Request becomes terminal, but `clear` fails on the first attempt: row stays so next pass retries `clear`.
    source.set(vec![], []);
    channel.fail_next_clear();
    module
        .deliver_required_actions(&source, at(120))
        .await
        .expect("pass with failed clear");
    assert_eq!(channel.cleared(), Vec::new());
    assert_eq!(notification_row_count(&f.db.database()).await, 1);

    // Next pass succeeds on `clear` and then deletes the terminal row.
    module
        .deliver_required_actions(&source, at(130))
        .await
        .expect("retry clear");
    assert_eq!(channel.cleared().len(), 1);
    assert_eq!(notification_row_count(&f.db.database()).await, 0);

    // Verify a lapsed claim on an already-cleared notification cannot be reclaimed.
    let cleared_notification_id = "00000000-0000-4000-8000-0000000000dd".to_owned();
    let db = f.db.database();
    let mut tx = db.begin().await.expect("begin");
    crate::repository::insert_notification_if_absent(
        &mut tx,
        &crate::repository::RequiredActionNotification {
            notification_id: cleared_notification_id.clone(),
            user_id: f.owner.user_id().clone(),
            request: action.request.clone(),
            first_seen_at: at(140),
            cleared_at: None,
        },
    )
    .await
    .expect("insert");
    assert!(
        crate::repository::try_claim_delivery(
            &mut tx,
            &cleared_notification_id,
            &sub.id,
            "tok-1",
            at(140).saturating_add(crate::DELIVERY_CLAIM_TTL),
            at(140),
        )
        .await
        .expect("initial claim")
    );
    crate::repository::mark_notification_cleared(&mut tx, &cleared_notification_id, at(150))
        .await
        .expect("mark cleared");
    assert!(
        !crate::repository::try_claim_delivery(
            &mut tx,
            &cleared_notification_id,
            &sub.id,
            "tok-2",
            at(200).saturating_add(crate::DELIVERY_CLAIM_TTL),
            at(200),
        )
        .await
        .expect("reclaim must be refused once cleared")
    );
    tx.commit().await.expect("commit");
}

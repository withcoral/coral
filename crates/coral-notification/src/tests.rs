use std::sync::{Arc, Mutex};

use aws_lc_rs::agreement::{ECDH_P256, PrivateKey};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use coral_credentials::CredentialVault;
use coral_db::UnixNanos;
use coral_outbound::PushHost;
use coral_test_support::{TestDatabase, provision_user};
use coral_workspace::{AuthenticatedUser, Denial, OrganizationModule, OrganizationRole};
use tracing::instrument::WithSubscriber as _;
use url::Url;
use zeroize::Zeroizing;

use crate::{
    Error, NotificationModule, PushEndpointRefusal, WebPushConfig, WebPushSubscriptionInput,
};

const WEB_PUBLIC_URL: &str = "https://coral.example.test/";
const OPERATOR_PUSH_HOST: &str = "push.operator.test";
const OPERATOR_ENDPOINT: &str = "https://push.operator.test/sub/one";
const BUILTIN_ENDPOINT: &str = "https://fcm.googleapis.com/fcm/send/token-1";

struct BrowserKeys {
    p256dh: String,
    auth: String,
}

impl BrowserKeys {
    fn generate() -> Self {
        let private_key = PrivateKey::generate(&ECDH_P256).expect("browser key");
        let public = private_key.compute_public_key().expect("public key");
        let mut auth_bytes = [0_u8; 16];
        aws_lc_rs::rand::fill(&mut auth_bytes).expect("random auth");
        Self {
            p256dh: URL_SAFE_NO_PAD.encode(public.as_ref()),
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
}

struct Fixture {
    db: TestDatabase,
    vault_dir: tempfile::TempDir,
    vault: CredentialVault,
    organization: OrganizationModule,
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
    // keeps existing rows intact while refusing new subscriptions.
    let enabled = f.module(Fixture::default_config());
    let created = enabled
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
    }

    // Turning web_push back on still finds the kept row and renews it in place.
    let renewed = enabled
        .save_web_push_subscription(&f.member, keys.input(OPERATOR_ENDPOINT), at(120))
        .await
        .expect("existing row survived");
    assert_eq!(renewed.id, created.id);
    assert_eq!(renewed.created_at, at(100));
    assert_eq!(renewed.last_seen_at, at(120));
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

    // The first User cannot delete the second User's subscription.
    assert!(
        !module
            .remove_web_push_subscription(&f.owner, OPERATOR_ENDPOINT)
            .await
            .expect("owner remove")
    );

    // The second User owns it and can remove it.
    assert!(
        module
            .remove_web_push_subscription(&f.member, OPERATOR_ENDPOINT)
            .await
            .expect("member remove")
    );
}

#[tokio::test]
async fn disabled_organization_member_is_denied() {
    let f = Fixture::new().await;
    let module = f.module(Fixture::default_config());
    let keys = BrowserKeys::generate();

    // Save a subscription before disabling so we can prove denied writes change nothing.
    let saved = module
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

    let renewed = module
        .save_web_push_subscription(&f.member, keys.input(OPERATOR_ENDPOINT), at(530))
        .await
        .expect("original subscription survived denied remove");
    assert_eq!(renewed.id, saved.id);
    assert!(
        !module
            .remove_web_push_subscription(&f.member, BUILTIN_ENDPOINT)
            .await
            .expect("denied save did not persist")
    );
}

#![allow(clippy::unwrap_used, reason = "test setup and assertions")]

use super::*;
use coral_auth::user_tokens::{retire_user_grants_in_transaction, test_web_session_digest};
use coral_test_support::{TestDatabase, provision_user};
use coral_workspace::OrganizationRole;

struct SignedIn {
    user: AuthenticatedUser,
    session: String,
}

impl SignedIn {
    async fn new(db: &TestDatabase, id: &str, role: OrganizationRole) -> Self {
        let user = provision_user(db.database(), id, role).await;
        let session = test_web_session_digest(&db.database(), user.user_id(), UnixNanos::new(0))
            .await
            .unwrap();
        Self { user, session }
    }

    async fn register(&self, push: &WebPush, url: &str, now: UnixNanos) -> Result<(), Error> {
        push.register(&self.user, &self.session, url, P256DH, AUTH, now)
            .await
    }
}

struct Fixture {
    database: TestDatabase,
    dir: tempfile::TempDir,
    owner: SignedIn,
    member: SignedIn,
}

impl Fixture {
    async fn new() -> Self {
        let database = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
        Self {
            owner: SignedIn::new(&database, "user:a", OrganizationRole::Owner).await,
            member: SignedIn::new(&database, "user:b", OrganizationRole::Member).await,
            database,
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn instance(&self, file: &str, hosts: Option<PushHosts>) -> WebPush {
        WebPush::new(
            self.database.database(),
            CredentialVault::open(&self.dir.path().join(file)).unwrap(),
            hosts,
        )
    }

    fn push(&self) -> WebPush {
        self.instance("original", Some(PushHosts::default()))
    }
}

#[tokio::test]
async fn first_use_across_instances_and_recovery_agree_on_one_public_key() {
    let fixture = Fixture::new().await;
    let left = fixture.push();
    let right = fixture.push();
    let (one, two) = tokio::join!(
        left.public_key(&fixture.owner.user),
        right.public_key(&fixture.member.user)
    );
    let key = one.unwrap();
    assert_eq!(key, two.unwrap());
    assert_eq!(URL_SAFE_NO_PAD.decode(&key).unwrap().len(), 65);
    assert_eq!(
        key,
        fixture
            .push()
            .public_key(&fixture.owner.user)
            .await
            .unwrap()
    );

    let replacement = fixture
        .instance("replacement", Some(PushHosts::default()))
        .public_key(&fixture.member.user)
        .await
        .unwrap();
    assert_ne!(key, replacement);
    assert_eq!(
        replacement,
        fixture
            .instance("replacement", Some(PushHosts::default()))
            .public_key(&fixture.owner.user)
            .await
            .unwrap()
    );
}

const P256DH: &str =
    "BLn9b-VR0ca83knDNZ32dCHGyjJp-1riX9ZTN40MqV8K_LpQmLqxC_DoHvqvFXO_nGdAB4W9dogZb_sM-uV4JbY";
const AUTH: &str = "_ordMnz7uTCmrpBTeUV4Bw";

#[tokio::test]
async fn signed_out_registration_cannot_take_a_browser_from_its_new_owner() {
    let fixture = Fixture::new().await;
    let push = fixture.push();
    let url = "https://fcm.googleapis.com/send/shared";
    let db = fixture.database.database();
    let mut tx = db.begin().await.unwrap();
    retire_user_grants_in_transaction(&mut tx, fixture.owner.user.user_id())
        .await
        .unwrap();
    tx.commit().await.unwrap();
    fixture
        .member
        .register(&push, url, UnixNanos::new(2))
        .await
        .unwrap();
    let before = repository::subscription_snapshot(&db).await.unwrap();
    assert!(matches!(
        fixture.owner.register(&push, url, UnixNanos::new(1)).await,
        Err(Error::PermissionDenied)
    ));
    assert_eq!(
        repository::subscription_snapshot(&db).await.unwrap(),
        before
    );
}

#[tokio::test]
async fn a_browser_moves_to_its_new_user_and_only_that_user_can_remove_it() {
    let fixture = Fixture::new().await;
    let push = fixture.push();
    let url = "https://fcm.googleapis.com/send/private";
    fixture
        .owner
        .register(&push, url, UnixNanos::new(2_000_000))
        .await
        .unwrap();
    // A second instance handles the transfer with its clock 1 ms behind.
    fixture
        .member
        .register(&fixture.push(), url, UnixNanos::new(1_000_000))
        .await
        .unwrap();
    assert!(!push.remove(&fixture.owner.user, url).await.unwrap());
    // A delayed page load cannot move the browser back or recreate it after removal.
    let db = fixture.database.database();
    for removed in [false, true] {
        if removed {
            assert!(push.remove(&fixture.member.user, url).await.unwrap());
        }
        let before = repository::subscription_snapshot(&db).await.unwrap();
        push.renew(
            &fixture.owner.user,
            url,
            P256DH,
            AUTH,
            UnixNanos::new(3_000_000),
        )
        .await
        .unwrap();
        assert_eq!(
            repository::subscription_snapshot(&db).await.unwrap(),
            before
        );
    }
    assert!(!push.remove(&fixture.member.user, url).await.unwrap());
}

#[tokio::test]
async fn overflow_evicts_the_least_recently_used_browser_and_favors_the_incoming_one_on_ties() {
    let url = |id| format!("https://fcm.googleapis.com/send/{id}");
    for (incoming_time, previous_owner, evicted) in [
        (1, false, None),
        (1, true, None),
        (2, true, Some(2)),
        (22, false, Some(2)),
    ] {
        let fixture = Fixture::new().await;
        let push = fixture.push();
        for id in 1..=20 {
            fixture
                .owner
                .register(&push, &url(id), UnixNanos::new(id))
                .await
                .unwrap();
        }
        push.renew(
            &fixture.owner.user,
            &url(1),
            P256DH,
            AUTH,
            UnixNanos::new(21),
        )
        .await
        .unwrap();
        // A slower request that authenticated earlier must not undo a renewal.
        push.renew(
            &fixture.owner.user,
            &url(1),
            P256DH,
            AUTH,
            UnixNanos::new(1),
        )
        .await
        .unwrap();
        if previous_owner {
            fixture
                .member
                .register(&push, &url(21), UnixNanos::new(1))
                .await
                .unwrap();
        }
        let db = fixture.database.database();
        let before = repository::subscription_snapshot(&db).await.unwrap();
        let result = fixture
            .owner
            .register(&push, &url(21), UnixNanos::new(incoming_time))
            .await;
        let Some(evicted) = evicted else {
            assert!(matches!(result, Err(Error::RegistrationConflict)));
            assert_eq!(
                repository::subscription_snapshot(&db).await.unwrap(),
                before
            );
            continue;
        };
        result.unwrap();
        assert!(!push.remove(&fixture.member.user, &url(21)).await.unwrap());
        assert!(push.remove(&fixture.owner.user, &url(21)).await.unwrap());
        for id in 1..=20 {
            assert_eq!(
                push.remove(&fixture.owner.user, &url(id)).await.unwrap(),
                id != evicted,
                "browser {id}, incoming time {incoming_time}"
            );
        }
    }
}

#[tokio::test]
async fn refused_registrations_leave_all_subscriptions_unchanged() {
    let fixture = Fixture::new().await;
    let url = "https://push.example.test:8443/send/private";
    let push = fixture.instance(
        "original",
        Some(PushHosts::new(&["push.example.test".into()]).unwrap()),
    );
    let now = UnixNanos::new(1);
    fixture.owner.register(&push, url, now).await.unwrap();
    let public_key = push.public_key(&fixture.owner.user).await.unwrap();
    let db = fixture.database.database();
    let before = repository::subscription_snapshot(&db).await.unwrap();
    let off = fixture.instance("original", None);
    let vendors = fixture.push();
    assert!(matches!(
        off.public_key(&fixture.owner.user).await,
        Err(Error::Disabled)
    ));
    assert!(matches!(
        fixture.member.register(&off, url, now).await,
        Err(Error::Disabled)
    ));
    assert!(matches!(
        fixture.member.register(&vendors, url, now).await,
        Err(Error::HostNotAllowed)
    ));
    assert!(matches!(
        fixture
            .member
            .register(&push, "http://push.example.test/", now)
            .await,
        Err(Error::Endpoint)
    ));
    let off_curve = URL_SAFE_NO_PAD.encode([4; 65]);
    for (key, secret) in [
        (P256DH, "AA"),
        ("bad", AUTH),
        (off_curve.as_str(), AUTH),
        (P256DH, "!"),
    ] {
        assert!(matches!(
            push.register(
                &fixture.member.user,
                &fixture.member.session,
                url,
                key,
                secret,
                now
            )
            .await,
            Err(Error::BrowserKeys)
        ));
    }
    coral_test_support::set_upstream_disabled(
        &fixture.database.database(),
        fixture.member.user.user_id(),
        true,
    )
    .await;
    assert!(matches!(
        fixture.member.register(&push, url, now).await,
        Err(Error::PermissionDenied)
    ));
    assert!(matches!(
        push.public_key(&fixture.member.user).await,
        Err(Error::PermissionDenied)
    ));
    assert_eq!(
        public_key,
        push.public_key(&fixture.owner.user).await.unwrap()
    );
    assert_eq!(
        repository::subscription_snapshot(&db).await.unwrap(),
        before
    );
    assert!(off.remove(&fixture.owner.user, url).await.unwrap());
}

/// Exercise the transport boundary without sending anything. The native VAPID
/// helper drops :8443 and uses the message TTL as the token lifetime.
#[test]
fn an_encrypted_post_can_use_a_clock_selected_expiry_and_the_full_origin() {
    use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation};
    use web_push_native::{WebPushBuilder, p256::pkcs8::EncodePrivateKey as _};
    let key = SecretKey::generate();
    let stored = key.to_bytes();
    let signing = SecretKey::from_slice(&stored)
        .unwrap()
        .to_pkcs8_der()
        .unwrap();
    let browser = SecretKey::generate();
    let auth = [7; 16];
    let mut post = WebPushBuilder::new(
        "https://push.example.test:8443/send/1".parse().unwrap(),
        browser.public_key(),
        auth,
    )
    .with_valid_duration(std::time::Duration::from_secs(30))
    .build("hello")
    .unwrap();
    let claims = serde_json::json!({"aud":"https://push.example.test:8443", "sub":"https://reef.example.test", "exp":3600});
    let token = jsonwebtoken::encode(
        &Header::new(Algorithm::ES256),
        &claims,
        &EncodingKey::from_ec_der(signing.as_bytes()),
    )
    .unwrap();
    let public = key.public_key().as_affine().to_sec1_point(false);
    let encoded = URL_SAFE_NO_PAD.encode(public.as_bytes());
    post.headers_mut().insert(
        "authorization",
        format!("vapid t={token}, k={encoded}").parse().unwrap(),
    );
    assert_eq!(post.method(), "POST");
    assert_eq!(post.headers()["ttl"], "30");
    assert_eq!(post.headers()["content-encoding"], "aes128gcm");
    let mut validation = Validation::new(Algorithm::ES256);
    validation.validate_exp = false;
    validation.set_audience(&["https://push.example.test:8443"]);
    let verified = jsonwebtoken::decode::<serde_json::Value>(
        &token,
        &DecodingKey::from_ec_der(public.as_bytes()),
        &validation,
    )
    .unwrap();
    assert_eq!(verified.claims.get("exp"), Some(&serde_json::json!(3600)));
    assert_eq!(
        web_push_native::decrypt(post.into_body(), &browser, &auth).unwrap(),
        b"hello"
    );
}

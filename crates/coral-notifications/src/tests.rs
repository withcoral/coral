#![allow(clippy::unwrap_used, reason = "test setup and assertions")]

use super::*;
use coral_auth::user_tokens::{retire_user_grants_in_transaction, test_web_session_digest};
use coral_db::Clock as _;
use coral_test_support::{ManualClock, TestDatabase, provision_user};
use coral_workspace::OrganizationRole;
use std::time::Duration;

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

    async fn register(&self, push: &WebPush, url: &str, at: i64) -> Result<(), Error> {
        let change = SubscriptionChange::Register(&self.session);
        push.update_subscription(&self.user, change, url, P256DH, AUTH, UnixNanos::new(at))
            .await
    }

    async fn renew(&self, push: &WebPush, url: &str, at: i64) {
        let change = SubscriptionChange::Renew;
        push.update_subscription(&self.user, change, url, P256DH, AUTH, UnixNanos::new(at))
            .await
            .unwrap();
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
    let f = Fixture::new().await;
    let left = f.push();
    let right = f.push();
    let (one, two) = tokio::join!(
        left.public_key(&f.owner.user),
        right.public_key(&f.member.user)
    );
    let key = one.unwrap();
    assert_eq!(key, two.unwrap());
    assert_eq!(URL_SAFE_NO_PAD.decode(&key).unwrap().len(), 65);
    assert_eq!(key, f.push().public_key(&f.owner.user).await.unwrap());

    let recovered = || f.instance("replacement", Some(PushHosts::default()));
    let replacement = recovered().public_key(&f.member.user).await.unwrap();
    assert_ne!(key, replacement);
    assert_eq!(
        replacement,
        recovered().public_key(&f.owner.user).await.unwrap()
    );
}

const P256DH: &str =
    "BLn9b-VR0ca83knDNZ32dCHGyjJp-1riX9ZTN40MqV8K_LpQmLqxC_DoHvqvFXO_nGdAB4W9dogZb_sM-uV4JbY";
const AUTH: &str = "_ordMnz7uTCmrpBTeUV4Bw";

#[tokio::test]
async fn only_the_idle_browser_expires_at_thirty_days_even_after_the_session_expires() {
    let f = Fixture::new().await;
    let push = f.push();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let idle = "https://fcm.googleapis.com/send/idle";
    let active = "https://fcm.googleapis.com/send/active";
    let now = clock.now();
    for url in [idle, active] {
        f.member.register(&push, url, now.get()).await.unwrap();
    }
    clock.advance(Duration::from_hours(24));
    let now = clock.now();
    let db = f.database.database();
    let before = repository::subscription_snapshot(&db).await.unwrap();
    assert!(matches!(
        f.member.register(&push, idle, now.get()).await,
        Err(Error::PermissionDenied)
    ));
    assert_eq!(
        repository::subscription_snapshot(&db).await.unwrap(),
        before
    );
    f.member.renew(&push, active, now.get()).await;
    clock.advance(Duration::from_hours(29 * 24) - Duration::from_nanos(1));
    assert_eq!(push.expire_idle(clock.now()).await.unwrap(), 0);
    clock.advance(Duration::from_nanos(1));
    assert_eq!(push.expire_idle(clock.now()).await.unwrap(), 1);
    assert!(!push.remove(&f.member.user, idle).await.unwrap());
    clock.advance(Duration::from_hours(24));
    assert_eq!(push.expire_idle(clock.now()).await.unwrap(), 1);
    assert!(!push.remove(&f.member.user, active).await.unwrap());
}

#[tokio::test]
async fn expiry_cannot_delete_a_concurrent_transfer_to_an_active_browser() {
    let f = Fixture::new().await;
    let push = f.push();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let url = "https://fcm.googleapis.com/send/transferred";
    f.member
        .register(&push, url, clock.now().get())
        .await
        .unwrap();
    clock.advance(Duration::from_hours(30 * 24));
    let now = clock.now();
    let fresh = SignedIn {
        session: test_web_session_digest(&f.database.database(), f.owner.user.user_id(), now)
            .await
            .unwrap(),
        user: f.owner.user.clone(),
    };
    let peer = f.push();
    let (registered, expired) =
        tokio::join!(fresh.register(&peer, url, now.get()), push.expire_idle(now));
    registered.unwrap();
    expired.unwrap();
    assert!(push.remove(&fresh.user, url).await.unwrap());
}

#[tokio::test]
async fn postgres_rechecks_last_use_when_expiry_waited_for_a_renewal() {
    coral_test_support::database_only!(Postgres);
    let f = Fixture::new().await;
    let push = f.push();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let url = "https://fcm.googleapis.com/send/renewing";
    f.member
        .register(&push, url, clock.now().get())
        .await
        .unwrap();
    clock.advance(Duration::from_hours(30 * 24));
    let now = clock.now();

    // Leave the renewal uncommitted so the pass sees the old last use.
    let db = f.database.database();
    let mut tx = db.begin().await.unwrap();
    let browser = Subscription::parse(&PushHosts::default(), url, P256DH, AUTH).unwrap();
    repository::renew(&mut tx, f.member.user.user_id(), &browser.endpoint, now)
        .await
        .unwrap();
    let peer = f.push();
    let pass = tokio::spawn(async move { peer.expire_idle(now).await });
    // Wait for the DELETE to reach this row before releasing the lock.
    tokio::time::timeout(coral_test_support::EVENTUALLY, async {
        loop {
            assert!(!pass.is_finished(), "expiry must wait for the renewal");
            let waiting: Vec<(bool,)> = tx
                .fetch_all_sql(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted \
                 AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
                    sea_query::Values(Vec::new()),
                )
                .await
                .unwrap();
            if waiting == [(true,)] {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(pass.await.unwrap().unwrap(), 0);
    assert!(push.remove(&f.member.user, url).await.unwrap());
}

#[tokio::test]
async fn a_pass_leaves_excess_idle_browsers_for_the_next_pass() {
    let f = Fixture::new().await;
    let push = f.push();
    let clock = ManualClock::starting_at(UnixNanos::new(0));
    let now = clock.now();
    for group in 0..=EXPIRY_BATCH / MAX_BROWSERS {
        let user = format!("user:batch-{group}");
        let member = SignedIn::new(&f.database, &user, OrganizationRole::Member).await;
        let start = group * MAX_BROWSERS;
        for id in start..(start + MAX_BROWSERS).min(EXPIRY_BATCH + 1) {
            let url = format!("https://fcm.googleapis.com/send/{id}");
            member.register(&push, &url, now.get()).await.unwrap();
        }
    }
    clock.advance(Duration::from_hours(30 * 24));
    let now = clock.now();
    assert_eq!(push.expire_idle(now).await.unwrap(), EXPIRY_BATCH);
    assert_eq!(push.expire_idle(now).await.unwrap(), 1);
}

#[tokio::test]
async fn only_a_live_registration_can_move_a_browser_between_users() {
    let f = Fixture::new().await;
    let db = f.database.database();
    let push = f.push();
    let url = "https://fcm.googleapis.com/send/shared";
    f.owner.register(&push, url, 2_000_000).await.unwrap();
    // A second instance handles the transfer with its clock 1 ms behind.
    f.member.register(&f.push(), url, 1_000_000).await.unwrap();
    assert!(!push.remove(&f.owner.user, url).await.unwrap());

    let transferred = repository::subscription_snapshot(&db).await.unwrap();
    f.owner.renew(&push, url, 3_000_000).await;
    assert_eq!(
        repository::subscription_snapshot(&db).await.unwrap(),
        transferred
    );

    let mut tx = db.begin().await.unwrap();
    retire_user_grants_in_transaction(&mut tx, f.owner.user.user_id())
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(matches!(
        f.owner.register(&push, url, 2_000_000).await,
        Err(Error::PermissionDenied)
    ));
    assert_eq!(
        repository::subscription_snapshot(&db).await.unwrap(),
        transferred
    );

    assert!(push.remove(&f.member.user, url).await.unwrap());
    f.member.renew(&push, url, 4_000_000).await;
    assert!(!push.remove(&f.member.user, url).await.unwrap());
}

#[tokio::test]
async fn renewal_only_advances_last_use_even_when_it_carries_an_old_secret() {
    let f = Fixture::new().await;
    let db = f.database.database();
    let push = f.push();
    let url = "https://fcm.googleapis.com/send/renew";
    f.owner.register(&push, url, 2).await.unwrap();
    let mut expected = repository::subscription_snapshot(&db).await.unwrap();
    let old_secret = URL_SAFE_NO_PAD.encode([7; 16]);
    for at in [1, 3] {
        push.update_subscription(
            &f.owner.user,
            SubscriptionChange::Renew,
            url,
            P256DH,
            &old_secret,
            UnixNanos::new(at),
        )
        .await
        .unwrap();
        for (_, _, _, last_use) in &mut expected {
            *last_use = UnixNanos::new(at.max(2));
        }
        assert_eq!(
            repository::subscription_snapshot(&db).await.unwrap(),
            expected
        );
    }
}

#[tokio::test]
async fn overflow_keeps_the_incoming_browser_even_when_its_clock_is_behind() {
    let url = |id| format!("https://fcm.googleapis.com/send/{id}");
    for (incoming_time, previous_owner) in [(1, false), (1, true), (2, true), (22, false)] {
        let f = Fixture::new().await;
        let push = f.push();
        for id in 1..=20 {
            f.owner.register(&push, &url(id), id).await.unwrap();
        }
        f.owner.renew(&push, &url(1), 21).await;
        if previous_owner {
            f.member.register(&push, &url(21), 1).await.unwrap();
        }
        f.owner
            .register(&push, &url(21), incoming_time)
            .await
            .unwrap();
        assert!(!push.remove(&f.member.user, &url(21)).await.unwrap());
        assert!(push.remove(&f.owner.user, &url(21)).await.unwrap());
        // Renewing browser 1 made browser 2 the oldest existing browser.
        for id in 1..=20 {
            assert_eq!(
                push.remove(&f.owner.user, &url(id)).await.unwrap(),
                id != 2,
                "browser {id}, incoming time {incoming_time}"
            );
        }
    }
}

#[tokio::test]
async fn refused_registrations_leave_all_subscriptions_unchanged() {
    let f = Fixture::new().await;
    let url = "https://push.example.test:8443/send/private";
    let push = f.instance(
        "original",
        Some(PushHosts::new(&["push.example.test".into()]).unwrap()),
    );
    let now = 1;
    f.owner.register(&push, url, now).await.unwrap();
    let public_key = push.public_key(&f.owner.user).await.unwrap();
    let db = f.database.database();
    let before = repository::subscription_snapshot(&db).await.unwrap();
    let off = f.instance("original", None);
    let vendors = f.push();
    assert!(matches!(
        off.public_key(&f.owner.user).await,
        Err(Error::Disabled)
    ));
    assert!(matches!(
        f.member.register(&off, url, now).await,
        Err(Error::Disabled)
    ));
    assert!(matches!(
        f.member.register(&vendors, url, now).await,
        Err(Error::HostNotAllowed)
    ));
    assert!(matches!(
        f.member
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
            push.update_subscription(
                &f.member.user,
                SubscriptionChange::Register(&f.member.session),
                url,
                key,
                secret,
                UnixNanos::new(now)
            )
            .await,
            Err(Error::BrowserKeys)
        ));
    }
    coral_test_support::set_upstream_disabled(
        &f.database.database(),
        f.member.user.user_id(),
        true,
    )
    .await;
    assert!(matches!(
        f.member.register(&push, url, now).await,
        Err(Error::PermissionDenied)
    ));
    assert!(matches!(
        push.public_key(&f.member.user).await,
        Err(Error::PermissionDenied)
    ));
    assert_eq!(public_key, push.public_key(&f.owner.user).await.unwrap());
    assert_eq!(
        repository::subscription_snapshot(&db).await.unwrap(),
        before
    );
    assert!(off.remove(&f.owner.user, url).await.unwrap());
}

/// Exercise the transport boundary without sending anything. The native VAPID
/// helper drops :8443 and uses the message TTL as the token lifetime.
#[test]
fn an_encrypted_post_can_use_an_explicit_expiry_and_the_full_origin() {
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

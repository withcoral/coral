#![allow(clippy::unwrap_used, reason = "test setup and assertions")]

use super::*;
use crate::approval_repository as deliveries;
use crate::delivery::{Departed, Rejection};
use coral_db::Clock as _;
use coral_test_support::{ManualClock, TestDatabase, provision_user};
use coral_workspace::OrganizationRole;
use http::StatusCode;
use std::time::Duration;

struct SignedIn {
    user: AuthenticatedUser,
}

impl SignedIn {
    async fn new(db: &TestDatabase, id: &str, role: OrganizationRole) -> Self {
        Self {
            user: provision_user(db.database(), id, role).await,
        }
    }

    async fn register(&self, push: &WebPush, url: &str, at: i64) -> Result<(), Error> {
        push.begin_registration(&self.user, url, P256DH, AUTH)
            .await?
            .commit(UnixNanos::new(at))
            .await
    }

    async fn renew(&self, push: &WebPush, url: &str, at: i64) {
        push.begin_registration(&self.user, url, P256DH, AUTH)
            .await
            .unwrap()
            .renew(UnixNanos::new(at))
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
            "https://reef.example.test",
            DestinationPolicy::default(),
        )
        .unwrap()
    }

    fn push(&self) -> WebPush {
        self.instance("original", Some(PushHosts::default()))
    }

    fn owner_recipient(&self, approval: &str) -> deliveries::Recipient {
        let mut recipient = Self::recipient(&self.owner, &format!("approval/{approval}"));
        recipient.stamp = UnixNanos::new(1);
        recipient
    }

    /// A User's own request, as `kind/id`.
    fn recipient(who: &SignedIn, request: &str) -> deliveries::Recipient {
        deliveries::Recipient {
            workspace: coral_workspace::WorkspaceId::parse("11111111-1111-4111-8111-111111111111")
                .unwrap(),
            request: coral_run::RequiredActionRequest::parse(request).unwrap(),
            user: who.user.user_id().clone(),
            stamp: UnixNanos::new(0),
        }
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
/// A hold that the tests pass in: any length does.
const HOLD: Duration = Duration::from_secs(10);

#[tokio::test]
async fn only_the_idle_browser_expires_at_thirty_days() {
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
    let peer = f.push();
    let (registered, expired) = tokio::join!(
        f.owner.register(&peer, url, now.get()),
        push.expire_idle(now)
    );
    registered.unwrap();
    expired.unwrap();
    assert!(push.remove(&f.owner.user, url).await.unwrap());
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
    repository::register(
        &mut tx,
        &push.vault,
        f.member.user.user_id(),
        &browser,
        now,
        false,
    )
    .await
    .unwrap()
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
async fn renewal_cannot_reclaim_a_transferred_browser() {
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

    assert!(push.remove(&f.member.user, url).await.unwrap());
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
        push.begin_registration(&f.owner.user, url, P256DH, &old_secret)
            .await
            .unwrap()
            .renew(UnixNanos::new(at))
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
            push.begin_registration(&f.member.user, url, key, secret)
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

#[tokio::test]
async fn a_test_requires_current_ownership_and_the_current_deployment_policy() {
    let f = Fixture::new().await;
    let endpoint = "https://127.0.0.1:8443/send/private";
    let push = f.instance(
        "original",
        Some(PushHosts::new(&["127.0.0.1".into()]).unwrap()),
    );
    push.public_key(&f.owner.user).await.unwrap();
    f.owner.register(&push, endpoint, 1).await.unwrap();
    f.member.register(&push, endpoint, 2).await.unwrap();
    let now = UnixNanos::new(3);
    let db = f.database.database();
    let before = repository::subscription_snapshot(&db).await.unwrap();
    assert!(matches!(
        push.send_test(&f.owner.user, endpoint, now).await,
        Err(Error::NotRegistered)
    ));
    assert!(matches!(
        f.instance("original", None)
            .send_test(&f.member.user, endpoint, now)
            .await,
        Err(Error::Disabled)
    ));
    assert!(matches!(
        f.push().send_test(&f.member.user, endpoint, now).await,
        Err(Error::HostNotAllowed)
    ));
    assert!(matches!(
        push.send_test(&f.member.user, endpoint, now).await,
        Err(Error::HostNotAllowed)
    ));
    assert!(matches!(
        push.send_test(&f.member.user, endpoint, now.saturating_add(IDLE_LIMIT))
            .await,
        Err(Error::NotRegistered)
    ));
    assert_eq!(
        repository::subscription_snapshot(&db).await.unwrap(),
        before
    );
}

#[tokio::test]
async fn only_the_live_claim_can_complete_an_observed_delivery() {
    const LEASE: Duration = crate::ApprovalDeliveries::LEASE;

    let f = Fixture::new().await;
    let clock = ManualClock::starting_at(UnixNanos::new(1));
    let now = clock.now();
    let first = f.push();
    let second = f.push();
    let url = "https://fcm.googleapis.com/send/phone";
    f.owner.register(&first, url, now.get()).await.unwrap();
    let recipient = f.owner_recipient("22222222-2222-4222-8222-222222222222");
    first.observe_approval(&recipient, now, now).await.unwrap();
    f.owner
        .register(&first, "https://fcm.googleapis.com/send/late", now.get())
        .await
        .unwrap();
    second.observe_approval(&recipient, now, now).await.unwrap();
    let outstanding =
        async |push: &WebPush, at| deliveries::due(&push.database, at, 2).await.unwrap();
    let mut due = outstanding(&first, now).await;
    let candidate = due.pop().unwrap();
    assert!(due.is_empty(), "the late browser receives no backlog");
    let other = outstanding(&second, now).await.pop().unwrap();
    let until = now.saturating_add(LEASE);
    let (left, right) = tokio::join!(
        deliveries::claim(&first.database, candidate, now, until),
        deliveries::claim(&second.database, other, now, until)
    );
    let ((Some(lost), None) | (None, Some(lost))) = (left.unwrap(), right.unwrap()) else {
        panic!("one sender must win");
    };
    assert!(outstanding(&first, now).await.is_empty());
    clock.advance(LEASE);
    let now = clock.now();
    let recovered = outstanding(&second, now).await.pop().unwrap();
    let holder = deliveries::claim(&second.database, recovered, now, now.saturating_add(LEASE))
        .await
        .unwrap()
        .unwrap();
    assert!(!lost.finish(&first.database, now).await.unwrap());
    let mut tx = first.database.begin_read_snapshot().await.unwrap();
    assert!(holder.current(&mut tx, now).await.unwrap());
    tx.commit().await.unwrap();
    assert!(holder.finish(&first.database, now).await.unwrap());
    clock.advance(Duration::from_mins(1));
    let now = clock.now();
    first.observe_approval(&recipient, now, now).await.unwrap();
    assert!(outstanding(&first, now).await.is_empty());
    f.member.register(&second, url, now.get()).await.unwrap();
    first.observe_approval(&recipient, now, now).await.unwrap();
    let mut due = outstanding(&first, now).await;
    assert!(due.pop().is_some(), "no original subscription remains");
    assert!(
        due.is_empty(),
        "the transferred endpoint no longer belongs to the Owner"
    );
}

/// A retry that ignores its wait hammers a failing service, and one that
/// holds up other deliveries leaves a healthy browser unnotified. A late
/// result that counted would undo the newer claim's.
///
/// Each send ends with a push service's answer, so the waits and the count
/// of failed attempts are the ones a real answer leaves. The whole table of
/// answers and waits is tested beside `Rejection::wait`.
#[tokio::test]
async fn a_failed_attempt_waits_alone_and_a_late_result_changes_nothing() {
    const LEASE: Duration = ApprovalDeliveries::LEASE;
    const FIRST_WAIT: Duration = Duration::from_secs(10);
    const ASKED_WAIT: Duration = Duration::from_mins(2);

    let f = Fixture::new().await;
    let push = f.push();
    let clock = Arc::new(ManualClock::starting_at(UnixNanos::new(1)));
    let start = clock.now();
    let digest = |url: &str| repository::digest(&PushHosts::default().endpoint(url).unwrap());
    let slow = "https://fcm.googleapis.com/send/slow";
    let healthy = "https://fcm.googleapis.com/send/healthy";
    for url in [slow, healthy] {
        f.owner.register(&push, url, start.get()).await.unwrap();
    }
    let first = f.owner_recipient("22222222-2222-4222-8222-222222222222");
    push.observe_approval(&first, start, start).await.unwrap();
    let db = &push.database;
    // The deliveries due at `at`, as (browser, request, failed attempts).
    let due = async |at| {
        let mut due: Vec<_> = deliveries::due(db, at, 8)
            .await
            .unwrap()
            .into_iter()
            .map(|due| {
                (
                    due.browser.clone(),
                    due.recipient.request.id(),
                    due.attempts,
                )
            })
            .collect();
        due.sort();
        due
    };
    let claim = async |browser: &str, at: UnixNanos| {
        let due = deliveries::due(db, at, 8).await.unwrap();
        let due = due.into_iter().find(|due| due.browser == digest(browser));
        deliveries::claim(db, due.unwrap(), at, at.saturating_add(LEASE))
            .await
            .unwrap()
            .unwrap()
    };
    let next = async |at| deliveries::next_due(db, at).await.unwrap();
    let answered = |status, asked| Err(Rejection::refused(Rejection::reason(status, false), asked));
    let busy = |asked| answered(StatusCode::SERVICE_UNAVAILABLE, asked);
    let settle = async |claim: &deliveries::Claim, sent| {
        push.settle(claim, sent, clock.as_ref()).await.unwrap();
    };

    // The healthy browser's send ends while the slow one's is still out.
    let waiting = claim(slow, start).await;
    settle(&claim(healthy, start).await, Ok(())).await;
    settle(&waiting, busy(None)).await;
    let retry_at = start.saturating_add(FIRST_WAIT);
    assert_eq!(due(start).await, []);
    assert_eq!(next(start).await, Some(retry_at), "the pass wakes for it");

    // A request seen during the wait is due at once, on both browsers.
    let second = f.owner_recipient("33333333-3333-4333-8333-333333333333");
    push.observe_approval(&second, start, start).await.unwrap();
    let fresh = second.request.id();
    let mut both = [
        (digest(slow), fresh.clone(), 0),
        (digest(healthy), fresh.clone(), 0),
    ];
    both.sort();
    assert_eq!(due(start).await, both);
    // An answer that refuses for good completes the delivery, as acceptance does.
    let refused = answered(StatusCode::BAD_REQUEST, Some(ASKED_WAIT));
    settle(&claim(slow, start).await, refused).await;
    settle(&claim(healthy, start).await, Ok(())).await;

    clock.advance(FIRST_WAIT.checked_sub(Duration::from_nanos(1)).unwrap());
    assert_eq!(due(clock.now()).await, []);
    clock.advance(Duration::from_nanos(1));
    let failed_once = [(digest(slow), first.request.id(), 1)];
    assert_eq!(due(clock.now()).await, failed_once);

    // The second attempt answers only after its claim lapsed and another
    // sender took the delivery.
    let late = claim(slow, clock.now()).await;
    clock.advance(LEASE);
    let now = clock.now();
    let holder = claim(slow, now).await;
    for sent in [busy(None), Ok(())] {
        settle(&late, sent).await;
        assert_eq!(due(now).await, [], "the late result freed nothing");
        assert_eq!(next(now).await, Some(now.saturating_add(LEASE)));
    }
    // The service asks for more than the twenty seconds of a second wait.
    settle(&holder, busy(Some(ASKED_WAIT))).await;
    assert_eq!(next(now).await, Some(now.saturating_add(ASKED_WAIT)));
    clock.advance(ASKED_WAIT.checked_sub(Duration::from_nanos(1)).unwrap());
    assert_eq!(due(clock.now()).await, []);
    clock.advance(Duration::from_nanos(1));
    assert_eq!(
        due(clock.now()).await,
        [(digest(slow), first.request.id(), 2)],
        "the late result counted as no attempt"
    );

    // No Run waits on these requests, as after a decision, an expiry or a
    // lost role: the delivery that waits to retry leaves with its request.
    let passes = ApprovalDeliveries::new(push.clone(), clock.clone());
    assert!(!passes.batch(clock.now(), Departed::Discard).await.unwrap());
    assert_eq!(due(clock.now()).await, []);
    assert_eq!(next(clock.now()).await, None);
}

#[tokio::test]
async fn an_owner_whose_membership_changed_is_notified_again() {
    let f = Fixture::new().await;
    let push = f.push();
    let now = UnixNanos::new(1);
    let url = "https://fcm.googleapis.com/send/owner";
    f.owner.register(&push, url, now.get()).await.unwrap();
    let mut recipient = f.owner_recipient("33333333-3333-4333-8333-333333333333");
    let outstanding = async || deliveries::due(&push.database, now, 2).await.unwrap();

    push.observe_approval(&recipient, now, now).await.unwrap();
    let sent = outstanding().await.pop().unwrap();
    let until = now.saturating_add(ApprovalDeliveries::LEASE);
    let claim = deliveries::claim(&push.database, sent, now, until)
        .await
        .unwrap()
        .unwrap();
    assert!(claim.finish(&push.database, now).await.unwrap());

    push.observe_approval(&recipient, now, now).await.unwrap();
    assert!(
        outstanding().await.is_empty(),
        "the same Membership was already notified"
    );

    // Demoted and promoted again: no cleanup ran in between.
    recipient.stamp = UnixNanos::new(2);
    push.observe_approval(&recipient, now, now).await.unwrap();
    assert_eq!(
        outstanding().await.len(),
        1,
        "the new delivery replaces the finished one"
    );
}

#[tokio::test]
async fn cleanup_reaches_every_page_even_with_web_push_disabled() {
    let fixture = Fixture::new().await;
    let push = fixture.push();
    let clock = Arc::new(ManualClock::starting_at(UnixNanos::new(1)));
    let now = clock.now();
    let url = "https://fcm.googleapis.com/send/owner";
    fixture.owner.register(&push, url, now.get()).await.unwrap();
    // Simulate observed approvals that have all left the queue: one more
    // than a page holds.
    for _ in 0..=deliveries::CLEANUP_PAGE {
        let recipient = fixture.owner_recipient(&uuid::Uuid::new_v4().to_string());
        push.observe_approval(&recipient, now, now).await.unwrap();
    }
    assert!(
        !deliveries::due(&push.database, now, 1)
            .await
            .unwrap()
            .is_empty()
    );
    let disabled = ApprovalDeliveries::new(fixture.instance("original", None), clock);
    disabled.discard_obsolete().await.unwrap();
    assert!(
        deliveries::due(&push.database, now, 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(push.remove(&fixture.owner.user, url).await.unwrap());
}

/// A send before the hold ends interrupts a User who is answering in the
/// assistant. A browser enabled during the hold must not get the backlog.
#[tokio::test]
async fn a_held_request_is_due_only_when_its_hold_ends_and_skips_a_late_browser() {
    let f = Fixture::new().await;
    let push = f.push();
    let clock = ManualClock::starting_at(UnixNanos::new(1));
    let seen = clock.now();
    let phone = "https://fcm.googleapis.com/send/phone";
    f.member.register(&push, phone, seen.get()).await.unwrap();
    let requests = [
        "approval/22222222-2222-4222-8222-222222222222",
        "connection/33333333-3333-4333-8333-333333333333",
    ];
    let observe = async |at: UnixNanos| {
        for request in requests {
            let recipient = Fixture::recipient(&f.member, request);
            push.observe_approval(&recipient, at, at.saturating_add(HOLD))
                .await
                .unwrap();
        }
    };
    let due = async |at| {
        let mut due: Vec<_> = deliveries::due(&push.database, at, 8)
            .await
            .unwrap()
            .into_iter()
            .map(|due| due.recipient.request.to_string())
            .collect();
        due.sort();
        due
    };
    let next = async |at| deliveries::next_due(&push.database, at).await.unwrap();

    observe(seen).await;
    assert_eq!(due(seen).await, [""; 0]);
    assert_eq!(next(seen).await, Some(seen.saturating_add(HOLD)));

    clock.advance(Duration::from_secs(4));
    let late = "https://fcm.googleapis.com/send/late";
    f.member
        .register(&push, late, clock.now().get())
        .await
        .unwrap();
    // A later look at the same request restarts nothing.
    observe(clock.now()).await;
    assert_eq!(next(clock.now()).await, Some(seen.saturating_add(HOLD)));

    clock.advance(Duration::from_secs(6) - Duration::from_nanos(1));
    assert_eq!(due(clock.now()).await, [""; 0]);
    clock.advance(Duration::from_nanos(1));
    assert_eq!(
        due(clock.now()).await,
        requests,
        "one delivery for each request: the late browser has none"
    );
    assert_eq!(next(clock.now()).await, None);
}

/// A connection request keeps its id when it leaves and returns. If its
/// delivery stayed, the returned request would send on the old hold, or,
/// once sent, never again.
#[tokio::test]
async fn a_request_that_left_is_dropped_at_once_and_starts_anew_when_it_returns() {
    let f = Fixture::new().await;
    let push = f.push();
    let clock = Arc::new(ManualClock::starting_at(UnixNanos::new(1)));
    let phone = "https://fcm.googleapis.com/send/phone";
    f.member
        .register(&push, phone, clock.now().get())
        .await
        .unwrap();
    push.public_key(&f.member.user).await.unwrap();
    // No Run waits on this request: it has left the queue.
    let gone = Fixture::recipient(&f.member, "connection/44444444-4444-4444-8444-444444444444");
    let observe = async |at: UnixNanos| {
        push.observe_approval(&gone, at, at.saturating_add(HOLD))
            .await
            .unwrap();
    };
    let next = async |at| deliveries::next_due(&push.database, at).await.unwrap();
    let passes = ApprovalDeliveries::new(push.clone(), clock.clone());

    // It leaves during its hold.
    let seen = clock.now();
    observe(seen).await;
    assert_eq!(next(seen).await, Some(seen.saturating_add(HOLD)));
    clock.advance(Duration::from_secs(1));
    assert!(!passes.batch(clock.now(), Departed::Discard).await.unwrap());
    assert_eq!(next(seen).await, None, "the held delivery left with it");

    // It returns before the first hold would have ended.
    clock.advance(Duration::from_secs(8));
    let returned = clock.now();
    observe(returned).await;
    assert_eq!(
        next(returned).await,
        Some(returned.saturating_add(HOLD)),
        "the returned request starts a new hold"
    );

    // It is sent, then leaves and returns again.
    clock.advance(HOLD);
    let now = clock.now();
    let sent = deliveries::due(&push.database, now, 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let until = now.saturating_add(ApprovalDeliveries::LEASE);
    let claim = deliveries::claim(&push.database, sent, now, until)
        .await
        .unwrap()
        .unwrap();
    assert!(claim.finish(&push.database, now).await.unwrap());
    observe(now).await;
    assert_eq!(next(now).await, None, "a sent request is not sent again");
    assert!(!passes.batch(now, Departed::Discard).await.unwrap());
    observe(now).await;
    assert_eq!(
        next(now).await,
        Some(now.saturating_add(HOLD)),
        "the request that returned after its send notifies again"
    );
}

/// Catches: a pass that any committed change wakes, which reads the whole
/// queue for nothing, and a pass that does not hear the queue signal and
/// waits out its backstop.
#[tokio::test]
async fn a_pass_reads_again_for_a_ring_of_the_queue_signal_and_for_no_other_commit() {
    use std::sync::atomic::{AtomicBool, Ordering};
    // A backstop that does not come during the test.
    const LONG: Duration = Duration::from_secs(3600);
    let f = Fixture::new().await;
    let push = f.push();
    let clock = Arc::new(ManualClock::starting_at(UnixNanos::new(1)));
    let phone = "https://fcm.googleapis.com/send/phone";
    f.member.register(&push, phone, 1).await.unwrap();
    let passes = ApprovalDeliveries::new(push.clone(), clock);
    // Passes follow one another, as bootstrap runs them, until a ring ends
    // the one that waits. The first pass subscribes before `commits`
    // unrelated commits and the ring: `join!` polls it first.
    let passes_until_a_ring = async |commits: i64| {
        let rang = AtomicBool::new(false);
        let run = async {
            while !rang.load(Ordering::SeqCst) {
                passes.batch_then_wait(LONG).await.unwrap();
            }
        };
        let write = async {
            for commit in 0..commits {
                f.member.renew(&push, phone, 20 + commit).await;
            }
            rang.store(true, Ordering::SeqCst);
            let mut tx = push.database.begin().await.unwrap();
            tx.ring_on_commit(coral_run::history_repository::NOTIFICATION_QUEUE);
            tx.commit().await.unwrap();
        };
        tokio::time::timeout(
            coral_test_support::EVENTUALLY,
            Box::pin(async { tokio::join!(run, write) }),
        )
        .await
        .expect("the ring ends the pass that waits");
    };

    let sent = || f.database.statements_sent();
    let start = sent();
    Box::pin(passes_until_a_ring(0)).await;
    let quiet = sent() - start;
    let start = sent();
    f.member.renew(&push, phone, 10).await;
    let renewal = sent() - start;
    let start = sent();
    Box::pin(passes_until_a_ring(2)).await;
    let busy = sent() - start;
    assert_eq!(
        busy.checked_sub(quiet),
        Some(renewal * 2),
        "a commit that rings nothing starts no read of the queue"
    );
}

#![expect(
    clippy::indexing_slicing,
    reason = "tests index known request and payload arrays"
)]

use std::sync::Arc;

use chrono::{TimeZone as _, Utc};
use coral_db::UnixNanos;
use coral_edition::test_fixtures::SwitchedEdition;
use coral_edition::{Edition, EditionCheck, EnterpriseFeatureId};
use coral_outbound::{Configured, DestinationPolicy, EndpointUrl, NetworkAccess};
use coral_test_support::{ManualClock, TestDatabase, provision_user};
use coral_workspace::OrganizationRole;
use serde_json::{Value, json};
use url::Url;
use wiremock::matchers::{body_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};
use zeroize::Zeroizing;

use crate::{
    CloudBootConfig, CloudCollectionMethod, CloudError, CloudModule, CloudStateSnapshot,
    CloudSubscriptionState, CloudToken, CloudTokenError, ExecutionsPausedReason,
    MAX_BUCKETS_PER_PUSH,
};

const VALID_TOKEN: &str = "cell_tok_0123456789abcdef0123456789abcdef";

fn instant(minute: u32, second: u32) -> UnixNanos {
    let nanos = Utc
        .with_ymd_and_hms(2026, 12, 4, 14, minute, second)
        .single()
        .and_then(|dt| dt.timestamp_nanos_opt())
        .expect("valid timestamp");
    UnixNanos::new(nanos)
}

fn loopback_policy() -> DestinationPolicy {
    DestinationPolicy::new(NetworkAccess::HttpAndHttps, NetworkAccess::Deny)
}

fn token() -> CloudToken {
    CloudToken::new(Zeroizing::new(VALID_TOKEN.to_owned())).expect("valid token")
}

fn edition_pair() -> (Arc<SwitchedEdition>, EditionCheck) {
    let source = Arc::new(SwitchedEdition::default());
    let check = EditionCheck::new(Arc::clone(&source) as Arc<dyn coral_edition::EditionSource>);
    (source, check)
}

fn boot_config(
    database: Arc<coral_db::Database>,
    clock: &ManualClock,
    policy: DestinationPolicy,
    url: EndpointUrl<Configured>,
    edition: EditionCheck,
) -> CloudBootConfig {
    CloudBootConfig {
        database,
        clock: Arc::new(clock.clone()),
        policy,
        url,
        token: token(),
        edition,
        human_interface: Url::parse("https://acme.withcoral.cloud").expect("org host"),
    }
}

// Catches: reading another member's directory data without Owner authority,
// losing accepted invitations beyond the first page, or accepting a partial list.
#[tokio::test]
async fn only_owners_can_read_all_active_member_email_pages() {
    let db = TestDatabase::new(coral_db::migration_plan()).await.unwrap();
    let owner = provision_user(db.database(), "owner", OrganizationRole::Owner).await;
    let member = provision_user(db.database(), "member", OrganizationRole::Member).await;
    let server = MockServer::start().await;
    let url =
        EndpointUrl::<Configured>::parse(&format!("{}/internal/v1/cell", server.uri())).unwrap();
    let (_source, check) = edition_pair();
    let cloud = CloudModule::boot(boot_config(
        db.database(),
        &ManualClock::starting_at(instant(0, 0)),
        loopback_policy(),
        url,
        check,
    ))
    .await
    .unwrap();
    assert!(matches!(
        cloud.active_member_emails(&member).await,
        Err(CloudError::PermissionDenied)
    ));
    assert!(server.received_requests().await.unwrap().is_empty());
    let request = || {
        Mock::given(method("GET"))
            .and(path("/internal/v1/cell/memberships/active"))
            .and(header("authorization", &format!("Bearer {VALID_TOKEN}")))
    };
    request()
        .and(wiremock::matchers::query_param("after", "next"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"emails": ["ben@example.com"], "after": null})),
        )
        .expect(1)
        .mount(&server)
        .await;
    request()
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"emails": [" Ada@Example.com "], "after": "next"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    assert_eq!(
        cloud.active_member_emails(&owner).await.unwrap(),
        ["ada@example.com".to_owned(), "ben@example.com".to_owned()].into()
    );
    server.verify().await;
    server.reset().await;
    request()
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"emails": ["ada@example.com"], "after": "same"})),
        )
        .expect(2)
        .mount(&server)
        .await;
    assert!(matches!(
        cloud.active_member_emails(&owner).await,
        Err(CloudError::ControlPlaneUnavailable)
    ));
    server.verify().await;
    server.reset().await;

    // The first page consumes the whole budget. A fresh timeout per page
    // would send another request and expose a partial or late result.
    let started = std::time::Instant::now();
    let elapsed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let first_page = elapsed.clone();
    request()
        .respond_with(move |_: &wiremock::Request| {
            first_page.store(true, std::sync::atomic::Ordering::SeqCst);
            ResponseTemplate::new(200)
                .set_body_json(json!({"emails": ["ada@example.com"], "after": "more"}))
        })
        .expect(1)
        .mount(&server)
        .await;
    let now = || {
        if elapsed.load(std::sync::atomic::Ordering::SeqCst) {
            started + crate::REQUEST_TIMEOUT
        } else {
            started
        }
    };
    assert!(matches!(
        cloud.active_member_emails_with_clock(&owner, now).await,
        Err(CloudError::ControlPlaneUnavailable)
    ));
}

// Only an explicit, recognized Edition can grant access.
#[test]
fn grants_require_an_edition_and_reject_commercial_fields() {
    for invalid in [
        json!({"features": []}),
        json!({"plan": "enterprise", "features": []}),
        json!({"edition": "community", "plan": "enterprise", "features": []}),
        json!({"edition": "unknown", "features": []}),
    ] {
        serde_json::from_value::<CloudStateSnapshot>(invalid).unwrap_err();
    }
}

// Catches: cold boots while `api.<domain>` is unreachable losing cached
// Enterprise Features or pause state, live state pushes failing to unlock or
// fail-close individual `EnterpriseFeatureId`s, Multi-AZ replicas failing to
// converge from `cloud_grant`, negative NTP clock skew dropping newer pushes,
// or stale in-flight `/usage` polls clobbering a concurrent Plan change.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercises cold boot, push, Multi-AZ negative clock skew, and stale-poll rejection on one database"
)]
async fn cloud_grant_persists_unlocks_and_fails_closed_features_survives_cold_boot_and_handles_clock_skew()
 {
    let db = TestDatabase::new(coral_db::migration_plan())
        .await
        .expect("test database");
    let secrets = EnterpriseFeatureId::new("external-secret-stores");
    let saml = EnterpriseFeatureId::new("saml-sign-in");
    let unreachable_url =
        EndpointUrl::<Configured>::parse("http://127.0.0.1:9/internal/v1/cell").expect("url");
    let clock_a = ManualClock::starting_at(instant(5, 0));
    // Replica B's clock lags Replica A by 4 minutes (simulating Multi-AZ NTP skew).
    let clock_b = ManualClock::starting_at(instant(1, 0));

    let (_src_a, check_a) = edition_pair();
    let replica_a = CloudModule::boot(boot_config(
        db.database(),
        &clock_a,
        loopback_policy(),
        unreachable_url.clone(),
        check_a.clone(),
    ))
    .await
    .expect("first cold boot with empty cloud_grant");

    assert_eq!(replica_a.organization_name(), "acme");
    assert_eq!(
        replica_a.billing_url(),
        "https://acme.withcoral.cloud/organization/billing"
    );
    assert_eq!(check_a.current(), Edition::Community);
    assert!(!check_a.is_enabled(secrets));
    assert_eq!(replica_a.paused_reason(), None);

    let (_src_b, check_b) = edition_pair();
    let replica_b = CloudModule::boot(boot_config(
        db.database(),
        &clock_b,
        loopback_policy(),
        unreachable_url.clone(),
        check_b.clone(),
    ))
    .await
    .expect("second replica boot");

    // Replica A writes at t=14:05:00 (`revision = 1`).
    replica_a
        .apply_pushed_state(
            CloudStateSnapshot {
                edition: Edition::Enterprise,
                features: vec!["external-secret-stores".to_owned()],
                executions_paused_reason: Some(ExecutionsPausedReason::SpendLimitReached),
            },
            instant(5, 0),
        )
        .await
        .expect("apply pushed state on A");

    assert_eq!(check_a.current(), Edition::Enterprise);
    assert!(check_a.is_enabled(secrets));
    assert!(!check_a.is_enabled(saml));
    assert_eq!(
        replica_a.paused_reason(),
        Some(ExecutionsPausedReason::SpendLimitReached)
    );

    // Replica B converges from shared `cloud_grant` without hitting the Control Plane.
    replica_b
        .refresh_from_database()
        .await
        .expect("replica refresh");
    assert_eq!(check_b.current(), Edition::Enterprise);
    assert!(check_b.is_enabled(secrets));
    assert!(!check_b.is_enabled(saml));
    assert_eq!(
        replica_b.paused_reason(),
        Some(ExecutionsPausedReason::SpendLimitReached)
    );

    // Cold boot Replica C while Control Plane at 127.0.0.1:9 is unreachable:
    // boots straight into last-known Enterprise Edition, features, and pause state.
    let (_src_c, check_c) = edition_pair();
    let replica_c = CloudModule::boot(boot_config(
        db.database(),
        &clock_b,
        loopback_policy(),
        unreachable_url,
        check_c.clone(),
    ))
    .await
    .expect("cold boot seeded from cloud_grant");
    assert_eq!(check_c.current(), Edition::Enterprise);
    assert!(check_c.is_enabled(secrets));
    assert!(!check_c.is_enabled(saml));
    assert_eq!(
        replica_c.paused_reason(),
        Some(ExecutionsPausedReason::SpendLimitReached)
    );

    // Replica B receives a newer push even though its wall clock (`14:01:00`) is 4 minutes
    // BEHIND Replica A's `14:05:00` write (`revision` advances `1 -> 2` in the database!).
    replica_b
        .apply_pushed_state(
            CloudStateSnapshot {
                edition: Edition::Community,
                features: Vec::new(),
                executions_paused_reason: None,
            },
            instant(1, 0),
        )
        .await
        .expect("downgrade pushed state on lagging-clock replica");
    assert_eq!(check_b.current(), Edition::Community);
    assert!(!check_b.is_enabled(secrets));
    assert_eq!(replica_b.paused_reason(), None);

    // Replica A refreshes and converges to Replica B's `revision = 2` despite `synced_at` skew!
    replica_a
        .refresh_from_database()
        .await
        .expect("refresh on ahead-clock replica");
    assert_eq!(check_a.current(), Edition::Community);
    assert!(!check_a.is_enabled(secrets));
    assert_eq!(replica_a.paused_reason(), None);

    // Meanwhile, a stale in-flight poll that observed `revision = 1` before HTTP cannot
    // overwrite `revision = 2`: test `upsert_polled_state` CAS directly via transaction.
    {
        let database = db.database();
        let mut tx = database.begin().await.expect("begin");
        let winning = crate::repository::upsert_polled_state(
            &mut tx,
            &CloudStateSnapshot {
                edition: Edition::Enterprise,
                features: vec!["external-secret-stores".to_owned()],
                executions_paused_reason: Some(ExecutionsPausedReason::PaymentRequired),
            },
            instant(6, 0),
            Some(1),
        )
        .await
        .expect("stale polled upsert");
        tx.commit().await.expect("commit");
        assert_eq!(winning.revision, 2);
        assert_eq!(winning.snapshot.edition, Edition::Community);
        assert_eq!(winning.snapshot.executions_paused_reason, None);
    }
}

// Catches: unaligned 5-minute UTC buckets, missing startup `{ "buckets": [] }`
// sync, idle polls firing faster than 60s unpaused or 30s paused, concurrent
// increments lost when `synced_count` advances, >288-bucket payloads, or
// `flush_dirty` pushing when clean / dropping dirty buckets on shutdown.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercises startup, idle/paused polling, 5m bucketing, flush, and 288-bucket batching in sequence"
)]
async fn execution_buckets_align_to_5m_utc_batch_at_288_advance_idempotently_and_follow_poll_cadences()
 {
    let db = TestDatabase::new(coral_db::migration_plan())
        .await
        .expect("test database");
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/internal/v1/cell/usage"))
        .and(header("authorization", &format!("Bearer {VALID_TOKEN}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "edition": "enterprise",
            "features": ["external-secret-stores"],
            "executionsPausedReason": null
        })))
        .mount(&server)
        .await;

    let cloud_url = EndpointUrl::<Configured>::parse(&format!("{}/internal/v1/cell", server.uri()))
        .expect("url");
    let (_src, check) = edition_pair();
    let secrets = EnterpriseFeatureId::new("external-secret-stores");
    let database = db.database();
    let clock = ManualClock::starting_at(instant(0, 0));
    let cloud = CloudModule::boot(boot_config(
        Arc::clone(&database),
        &clock,
        loopback_policy(),
        cloud_url,
        check.clone(),
    ))
    .await
    .expect("boot");

    // 1. Startup sync at t=14:00:00 sends `{ "buckets": [] }` and unlocks features.
    cloud.sync_pass().await.expect("startup sync");
    assert!(check.is_enabled(secrets));
    let requests = server.received_requests().await.expect("requests");
    assert_eq!(requests.len(), 1);
    assert_eq!(
        serde_json::from_slice::<Value>(&requests[0].body).expect("json"),
        json!({ "buckets": [] })
    );

    // 2. While unpaused & clean: 15s, 30s, 45s send nothing; 60s sends idle backstop poll.
    for sec in [15, 30, 45] {
        clock.set(instant(0, sec));
        cloud.sync_pass().await.expect("idle tick");
    }
    assert_eq!(server.received_requests().await.expect("requests").len(), 1);
    clock.set(instant(1, 0));
    cloud.sync_pass().await.expect("60s idle poll");
    assert_eq!(server.received_requests().await.expect("requests").len(), 2);

    // 3. Record 2 executions in [14:00, 14:05) and 1 in [14:05, 14:10), plus a rolled-back tx.
    {
        let mut tx = database.begin().await.expect("begin");
        cloud
            .record_execution_in_transaction(&mut tx, instant(1, 12))
            .await
            .expect("rec 1");
        cloud
            .record_execution_in_transaction(&mut tx, instant(4, 59))
            .await
            .expect("rec 2");
        cloud
            .record_execution_in_transaction(&mut tx, instant(5, 0))
            .await
            .expect("rec 3");
        tx.commit().await.expect("commit");
    }
    {
        let mut rolled_back = database.begin().await.expect("begin");
        cloud
            .record_execution_in_transaction(&mut rolled_back, instant(5, 1))
            .await
            .expect("rec rollback");
        drop(rolled_back);
    }

    // Dirty buckets push immediately on the next 15s pass (14:01:15).
    clock.set(instant(1, 15));
    cloud.sync_pass().await.expect("dirty push");
    let requests = server.received_requests().await.expect("requests");
    assert_eq!(requests.len(), 3);
    assert_eq!(
        serde_json::from_slice::<Value>(&requests[2].body).expect("json"),
        json!({
            "buckets": [
                { "bucketStart": "2026-12-04T14:00:00Z", "count": 2 },
                { "bucketStart": "2026-12-04T14:05:00Z", "count": 1 }
            ]
        })
    );

    // Clean flush_dirty sends nothing; a new execution followed by flush_dirty sends total=3.
    clock.set(instant(1, 20));
    cloud.flush_dirty().await.expect("clean flush");
    assert_eq!(server.received_requests().await.expect("requests").len(), 3);
    {
        let mut tx = database.begin().await.expect("begin");
        cloud
            .record_execution_in_transaction(&mut tx, instant(2, 30))
            .await
            .expect("rec 4");
        tx.commit().await.expect("commit");
    }
    clock.set(instant(2, 31));
    cloud.flush_dirty().await.expect("dirty flush");
    let requests = server.received_requests().await.expect("requests");
    assert_eq!(requests.len(), 4);
    assert_eq!(
        serde_json::from_slice::<Value>(&requests[3].body).expect("json"),
        json!({
            "buckets": [
                { "bucketStart": "2026-12-04T14:00:00Z", "count": 3 }
            ]
        })
    );

    // Simulating an overlapping increment between reading dirty buckets (`count = 3`) and
    // advancing `synced_count` (`count` became `4` while `POST /usage` was in flight):
    // `advance_synced_buckets` sets `synced_count = 3`, keeping `count (4) > synced_count (3)` dirty!
    {
        let mut tx = database.begin().await.expect("begin");
        cloud
            .record_execution_in_transaction(&mut tx, instant(3, 0))
            .await
            .expect("rec 5");
        crate::repository::advance_synced_buckets(
            &mut tx,
            &[crate::repository::ExecutionBucket {
                bucket_start: crate::repository::align_bucket_start(instant(0, 0)),
                count: 3,
            }],
        )
        .await
        .expect("advance stale snapshot");
        let remaining = crate::repository::unsynced_buckets(&mut tx, UnixNanos::new(0), 10)
            .await
            .expect("remaining dirty");
        tx.commit().await.expect("commit");
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].count, 4);
    }
    clock.set(instant(3, 15));
    cloud
        .flush_dirty()
        .await
        .expect("flush concurrent increment");
    assert_eq!(server.received_requests().await.expect("requests").len(), 5);

    // An unsynced bucket slightly older than 35 days (`now - 35d - 1m`) is excluded by the
    // unrounded cutoff and pruned on the next sync so it never triggers a Control Plane 400.
    {
        let mut tx = database.begin().await.expect("begin");
        let expired_at = instant(10, 30)
            .checked_sub(crate::repository::MAX_BUCKET_AGE + std::time::Duration::from_mins(1))
            .expect("expired timestamp");
        cloud
            .record_execution_in_transaction(&mut tx, expired_at)
            .await
            .expect("record expired bucket");
        tx.commit().await.expect("commit expired");
    }

    // 4. While paused, `sync_pass` polls every 30s (`{ "buckets": [] }`) so unpausing self-heals.
    server.reset().await;
    Mock::given(method("POST"))
        .and(path("/internal/v1/cell/usage"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "edition": "enterprise",
            "features": ["external-secret-stores"],
            "executionsPausedReason": "payment_required"
        })))
        .mount(&server)
        .await;
    clock.set(instant(10, 0));
    cloud
        .apply_pushed_state(
            CloudStateSnapshot {
                edition: Edition::Enterprise,
                features: vec!["external-secret-stores".to_owned()],
                executions_paused_reason: Some(ExecutionsPausedReason::PaymentRequired),
            },
            instant(10, 0),
        )
        .await
        .expect("pause");
    clock.set(instant(10, 15));
    cloud.sync_pass().await.expect("15s paused");
    assert_eq!(server.received_requests().await.expect("requests").len(), 0);
    clock.set(instant(10, 30));
    cloud.sync_pass().await.expect("30s paused poll");
    assert_eq!(server.received_requests().await.expect("requests").len(), 1);

    // 5. >288 dirty buckets cap at MAX_BUCKETS_PER_PUSH (288) per request.
    server.reset().await;
    Mock::given(method("POST"))
        .and(path("/internal/v1/cell/usage"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "edition": "community",
            "features": [],
            "executionsPausedReason": null
        })))
        .mount(&server)
        .await;
    let base_secs = instant(0, 0).get().div_euclid(1_000_000_000) - 300 * 300;
    {
        let mut tx = database.begin().await.expect("begin");
        for i in 0..300_i64 {
            let at_nanos = UnixNanos::new((base_secs + i * 300) * 1_000_000_000);
            cloud
                .record_execution_in_transaction(&mut tx, at_nanos)
                .await
                .expect("seed bucket");
        }
        tx.commit().await.expect("commit 300 buckets");
    }
    clock.set(instant(11, 0));
    cloud.sync_pass().await.expect("batch 1");
    clock.set(instant(11, 15));
    cloud.sync_pass().await.expect("batch 2");
    let requests = server.received_requests().await.expect("requests");
    assert_eq!(requests.len(), 2);
    let first_batch = serde_json::from_slice::<Value>(&requests[0].body).expect("json");
    let second_batch = serde_json::from_slice::<Value>(&requests[1].body).expect("json");
    assert_eq!(
        first_batch["buckets"].as_array().expect("arr").len(),
        MAX_BUCKETS_PER_PUSH
    );
    assert_eq!(second_batch["buckets"].as_array().expect("arr").len(), 12);
}

// Catches: non-Owner Members calling Control Plane billing/delete endpoints,
// Plan/billing responses failing to update `EditionCheck` and `cloud_grant`,
// monthly overage limits above JSON safe-integer bounds reaching the Control Plane,
// `$0` (`0` cents) or `None` overage limits failing validation,
// `POST /delete` failing on an empty 204 response, off-origin `returnUrl` or
// mismatched confirmation name reaching the Control Plane, or `CloudToken`
// leaking in `Debug`.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercises non-Owner denials, token validation, loopback policy, and Owner billing/plan/cap/portal/delete workflows together"
)]
async fn owner_gated_billing_plan_spend_limit_portal_and_delete_enforce_authority_and_sync_edition()
{
    let db = TestDatabase::new(coral_db::migration_plan())
        .await
        .expect("test database");
    let database = db.database();
    let owner = provision_user(
        Arc::clone(&database),
        "cloud-owner",
        OrganizationRole::Owner,
    )
    .await;
    let member = provision_user(
        Arc::clone(&database),
        "cloud-member",
        OrganizationRole::Member,
    )
    .await;

    let server = MockServer::start().await;
    let cloud_url = EndpointUrl::<Configured>::parse(&format!("{}/internal/v1/cell", server.uri()))
        .expect("url");
    let clock = ManualClock::starting_at(instant(0, 0));

    // ADR 0008: explicit loopback-deny `DestinationPolicy` is honored unchanged (even on `http://`).
    let (_denied_src, denied_check) = edition_pair();
    let denied_cloud = CloudModule::boot(boot_config(
        Arc::clone(&database),
        &clock,
        DestinationPolicy::default(),
        cloud_url.clone(),
        denied_check,
    ))
    .await
    .expect("boot with loopback denied");
    assert!(matches!(
        denied_cloud.sync_pass().await,
        Err(CloudError::ControlPlaneUnavailable)
    ));
    assert_eq!(server.received_requests().await.expect("requests").len(), 0);

    let (_src, check) = edition_pair();
    let secrets = EnterpriseFeatureId::new("external-secret-stores");
    let cloud = CloudModule::boot(boot_config(
        Arc::clone(&database),
        &clock,
        loopback_policy(),
        cloud_url,
        check.clone(),
    ))
    .await
    .expect("boot");

    // Token redaction & validation table.
    assert!(!format!("{:?} {:?}", token(), cloud).contains(VALID_TOKEN));
    for (bad, expected) in [
        ("short", CloudTokenError::TooShort),
        (&"x".repeat(31), CloudTokenError::TooShort),
        (
            "cell_tok_0123456789abcdef0123456789abcde\n",
            CloudTokenError::InvalidFormat,
        ),
        (
            "cell_tok_0123456789abcdef 123456789abcdef",
            CloudTokenError::InvalidFormat,
        ),
    ] {
        assert_eq!(
            CloudToken::new(Zeroizing::new(bad.to_owned())).unwrap_err(),
            expected
        );
        assert_eq!(
            CloudToken::from_string(bad.to_owned()).unwrap_err(),
            expected
        );
    }

    // 1. Non-Owner Member receives exact `CloudError::PermissionDenied` and sends zero HTTP calls.
    assert!(matches!(
        cloud.billing(&member).await,
        Err(CloudError::PermissionDenied)
    ));
    assert!(matches!(
        cloud.switch_plan(&member, "offer_1").await,
        Err(CloudError::PermissionDenied)
    ));
    assert!(matches!(
        cloud.set_spend_limit(&member, Some(0)).await,
        Err(CloudError::PermissionDenied)
    ));
    assert!(matches!(
        cloud.open_billing_portal(&member, "").await,
        Err(CloudError::PermissionDenied)
    ));
    assert!(matches!(
        cloud.delete_organization(&member, "acme").await,
        Err(CloudError::PermissionDenied)
    ));
    assert_eq!(server.received_requests().await.expect("requests").len(), 0);

    // 2. Owner `billing`, `switch_plan`, and `set_spend_limit` update `EditionCheck` + `cloud_grant`.
    let billing_payload = |edition: &str,
                           features: Vec<&str>,
                           spend_limit: Option<u64>,
                           paused: Option<&str>| {
        json!({
            "grant": {"edition": edition, "features": features, "executionsPausedReason": paused},
            "display": {
                "plans": [{"name": "Research", "price": "Custom", "cadence": "", "allowance": "Annual contract", "lead": "", "highlights": [], "current": true, "contactSales": true}],
                "canSetSpendLimit": false
            },
            "state": "active",
            "trialEndsAt": null,
            "currentPeriodStart": "2026-12-01T10:15:22.000Z",
            "currentPeriodEnd": "2027-01-01T10:15:22.000Z",
            "collectionMethod": "charge_automatically",
            "executions": {
                "used": 14_200,
                "included": 25_000,
                "estimatedOverageCents": 0
            },
            "monthlySpendLimitCents": spend_limit
        })
    };

    Mock::given(method("GET"))
        .and(path("/internal/v1/cell/billing"))
        .and(header("authorization", &format!("Bearer {VALID_TOKEN}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "community",
            vec![],
            None,
            None,
        )))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/internal/v1/cell/billing/plan"))
        .and(body_json(json!({ "changeId": "offer_1" })))
        .and(header("authorization", &format!("Bearer {VALID_TOKEN}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "enterprise",
            vec!["external-secret-stores"],
            None,
            None,
        )))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path("/internal/v1/cell/billing/spend-cap"))
        .and(header("authorization", &format!("Bearer {VALID_TOKEN}")))
        .and(body_json(json!({ "monthlySpendLimitCents": 0 })))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "enterprise",
            vec!["external-secret-stores"],
            Some(0),
            Some("spend_limit_reached"),
        )))
        .expect(1)
        .mount(&server)
        .await;
    let max_safe: u64 = (1 << 53) - 1;
    Mock::given(method("PUT"))
        .and(path("/internal/v1/cell/billing/spend-cap"))
        .and(header("authorization", &format!("Bearer {VALID_TOKEN}")))
        .and(body_json(json!({ "monthlySpendLimitCents": max_safe })))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "enterprise",
            vec!["external-secret-stores"],
            Some(max_safe),
            None,
        )))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path("/internal/v1/cell/billing/spend-cap"))
        .and(header("authorization", &format!("Bearer {VALID_TOKEN}")))
        .and(body_json(json!({ "monthlySpendLimitCents": null })))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "enterprise",
            vec!["external-secret-stores"],
            None,
            None,
        )))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/internal/v1/cell/billing/portal"))
        .and(header("authorization", &format!("Bearer {VALID_TOKEN}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "url": "https://billing.stripe.com/p/session/test_123"
        })))
        .mount(&server)
        .await;
    // Verify `POST /delete` succeeds cleanly even on an empty 204 response body.
    Mock::given(method("POST"))
        .and(path("/internal/v1/cell/delete"))
        .and(header("authorization", &format!("Bearer {VALID_TOKEN}")))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;

    clock.set(instant(2, 0));
    let initial = cloud.billing(&owner).await.expect("billing");
    assert_eq!(initial.grant.edition, Edition::Community);
    assert_eq!(initial.state, CloudSubscriptionState::Active);
    assert_eq!(
        initial.collection_method,
        CloudCollectionMethod::ChargeAutomatically
    );
    assert!(!check.is_enabled(secrets));

    let before_change = server.received_requests().await.expect("requests").len();
    for change_id in ["", "two words", &"x".repeat(129)] {
        assert!(matches!(
            cloud.switch_plan(&owner, change_id).await,
            Err(CloudError::InvalidInput("invalid change ID"))
        ));
    }
    assert_eq!(
        server.received_requests().await.expect("requests").len(),
        before_change
    );
    assert_eq!(check.current(), initial.grant.edition);
    assert_eq!(
        cloud.paused_reason(),
        initial.grant.executions_paused_reason
    );

    clock.set(instant(2, 10));
    let switched = cloud
        .switch_plan(&owner, "offer_1")
        .await
        .expect("switch plan");
    assert_eq!(switched.grant.edition, Edition::Enterprise);
    assert!(check.is_enabled(secrets));

    // `$0` (`Some(0)`) monthly overage limit succeeds and updates `paused_reason` + `cloud_grant`.
    clock.set(instant(2, 20));
    let zero_capped = cloud
        .set_spend_limit(&owner, Some(0))
        .await
        .expect("set $0 overage spend limit");
    assert_eq!(zero_capped.monthly_spend_limit_cents, Some(0));
    assert_eq!(
        cloud.paused_reason(),
        Some(ExecutionsPausedReason::SpendLimitReached)
    );

    // Values above JSON `Number.MAX_SAFE_INTEGER` (`1 << 53`) fail locally with
    // `CloudError::InvalidInput`, send zero HTTP requests, and leave `cloud_grant` unchanged.
    let before_cap = server.received_requests().await.expect("requests").len();
    assert!(matches!(
        cloud.set_spend_limit(&owner, Some(1 << 53)).await,
        Err(CloudError::InvalidInput(
            "monthly overage limit is out of range"
        ))
    ));
    assert_eq!(
        server.received_requests().await.expect("requests").len(),
        before_cap
    );
    assert_eq!(
        cloud.paused_reason(),
        Some(ExecutionsPausedReason::SpendLimitReached)
    );

    // Verify `billing` / `switch_plan` / `set_spend_limit` persisted `cloud_grant` durably
    // and that the rejected call changed nothing.
    {
        let mut tx = database.begin_read_snapshot().await.expect("begin");
        let persisted = crate::repository::load_state(&mut tx)
            .await
            .expect("load")
            .expect("persisted cloud_grant");
        tx.commit().await.expect("commit");
        assert_eq!(persisted.snapshot.edition, Edition::Enterprise);
        assert_eq!(persisted.snapshot.features, vec!["external-secret-stores"]);
        assert_eq!(
            persisted.snapshot.executions_paused_reason,
            Some(ExecutionsPausedReason::SpendLimitReached)
        );
    }

    // Raising the overage limit up to `Number.MAX_SAFE_INTEGER` (`(1 << 53) - 1`)
    // and clearing (`None`) succeed and lift the pause.
    clock.set(instant(2, 30));
    let raised = cloud
        .set_spend_limit(&owner, Some(max_safe))
        .await
        .expect("raise overage spend limit to safe-integer max");
    assert_eq!(raised.monthly_spend_limit_cents, Some(max_safe));
    assert_eq!(cloud.paused_reason(), None);

    clock.set(instant(2, 40));
    let cleared = cloud
        .set_spend_limit(&owner, None)
        .await
        .expect("clear overage spend limit");
    assert_eq!(cleared.monthly_spend_limit_cents, None);
    assert_eq!(cloud.paused_reason(), None);

    // Portal rejects off-origin return URL locally without HTTP.
    let before_portal = server.received_requests().await.expect("requests").len();
    assert!(matches!(
        cloud
            .open_billing_portal(&owner, "https://evil.example.test/organization/billing")
            .await,
        Err(CloudError::InvalidInput(_))
    ));
    assert_eq!(
        server.received_requests().await.expect("requests").len(),
        before_portal
    );
    let portal_url = cloud
        .open_billing_portal(&owner, "")
        .await
        .expect("open portal");
    assert_eq!(portal_url, "https://billing.stripe.com/p/session/test_123");

    // Delete rejects mismatched confirmation name locally without HTTP.
    let before_delete = server.received_requests().await.expect("requests").len();
    assert!(matches!(
        cloud.delete_organization(&owner, "wrong-org").await,
        Err(CloudError::InvalidInput(_))
    ));
    assert_eq!(
        server.received_requests().await.expect("requests").len(),
        before_delete
    );

    cloud
        .delete_organization(&owner, "acme")
        .await
        .expect("delete organization");
    let requests = server.received_requests().await.expect("requests");
    let delete_req = requests.last().expect("delete request");
    assert_eq!(
        serde_json::from_slice::<Value>(&delete_req.body).expect("json"),
        json!({ "user": owner.user_id().as_str() })
    );
}

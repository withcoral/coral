use super::*;
use coral_cloud::{CloudStateSnapshot, CloudToken, ExecutionsPausedReason};
use coral_edition::{
    EditionCheck, EditionInspection, EnterpriseFeature, EnterpriseFeatureId, EnterpriseFeatures,
    test_fixtures::SwitchedEdition,
};
use coral_outbound::{Configured, EndpointUrl};
use serde_json::json;
use url::Url;
use wiremock::matchers::{body_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};
use zeroize::Zeroizing;

#[tokio::test]
async fn cloud_service_is_unregistered_and_edition_reports_unmanaged_when_cloud_is_unset() {
    let f = Fixture::new().await;
    let owner_token = f.token(&f.owner, "reef");

    let edition = f
        .editions()
        .get_edition(request(
            management::GetEditionRequest {},
            &owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(!edition.cloud_managed);
    assert_eq!(
        edition.executions_paused_reason,
        management::CloudExecutionsPausedReason::Unspecified as i32
    );
    assert_eq!(edition.organization_name, "");

    let unimplemented = f
        .cloud_service()
        .get_cloud_billing(request(
            management::GetCloudBillingRequest {},
            &owner_token,
            "reef",
        ))
        .await
        .unwrap_err();
    assert_eq!(unimplemented.code(), tonic::Code::Unimplemented);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercises Owner billing/plan/spend-cap/portal/delete wire projection and Member and invalid ID denials on one mock Control Plane"
)]
async fn cloud_service_enforces_owner_access_and_projects_billing_and_pause_state() {
    let cp = MockServer::start().await;
    let bearer = "cell_tok_0123456789abcdef0123456789abcdef";
    let expected_auth = format!("Bearer {bearer}");

    let billing_payload = |edition: &str,
                           features: Vec<&str>,
                           state: &str,
                           trial_ends_at: Option<&str>,
                           used: u64,
                           included: Option<u64>,
                           spend_limit: Option<u64>,
                           paused: Option<&str>| {
        json!({
            "grant": {"edition": edition, "features": features, "executionsPausedReason": paused},
            "display": {
                "plans": [
                    {"name":"Research", "price":"$10", "cadence":"/ month", "allowance":"1,000 runs", "lead":"Includes", "highlights":["Samples"], "current": edition == "community", "contactSales":false},
                    {"comparison": {"period":"Quarterly","savings":"Save 10%","name":"Plus","price":"$18","unit":"/ month","billing":"$54 billed quarterly"},
                     "name":"Research Plus", "price":"$54", "cadence":"/ quarter", "allowance":"2,000 runs", "lead":"Includes", "highlights":["Reports"], "current":edition == "enterprise", "contactSales":false,
                        "change": {"id":"offer_411", "label":"Change to Research Plus", "confirmation":"Starts today.", "primary":true}}
                ],
                "portalLabel": "Manage payments",
                "canSetSpendLimit": included.is_some(),
                "overageRate": included.map(|_| "$2 per 1,000 runs"),
                "scheduledChange": spend_limit.map(|_| "Switches in March.")
            },
            "state": state,
            "trialEndsAt": trial_ends_at,
            "currentPeriodStart": "2026-12-10T00:00:00Z",
            "currentPeriodEnd": "2027-01-10T00:00:00Z",
            "collectionMethod": "charge_automatically",
            "executions": {
                "used": used,
                "included": included,
                "estimatedOverageCents": included.map(|_| 0)
            },
            "monthlySpendLimitCents": spend_limit
        })
    };

    Mock::given(method("GET"))
        .and(path("/internal/v1/cell/billing"))
        .and(header("authorization", expected_auth.as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "community",
            vec![],
            "trialing",
            Some("2026-12-24T00:00:00Z"),
            1200,
            None,
            None,
            None,
        )))
        .expect(1)
        .mount(&cp)
        .await;

    Mock::given(method("POST"))
        .and(path("/internal/v1/cell/billing/plan"))
        .and(header("authorization", expected_auth.as_str()))
        .and(body_json(json!({ "changeId": "offer_411" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "enterprise",
            vec!["external-secret-stores"],
            "active",
            None,
            1200,
            Some(100_000),
            Some(60_000),
            None,
        )))
        .expect(1)
        .mount(&cp)
        .await;

    Mock::given(method("PUT"))
        .and(path("/internal/v1/cell/billing/spend-cap"))
        .and(header("authorization", expected_auth.as_str()))
        .and(body_json(json!({ "monthlySpendLimitCents": 0 })))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "enterprise",
            vec!["external-secret-stores"],
            "active",
            None,
            100_000,
            Some(100_000),
            Some(0),
            Some("spend_limit_reached"),
        )))
        .expect(1)
        .mount(&cp)
        .await;

    Mock::given(method("PUT"))
        .and(path("/internal/v1/cell/billing/spend-cap"))
        .and(header("authorization", expected_auth.as_str()))
        .and(body_json(json!({ "monthlySpendLimitCents": 25_000_000 })))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "enterprise",
            vec!["external-secret-stores"],
            "active",
            None,
            100_000,
            Some(100_000),
            Some(25_000_000),
            None,
        )))
        .expect(1)
        .mount(&cp)
        .await;

    Mock::given(method("PUT"))
        .and(path("/internal/v1/cell/billing/spend-cap"))
        .and(header("authorization", expected_auth.as_str()))
        .and(body_json(json!({ "monthlySpendLimitCents": null })))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "enterprise",
            vec!["external-secret-stores"],
            "active",
            None,
            100_000,
            Some(100_000),
            None,
            None,
        )))
        .expect(1)
        .mount(&cp)
        .await;

    Mock::given(method("POST"))
        .and(path("/internal/v1/cell/billing/portal"))
        .and(header("authorization", expected_auth.as_str()))
        .and(body_json(json!({
            "returnUrl": "https://acme.withcoral.cloud/organization/billing"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "url": "https://billing.stripe.com/p/session/test_123"
        })))
        .expect(1)
        .mount(&cp)
        .await;

    Mock::given(method("POST"))
        .and(path("/internal/v1/cell/delete"))
        .and(header("authorization", expected_auth.as_str()))
        .and(body_json(json!({ "user": "owner" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "deleting",
            "operationId": "op-123"
        })))
        .expect(1)
        .mount(&cp)
        .await;

    let check = EditionCheck::new(Arc::new(SwitchedEdition::default()));
    let inspection = EditionInspection::new(
        check.clone(),
        EnterpriseFeatures::default().with(EnterpriseFeature::new(
            EnterpriseFeatureId::new("external-secret-stores"),
            "External Secret Stores",
        )),
    );
    let f = Fixture::with_cloud(
        EndpointUrl::<Configured>::parse(&format!("{}/internal/v1/cell", cp.uri())).unwrap(),
        CloudToken::new(Zeroizing::new(bearer.to_owned())).unwrap(),
        check,
        inspection,
        Url::parse("https://acme.withcoral.cloud").unwrap(),
    )
    .await;

    let owner_token = f.token(&f.owner, "reef");
    let member_token = f.token(&f.member, "reef");

    // Non-Owner Member is denied on CloudService RPCs, while still reading GetEdition's banner state.
    let member_denied = f
        .cloud_service()
        .get_cloud_billing(request(
            management::GetCloudBillingRequest {},
            &member_token,
            "reef",
        ))
        .await
        .unwrap_err();
    assert_eq!(
        (member_denied.code(), error_reason(&member_denied).as_str()),
        DENIED
    );

    let invalid = f
        .cloud_service()
        .switch_cloud_plan(request(
            management::SwitchCloudPlanRequest::default(),
            &owner_token,
            "reef",
        ))
        .await
        .unwrap_err();
    assert_eq!((invalid.code(), error_reason(&invalid).as_str()), INVALID);

    // Owner GetCloudBilling, SwitchCloudPlan, SetCloudSpendLimit, Portal, Delete.
    let initial = f
        .cloud_service()
        .get_cloud_billing(request(
            management::GetCloudBillingRequest {},
            &owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    let display = initial.display.unwrap();
    assert_eq!(display.portal_label, "Manage payments");
    assert!(!display.can_set_spend_limit);
    assert_eq!(display.scheduled_change, "");
    assert_eq!(display.overage_rate, "");
    let usage = initial.executions.unwrap();
    assert_eq!(usage.used, 1200);
    assert_eq!(usage.included, None);
    assert_eq!(usage.estimated_overage_cents, None);
    let [current, offered] = display.plans.as_slice() else {
        panic!("expected both cards")
    };
    assert_eq!(current.name, "Research");
    assert!(current.current);
    assert!(current.comparison.is_none());
    let terms = offered.comparison.as_ref().unwrap();
    assert_eq!(terms.period, "Quarterly");
    assert_eq!(terms.savings, "Save 10%");
    assert_eq!(terms.name, "Plus");
    assert_eq!(terms.price, "$18");
    assert_eq!(terms.unit, "/ month");
    assert_eq!(terms.billing, "$54 billed quarterly");
    assert_eq!(offered.change.as_ref().unwrap().id, "offer_411");
    assert_eq!(
        initial.state,
        management::CloudSubscriptionState::Trialing as i32
    );
    assert_eq!(initial.trial_ends_at, "2026-12-24T00:00:00Z");
    assert_eq!(initial.monthly_spend_limit_cents, None);

    let upgraded = f
        .cloud_service()
        .switch_cloud_plan(request(
            management::SwitchCloudPlanRequest {
                change_id: "offer_411".to_owned(),
            },
            &owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    let display = upgraded.display.unwrap();
    assert!(display.plans.last().unwrap().current);
    assert!(display.can_set_spend_limit);
    assert_eq!(display.scheduled_change, "Switches in March.");
    assert_eq!(display.overage_rate, "$2 per 1,000 runs");
    let usage = upgraded.executions.unwrap();
    assert_eq!(usage.included, Some(100_000));
    assert_eq!(usage.estimated_overage_cents, Some(0));
    assert_eq!(upgraded.monthly_spend_limit_cents, Some(60_000));

    let capped = f
        .cloud_service()
        .set_cloud_spend_limit(request(
            management::SetCloudSpendLimitRequest {
                monthly_spend_limit_cents: Some(0),
            },
            &owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(capped.monthly_spend_limit_cents, Some(0));
    assert_eq!(
        capped.executions_paused_reason,
        management::CloudExecutionsPausedReason::SpendLimitReached as i32
    );

    // Values above JSON `Number.MAX_SAFE_INTEGER` (`1 << 53`) are rejected with INVALID_ARGUMENT
    // without calling the Control Plane or altering cached pause state.
    let requests_before_invalid = cp.received_requests().await.unwrap().len();
    let over_max = f
        .cloud_service()
        .set_cloud_spend_limit(request(
            management::SetCloudSpendLimitRequest {
                monthly_spend_limit_cents: Some(1 << 53),
            },
            &owner_token,
            "reef",
        ))
        .await
        .unwrap_err();
    assert_eq!((over_max.code(), error_reason(&over_max).as_str()), INVALID);
    assert_eq!(
        cp.received_requests().await.unwrap().len(),
        requests_before_invalid
    );

    // Member GetEdition still reflects Enterprise + SpendLimitReached + organization_name = "acme"!
    let member_edition = f
        .editions()
        .get_edition(request(
            management::GetEditionRequest {},
            &member_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(member_edition.cloud_managed);
    assert_eq!(member_edition.organization_name, "acme");
    assert_eq!(
        member_edition.edition,
        management::Edition::Enterprise as i32
    );
    assert_eq!(
        member_edition.executions_paused_reason,
        management::CloudExecutionsPausedReason::SpendLimitReached as i32
    );

    let raised = f
        .cloud_service()
        .set_cloud_spend_limit(request(
            management::SetCloudSpendLimitRequest {
                monthly_spend_limit_cents: Some(25_000_000),
            },
            &owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(raised.monthly_spend_limit_cents, Some(25_000_000));
    assert_eq!(
        raised.executions_paused_reason,
        management::CloudExecutionsPausedReason::Unspecified as i32
    );

    let cleared = f
        .cloud_service()
        .set_cloud_spend_limit(request(
            management::SetCloudSpendLimitRequest {
                monthly_spend_limit_cents: None,
            },
            &owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(cleared.monthly_spend_limit_cents, None);

    // Lifecycle push updating pause updates GetEdition immediately.
    f.cloud
        .as_ref()
        .unwrap()
        .apply_pushed_state(
            CloudStateSnapshot {
                edition: coral_edition::Edition::Enterprise,
                features: vec!["external-secret-stores".to_owned()],
                executions_paused_reason: Some(ExecutionsPausedReason::PaymentRequired),
            },
            f.clock.now(),
        )
        .await
        .unwrap();
    let updated_edition = f
        .editions()
        .get_edition(request(
            management::GetEditionRequest {},
            &member_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        updated_edition.executions_paused_reason,
        management::CloudExecutionsPausedReason::PaymentRequired as i32
    );

    let portal = f
        .cloud_service()
        .create_cloud_billing_portal_session(request(
            management::CreateCloudBillingPortalSessionRequest {
                return_url: "https://acme.withcoral.cloud/organization/billing".into(),
            },
            &owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(portal.url, "https://billing.stripe.com/p/session/test_123");

    f.cloud_service()
        .delete_cloud_organization(request(
            management::DeleteCloudOrganizationRequest {
                confirm_name: "acme".into(),
            },
            &owner_token,
            "reef",
        ))
        .await
        .unwrap();
}

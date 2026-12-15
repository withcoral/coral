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
    reason = "exercises Owner billing/plan/spend-cap/portal/delete wire projection and Member/enum denials on one mock Control Plane"
)]
async fn cloud_service_enforces_owner_access_and_projects_billing_and_pause_state() {
    let cp = MockServer::start().await;
    let bearer = "cell_tok_0123456789abcdef0123456789abcdef";
    let expected_auth = format!("Bearer {bearer}");

    let billing_payload = |plan: &str,
                           features: Vec<&str>,
                           state: &str,
                           trial_ends_at: Option<&str>,
                           used: u64,
                           included: u64,
                           spend_limit: Option<u64>,
                           paused: Option<&str>| {
        json!({
            "plan": plan,
            "edition": if plan == "team" { "community" } else { "enterprise" },
            "display": {
                "planLabel": "Research",
                "availableChanges": [{"id":"offer_411", "label":"Change to Research Plus", "confirmation":"Starts today."}],
                "portalLabel": "Manage payments",
                "canSetSpendLimit": false
            },
            "features": features,
            "scheduledPlan": null,
            "state": state,
            "trialEndsAt": trial_ends_at,
            "currentPeriodStart": "2026-12-10T00:00:00Z",
            "currentPeriodEnd": "2027-01-10T00:00:00Z",
            "selfServe": true,
            "collectionMethod": "charge_automatically",
            "executions": {
                "used": used,
                "included": included,
                "estimatedOverageCents": 0
            },
            "monthlySpendLimitCents": spend_limit,
            "executionsPausedReason": paused
        })
    };

    Mock::given(method("GET"))
        .and(path("/internal/v1/cell/billing"))
        .and(header("authorization", expected_auth.as_str()))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "team",
            vec![],
            "trialing",
            Some("2026-12-24T00:00:00Z"),
            1200,
            25_000,
            None,
            None,
        )))
        .expect(1)
        .mount(&cp)
        .await;

    // The previous Reef sends only the target enum (ADR 0046).
    Mock::given(method("POST"))
        .and(path("/internal/v1/cell/billing/plan"))
        .and(header("authorization", expected_auth.as_str()))
        .and(body_json(json!({ "plan": "enterprise" })))
        .respond_with(ResponseTemplate::new(200).set_body_json(billing_payload(
            "enterprise",
            vec!["external-secret-stores"],
            "active",
            None,
            1200,
            100_000,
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
            "research-plus",
            vec!["external-secret-stores"],
            "active",
            None,
            1200,
            100_000,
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
            100_000,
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
            100_000,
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
            100_000,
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

    // Invalid plan enums fail closed with INVALID_ARGUMENT.
    for bad_plan in [management::CloudPlan::Unspecified as i32, 999] {
        let invalid = f
            .cloud_service()
            .switch_cloud_plan(request(
                management::SwitchCloudPlanRequest {
                    plan: bad_plan,
                    ..Default::default()
                },
                &owner_token,
                "reef",
            ))
            .await
            .unwrap_err();
        assert_eq!((invalid.code(), error_reason(&invalid).as_str()), INVALID);
    }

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
    assert_eq!(initial.plan, management::CloudPlan::Team as i32);
    let display = initial.display.unwrap();
    assert_eq!(display.plan_label, "Research");
    assert_eq!(display.available_changes.first().unwrap().id, "offer_411");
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
                ..Default::default()
            },
            &owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(upgraded.plan, management::CloudPlan::Unspecified as i32);
    assert_eq!(upgraded.monthly_spend_limit_cents, Some(60_000));

    let legacy = f
        .cloud_service()
        .switch_cloud_plan(request(
            management::SwitchCloudPlanRequest {
                plan: management::CloudPlan::Enterprise as i32,
                ..Default::default()
            },
            &owner_token,
            "reef",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(legacy.plan, management::CloudPlan::Enterprise as i32);

    let ambiguous = f
        .cloud_service()
        .switch_cloud_plan(request(
            management::SwitchCloudPlanRequest {
                plan: management::CloudPlan::Enterprise as i32,
                change_id: "offer_411".to_owned(),
            },
            &owner_token,
            "reef",
        ))
        .await
        .unwrap_err();
    assert_eq!(
        (ambiguous.code(), error_reason(&ambiguous).as_str()),
        INVALID
    );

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

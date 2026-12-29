use super::*;
use crate::approval::ApprovalDecision;
use coral_catalog::{AuthenticationConfiguration, CredentialField, HeaderBinding};
use coral_credentials::{CredentialValues, Secret};

/// Reusable pre-enforcement gate that holds one Invocation when armed and
/// records enforcement checks per case.
#[derive(Default)]
struct ArmableEnforcementGate {
    entered: AtomicBool,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    checks: Mutex<ObservedEnforcementChecks>,
}

impl ArmableEnforcementGate {
    fn arm(&self) -> oneshot::Sender<()> {
        let (tx, rx) = oneshot::channel();
        self.entered.store(false, Ordering::SeqCst);
        *self.checks.lock().expect("checks lock") = ObservedEnforcementChecks::default();
        *self.release.lock().expect("gate lock") = Some(rx);
        tx
    }

    fn entered(&self) -> bool {
        self.entered.load(Ordering::SeqCst)
    }

    fn assert_no_dispatch(&self) {
        self.checks
            .lock()
            .expect("checks lock")
            .assert_no_dispatch();
    }
}

#[async_trait]
impl InvocationObserver for ArmableEnforcementGate {
    async fn before_enforcement(&self) -> Result<(), Error> {
        let receiver = self.release.lock().expect("gate lock").take();
        if let Some(receiver) = receiver {
            self.entered.store(true, Ordering::SeqCst);
            let _released = receiver.await;
        }
        Ok(())
    }

    fn enforcement_check_finished(&self, permit: bool, durable_start: bool) {
        self.checks
            .lock()
            .expect("checks lock")
            .record(permit, durable_start);
    }
}

fn bearer_weather_document(title: &str) -> serde_json::Value {
    serde_json::json!({
        "openapi": "3.1.0",
        "info": { "title": title, "version": "1" },
        "servers": [{ "url": "https://upstream.example" }],
        "security": [{ "bearer": [] }],
        "components": {
            "securitySchemes": {
                "bearer": { "type": "http", "scheme": "bearer" }
            }
        },
        "paths": {
            "/forecast": {
                "get": {
                    "operationId": "getForecast",
                    "responses": { "200": { "description": "Forecast" } }
                }
            }
        }
    })
}

async fn publish_shared_weather(
    fixture: &TestModules,
    accounts: &coral_provider::account::AccountModule,
    tool: &mut ToolFixture,
) {
    let context = change(tool.user.clone(), 40, '4');
    fixture
        .providers
        .delete_provider(
            &context,
            &tool.workspace_id,
            &tool.provider_id,
            &IfMatch::any(),
        )
        .await
        .unwrap()
        .skip_search();
    let document = bearer_weather_document("Private weather");
    let provider = fixture
        .providers
        .publish_shared_fixture(
            &context,
            &tool.workspace_id,
            OpenApiDocument::parse(&document.to_string()).unwrap(),
            "weather",
            accounts,
            CredentialValues::token(Secret::new("initial-secret".into()).unwrap()),
        )
        .await
        .unwrap();
    tool.provider_id = provider.id().clone();
    tool.policy_target = ToolPolicyTarget::new(
        tool.workspace_id.clone(),
        tool.provider_id.clone(),
        ToolKey::parse("getForecast").unwrap(),
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "single warm fixture testing all 4 concurrent Provider update cases at the PEP"
)]
async fn updates_preserve_compatible_approved_work_but_replacement_and_settings_block_dispatch() {
    let program = "try { await coral.providers.weather.getForecast({}); return 'sent'; } catch (e) { return e.code; }";
    let upstream = Arc::new(ScriptedUpstream::json(
        200,
        serde_json::json!({"temperature": 20}),
    ));
    let gate = Arc::new(ArmableEnforcementGate::default());
    let fixture =
        TestModules::with_invocation_adapters(v8_engine(), upstream.clone(), gate.clone()).await;
    let (_vault_dir, accounts) = fixture.accounts();
    let runs = fixture
        .served(fixture.runs.clone().with_accounts(accounts.clone()))
        .await;
    let approvals = runs.approvals();

    for (index, case) in ["catalog", "caller-contract", "replacement", "setting"]
        .into_iter()
        .enumerate()
    {
        let mut tool = fixture
            .user_tool(
                &format!("user:update-pep-{index}"),
                &format!("Update PEP {case}"),
            )
            .await;

        if case == "caller-contract" {
            let ctx = change(tool.user.clone(), 40, '4');
            let document = bearer_weather_document("Private weather");
            let setup = fixture
                .providers
                .prepare_update_fixture(
                    &ctx,
                    &tool.workspace_id,
                    &tool.provider_id,
                    OpenApiDocument::parse(&document.to_string()).unwrap(),
                )
                .await
                .unwrap();
            let updated = fixture
                .providers
                .regenerate_provider(
                    &ctx,
                    &IfMatch::any(),
                    ProviderRegenerationRequest::new(
                        ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                        tool.workspace_id.clone(),
                        tool.provider_id.clone(),
                        setup.id().clone(),
                        2,
                    )
                    .with_account_setting(CredentialRoute::Caller)
                    .with_incompatible_configuration_confirmation(),
                )
                .await
                .unwrap()
                .skip_search();
            assert_eq!(
                updated.outcome(),
                coral_provider::ProviderPublicationOutcome::Succeeded,
                "{case}: setup regeneration"
            );
            connect_caller(&accounts, &tool, "caller-secret").await;
        } else {
            publish_shared_weather(&fixture, &accounts, &mut tool).await;
        }

        fixture.require_approval(&tool).await;

        let sends_before = upstream.sends.load(Ordering::SeqCst);
        let release = gate.arm();
        let run_id = runs
            .start(&tool.principal, &tool.workspace_id, submission(program))
            .await
            .unwrap()
            .run_id()
            .clone();
        let request =
            wait_for_approval(&approvals, &tool.principal, &tool.workspace_id, &run_id).await;
        approvals
            .decide(
                &tool.principal,
                &tool.workspace_id,
                &request.id,
                ApprovalDecision::Approve,
                None,
                &TraceId::parse(&"a".repeat(32)).unwrap(),
            )
            .await
            .unwrap();
        wait_until(|| gate.entered()).await;

        let update_ctx = change(tool.user.clone(), 60, '6');
        let published = match case {
            "catalog" => {
                let renamed = bearer_weather_document("Renamed Weather");
                let setup = fixture
                    .providers
                    .prepare_update_fixture(
                        &update_ctx,
                        &tool.workspace_id,
                        &tool.provider_id,
                        OpenApiDocument::parse(&renamed.to_string()).unwrap(),
                    )
                    .await
                    .unwrap();
                let review = fixture
                    .providers
                    .review_setup_configuration(&tool.user, &tool.workspace_id, setup.id())
                    .await
                    .unwrap();
                fixture
                    .providers
                    .regenerate_provider(
                        &update_ctx,
                        &IfMatch::any(),
                        ProviderRegenerationRequest::new(
                            ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                            tool.workspace_id.clone(),
                            tool.provider_id.clone(),
                            setup.id().clone(),
                            review.revision,
                        ),
                    )
                    .await
                    .unwrap()
                    .skip_search()
            }
            "caller-contract" => {
                let doc = serde_json::json!({
                    "openapi": "3.1.0",
                    "info": { "title": "Header weather", "version": "2" },
                    "servers": [{ "url": "https://upstream.example" }],
                    "paths": {
                        "/forecast": {
                            "get": {
                                "operationId": "getForecast",
                                "responses": { "200": { "description": "Forecast" } }
                            }
                        }
                    }
                });
                let setup = fixture
                    .providers
                    .prepare_update_fixture(
                        &update_ctx,
                        &tool.workspace_id,
                        &tool.provider_id,
                        OpenApiDocument::parse(&doc.to_string()).unwrap(),
                    )
                    .await
                    .unwrap();
                let review = fixture
                    .providers
                    .review_setup_configuration(&tool.user, &tool.workspace_id, setup.id())
                    .await
                    .unwrap();
                let mut config = review.confirmed.unwrap();
                config.authentication = Some(AuthenticationConfiguration::HeaderCredentials {
                    headers: std::collections::BTreeMap::from([(
                        "x-api-key".into(),
                        HeaderBinding::Field {
                            field: "api_key".into(),
                            prefix: String::new(),
                        },
                    )]),
                });
                config.credential_fields = std::collections::BTreeMap::from([(
                    "api_key".into(),
                    CredentialField {
                        label: "API key".into(),
                        description: String::new(),
                        sensitive: true,
                    },
                )]);
                let confirmed = fixture
                    .providers
                    .confirm_setup_configuration(
                        &update_ctx,
                        &tool.workspace_id,
                        setup.id(),
                        review.revision,
                        config,
                    )
                    .await
                    .unwrap();
                assert!(confirmed.errors.is_empty(), "{:?}", confirmed.errors);
                fixture
                    .providers
                    .regenerate_provider(
                        &update_ctx,
                        &IfMatch::any(),
                        ProviderRegenerationRequest::new(
                            ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                            tool.workspace_id.clone(),
                            tool.provider_id.clone(),
                            setup.id().clone(),
                            confirmed.revision,
                        )
                        .with_incompatible_configuration_confirmation(),
                    )
                    .await
                    .unwrap()
                    .skip_search()
            }
            "replacement" => {
                let doc = bearer_weather_document("Private weather");
                let setup = fixture
                    .providers
                    .prepare_update_fixture(
                        &update_ctx,
                        &tool.workspace_id,
                        &tool.provider_id,
                        OpenApiDocument::parse(&doc.to_string()).unwrap(),
                    )
                    .await
                    .unwrap();
                let review = fixture
                    .providers
                    .review_setup_configuration(&tool.user, &tool.workspace_id, setup.id())
                    .await
                    .unwrap();
                let authorized = accounts
                    .authorize_setup(
                        &update_ctx,
                        &tool.workspace_id,
                        setup.id(),
                        review.revision,
                        CredentialValues::token(Secret::new("new-secret".into()).unwrap()),
                    )
                    .await
                    .unwrap();
                fixture
                    .providers
                    .regenerate_provider(
                        &update_ctx,
                        &IfMatch::any(),
                        ProviderRegenerationRequest::new(
                            ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                            tool.workspace_id.clone(),
                            tool.provider_id.clone(),
                            setup.id().clone(),
                            review.revision,
                        )
                        .with_account_grant(authorized.provisional_grant_id.unwrap()),
                    )
                    .await
                    .unwrap()
                    .skip_search()
            }
            "setting" => {
                let doc = bearer_weather_document("Private weather");
                let setup = fixture
                    .providers
                    .prepare_update_fixture(
                        &update_ctx,
                        &tool.workspace_id,
                        &tool.provider_id,
                        OpenApiDocument::parse(&doc.to_string()).unwrap(),
                    )
                    .await
                    .unwrap();
                let review = fixture
                    .providers
                    .review_setup_configuration(&tool.user, &tool.workspace_id, setup.id())
                    .await
                    .unwrap();
                fixture
                    .providers
                    .regenerate_provider(
                        &update_ctx,
                        &IfMatch::any(),
                        ProviderRegenerationRequest::new(
                            ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                            tool.workspace_id.clone(),
                            tool.provider_id.clone(),
                            setup.id().clone(),
                            review.revision,
                        )
                        .with_account_setting(CredentialRoute::Caller)
                        .with_incompatible_configuration_confirmation(),
                    )
                    .await
                    .unwrap()
                    .skip_search()
            }
            _ => unreachable!(),
        };
        assert_eq!(
            published.outcome(),
            coral_provider::ProviderPublicationOutcome::Succeeded,
            "{case}: regeneration must succeed"
        );

        release.send(()).unwrap();
        let terminal = wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, &run_id).await;
        assert_eq!(terminal.state(), RunState::Succeeded, "{case}");
        let started_count = retained_events(&runs, &tool.principal, &tool.workspace_id, &run_id)
            .await
            .iter()
            .filter(|event| matches!(event.kind(), RunEventKind::InvocationStarted { .. }))
            .count();
        assert_eq!(started_count, 1, "{case}: one InvocationStarted");

        let sends_delta = upstream.sends.load(Ordering::SeqCst) - sends_before;
        match case {
            "catalog" | "caller-contract" => {
                assert_eq!(sends_delta, 1, "{case}: dispatched");
                assert_final_code(&terminal, "sent");
            }
            "replacement" | "setting" => {
                assert_eq!(sends_delta, 0, "{case}: blocked dispatch");
                gate.assert_no_dispatch();
            }
            _ => unreachable!(),
        }
    }
}

//! `coral.updateProvider`: updating Providers in place (rename) or through
//! Reef's Update Setup review page, preserving omitted fields and policies,
//! rejecting invalid inputs cleanly, and handling concurrent renames and
//! mid-flight cancellation.
use super::provider_setup::{
    AdminScope, DOCUMENT, PRIVATE_DOCUMENT, document_server, document_source, fetches, final_value,
    linked_setup, url_source, workflow, workspace_call,
};
use super::*;
use coral_provider::{ProviderDisplayName, ProviderRenamer};
use serde_json::{Value, json};
use std::fmt::Write as _;
use tokio::sync::Notify;

const WITH_ALERTS: &str = r#"{"openapi":"3.1.0","info":{"title":"Weather","version":"1"},"security":[],"servers":[{"url":"https://weather.example"}],"paths":{"/forecast":{"get":{"operationId":"getForecast","responses":{"200":{"description":"OK"}}}},"/alerts":{"get":{"operationId":"getAlerts","responses":{"200":{"description":"OK"}}}}}}"#;

const BROKEN_FORECAST: &str = r#"{"openapi":"3.1.0","info":{"title":"Weather","version":"1"},"security":[],"servers":[{"url":"https://weather.example"}],"paths":{"/forecast":{"get":{"operationId":"getForecast","parameters":[{"name":"city","in":"query","required":true,"schema":{"type":"string"}}],"responses":{"200":{"description":"OK"}}}}}}"#;

fn confidential_oauth() -> Value {
    json!({
        "method": "oauth_authorization_code",
        "authorization_url": "https://weather.example/authorize",
        "token_url": "https://weather.example/token",
        "scopes": ["read"],
        "client": {
            "client_id": "weather-app",
            "authentication": "client_secret_basic",
        },
    })
}

fn update_provider_call(arguments: &Value, caught: &str) -> RunSubmission {
    submission(
        &"
        try {
            return await coral.updateProvider(ARGUMENTS);
        } catch (error) {
            if (!(error instanceof coral.ToolError)) throw error;
            return CAUGHT;
        }
    "
        .replace("CAUGHT", caught)
        .replace("ARGUMENTS", &arguments.to_string()),
    )
}

/// Arranges a Workspace in `scope`'s database with Built-in Provider installed,
/// optional `coral.updateProvider` enabled, and optionally `weather` published.
async fn arrange_workspace(
    scope: &AdminScope,
    name: &str,
    enable_update: bool,
    publish: Option<(&str, CredentialRoute)>,
) -> (
    coral_workspace::WorkspaceId,
    Option<coral_provider::Provider>,
) {
    let owner_user = scope.owner_user();
    let workspace = scope
        .fixture
        .workspaces
        .create(
            &change(owner_user.clone(), 10, '1'),
            WorkspaceDisplayName::parse(name).unwrap(),
        )
        .await
        .unwrap()
        .id()
        .clone();
    let mut tx = scope.fixture.database.begin().await.unwrap();
    scope
        .fixture
        .providers
        .install_coral_defined_in_transaction(
            &mut tx,
            &change(owner_user.clone(), 11, '2'),
            &workspace,
            coral_provider::CoralDefinedProvider::Builtin,
        )
        .await
        .unwrap()
        .skip_search();
    tx.commit().await.unwrap();
    let builtin = scope
        .fixture
        .providers
        .builtin_provider(&workspace)
        .await
        .unwrap()
        .unwrap();
    if enable_update {
        for tool in ["addProvider", "updateProvider"] {
            scope
                .fixture
                .policies
                .set_access_state(
                    &change(owner_user.clone(), 12, '3'),
                    ToolPolicyTarget::new(
                        workspace.clone(),
                        builtin.clone(),
                        ToolKey::parse(tool).unwrap(),
                    ),
                    ToolAccessState::Enabled,
                )
                .await
                .unwrap();
        }
    }
    let provider = if let Some((document, route)) = publish {
        let setup = scope
            .fixture
            .providers
            .prepare_openapi_fixture(
                &change(owner_user.clone(), 20, '5'),
                &workspace,
                OpenApiDocument::parse(document).unwrap(),
            )
            .await
            .unwrap();
        Some(
            scope
                .fixture
                .providers
                .publish_workspace_provider(
                    &change(owner_user, 21, '5'),
                    WorkspaceProviderPublicationRequest::new(
                        ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                        workspace.clone(),
                        setup.id().clone(),
                        ProviderNamespace::parse("weather").unwrap(),
                        route,
                    ),
                )
                .await
                .unwrap()
                .skip_search()
                .published_provider()
                .unwrap()
                .clone(),
        )
    } else {
        None
    };
    (workspace, provider)
}

async fn run_in(
    scope: &AdminScope,
    workspace: &coral_workspace::WorkspaceId,
    run: RunSubmission,
) -> Value {
    let id = scope
        .fixture
        .runs
        .start(&scope.owner, workspace, run)
        .await
        .expect("accept Program")
        .run_id()
        .clone();
    final_value(&wait_for_terminal(&scope.fixture.runs, &scope.owner, workspace, &id).await)
}

async fn publish_update_in(
    scope: &AdminScope,
    workspace: &coral_workspace::WorkspaceId,
    result: &Value,
) {
    let setup = linked_setup(result);
    let provider = scope
        .fixture
        .providers
        .inspect_provider_configuration(
            &scope.owner_user(),
            workspace,
            &ProviderNamespace::parse("weather").unwrap(),
        )
        .await
        .unwrap()
        .provider;
    let revision = scope
        .fixture
        .providers
        .review_setup_configuration(&scope.owner_user(), workspace, &setup)
        .await
        .unwrap()
        .revision;
    let publication = workflow(&scope.fixture)
        .regenerate_provider(
            &change(scope.owner_user(), 21, '5'),
            &provider.if_match(),
            ProviderRegenerationRequest::new(
                ManagementRequestId::parse(&setup.to_string()).unwrap(),
                workspace.clone(),
                provider.id().clone(),
                setup,
                revision,
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        publication.outcome(),
        coral_provider::ProviderPublicationOutcome::Succeeded
    );
}

// 2.1, 2.2, 2.3: Published change preserves omitted fields & tool policies;
// rename-only updates in place without Setup or Generation; refresh reads the
// currently saved source URL.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "shares one warm V8 engine across the three published updateProvider journeys"
)]
async fn update_provider_published_changes_rename_only_and_url_refresh() {
    let scope = AdminScope::new("user:update-published").await;

    // --- 2.1: Published change preserves omitted fields and kept Tool policies ---
    scope.publish_weather().await;
    scope
        .set_access_to(
            "coral.providers.weather.getForecast",
            ToolAccessState::Disabled,
        )
        .await;
    let before = scope
        .outcome(workspace_call(
            "getProvider",
            r#"{ "namespace": "weather" }"#,
        ))
        .await;
    // coral.updateProvider requires approval by default.
    let run = scope
        .start(
            &scope.owner,
            update_provider_call(
                &json!({
                    "namespace": "weather",
                    "displayName": "Forecasts",
                    "requestHeaders": { "x-trace": "on" },
                }),
                "{ code: error.code, message: error.message }",
            ),
        )
        .await;
    wait_for_approval(
        &scope.fixture.approvals(),
        &scope.owner,
        &scope.workspace_id,
        &run,
    )
    .await;
    scope.approve(&scope.owner, &run).await;
    let result = final_value(&scope.terminal(&scope.owner, &run).await);
    scope.person_publishes_update(&result).await;

    let after = scope
        .outcome(workspace_call(
            "getProvider",
            r#"{ "namespace": "weather" }"#,
        ))
        .await;
    let mut expected = before;
    if let Some(data) = expected.get_mut("data").and_then(Value::as_object_mut) {
        data.insert("displayName".to_owned(), json!("Forecasts"));
        data.insert("requestHeaders".to_owned(), json!({ "x-trace": "on" }));
    }
    assert_eq!(after, expected);

    let decision = scope
        .fixture
        .policies
        .decision(
            &scope.owner_user(),
            &scope
                .policy_target("coral.providers.weather.getForecast")
                .await,
        )
        .await
        .unwrap();
    assert_eq!(decision.access_state(), ToolAccessState::Disabled);
    assert!(decision.is_explicit());

    // --- 2.2: Rename-only updates in place without new Setup or Generation ---
    let (rename_ws, _) = arrange_workspace(
        &scope,
        "Rename only",
        true,
        Some((DOCUMENT, CredentialRoute::None)),
    )
    .await;
    let events_before = scope
        .fixture
        .providers
        .list_lifecycle_events(&scope.owner_user(), &rename_ws)
        .await
        .unwrap();
    let rename_out = run_in(
        &scope,
        &rename_ws,
        submission(
            r#"
            const updated = await coral.updateProvider({
                namespace: "weather",
                displayName: " Forecasts ",
            });
            const after = await coral.getProvider({ namespace: "weather" });
            return { updated, after };
        "#,
        ),
    )
    .await;
    assert_eq!(
        rename_out.pointer("/updated/data/status"),
        Some(&json!("published"))
    );
    assert_eq!(
        rename_out.pointer("/updated/data/displayName"),
        Some(&json!("Forecasts"))
    );
    assert_eq!(
        rename_out.pointer("/after/data/displayName"),
        Some(&json!("Forecasts"))
    );
    for event in scope
        .fixture
        .providers
        .list_lifecycle_events(&scope.owner_user(), &rename_ws)
        .await
        .unwrap()
    {
        if !events_before.contains(&event) {
            assert_ne!(
                event.action(),
                coral_provider::LifecycleAction::SetupCreated,
                "rename-only must create no ProviderSetup"
            );
            assert_ne!(
                event.action(),
                coral_provider::LifecycleAction::PublicationCompleted,
                "rename-only must record no PublicationCompleted event"
            );
        }
    }

    // --- 2.3: Refresh reads the currently saved source URL ---
    let (refresh_ws, _) = arrange_workspace(&scope, "Refresh URL", true, None).await;
    let first = document_server(DOCUMENT).await;
    let second = document_server(DOCUMENT).await;
    let added = run_in(
        &scope,
        &refresh_ws,
        workspace_call(
            "addProvider",
            &json!({
                "namespace": "weather",
                "source": url_source(&first),
                "credentialRoute": "none",
            })
            .to_string(),
        ),
    )
    .await;
    let added_setup = linked_setup(&added);
    let added_request = scope
        .fixture
        .providers
        .get_setup(&scope.owner_user(), &refresh_ws, &added_setup)
        .await
        .unwrap()
        .request()
        .cloned()
        .unwrap();
    workflow(&scope.fixture)
        .publish_workspace_provider(
            &change(scope.owner_user(), 20, '5'),
            WorkspaceProviderPublicationRequest::new(
                ManagementRequestId::parse(&added_setup.to_string()).unwrap(),
                refresh_ws.clone(),
                added_setup,
                added_request.namespace,
                added_request.route,
            ),
        )
        .await
        .unwrap()
        .published_provider()
        .expect("published Provider");

    let replaced = run_in(
        &scope,
        &refresh_ws,
        update_provider_call(
            &json!({
                "namespace": "weather",
                "source": url_source(&second),
            }),
            "error.code",
        ),
    )
    .await;
    publish_update_in(&scope, &refresh_ws, &replaced).await;

    let first_before = fetches(&first).await;
    let second_before = fetches(&second).await;
    let step = run_in(
        &scope,
        &refresh_ws,
        submission(
            r#"
            const current = await coral.getProvider({ namespace: "weather" });
            const refreshed = await coral.updateProvider({ namespace: "weather", refresh: true });
            return { current, refreshed };
        "#,
        ),
    )
    .await;
    assert_eq!(
        step.pointer("/current/data/source"),
        Some(&url_source(&second))
    );
    publish_update_in(&scope, &refresh_ws, step.get("refreshed").unwrap()).await;
    assert_eq!(fetches(&second).await, second_before + 1);
    assert_eq!(fetches(&first).await, first_before);
}

// 2.4 & 2.5: Every non-rename change returns the Reef review page without
// publishing, and rejected updates return actionable codes and change nothing.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies all 9 non-rename review-page URL shapes and all 5 rejection cases on one warm engine"
)]
async fn update_provider_review_pages_and_actionable_rejections() {
    let scope = AdminScope::new("user:update-review-and-reject").await;
    scope
        .set_access_to("coral.updateProvider", ToolAccessState::Enabled)
        .await;
    let doc_provider = scope.publish_weather().await;
    let (alerts_ws, alerts_provider) = arrange_workspace(
        &scope,
        "With alerts",
        true,
        Some((WITH_ALERTS, CredentialRoute::None)),
    )
    .await;
    let alerts_provider = alerts_provider.unwrap();
    let (caller_ws, caller_provider) = arrange_workspace(
        &scope,
        "Per caller",
        true,
        Some((PRIVATE_DOCUMENT, CredentialRoute::Caller)),
    )
    .await;
    let caller_provider = caller_provider.unwrap();

    // --- 2.5: Rejected updates return actionable codes and change nothing ---
    let events_before_reject = scope.lifecycle_events().await;
    let reject_cases = [
        json!({ "namespace": "forecasts", "displayName": "Nope" }),
        json!({ "namespace": "weather", "refresh": true }),
        json!({ "namespace": "weather", "credentialRoute": "caller" }),
        json!({
            "namespace": "weather",
            "servers": {
                "#/paths/~1missing/servers": {
                    "kind": "custom",
                    "url": "https://other.example",
                }
            }
        }),
        json!({ "namespace": "weather", "displayName": " " }),
    ];
    let mut reject_js = String::from("const out = [];\n");
    for args in &reject_cases {
        writeln!(
            reject_js,
            "try {{ await coral.updateProvider({args}); out.push({{ ok: true }}); }} \
             catch (e) {{ if (!(e instanceof coral.ToolError)) throw e; out.push({{ code: e.code, message: e.message }}); }}"
        )
        .unwrap();
    }
    reject_js.push_str("return out;");
    let rejected = scope.outcome(submission(&reject_js)).await;
    let [r0, r1, r2, r3, r4] = rejected.as_array().expect("5 rejection results").as_slice() else {
        panic!("expected 5 rejection results: {rejected}");
    };
    assert_eq!(
        *r0,
        json!({
            "code": "provider_not_found",
            "message": "Provider was not found",
        })
    );
    assert_eq!(
        *r1,
        json!({
            "code": "invalid_input",
            "message": "Tool arguments are invalid at `refresh`: the Provider was read from an uploaded document, which Coral cannot read again; send `source` with the new document instead",
        })
    );
    assert_eq!(
        *r2,
        json!({
            "code": "invalid_input",
            "message": "Tool arguments are invalid at `credentialRoute`: the source declares no credential; use `none`, or give `authentication` to say how a person signs in",
        })
    );
    assert_eq!(r3.get("code"), Some(&json!("invalid_input")));
    assert_eq!(
        *r4,
        json!({
            "code": "invalid_input",
            "message": "Tool arguments are invalid at `displayName`: Provider display name must be non-blank, contain no control or format characters, and be at most 256 bytes",
        })
    );
    scope
        .assert_denial_changed_nothing(&events_before_reject, "rejected updates")
        .await;
    let after_reject = scope.weather().await.expect("weather still exists");
    assert_eq!(after_reject.etag(), doc_provider.etag());
    assert_eq!(after_reject.display_name(), doc_provider.display_name());

    // --- 2.4: All 9 non-rename changes return the review page without publishing ---
    let run_cases = async |workspace: &coral_workspace::WorkspaceId,
                           provider: &coral_provider::Provider,
                           cases: &[(&str, Value, &str, &str)]| {
        let events_before = scope
            .fixture
            .providers
            .list_lifecycle_events(&scope.owner_user(), workspace)
            .await
            .unwrap();
        let setups_before: Vec<_> = events_before
            .iter()
            .filter(|e| e.action() == coral_provider::LifecycleAction::SetupCreated)
            .map(|e| coral_provider::ProviderSetupId::parse(e.target_id()).unwrap())
            .collect();

        let mut js = String::from("const out = [];\n");
        for (_, changes, _, _) in cases {
            let mut args = changes.clone();
            args.as_object_mut()
                .unwrap()
                .insert("namespace".to_owned(), json!("weather"));
            writeln!(js, "out.push(await coral.updateProvider({args}));").unwrap();
        }
        js.push_str("return out;");

        let results = run_in(&scope, workspace, submission(&js)).await;
        let results = results.as_array().expect("array of results");
        assert_eq!(results.len(), cases.len());

        let events_after = scope
            .fixture
            .providers
            .list_lifecycle_events(&scope.owner_user(), workspace)
            .await
            .unwrap();
        for event in &events_after {
            if !events_before.contains(event) {
                assert_ne!(
                    event.action(),
                    coral_provider::LifecycleAction::PublicationCompleted,
                    "updateProvider must publish nothing"
                );
            }
        }
        let created_setups: Vec<_> = events_after
            .iter()
            .filter(|e| e.action() == coral_provider::LifecycleAction::SetupCreated)
            .map(|e| coral_provider::ProviderSetupId::parse(e.target_id()).unwrap())
            .filter(|id| !setups_before.contains(id))
            .collect();
        assert_eq!(created_setups.len(), cases.len());

        for ((label, _, task, then), (result, setup)) in
            cases.iter().zip(results.iter().zip(&created_setups))
        {
            assert_eq!(linked_setup(result), *setup, "{label}");
            let expected_url = format!(
                "{TEST_REEF}/workspaces/{workspace}/providers/{}/update?setup={setup}&task={task}&etag={}{then}",
                provider.id(),
                provider.etag(),
            );
            assert_eq!(
                result,
                &json!({
                    "data": {
                        "status": "needs_person",
                        "url": expected_url,
                        "namespace": "weather",
                    },
                    "metadata": { "kind": "builtin" },
                }),
                "{label}"
            );
            let stored_setup = scope
                .fixture
                .providers
                .get_setup(&scope.owner_user(), workspace, setup)
                .await
                .unwrap();
            assert!(
                stored_setup.state().is_open(),
                "{label}: Update Setup should remain open, got {:?}",
                stored_setup.state()
            );
        }

        let current = scope
            .fixture
            .providers
            .inspect_provider_configuration(
                &scope.owner_user(),
                workspace,
                &ProviderNamespace::parse("weather").unwrap(),
            )
            .await
            .unwrap()
            .provider;
        assert_eq!(current.etag(), provider.etag());
    };

    run_cases(
        &scope.workspace_id,
        &doc_provider,
        &[
            (
                "1: requestHeaders",
                json!({ "requestHeaders": { "x-trace": "on" } }),
                "configuration",
                "",
            ),
            (
                "2: add tool (WITH_ALERTS)",
                json!({ "source": { "kind": "openapi_document", "document": WITH_ALERTS } }),
                "refresh",
                "",
            ),
            (
                "3: same credentialRoute none",
                json!({ "credentialRoute": "none" }),
                "accounts",
                "&account=none",
            ),
            (
                "5: break existing tool (BROKEN_FORECAST)",
                json!({ "source": { "kind": "openapi_document", "document": BROKEN_FORECAST } }),
                "refresh",
                "",
            ),
            (
                "6: authentication bearer",
                json!({ "authentication": { "method": "bearer" } }),
                "configuration",
                "",
            ),
            (
                "7: PRIVATE_DOCUMENT + bearer + fixed",
                json!({
                    "source": { "kind": "openapi_document", "document": PRIVATE_DOCUMENT },
                    "authentication": { "method": "bearer" },
                    "credentialRoute": "fixed",
                }),
                "refresh",
                "&configure=1&account=fixed",
            ),
            (
                "8: confidential_oauth + caller",
                json!({
                    "authentication": confidential_oauth(),
                    "credentialRoute": "caller",
                }),
                "configuration",
                "&account=caller",
            ),
        ],
    )
    .await;
    run_cases(
        &alerts_ws,
        &alerts_provider,
        &[(
            "4: remove tool (DOCUMENT)",
            json!({ "source": document_source() }),
            "refresh",
            "",
        )],
    )
    .await;
    run_cases(
        &caller_ws,
        &caller_provider,
        &[(
            "9: PerCaller -> fixed",
            json!({ "credentialRoute": "fixed" }),
            "accounts",
            "&account=fixed",
        )],
    )
    .await;
}

enum RenamerMode {
    RaceToRaced,
    Block {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    },
}

struct ControlledRenamer {
    mode: Mutex<RenamerMode>,
    inner: coral_administration::ProviderWorkflow,
}

#[async_trait]
impl ProviderRenamer for ControlledRenamer {
    async fn rename_provider(
        &self,
        context: &ChangeContext,
        workspace: &coral_workspace::WorkspaceId,
        provider: &ProviderId,
        if_match: &IfMatch,
        display_name: ProviderDisplayName,
    ) -> Result<coral_provider::Provider, coral_provider::Error> {
        let block = match &*self.mode.lock().unwrap() {
            RenamerMode::RaceToRaced => None,
            RenamerMode::Block { entered, release } => Some((entered.clone(), release.clone())),
        };
        if let Some((entered, release)) = block {
            entered.notify_one();
            release.notified().await;
            return self
                .inner
                .rename_provider(context, workspace, provider, if_match, display_name)
                .await;
        }
        self.inner
            .rename_provider(
                context,
                workspace,
                provider,
                if_match,
                ProviderDisplayName::parse("Raced").unwrap(),
            )
            .await
            .expect("racing rename succeeds first");
        self.inner
            .rename_provider(context, workspace, provider, if_match, display_name)
            .await
    }
}

// 2.6 & 2.7: Concurrent rename race fails as catchable ToolError; cancellation
// mid-Setup settles as RunTerminated while cancellation mid-Rename settles as
// Indeterminate.
#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "shares one custom-renamer fixture across the concurrent rename race and all 3 mid-flight cancellation checks"
)]
async fn update_provider_concurrent_rename_race_and_mid_flight_cancellation() {
    let upstream = Arc::new(ScriptedUpstream::json(200, json!({})));
    let mut fixture = TestModules::with_upstream(v8_engine(), upstream).await;
    let (workspace_id, owner) = fixture
        .user_scope("user:update-race-cancel", "Update race and cancel")
        .await;
    let owner_user = owner.authenticated_user().unwrap().clone();
    let (_vault, accounts) = fixture.accounts();
    let renamer = Arc::new(ControlledRenamer {
        mode: Mutex::new(RenamerMode::RaceToRaced),
        inner: workflow(&fixture),
    });
    fixture.runs = fixture
        .runs
        .clone()
        .with_provider_renamer(renamer.clone())
        .with_accounts(accounts);
    fixture.serve().await;

    let mut tx = fixture.database.begin().await.unwrap();
    fixture
        .providers
        .install_coral_defined_in_transaction(
            &mut tx,
            &change(owner_user.clone(), 11, '2'),
            &workspace_id,
            coral_provider::CoralDefinedProvider::Builtin,
        )
        .await
        .unwrap()
        .skip_search();
    tx.commit().await.unwrap();
    let builtin = fixture
        .providers
        .builtin_provider(&workspace_id)
        .await
        .unwrap()
        .unwrap();
    for tool in ["addProvider", "updateProvider"] {
        fixture
            .policies
            .set_access_state(
                &change(owner_user.clone(), 12, '3'),
                ToolPolicyTarget::new(
                    workspace_id.clone(),
                    builtin.clone(),
                    ToolKey::parse(tool).unwrap(),
                ),
                ToolAccessState::Enabled,
            )
            .await
            .unwrap();
    }
    let setup = fixture
        .providers
        .prepare_openapi_fixture(
            &change(owner_user.clone(), 20, '5'),
            &workspace_id,
            OpenApiDocument::parse(DOCUMENT).unwrap(),
        )
        .await
        .unwrap();
    fixture
        .providers
        .publish_workspace_provider(
            &change(owner_user.clone(), 21, '5'),
            WorkspaceProviderPublicationRequest::new(
                ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                workspace_id.clone(),
                setup.id().clone(),
                ProviderNamespace::parse("weather").unwrap(),
                CredentialRoute::None,
            ),
        )
        .await
        .unwrap()
        .skip_search();

    // --- 2.6: Concurrent rename race fails as catchable ToolError ---
    let race_run = fixture
        .runs
        .start(
            &owner,
            &workspace_id,
            update_provider_call(
                &json!({ "namespace": "weather", "displayName": "Stale" }),
                "error.code",
            ),
        )
        .await
        .unwrap()
        .run_id()
        .clone();
    let caught =
        final_value(&wait_for_terminal(&fixture.runs, &owner, &workspace_id, &race_run).await);
    assert_eq!(caught, json!("provider_publication_failed"));
    let weather = fixture
        .providers
        .inspect_provider_configuration(
            &owner_user,
            &workspace_id,
            &ProviderNamespace::parse("weather").unwrap(),
        )
        .await
        .unwrap()
        .provider;
    assert_eq!(weather.display_name(), "Raced");

    // --- 2.7: Cancellation mid-Setup vs. mid-Rename ---
    let fetch_entered = Arc::new(Notify::new());
    let fetch_release = Arc::new(Notify::new());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    {
        let entered = fetch_entered.clone();
        let release = fetch_release.clone();
        let app = axum::Router::new().route(
            "/slow.json",
            axum::routing::get(move || {
                let entered = entered.clone();
                let release = release.clone();
                async move {
                    entered.notify_one();
                    release.notified().await;
                    DOCUMENT
                }
            }),
        );
        tokio::spawn(async move {
            drop(axum::serve(listener, app).await);
        });
    }
    let slow_source = json!({
        "kind": "openapi_url",
        "url": format!("http://{addr}/slow.json"),
    });

    // Case A: addProvider canceled mid-fetch -> RunTerminated.
    let add_run = fixture
        .runs
        .start(
            &owner,
            &workspace_id,
            workspace_call(
                "addProvider",
                &json!({
                    "namespace": "slow_add",
                    "source": slow_source,
                    "credentialRoute": "none",
                })
                .to_string(),
            ),
        )
        .await
        .unwrap()
        .run_id()
        .clone();
    tokio::time::timeout(EVENTUALLY, fetch_entered.notified())
        .await
        .expect("addProvider entered fetch");
    fixture
        .runs
        .cancel(&owner, &workspace_id, &add_run, &immediate(None, 100))
        .await
        .unwrap();
    assert_eq!(
        wait_for_terminal(&fixture.runs, &owner, &workspace_id, &add_run)
            .await
            .state(),
        RunState::Canceled
    );
    fetch_release.notify_one();
    assert_eq!(
        fixture
            .invocation_rows(&workspace_id, &add_run)
            .await
            .first()
            .and_then(|row| row.result_kind),
        Some(crate::InvocationResultKind::RunTerminated)
    );

    // Case B: updateProvider canceled mid-fetch -> RunTerminated.
    let update_run = fixture
        .runs
        .start(
            &owner,
            &workspace_id,
            update_provider_call(
                &json!({ "namespace": "weather", "source": slow_source }),
                "error.code",
            ),
        )
        .await
        .unwrap()
        .run_id()
        .clone();
    tokio::time::timeout(EVENTUALLY, fetch_entered.notified())
        .await
        .expect("updateProvider entered fetch");
    fixture
        .runs
        .cancel(&owner, &workspace_id, &update_run, &immediate(None, 100))
        .await
        .unwrap();
    assert_eq!(
        wait_for_terminal(&fixture.runs, &owner, &workspace_id, &update_run)
            .await
            .state(),
        RunState::Canceled
    );
    fetch_release.notify_one();
    assert_eq!(
        fixture
            .invocation_rows(&workspace_id, &update_run)
            .await
            .first()
            .and_then(|row| row.result_kind),
        Some(crate::InvocationResultKind::RunTerminated)
    );

    // Case C: updateProvider canceled mid-rename -> Indeterminate.
    let rename_entered = Arc::new(Notify::new());
    let rename_release = Arc::new(Notify::new());
    *renamer.mode.lock().unwrap() = RenamerMode::Block {
        entered: rename_entered.clone(),
        release: rename_release.clone(),
    };
    let rename_run = fixture
        .runs
        .start(
            &owner,
            &workspace_id,
            update_provider_call(
                &json!({ "namespace": "weather", "displayName": "SlowRename" }),
                "error.code",
            ),
        )
        .await
        .unwrap()
        .run_id()
        .clone();
    tokio::time::timeout(EVENTUALLY, rename_entered.notified())
        .await
        .expect("updateProvider entered ProviderRenamer");
    fixture
        .runs
        .cancel(&owner, &workspace_id, &rename_run, &immediate(None, 100))
        .await
        .unwrap();
    assert_eq!(
        wait_for_terminal(&fixture.runs, &owner, &workspace_id, &rename_run)
            .await
            .state(),
        RunState::Canceled
    );
    rename_release.notify_one();
    assert_eq!(
        fixture
            .invocation_rows(&workspace_id, &rename_run)
            .await
            .first()
            .and_then(|row| row.result_kind),
        Some(crate::InvocationResultKind::Indeterminate)
    );
}

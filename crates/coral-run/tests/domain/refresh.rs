//! Concurrent renewal through Run/Account interfaces and a gated HTTP token endpoint.
use super::*;
use axum::http::StatusCode;
use coral_provider::account::OAuthClient;

async fn assert_waiting(runs: &RunModule, tool: &ToolFixture, run: &crate::RunId) {
    // Observe after the waiting interval, rather than canceling an observation
    // mid-transaction. This test controls token contention, not database cancellation.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let update = runs
        .observe(
            &tool.principal,
            &tool.workspace_id,
            run,
            &immediate(None, 100),
        )
        .await
        .unwrap();
    assert_eq!(
        update.state(),
        RunState::Running,
        "contention waits rather than ending the Invocation"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn offboarding_and_rejoin_block_a_late_refresh_without_overwriting_the_new_account() {
    let endpoint = TokenEndpoint::new(StatusCode::OK).await;
    let server = MockServer::start().await;
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let tool = fixture
        .user_tool_at(
            "user:offboarded-refresh",
            "Offboarding refresh",
            &server.uri(),
        )
        .await;
    let (_directory, accounts) =
        Box::pin(oauth_account(&fixture, &tool, &server, &endpoint.url)).await;
    let runs = fixture.live(Some(accounts.clone())).await;
    let run = runs.start(&tool.principal, &tool.workspace_id,
        submission("try { await coral.providers.weather.getForecast({}); } catch (error) { return error.code; }")).await.unwrap();
    tokio::time::timeout(EVENTUALLY, endpoint.entered.notified())
        .await
        .unwrap();
    let administrator = fixture.workspace_admin(&tool).await;
    coral_administration::AccessLifecycleModule::new(
        fixture.database.clone(),
        fixture.workspaces.clone(),
    )
    .remove_workspace_member(
        &administrator,
        &tool.workspace_id,
        tool.user.user_id(),
        &IfMatch::any(),
    )
    .await
    .unwrap();
    fixture
        .workspaces
        .set_membership(
            &administrator,
            &tool.workspace_id,
            &tool.user,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let context = change(tool.user.clone(), 40, '4');
    let authorization = accounts
        .start_user_authorization(
            &context,
            &tool.workspace_id,
            &tool.provider_id,
            ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
            Some(
                OAuthClient::new(
                    "public-client".into(),
                    "https://reef.example/callback".into(),
                )
                .unwrap(),
            ),
        )
        .await
        .unwrap();
    complete_oauth(&accounts, &context, &tool.workspace_id, &authorization).await;
    let fresh = accounts
        .get_account(
            &context,
            &tool.workspace_id,
            &tool.provider_id,
            &coral_provider::account::AccountScope::User,
        )
        .await
        .unwrap();
    endpoint.release.notify_one();
    let terminal =
        wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, run.run_id()).await;
    assert!(
        matches!(terminal.terminal_outcome(), Some(RunTerminalOutcome::Succeeded { final_value: FinalValue::Present(value) })
        if value.as_json() == &serde_json::json!("account_required")),
        "{terminal:?}"
    );
    assert_eq!(endpoint.exchanges.load(Ordering::SeqCst), 1);
    assert!(server.received_requests().await.unwrap().is_empty());
    assert_eq!(
        accounts
            .get_account(
                &context,
                &tool.workspace_id,
                &tool.provider_id,
                &coral_provider::account::AccountScope::User
            )
            .await
            .unwrap(),
        fresh
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_refresh_settles_waiting_invocations_without_retrying_the_exchange() {
    for (status, code) in [
        (StatusCode::SERVICE_UNAVAILABLE, "credential_refresh_failed"),
        (StatusCode::BAD_REQUEST, "account_required"),
    ] {
        let endpoint = TokenEndpoint::new(status).await;
        let server = MockServer::start().await;
        let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
        let tool = fixture
            .user_tool_at("user:failed-refresh", "Failed refresh", &server.uri())
            .await;
        let (_directory, accounts) =
            Box::pin(oauth_account(&fixture, &tool, &server, &endpoint.url)).await;
        let context = change(tool.user.clone(), 40, '4');
        let before = accounts
            .get_account(
                &context,
                &tool.workspace_id,
                &tool.provider_id,
                &coral_provider::account::AccountScope::User,
            )
            .await
            .unwrap()
            .account
            .unwrap();
        let runs = fixture.live(Some(accounts.clone())).await;
        let source = "try { await coral.providers.weather.getForecast({}); } catch (error) { return error.code; }";
        let first = runs
            .start(&tool.principal, &tool.workspace_id, submission(source))
            .await
            .unwrap();
        tokio::time::timeout(EVENTUALLY, endpoint.entered.notified())
            .await
            .unwrap();
        let second = runs
            .start(&tool.principal, &tool.workspace_id, submission(source))
            .await
            .unwrap();
        assert_waiting(&runs, &tool, second.run_id()).await;
        endpoint.release.notify_one();
        for run in [first, second] {
            let terminal =
                wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, run.run_id()).await;
            assert!(
                matches!(terminal.terminal_outcome(), Some(RunTerminalOutcome::Succeeded { final_value: FinalValue::Present(value) }) if value.as_json() == &serde_json::json!(code)),
                "{terminal:?}"
            );
            assert!(!format!("{terminal:?}").contains("canary"));
        }
        assert_eq!(endpoint.exchanges.load(Ordering::SeqCst), 1);
        assert!(server.received_requests().await.unwrap().is_empty());
        let after = accounts
            .get_account(
                &context,
                &tool.workspace_id,
                &tool.provider_id,
                &coral_provider::account::AccountScope::User,
            )
            .await
            .unwrap()
            .account
            .unwrap();
        if status == StatusCode::SERVICE_UNAVAILABLE {
            assert_eq!(after, before);
        } else {
            assert_eq!(
                after.state,
                coral_provider::account::AccountState::ReconnectRequired
            );
            assert_eq!(after.connected_at, before.connected_at);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one refresh claim survives a catalog publication and continues both original Invocations"
)]
async fn concurrent_invocations_wait_for_one_refresh_across_catalog_update_and_each_dispatch_once()
{
    let endpoint = TokenEndpoint::new(StatusCode::OK).await;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/forecast"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer renewed-canary",
        ))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"temperature":18})),
        )
        .expect(2)
        .mount(&server)
        .await;
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let tool = fixture
        .user_tool_at(
            "user:concurrent-refresh",
            "Concurrent refresh",
            &server.uri(),
        )
        .await;
    let (_directory, accounts) =
        Box::pin(oauth_account(&fixture, &tool, &server, &endpoint.url)).await;
    let runs = fixture.live(Some(accounts)).await;
    let source = "coral.emit('once'); return await coral.providers.weather.getForecast({});";
    let first = runs
        .start(&tool.principal, &tool.workspace_id, submission(source))
        .await
        .unwrap();
    tokio::time::timeout(EVENTUALLY, endpoint.entered.notified())
        .await
        .unwrap();
    let second = runs
        .start(&tool.principal, &tool.workspace_id, submission(source))
        .await
        .unwrap();
    assert_waiting(&runs, &tool, second.run_id()).await;
    let context = change(tool.user.clone(), 40, '4');
    let setup = fixture
        .providers
        .prepare_setup(
            &context,
            &tool.workspace_id,
            coral_provider::ProviderSetupSource::Current,
            Some(&tool.provider_id),
        )
        .await
        .unwrap();
    let review = fixture
        .providers
        .review_setup_configuration(&tool.user, &tool.workspace_id, setup.id())
        .await
        .unwrap();
    let mut values = review.confirmed.unwrap();
    values.display_name = "Updated while refreshing".into();
    let review = fixture
        .providers
        .confirm_setup_configuration(
            &context,
            &tool.workspace_id,
            setup.id(),
            review.revision,
            values,
        )
        .await
        .unwrap();
    assert_eq!(
        review.errors,
        [] as [coral_catalog::ConfigurationFieldError; 0]
    );
    fixture
        .providers
        .regenerate_provider(
            &context,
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
        .skip_search();
    assert_eq!(endpoint.exchanges.load(Ordering::SeqCst), 1);
    assert!(server.received_requests().await.unwrap().is_empty());
    endpoint.release.notify_one();
    for run in [first, second] {
        let terminal =
            wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, run.run_id()).await;
        assert_eq!(terminal.state(), RunState::Succeeded, "{terminal:?}");
        assert!(
            matches!(terminal.terminal_outcome(), Some(RunTerminalOutcome::Succeeded { final_value: FinalValue::Present(value) })
            if value.as_json()["data"] == serde_json::json!({"temperature":18}))
        );
        let mut counts = [0; 4];
        for event in retained_events(
            &runs,
            &tool.principal,
            &tool.workspace_id,
            terminal.run_id(),
        )
        .await
        {
            match event.kind() {
                RunEventKind::Started => counts[0] += 1,
                RunEventKind::InvocationStarted { .. } => counts[1] += 1,
                RunEventKind::InvocationEnded { .. } => counts[2] += 1,
                RunEventKind::ProgramEmitted { .. } => counts[3] += 1,
                _ => {}
            }
        }
        assert_eq!(counts, [1, 1, 1, 1]);
        assert!(!format!("{terminal:?}").contains("canary"));
    }
    assert_eq!(endpoint.exchanges.load(Ordering::SeqCst), 1);
}

/// Configures `tool`'s Provider as an OAuth caller-routed Provider on an
/// existing shared `AccountModule` and completes the initial OAuth grant.
async fn configure_oauth_on(
    fixture: &TestModules,
    accounts: &coral_provider::account::AccountModule,
    tool: &ToolFixture,
    server: &MockServer,
    token_url: &str,
) {
    let context = change(tool.user.clone(), 40, '4');
    let workspace = &tool.workspace_id;
    let document = serde_json::json!({
        "openapi":"3.1.0", "info":{"title":"Renewal","version":"1"},
        "servers":[{"url":server.uri()}], "security":[{"oauth":["read"]}],
        "components":{"securitySchemes":{"oauth":{"type":"oauth2","flows":{"authorizationCode":{
            "authorizationUrl":format!("{}/authorize", server.uri()),
            "tokenUrl":token_url,
            "scopes":{"read":"Forecast"}
        }}}}},
        "paths":{"/forecast":{"get":{"operationId":"getForecast","responses":{"200":{"description":"Forecast"}}}}}
    });
    let setup = fixture
        .providers
        .prepare_update_fixture(
            &context,
            workspace,
            &tool.provider_id,
            OpenApiDocument::parse(&document.to_string()).unwrap(),
        )
        .await
        .unwrap();
    let review = fixture
        .providers
        .review_setup_configuration(&tool.user, workspace, setup.id())
        .await
        .unwrap();
    let review = accounts
        .confirm_setup_configuration(
            &context,
            workspace,
            setup.id(),
            review.revision,
            review.confirmed.unwrap(),
            Some(
                coral_provider::account::SetupOAuthClient::new(
                    "https://reef.example/callback".into(),
                    Some("public-client".into()),
                )
                .unwrap(),
            ),
        )
        .await
        .unwrap();
    fixture
        .providers
        .regenerate_provider(
            &context,
            &IfMatch::any(),
            ProviderRegenerationRequest::new(
                ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                workspace.clone(),
                tool.provider_id.clone(),
                setup.id().clone(),
                review.revision,
            )
            .with_account_setting(CredentialRoute::Caller)
            .with_incompatible_configuration_confirmation(),
        )
        .await
        .unwrap()
        .skip_search();
    let authorization = accounts
        .start_user_authorization(
            &context,
            workspace,
            &tool.provider_id,
            ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
            Some(
                OAuthClient::new(
                    "public-client".into(),
                    "https://reef.example/callback".into(),
                )
                .unwrap(),
            ),
        )
        .await
        .unwrap();
    complete_oauth(accounts, &context, workspace, &authorization).await;
}

/// Waits until the second Run has admitted its Invocation and actively polled
/// `provider_accounts` inside `CredentialResolution::Refreshing` (observed
/// directly via database statement counts on this case's isolated fixture
/// while the first Run is parked at the token endpoint doing zero DB work).
async fn wait_for_refresh_waiter(
    fixture: &TestModules,
    runs: &RunModule,
    tool: &ToolFixture,
    run: &crate::RunId,
) {
    wait_until_async(async || {
        retained_events(runs, &tool.principal, &tool.workspace_id, run)
            .await
            .iter()
            .any(|event| matches!(event.kind(), RunEventKind::InvocationStarted { .. }))
    })
    .await;
    // Wait for multiple subsequent `read_retained` polls on the isolated
    // database (the first Invocation is blocked on HTTP doing zero DB work,
    // and only the second Invocation's 50 ms `Refreshing` poll loop repeats).
    let after_start = fixture.test_database.statements_sent();
    wait_until(|| fixture.test_database.statements_sent() >= after_start + 4).await;
    let update = runs
        .observe(
            &tool.principal,
            &tool.workspace_id,
            run,
            &immediate(None, 100),
        )
        .await
        .unwrap();
    assert_eq!(
        update.state(),
        RunState::Running,
        "contention waits rather than ending the Invocation"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_invocations_cancellation_or_deadline_does_not_cancel_the_refresh() {
    let source = "return await coral.providers.weather.getForecast({});";

    let run_case = async |index: usize, use_deadline: bool| {
        let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
        let (_directory, accounts) = fixture.accounts();
        let runs = fixture.live(Some(accounts.clone())).await;
        let endpoint = TokenEndpoint::new(StatusCode::OK).await;
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/forecast"))
            .and(wiremock::matchers::header(
                "authorization",
                "Bearer renewed-canary",
            ))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"temperature": 18})),
            )
            .expect(1)
            .mount(&server)
            .await;

        let tool = fixture
            .user_tool_at(
                &format!("user:refresh-stop-{index}"),
                "Refresh waiter termination",
                &server.uri(),
            )
            .await;
        configure_oauth_on(&fixture, &accounts, &tool, &server, &endpoint.url).await;

        let first = runs
            .start(&tool.principal, &tool.workspace_id, submission(source))
            .await
            .unwrap();
        tokio::time::timeout(EVENTUALLY, endpoint.entered.notified())
            .await
            .unwrap();

        let second = runs
            .start(&tool.principal, &tool.workspace_id, submission(source))
            .await
            .unwrap();
        wait_for_refresh_waiter(&fixture, &runs, &tool, second.run_id()).await;

        if use_deadline {
            super::run_streams::fire(
                &runs,
                second.run_id(),
                crate::run_stream::run_loop::Timer::RunDeadline,
            );
        } else {
            runs.cancel(
                &tool.principal,
                &tool.workspace_id,
                second.run_id(),
                &immediate(None, 100),
            )
            .await
            .unwrap();
        }

        let second_terminal =
            wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, second.run_id()).await;
        let expected_state = if use_deadline {
            RunState::TimedOut
        } else {
            RunState::Canceled
        };
        assert_eq!(
            second_terminal.state(),
            expected_state,
            "use_deadline={use_deadline}"
        );
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "no upstream request may be sent while token endpoint is blocked"
        );

        endpoint.release.notify_one();
        let first_terminal =
            wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, first.run_id()).await;
        assert_eq!(
            first_terminal.state(),
            RunState::Succeeded,
            "use_deadline={use_deadline}: {first_terminal:?}"
        );
        assert_eq!(endpoint.exchanges.load(Ordering::SeqCst), 1);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    };

    tokio::join!(run_case(0, false), run_case(1, true));
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "verifies reconnect, disconnect, and account-setting mutations concurrently across isolated fixtures"
)]
async fn reconnect_disconnect_and_setting_changes_block_invocations_waiting_on_a_refresh_claim() {
    let server = MockServer::start().await;
    let source = "try { await coral.providers.weather.getForecast({}); } catch (error) { return error.code; }";

    let run_mutation = async |index: usize, mutation: &'static str| {
        let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
        let (_directory, accounts) = fixture.accounts();
        let runs = fixture.live(Some(accounts.clone())).await;
        let endpoint = TokenEndpoint::new(StatusCode::OK).await;
        let tool = fixture
            .user_tool_at(
                &format!("user:refresh-mutation-{index}"),
                "Refresh mutation",
                &server.uri(),
            )
            .await;
        configure_oauth_on(&fixture, &accounts, &tool, &server, &endpoint.url).await;
        let context = change(tool.user.clone(), 40, '4');

        let first = runs
            .start(&tool.principal, &tool.workspace_id, submission(source))
            .await
            .unwrap();
        tokio::time::timeout(EVENTUALLY, endpoint.entered.notified())
            .await
            .unwrap();

        let second = runs
            .start(&tool.principal, &tool.workspace_id, submission(source))
            .await
            .unwrap();
        wait_for_refresh_waiter(&fixture, &runs, &tool, second.run_id()).await;

        match mutation {
            "reconnect" => {
                let account = accounts
                    .get_account(
                        &context,
                        &tool.workspace_id,
                        &tool.provider_id,
                        &coral_provider::account::AccountScope::User,
                    )
                    .await
                    .unwrap()
                    .account
                    .unwrap();
                let reconnect = accounts
                    .start_reconnect(
                        &context,
                        &tool.workspace_id,
                        &tool.provider_id,
                        account.id,
                        ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                        Some(
                            OAuthClient::new(
                                "public-client".into(),
                                "https://reef.example/callback".into(),
                            )
                            .unwrap(),
                        ),
                    )
                    .await
                    .unwrap();
                complete_oauth(&accounts, &context, &tool.workspace_id, &reconnect).await;
            }
            "disconnect" => {
                let account = accounts
                    .get_account(
                        &context,
                        &tool.workspace_id,
                        &tool.provider_id,
                        &coral_provider::account::AccountScope::User,
                    )
                    .await
                    .unwrap()
                    .account
                    .unwrap();
                accounts
                    .disconnect(&context, &tool.workspace_id, &tool.provider_id, account.id)
                    .await
                    .unwrap();
            }
            "setting" => {
                let setup = fixture
                    .providers
                    .prepare_setup(
                        &context,
                        &tool.workspace_id,
                        coral_provider::ProviderSetupSource::Current,
                        Some(&tool.provider_id),
                    )
                    .await
                    .unwrap();
                let review = fixture
                    .providers
                    .review_setup_configuration(&tool.user, &tool.workspace_id, setup.id())
                    .await
                    .unwrap();
                let mut values = review.confirmed.unwrap();
                values.authentication = Some(coral_catalog::AuthenticationConfiguration::None);
                values.credential_fields.clear();
                let confirmed = fixture
                    .providers
                    .confirm_setup_configuration(
                        &context,
                        &tool.workspace_id,
                        setup.id(),
                        review.revision,
                        values,
                    )
                    .await
                    .unwrap();
                assert!(confirmed.errors.is_empty(), "{:?}", confirmed.errors);
                fixture
                    .providers
                    .regenerate_provider(
                        &context,
                        &IfMatch::any(),
                        ProviderRegenerationRequest::new(
                            ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                            tool.workspace_id.clone(),
                            tool.provider_id.clone(),
                            setup.id().clone(),
                            confirmed.revision,
                        )
                        .with_account_setting(CredentialRoute::None)
                        .with_incompatible_configuration_confirmation(),
                    )
                    .await
                    .unwrap()
                    .skip_search();
            }
            other => unreachable!("unexpected mutation {other}"),
        }

        let winner = accounts
            .get_account(
                &context,
                &tool.workspace_id,
                &tool.provider_id,
                &coral_provider::account::AccountScope::User,
            )
            .await
            .unwrap();

        // Run 2 settles before the blocked token exchange is released.
        let second_terminal =
            wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, second.run_id()).await;
        assert_final_code(&second_terminal, "account_required");

        endpoint.release.notify_one();
        let first_terminal =
            wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, first.run_id()).await;
        assert_final_code(&first_terminal, "account_required");

        assert_eq!(endpoint.exchanges.load(Ordering::SeqCst), 1, "{mutation}");
        assert_eq!(
            accounts
                .get_account(
                    &context,
                    &tool.workspace_id,
                    &tool.provider_id,
                    &coral_provider::account::AccountScope::User,
                )
                .await
                .unwrap(),
            winner,
            "{mutation}: late exchange must not overwrite post-mutation Account state"
        );
    };

    tokio::join!(
        run_mutation(0, "reconnect"),
        run_mutation(1, "disconnect"),
        run_mutation(2, "setting"),
    );

    assert!(server.received_requests().await.unwrap().is_empty());
}

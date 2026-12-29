//! Caller Account connection requests that gate Invocations.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one real two-Run journey covers shared connection, independent cancellation, and completion"
)]
async fn caller_connection_is_shared_and_canceling_one_run_does_not_cancel_another() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/forecast"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer caller-canary",
        ))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"temperature": 18})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let tool = fixture
        .user_tool_at("user:connecting", "Caller wait", &server.uri())
        .await;
    let context = change(tool.user.clone(), 40, '4');
    let scope = tool.workspace_id.clone();
    let (_dir, accounts) = configure_user_caller(&fixture, &tool, &server.uri()).await;
    let runs = fixture.live(Some(accounts.clone())).await;
    let source = "return await coral.providers.weather.getForecast({});";
    let first = runs
        .start(&tool.principal, &tool.workspace_id, submission(source))
        .await
        .unwrap();
    let second = runs
        .start(&tool.principal, &tool.workspace_id, submission(source))
        .await
        .unwrap();
    let request = tokio::time::timeout(EVENTUALLY, async {
        loop {
            let requests = accounts
                .list_connection_requests(&context, &tool.workspace_id)
                .await
                .unwrap();
            let first_detail = runs
                .observe(
                    &tool.principal,
                    &tool.workspace_id,
                    first.run_id(),
                    &immediate(None, 100),
                )
                .await
                .unwrap();
            let second_detail = runs
                .observe(
                    &tool.principal,
                    &tool.workspace_id,
                    second.run_id(),
                    &immediate(None, 100),
                )
                .await
                .unwrap();
            if requests.len() == 1
                && first_detail.required_actions().len() == 1
                && second_detail.required_actions().len() == 1
            {
                break requests.first().expect("one request").clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("two admitted calls share one durable request");
    runs.cancel(
        &tool.principal,
        &tool.workspace_id,
        first.run_id(),
        &immediate(None, 100),
    )
    .await
    .unwrap();
    assert_eq!(
        wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, first.run_id())
            .await
            .state(),
        RunState::Canceled
    );
    let authorization = accounts
        .start_user_authorization(
            &context,
            &tool.workspace_id,
            &tool.provider_id,
            ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
            None,
        )
        .await
        .unwrap();
    accounts
        .submit_secret(
            &context,
            &scope,
            authorization.id,
            coral_credentials::CredentialValues::token(
                coral_credentials::Secret::new("caller-canary".into()).unwrap(),
            ),
        )
        .await
        .unwrap();
    let terminal =
        wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, second.run_id()).await;
    assert_eq!(terminal.state(), RunState::Succeeded);
    assert!(!format!("{terminal:?}").contains("caller-canary"));
    assert_eq!(
        accounts
            .get_connection_request(&context, &tool.workspace_id, request.id)
            .await
            .unwrap()
            .state,
        coral_provider::account::ConnectionState::Connected
    );
    assert_connection_completion_event(&accounts, &context, &tool.workspace_id, request.id).await;
}

/// A Run whose only Invocation waits on its User's connection request.
struct WaitingConnection {
    server: MockServer,
    fixture: TestModules,
    tool: ToolFixture,
    _directory: tempfile::TempDir,
    accounts: coral_provider::account::AccountModule,
    context: ChangeContext,
    runs: RunModule,
    run: crate::RunId,
    request: coral_provider::account::ConnectionRequest,
}

impl WaitingConnection {
    async fn new() -> Self {
        let server = MockServer::start().await;
        let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
        let tool = fixture
            .user_tool_at("user:gate-loss", "Connection gate", &server.uri())
            .await;
        let (directory, accounts) = configure_user_caller(&fixture, &tool, &server.uri()).await;
        let runs = fixture.live(Some(accounts.clone())).await;
        let accepted = runs
            .start(
                &tool.principal,
                &tool.workspace_id,
                submission(
                    "try { await coral.providers.weather.getForecast({}); } catch (error) { return error.code; }",
                ),
            )
            .await
            .unwrap();
        let request = wait_for_connection(&accounts, &tool).await;
        Self {
            server,
            context: change(tool.user.clone(), 40, '4'),
            run: accepted.run_id().clone(),
            fixture,
            tool,
            _directory: directory,
            accounts,
            runs,
            request,
        }
    }

    fn scope(&self) -> &coral_workspace::WorkspaceId {
        &self.tool.workspace_id
    }

    async fn start_connecting(&self) -> coral_provider::account::Authorization {
        self.accounts
            .start_user_authorization(
                &self.context,
                self.scope(),
                &self.tool.provider_id,
                ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                None,
            )
            .await
            .unwrap()
    }

    async fn submit(
        &self,
        authorization: &coral_provider::account::Authorization,
        secret: &str,
    ) -> coral_provider::account::AuthorizationState {
        self.accounts
            .submit_secret(
                &self.context,
                self.scope(),
                authorization.id,
                coral_credentials::CredentialValues::token(
                    coral_credentials::Secret::new(secret.into()).unwrap(),
                ),
            )
            .await
            .unwrap()
            .state
    }

    async fn request_state(&self) -> coral_provider::account::ConnectionState {
        self.accounts
            .get_connection_request(&self.context, self.scope(), self.request.id)
            .await
            .unwrap()
            .state
    }

    async fn terminal(&self) -> crate::RunUpdate {
        wait_for_terminal(&self.runs, &self.tool.principal, self.scope(), &self.run).await
    }
}

/// Catches: an Invocation that stops waiting for a connection with no ring
/// of the notification queue signal, so that its delivery waits for a
/// backstop. The ring is the Run's own write, not the connection's.
#[tokio::test]
async fn an_invocation_whose_connection_completes_rings_the_notification_queue() {
    let waiting = WaitingConnection::new().await;
    let mut queue = waiting
        .fixture
        .database
        .subscribe_signal(crate::history_repository::NOTIFICATION_QUEUE)
        .expect("subscribe to the notification queue signal");
    let authorization = waiting.start_connecting().await;
    waiting.submit(&authorization, "caller-canary").await;
    tokio::time::timeout(EVENTUALLY, queue.changed())
        .await
        .expect("the Invocation that got its credentials rings the signal")
        .expect("the signal is available");
}

/// What ends a connection request while an Invocation waits on it.
#[derive(Debug, Clone, Copy)]
enum GateLoss {
    Decline,
    Expiry,
    Route,
    Authority,
    Disconnect,
}

impl GateLoss {
    const ALL: [Self; 5] = [
        Self::Decline,
        Self::Expiry,
        Self::Route,
        Self::Authority,
        Self::Disconnect,
    ];

    const fn code(self) -> &'static str {
        match self {
            Self::Decline => "account_connection_declined",
            Self::Expiry => "account_connection_expired",
            Self::Route => "credential_route_changed",
            Self::Authority => "dispatch_authority_lost",
            Self::Disconnect => "account_authorization_changed",
        }
    }

    async fn apply(self, waiting: &WaitingConnection) {
        self.apply_on(
            &waiting.fixture,
            &waiting.accounts,
            &waiting.server.uri(),
            &waiting.tool,
            &waiting.context,
            &waiting.request,
        )
        .await;
    }

    async fn apply_on(
        self,
        fixture: &TestModules,
        accounts: &coral_provider::account::AccountModule,
        server_uri: &str,
        tool: &ToolFixture,
        context: &ChangeContext,
        request: &coral_provider::account::ConnectionRequest,
    ) {
        use coral_provider::account::ConnectionState;
        let scope = &tool.workspace_id;
        match self {
            Self::Decline => {
                let (first, replay) = tokio::join!(
                    accounts.decline_connection(context, scope, request.id),
                    accounts.decline_connection(context, scope, request.id),
                );
                let first = first.unwrap();
                assert_eq!(first.state, ConnectionState::Declined);
                assert_eq!(replay.unwrap(), first, "a concurrent decline replays");
            }
            Self::Expiry => {
                let at_deadline = change(tool.user.clone(), request.expires_at.get(), '6');
                assert_eq!(
                    accounts
                        .get_connection_request(&at_deadline, scope, request.id)
                        .await
                        .unwrap()
                        .state,
                    ConnectionState::Expired
                );
            }
            Self::Route => {
                move_to_shared_account_on(fixture, accounts, server_uri, tool, context).await;
            }
            Self::Authority => {
                fixture
                    .workspaces
                    .archive(context, scope, &IfMatch::any())
                    .await
                    .unwrap();
            }
            Self::Disconnect => {
                let account = accounts
                    .get_account(
                        context,
                        scope,
                        &tool.provider_id,
                        &coral_provider::account::AccountScope::User,
                    )
                    .await
                    .unwrap()
                    .account
                    .unwrap();
                accounts
                    .disconnect(context, scope, &tool.provider_id, account.id)
                    .await
                    .unwrap();
            }
        }
    }
}

/// The owner moves the Provider to a shared Account through the public
/// Provider API, which changes the credential route.
async fn move_to_shared_account_on(
    fixture: &TestModules,
    accounts: &coral_provider::account::AccountModule,
    server_uri: &str,
    tool: &ToolFixture,
    context: &ChangeContext,
) {
    let providers = &fixture.providers;
    let scope = &tool.workspace_id;
    let document = serde_json::json!({
        "openapi":"3.1.0", "info":{"title":"Private weather","version":"2"},
        "servers":[{"url":server_uri}], "security":[{"bearer":[]}],
        "components":{"securitySchemes":{"bearer":{"type":"http","scheme":"bearer"}}},
        "paths":{"/forecast":{"get":{"operationId":"getForecast","responses":{"200":{"description":"Forecast"}}}}}
    });
    let setup = providers
        .prepare_update_fixture(
            context,
            scope,
            &tool.provider_id,
            OpenApiDocument::parse(&document.to_string()).unwrap(),
        )
        .await
        .unwrap();
    let review = providers
        .review_setup_configuration(context.actor(), scope, setup.id())
        .await
        .unwrap();
    let confirmed = providers
        .confirm_setup_configuration(
            context,
            scope,
            setup.id(),
            review.revision,
            review.confirmed.unwrap(),
        )
        .await
        .unwrap();
    let grant = accounts
        .authorize_setup(
            context,
            scope,
            setup.id(),
            confirmed.revision,
            coral_credentials::CredentialValues::token(
                coral_credentials::Secret::new("shared-route-canary".into()).unwrap(),
            ),
        )
        .await
        .unwrap();
    providers
        .regenerate_provider(
            context,
            &IfMatch::any(),
            ProviderRegenerationRequest::new(
                ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                scope.clone(),
                tool.provider_id.clone(),
                setup.id().clone(),
                confirmed.revision,
            )
            .with_account_setting(CredentialRoute::Fixed)
            .with_account_grant(grant.provisional_grant_id.unwrap())
            .with_incompatible_configuration_confirmation(),
        )
        .await
        .unwrap()
        .skip_search();
}

async fn configure_caller_route(fixture: &TestModules, tool: &ToolFixture, server_uri: &str) {
    let context = change(tool.user.clone(), 40, '4');
    let document = serde_json::json!({
        "openapi":"3.1.0", "info":{"title":"Private weather","version":"1"},
        "servers":[{"url":server_uri}], "security":[{"bearer":[]}],
        "components":{"securitySchemes":{"bearer":{"type":"http","scheme":"bearer"}}},
        "paths":{"/forecast":{"get":{"operationId":"getForecast","responses":{"200":{"description":"Forecast"}}}}}
    });
    let setup = fixture
        .providers
        .prepare_update_fixture(
            &context,
            &tool.workspace_id,
            &tool.provider_id,
            OpenApiDocument::parse(&document.to_string()).unwrap(),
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
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "verifies all five gate losses, terminal events, revision changes, and replay idempotence on one shared fixture"
)]
async fn connection_gate_losses_settle_once_and_record_one_terminal_event() {
    let server = MockServer::start().await;
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let (_directory, accounts) = fixture.accounts();
    let mut live = fixture.live_runs(Some(accounts.clone()));
    live.execution_policy = live
        .execution_policy
        .with_wakeups(Duration::from_millis(20), Duration::from_millis(10));
    let runs = fixture.served(live).await;
    let source = "try { await coral.providers.weather.getForecast({}); } catch (error) { return error.code; }";

    // Start all five Runs concurrently on the shared warm executor so they
    // park on their per-Workspace connection requests in parallel.
    let mut pending = Vec::with_capacity(GateLoss::ALL.len());
    for (index, loss) in GateLoss::ALL.into_iter().enumerate() {
        let tool = fixture
            .user_tool_at(
                &format!("user:gate-loss-{index}"),
                "Connection gate",
                &server.uri(),
            )
            .await;
        configure_caller_route(&fixture, &tool, &server.uri()).await;
        let context = change(tool.user.clone(), 40, '4');
        let accepted = runs
            .start(&tool.principal, &tool.workspace_id, submission(source))
            .await
            .unwrap();
        pending.push((loss, tool, context, accepted.run_id().clone()));
    }

    let mut waiting = Vec::with_capacity(pending.len());
    for (loss, tool, context, run_id) in pending {
        let request = wait_for_connection(&accounts, &tool).await;
        let pending_revision = runs
            .required_action_counts(&tool.principal, Some(&tool.workspace_id))
            .await
            .unwrap()
            .connection_revision;
        loss.apply_on(
            &fixture,
            &accounts,
            &server.uri(),
            &tool,
            &context,
            &request,
        )
        .await;
        waiting.push((loss, tool, context, run_id, request, pending_revision));
    }

    for (loss, tool, context, run_id, request, pending_revision) in waiting {
        let scope = &tool.workspace_id;
        let terminal = wait_for_terminal(&runs, &tool.principal, scope, &run_id).await;
        assert_final_code(&terminal, loss.code());

        let events = retained_events(&runs, &tool.principal, scope, &run_id).await;
        let started = events
            .iter()
            .filter(|event| matches!(event.kind(), RunEventKind::InvocationStarted { .. }))
            .count();
        let ended = events
            .iter()
            .filter(|event| matches!(event.kind(), RunEventKind::InvocationEnded { .. }))
            .count();
        assert_eq!(
            (started, ended),
            (1, 1),
            "{loss:?} must settle the Invocation once without replay: {events:?}"
        );

        if matches!(loss, GateLoss::Authority) {
            continue;
        }

        let after_revision = runs
            .required_action_counts(&tool.principal, Some(scope))
            .await
            .unwrap()
            .connection_revision;
        assert_ne!(
            after_revision, pending_revision,
            "{loss:?} must advance connection_revision"
        );

        let settled = accounts
            .get_connection_request(&context, scope, request.id)
            .await
            .unwrap();
        let replayed = accounts
            .decline_connection(&context, scope, request.id)
            .await
            .unwrap();
        assert_eq!(
            replayed, settled,
            "{loss:?} replay via decline_connection must return the settled request unchanged"
        );

        let lifecycle = accounts
            .list_user_lifecycle_events(&context, scope)
            .await
            .unwrap();
        let matching: Vec<_> = lifecycle
            .iter()
            .filter(|event| event.target_id() == request.id.to_string())
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "{loss:?} must record exactly one terminal lifecycle event even after replay: {matching:?}"
        );
        let event = matching.first().unwrap();
        assert_eq!(
            event.action(),
            coral_provider::LifecycleAction::AccountConnectionCompleted,
            "{loss:?}"
        );
        assert_eq!(event.changed_field_paths(), &["state"], "{loss:?}");

        let expected_actor = match loss {
            GateLoss::Decline | GateLoss::Route => coral_provider::LifecycleActor::User {
                user_id: tool.user.user_id().clone(),
                authority_source: coral_workspace::AuthoritySource::WorkspaceMembership,
            },
            GateLoss::Expiry | GateLoss::Disconnect => coral_provider::LifecycleActor::Coral,
            GateLoss::Authority => unreachable!(),
        };
        assert_eq!(event.actor(), &expected_actor, "{loss:?}");

        let expected_outcome = match loss {
            GateLoss::Decline => {
                assert_eq!(event.trace_id(), context.trace_id(), "{loss:?}");
                coral_provider::LifecycleOutcome::Accepted
            }
            GateLoss::Expiry | GateLoss::Route | GateLoss::Disconnect => {
                coral_provider::LifecycleOutcome::Failed
            }
            GateLoss::Authority => unreachable!(),
        };
        assert_eq!(event.outcome(), expected_outcome, "{loss:?}");
        assert!(
            TraceId::parse(event.trace_id().as_str()).is_ok(),
            "{loss:?} trace_id must be a valid W3C TraceId"
        );
    }

    assert!(
        server.received_requests().await.unwrap().is_empty(),
        "no gate loss may send an upstream request"
    );
}

/// The loop arms a timer at each connection request's deadline when an
/// Invocation parks on it, beside the Run deadline's; when it fires, the
/// loop sends the parked Invocation back to its held recheck, which records
/// what the request became.
#[tokio::test(flavor = "multi_thread")]
async fn the_loop_arms_a_timer_at_a_connection_requests_deadline() {
    let server = MockServer::start().await;
    let probe = Arc::new(TimerProbe::default());
    let fixture = TestModules::with_execution_adapters(
        Arc::new(crate::engine::V8ProgramEngine::new(crate::IsolateLimits::default()).unwrap()),
        Arc::new(RejectingUpstream),
        Arc::new(NoopInvocationObserver),
        probe.clone(),
    )
    .await;
    let tool = fixture
        .user_tool_at("user:connection-timer", "Connection timer", &server.uri())
        .await;
    let (_directory, accounts) = configure_user_caller(&fixture, &tool, &server.uri()).await;
    let runs = fixture
        .served(fixture.runs.clone().with_accounts(accounts.clone()))
        .await;
    let accepted = runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(
                "try { await coral.providers.weather.getForecast({}); } catch (error) { return error.code; }",
            ),
        )
        .await
        .unwrap();
    let request = wait_for_connection(&accounts, &tool).await;
    let timer = crate::run_stream::run_loop::Timer::Connection(request.id);
    wait_until(|| probe.armed(&timer).is_some()).await;
    let after_nanos = probe.armed(&timer).unwrap();
    let now = fixture.clock.next.load(Ordering::SeqCst);
    assert!(
        (request.expires_at.get() - now - after_nanos).abs() < 1_000_000,
        "the timer fires at the request's deadline: {after_nanos} vs {}",
        request.expires_at.get() - now
    );
    assert!(
        probe
            .armed(&crate::run_stream::run_loop::Timer::RunDeadline)
            .is_some(),
        "the Run deadline is the loop's timer too"
    );
    let terminal = runs
        .cancel(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
    assert_eq!(terminal.state(), RunState::Canceled);
}

/// A declined or expired request binds no later connection: the User still
/// connects, but the request stays ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_declined_or_expired_request_does_not_bind_a_later_connection() {
    let telemetry = super::trace::telemetry();
    for (loss, ended) in [
        (
            GateLoss::Decline,
            coral_provider::account::ConnectionState::Declined,
        ),
        (
            GateLoss::Expiry,
            coral_provider::account::ConnectionState::Expired,
        ),
    ] {
        let waiting = Box::pin(WaitingConnection::new()).await;
        let connecting = waiting.start_connecting().await;
        loss.apply(&waiting).await;
        waiting.terminal().await;
        assert_eq!(
            waiting.submit(&connecting, "late-connection-canary").await,
            coral_provider::account::AuthorizationState::Succeeded,
            "{loss:?}"
        );
        assert_eq!(waiting.request_state().await, ended, "{loss:?}");
        assert_eq!(
            waiting
                .accounts
                .get_account(
                    &waiting.context,
                    waiting.scope(),
                    &waiting.tool.provider_id,
                    &coral_provider::account::AccountScope::User
                )
                .await
                .unwrap()
                .account
                .unwrap()
                .state,
            coral_provider::account::AccountState::Ready,
            "{loss:?}"
        );
        let events = waiting
            .accounts
            .list_user_lifecycle_events(&waiting.context, waiting.scope())
            .await
            .unwrap();
        assert!(!format!("{events:?}").contains("late-connection-canary"));
    }
    telemetry.assert_holds_none_of(["late-connection-canary"]);
}

/// Disconnecting blocks a waiting request before its first credentials
/// arrive. Later independent work may connect the same Account but cannot
/// revive the request or its Invocation.
#[tokio::test(flavor = "multi_thread")]
async fn disconnect_blocks_a_waiting_request_before_its_credentials_arrive() {
    let waiting = Box::pin(WaitingConnection::new()).await;
    let connecting = waiting.start_connecting().await;
    GateLoss::Disconnect.apply(&waiting).await;
    assert_eq!(
        waiting.request_state().await,
        coral_provider::account::ConnectionState::AuthorizationChanged
    );
    let independent = waiting.start_connecting().await;
    assert_eq!(
        waiting
            .submit(&independent, "independent-account-canary")
            .await,
        coral_provider::account::AuthorizationState::Succeeded
    );
    assert_eq!(
        waiting.submit(&connecting, "late-connection-canary").await,
        coral_provider::account::AuthorizationState::Failed
    );
    assert_final_code(&waiting.terminal().await, GateLoss::Disconnect.code());
    assert_eq!(
        waiting.request_state().await,
        coral_provider::account::ConnectionState::AuthorizationChanged,
        "the request is not revived"
    );
}

/// Another User, even a designated Workspace Owner, can neither read nor decline a
/// User's connection request, nor see its lifecycle events.
#[tokio::test(flavor = "multi_thread")]
async fn connection_requests_are_concealed_from_other_users() {
    let waiting = Box::pin(WaitingConnection::new()).await;
    let (accounts, scope, request) = (&waiting.accounts, waiting.scope(), waiting.request.id);
    let stranger = change(
        waiting
            .fixture
            .workspace_user(
                scope,
                &waiting.tool.user,
                "user:other-owner",
                WorkspaceRole::Owner,
            )
            .await,
        40,
        '5',
    );
    assert!(matches!(
        accounts
            .get_connection_request(&stranger, scope, request)
            .await,
        Err(coral_provider::Error::AccountNotFound)
    ));
    assert!(matches!(
        accounts.decline_connection(&stranger, scope, request).await,
        Err(coral_provider::Error::AccountNotFound)
    ));
    assert_eq!(
        waiting.request_state().await,
        coral_provider::account::ConnectionState::Pending,
        "a concealed decline changes nothing"
    );
    GateLoss::Decline.apply(&waiting).await;
    assert_eq!(
        accounts
            .list_user_lifecycle_events(&stranger, scope)
            .await
            .unwrap(),
        [] as [coral_provider::AdministrativeLifecycleEvent; 0]
    );
    assert!(
        !waiting
            .fixture
            .providers
            .list_lifecycle_events(stranger.actor(), scope)
            .await
            .unwrap()
            .iter()
            .any(|event| event.target_id() == request.to_string())
    );
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one durable journey checks independent deadlines, empty-request survival, restart, and later Account reuse"
)]
async fn caller_connection_outlives_run_deadlines_and_empty_waiter_sets() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/forecast"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer after-deadline",
        ))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"temperature": 18})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let tool = fixture
        .user_tool_at(
            "user:deadline-connection",
            "Independent deadlines",
            &server.uri(),
        )
        .await;
    let (directory, accounts) = configure_user_caller(&fixture, &tool, &server.uri()).await;
    let mut runs = fixture.live_runs(Some(accounts.clone()));
    runs.set_clock(fixture.clock.clone());
    runs.execution_policy = crate::execution::ExecutionPolicy::testing();
    let runs = fixture.served(runs).await;
    let source = "return await coral.providers.weather.getForecast({});";
    let short = RunSubmission::new(
        ProgramSource::parse(source).unwrap(),
        RunTimeout::from_millis(10_000).unwrap(),
    );
    let first = runs
        .start(&tool.principal, &tool.workspace_id, short)
        .await
        .unwrap();
    let request = wait_for_connection(&accounts, &tool).await;
    let second = runs
        .start(&tool.principal, &tool.workspace_id, submission(source))
        .await
        .unwrap();
    let second_waiting = wait_for_actions(
        &runs,
        &tool.principal,
        &tool.workspace_id,
        second.run_id(),
        1,
        1,
    )
    .await;
    assert_eq!(
        second_waiting.required_actions().first().unwrap().request,
        crate::RequiredActionRequest::AccountConnection(request.id)
    );
    let queue = runs
        .required_actions(&tool.principal, None, None, 10)
        .await
        .unwrap();
    let [queued] = queue.actions.as_slice() else {
        panic!("one shared connection decision, listed once")
    };
    assert_eq!(
        queued.run.id,
        *first.run_id(),
        "the entry shows the Run whose deadline comes first"
    );
    let first_card = &queued.action;
    assert!(
        first_card.deadline_at_unix_nanos
            < second_waiting
                .required_actions()
                .first()
                .unwrap()
                .deadline_at_unix_nanos,
        "presentation does not shorten the shared request lifetime"
    );
    assert_eq!(first_card.call_path, "coral.providers.weather.getForecast");
    // Expire only the short Run.
    fixture.clock.next.store(20_000_000_000, Ordering::SeqCst);
    let terminal =
        wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, first.run_id()).await;
    assert_eq!(terminal.state(), RunState::TimedOut);
    let surviving = runs
        .observe(
            &tool.principal,
            &tool.workspace_id,
            second.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
    assert_eq!(surviving.state(), RunState::Running);
    assert_eq!(
        surviving.required_actions(),
        second_waiting.required_actions(),
        "another Run's deadline does not detach this Run's shared action"
    );
    let context = change(tool.user.clone(), 20_000_000_000, '7');
    assert_eq!(
        accounts
            .list_connection_requests(&context, &tool.workspace_id)
            .await
            .unwrap(),
        vec![request.clone()]
    );
    runs.cancel(
        &tool.principal,
        &tool.workspace_id,
        second.run_id(),
        &immediate(None, 100),
    )
    .await
    .unwrap();
    assert_eq!(
        wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, second.run_id())
            .await
            .state(),
        RunState::Canceled
    );
    let reopened = coral_provider::account::AccountModule::new(
        fixture.providers.clone(),
        coral_credentials::CredentialVault::open(&directory.path().join("key")).unwrap(),
    );
    assert_eq!(
        reopened
            .get_connection_request(&context, &tool.workspace_id, request.id)
            .await
            .unwrap(),
        request
    );
    let authorization = reopened
        .start_user_authorization(
            &context,
            &tool.workspace_id,
            &tool.provider_id,
            ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
            None,
        )
        .await
        .unwrap();
    reopened
        .submit_secret(
            &context,
            &tool.workspace_id.clone(),
            authorization.id,
            coral_credentials::CredentialValues::token(
                coral_credentials::Secret::new("after-deadline".into()).unwrap(),
            ),
        )
        .await
        .unwrap();
    let later = runs
        .start(&tool.principal, &tool.workspace_id, submission(source))
        .await
        .unwrap();
    assert_eq!(
        wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, later.run_id())
            .await
            .state(),
        RunState::Succeeded
    );
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one regeneration race proves an obsolete secret cannot authorize or dispatch the waiting Invocation"
)]
async fn caller_connection_cannot_complete_an_obsolete_contract_after_regeneration() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/forecast"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer pinned-credential",
        ))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"temperature": 18})),
        )
        .expect(0)
        .mount(&server)
        .await;
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let tool = fixture
        .user_tool_at(
            "user:pinned-connection",
            "Pinned connection contract",
            &server.uri(),
        )
        .await;
    let (_directory, accounts) = configure_user_caller(&fixture, &tool, &server.uri()).await;
    let context = change(tool.user.clone(), 40, '4');
    let runs = fixture.live(Some(accounts.clone())).await;
    let accepted = runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission("return await coral.providers.weather.getForecast({});"),
        )
        .await
        .unwrap();
    wait_for_connection(&accounts, &tool).await;
    let scope = tool.workspace_id.clone();
    let authorization = accounts
        .start_user_authorization(
            &context,
            &tool.workspace_id,
            &tool.provider_id,
            ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
            None,
        )
        .await
        .unwrap();
    let changed = serde_json::json!({
        "openapi":"3.1.0", "info":{"title":"Changed credentials","version":"2"},
        "servers":[{"url":server.uri()}], "security":[{"key":[]}],
        "components":{"securitySchemes":{"key":{"type":"apiKey","in":"header","name":"x-api-key"}}},
        "paths":{"/forecast":{"get":{"operationId":"getForecast","responses":{"200":{"description":"Forecast"}}}}}
    });
    let setup = fixture
        .providers
        .prepare_openapi_fixture(
            &context,
            &tool.workspace_id,
            OpenApiDocument::parse(&changed.to_string()).unwrap(),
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
                scope.clone(),
                tool.provider_id.clone(),
                setup.id().clone(),
                1,
            )
            .with_incompatible_configuration_confirmation(),
        )
        .await
        .unwrap()
        .skip_search();
    let completed = accounts
        .submit_secret(
            &context,
            &scope,
            authorization.id,
            coral_credentials::CredentialValues::token(
                coral_credentials::Secret::new("pinned-credential".into()).unwrap(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        completed.state,
        coral_provider::account::AuthorizationState::Canceled
    );
    assert_eq!(completed.failure_code(), Some("configuration_changed"));
    assert_eq!(completed.account_id, None);
    let account = accounts
        .get_account(
            &context,
            &scope,
            &tool.provider_id,
            &coral_provider::account::AccountScope::User,
        )
        .await
        .unwrap()
        .account
        .unwrap();
    assert_eq!(
        account.state,
        coral_provider::account::AccountState::Disconnected
    );
    assert_eq!(account.connected_at, None);
    assert_eq!(account.configured_by_user_id, None);
    let terminal = wait_for_terminal(&runs, &tool.principal, &scope, accepted.run_id()).await;
    assert_eq!(terminal.state(), RunState::Failed);
    let observed = runs
        .observe(
            &tool.principal,
            &scope,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
    assert_eq!(
        retained_events(
            &runs,
            &tool.principal,
            &tool.workspace_id,
            observed.run_id()
        )
        .await
        .iter()
        .filter(|event| matches!(event.kind(), RunEventKind::InvocationStarted { .. }))
        .count(),
        1
    );
    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.method != "GET")
    );
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one caller-account journey checks exact Account selection and authorization ABA rejection at the Policy Enforcement Point"
)]
async fn caller_connection_reconnect_preserves_account_and_blocks_prepared_dispatch() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/forecast"))
        .and(wiremock::matchers::header(
            "authorization",
            "Bearer existing-account",
        ))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"temperature": 18})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let tool = fixture
        .user_tool_at("user:existing-account", "Existing account", &server.uri())
        .await;
    let (_directory, accounts) = configure_user_caller(&fixture, &tool, &server.uri()).await;
    let context = change(tool.user.clone(), 40, '4');
    let scope = tool.workspace_id.clone();

    let mut runs = fixture.live(Some(accounts.clone())).await;
    let accepted = runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission("return await coral.providers.weather.getForecast({});"),
        )
        .await
        .unwrap();
    let request = wait_for_connection(&accounts, &tool).await;
    let authorization = accounts
        .start_user_authorization(
            &context,
            &scope,
            &tool.provider_id,
            ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
            None,
        )
        .await
        .unwrap();
    let original = accounts
        .submit_secret(
            &context,
            &scope,
            authorization.id,
            coral_credentials::CredentialValues::token(
                coral_credentials::Secret::new("existing-account".into()).unwrap(),
            ),
        )
        .await
        .unwrap()
        .account_id
        .unwrap();
    let connected = accounts
        .get_connection_request(&context, &scope, request.id)
        .await
        .unwrap();
    assert_eq!(
        connected.state,
        coral_provider::account::ConnectionState::Connected
    );
    assert_eq!(
        accounts
            .decline_connection(&context, &tool.workspace_id, request.id)
            .await
            .unwrap(),
        connected
    );
    assert_connection_completion_event(&accounts, &context, &tool.workspace_id, request.id).await;
    assert_eq!(
        wait_for_terminal(
            &runs,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id()
        )
        .await
        .state(),
        RunState::Succeeded
    );
    let (gate, release) = EnforcementGate::blocking();
    runs.set_invocation_observer(gate.clone());
    let runs = fixture.served(runs).await;
    let later = runs.start(&tool.principal, &tool.workspace_id, submission("try { await coral.providers.weather.getForecast({}); } catch (error) { return error.code; }")).await.unwrap();
    wait_until(|| gate.entered()).await;
    for secret in ["different-account", "existing-account"] {
        let reconnect = accounts
            .start_reconnect(
                &context,
                &scope,
                &tool.provider_id,
                original,
                ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                None,
            )
            .await
            .unwrap();
        let completed = accounts
            .submit_secret(
                &context,
                &scope,
                reconnect.id,
                coral_credentials::CredentialValues::token(
                    coral_credentials::Secret::new(secret.into()).unwrap(),
                ),
            )
            .await
            .unwrap();
        assert_eq!(completed.account_id, Some(original));
    }
    release.send(()).unwrap();
    let terminal =
        wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, later.run_id()).await;
    let Some(RunTerminalOutcome::Succeeded {
        final_value: FinalValue::Present(value),
    }) = terminal.terminal_outcome()
    else {
        panic!("Account replacement must settle the original Invocation");
    };
    assert_eq!(
        value.as_json(),
        &serde_json::json!("account_authorization_changed")
    );
}

/// A completed connection wakes exactly the Run parked on it: the change
/// signal rings both parked Runs' loops, each reads just its own pending
/// connection requests, and only the one whose request ended sends its
/// Invocation back to its held recheck, within the wake gap. That Invocation
/// dispatches after one enforcement check. The other loop writes nothing: its
/// Run's ledger head stays where it was, and its request stays pending.
#[tokio::test(flavor = "multi_thread")]
async fn a_completed_connection_wakes_exactly_its_parked_run_within_the_gap_after_one_enforcement_check()
 {
    let server = MockServer::start().await;
    forecast_once(&server, "first-canary").await;
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let first = fixture
        .user_tool_at("user:first-connecting", "First caller wait", &server.uri())
        .await;
    let second = fixture
        .user_tool_at(
            "user:second-connecting",
            "Second caller wait",
            &server.uri(),
        )
        .await;
    let (_directory, accounts) = configure_user_caller(&fixture, &first, &server.uri()).await;
    let (_unused_directory, _unused_accounts) =
        configure_user_caller(&fixture, &second, &server.uri()).await;
    let probe = WaitProbe::new();
    let wake_gap = Duration::from_secs(1);
    let mut runs = fixture.live_runs(Some(accounts.clone()));
    runs.set_invocation_observer(probe.clone());
    runs.execution_observer = probe.clone();
    // The production cadence: the periodic precheck is 15 s away.
    runs.execution_policy = runs
        .execution_policy
        .with_wakeups(Duration::from_secs(15), wake_gap);
    let runs = fixture.served(runs).await;
    let source = "return await coral.providers.weather.getForecast({});";
    let first_run = runs
        .start(&first.principal, &first.workspace_id, submission(source))
        .await
        .unwrap();
    let second_run = runs
        .start(&second.principal, &second.workspace_id, submission(source))
        .await
        .unwrap();
    wait_for_connection(&accounts, &first).await;
    let second_request = wait_for_connection(&accounts, &second).await;
    probe.until_parked(2).await;
    let second_head = fixture
        .run_record(&second.workspace_id, second_run.run_id())
        .await
        .chunk_sequence;

    connect_caller(&accounts, &first, "first-canary").await;
    // The completion committed before this instant.
    let connected_at = tokio::time::Instant::now();
    let terminal = wait_for_terminal(
        &runs,
        &first.principal,
        &first.workspace_id,
        first_run.run_id(),
    )
    .await;

    assert_eq!(terminal.state(), RunState::Succeeded);
    let found_at = probe
        .first_found(crate::run_stream::run_loop::Check::Connections)
        .expect("a connection check found the request ended");
    // At most one gap after the ring, plus the read itself.
    let found_after = found_at.saturating_duration_since(connected_at);
    assert!(
        found_after <= wake_gap + Duration::from_millis(500),
        "found within the gap: {found_after:?}"
    );
    assert_eq!(probe.enforcement_checks(), 1, "one enforcement check");
    let prechecks = probe.prechecks();
    assert!(
        prechecks
            .iter()
            .all(|(check, _)| *check == crate::run_stream::run_loop::Check::Connections),
        "no periodic precheck: {prechecks:?}"
    );
    assert_eq!(
        prechecks.iter().map(|(_, found)| found).sum::<usize>(),
        1,
        "one read found one ended request: {prechecks:?}"
    );
    let bystander = fixture
        .run_record(&second.workspace_id, second_run.run_id())
        .await;
    assert_eq!(bystander.state, RunState::Running);
    assert_eq!(
        bystander.chunk_sequence, second_head,
        "the other Run's loop wrote nothing"
    );
    assert_eq!(
        accounts
            .get_connection_request(
                &change(second.user.clone(), 40, '4'),
                &second.workspace_id,
                second_request.id
            )
            .await
            .unwrap()
            .state,
        coral_provider::account::ConnectionState::Pending
    );
    runs.cancel(
        &second.principal,
        &second.workspace_id,
        second_run.run_id(),
        &immediate(None, 100),
    )
    .await
    .unwrap();
}

/// A wake-up is a hint: with the change listener down, the periodic
/// precheck still finds a completed connection and the Invocation
/// dispatches. During the outage the loop's subscription rings nothing and
/// subscribes again only a wake gap apart, which here outlasts the finding.
/// The test cuts the listener only after the check from the subscription's
/// first ring.
#[tokio::test(flavor = "multi_thread")]
async fn with_the_change_listener_down_the_periodic_precheck_still_finds_a_completed_connection() {
    coral_test_support::database_only!(Postgres);
    let server = MockServer::start().await;
    forecast_once(&server, "outage-canary").await;
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let tool = fixture
        .user_tool_at("user:outage-connecting", "Caller wait", &server.uri())
        .await;
    let (_directory, accounts) = configure_user_caller(&fixture, &tool, &server.uri()).await;
    let probe = WaitProbe::new();
    let mut runs = fixture.live_runs(Some(accounts.clone()));
    runs.set_invocation_observer(probe.clone());
    runs.execution_observer = probe.clone();
    runs.execution_policy = runs
        .execution_policy
        .with_wakeups(Duration::from_millis(200), Duration::from_secs(3));
    let runs = fixture.served(runs).await;
    let run = runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission("return await coral.providers.weather.getForecast({});"),
        )
        .await
        .unwrap();
    wait_for_connection(&accounts, &tool).await;
    probe.until_parked(1).await;
    // The loop's subscription rings once as it starts, and that ring's
    // check of the connection waits could otherwise read after the
    // connection completes below and find it first.
    wait_until(|| {
        probe
            .prechecks()
            .iter()
            .any(|(check, _)| *check == crate::run_stream::run_loop::Check::Connections)
    })
    .await;
    fixture
        .database
        .interrupt_change_notifications()
        .await
        .unwrap();
    wait_until(|| fixture.database.subscribe_changes().is_err()).await;

    connect_caller(&accounts, &tool, "outage-canary").await;
    let terminal =
        wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, run.run_id()).await;

    assert_eq!(terminal.state(), RunState::Succeeded);
    let prechecks = probe.prechecks();
    assert!(
        prechecks.contains(&(crate::run_stream::run_loop::Check::Periodic, 1)),
        "the periodic precheck found it: {prechecks:?}"
    );
    assert!(
        !prechecks.contains(&(crate::run_stream::run_loop::Check::Connections, 1)),
        "no change wake-up found it: {prechecks:?}"
    );
}

/// Catches: a Run stream's loop parked on a connection request that learns
/// of its end only from the periodic precheck. A loop subscribes to no
/// change signal of its own: its Coral Instance's wake reader relays each
/// ring.
#[tokio::test(flavor = "multi_thread")]
async fn a_completed_connection_wakes_a_run_streams_loop_through_its_coral_instance() {
    use coral_run_executor::wire::v1::{invocation_result, run_response};

    let server = MockServer::start().await;
    forecast_once(&server, "stream-canary").await;
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let tool = fixture
        .user_tool_at(
            "user:stream-connecting",
            "Stream caller wait",
            &server.uri(),
        )
        .await;
    let (_directory, accounts) = configure_user_caller(&fixture, &tool, &server.uri()).await;
    let mut runs = fixture.live_runs(Some(accounts.clone()));
    // An hour keeps the periodic precheck out of this test.
    runs.execution_policy = runs
        .execution_policy
        .with_wakeups(Duration::from_secs(3600), Duration::from_millis(50));
    let accepted = runs
        .start(&tool.principal, &tool.workspace_id, submission("return 1;"))
        .await
        .expect("accept a Run");
    let claim = super::run_streams::take(&runs).await;
    let mut stream =
        super::run_streams::Scripted::open(&runs, &accepted.run_id().to_string(), &claim);
    stream.start().await;
    stream.request(1, super::run_streams::invoke_forecast());
    wait_for_connection(&accounts, &tool).await;

    connect_caller(&accounts, &tool, "stream-canary").await;

    let answer = loop {
        if let run_response::Message::InvocationResult(answer) = stream.next().await
            && answer.number == 1
        {
            break answer;
        }
    };
    assert!(
        matches!(
            answer.outcome,
            Some(invocation_result::Outcome::ResultJson(_))
        ),
        "{answer:?}"
    );
}

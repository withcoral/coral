//! Durable Invocation approvals, decision authority, deadlines, and live rechecks.
use super::*;

use crate::approval::{ApprovalDecision, ApprovalId, ApprovalRequest, ApprovalState};
use crate::execution::ExecutionPolicy;
use crate::run_stream::run_loop::{Check, Message, Timer};
use crate::{RequiredActionRequest, SettledOutcome};

const CATCH_FORECAST: &str = "try { await coral.providers.weather.getForecast({}); return 'dispatched'; } catch (e) { return e.code; }";

fn trace(digit: char) -> TraceId {
    TraceId::parse(&digit.to_string().repeat(32)).expect("trace id")
}

async fn set_user_name(database: &coral_db::Database, user_id: &UserId, name: &str, at: i64) {
    let mut tx = database.begin().await.unwrap();
    coral_workspace::OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
        .await
        .unwrap();
    coral_workspace::OrganizationModule::refresh_profile_in_transaction(
        &mut tx,
        user_id,
        coral_workspace::VerifiedUserProfile::new(Some(name), None, None, None),
        coral_db::UnixNanos::new(at),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

async fn probed_fixture(policy: ExecutionPolicy) -> (TestModules, Arc<WaitProbe>) {
    let probe = WaitProbe::new();
    let mut fixture = TestModules::with_execution_adapters(
        v8_engine(),
        Arc::new(ScriptedUpstream::json(
            200,
            serde_json::json!({"temperature": 18}),
        )),
        probe.clone(),
        probe.clone(),
    )
    .await;
    fixture.runs.execution_policy = policy;
    fixture.serve().await;
    (fixture, probe)
}

async fn commit_elsewhere(
    fixture: &TestModules,
    bystander: &ToolFixture,
    at: i64,
    state: ToolAccessState,
) {
    fixture
        .policies
        .set_access_state(
            &change(bystander.user.clone(), at, '6'),
            bystander.policy_target.clone(),
            state,
        )
        .await
        .unwrap();
}

struct ApprovalFailureGate(BlockingGate);

impl ApprovalFailureGate {
    fn blocking() -> (Arc<Self>, oneshot::Sender<()>) {
        let (gate, release) = BlockingGate::new();
        (Arc::new(Self(gate)), release)
    }

    fn entered(&self) -> bool {
        self.0.entered.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl InvocationObserver for ApprovalFailureGate {
    async fn before_failure_commit(&self) -> Result<(), Error> {
        self.0
            .hold()
            .await
            .map_err(|_closed| Error::ProgramHostTerminated)
    }
}

/// Holds `approval_waiting` and `before_enforcement`, optionally advances the
/// test clock when enforcement checks load their facts, and records every
/// finished enforcement check.
struct ApprovalEnforcementExpiry {
    wait_gate: BlockingGate,
    enforcement_gate: BlockingGate,
    clock: Mutex<Option<Arc<TestClock>>>,
    advance_on_load: AtomicI64,
    enforcement_checks: ObservedEnforcementChecks,
}

impl ApprovalEnforcementExpiry {
    fn blocking() -> (Arc<Self>, oneshot::Sender<()>, oneshot::Sender<()>) {
        let (wait_gate, release_wait) = BlockingGate::new();
        let (enforcement_gate, release_enforcement) = BlockingGate::new();
        (
            Arc::new(Self {
                wait_gate,
                enforcement_gate,
                clock: Mutex::new(None),
                advance_on_load: AtomicI64::new(0),
                enforcement_checks: ObservedEnforcementChecks::default(),
            }),
            release_wait,
            release_enforcement,
        )
    }

    fn wait_entered(&self) -> bool {
        self.wait_gate.entered.load(Ordering::SeqCst)
    }

    fn enforcement_entered(&self) -> bool {
        self.enforcement_gate.entered.load(Ordering::SeqCst)
    }

    fn advance_clock_on_load(&self, clock: Arc<TestClock>, at: i64) {
        *self.clock.lock().unwrap() = Some(clock);
        self.advance_on_load.store(at, Ordering::SeqCst);
    }
}

#[async_trait]
impl InvocationObserver for ApprovalEnforcementExpiry {
    async fn approval_waiting(&self) -> Result<(), Error> {
        self.wait_gate
            .hold()
            .await
            .map_err(|_closed| Error::ProgramHostTerminated)
    }

    async fn before_enforcement(&self) -> Result<(), Error> {
        self.enforcement_gate
            .hold()
            .await
            .map_err(|_closed| Error::ProgramHostTerminated)
    }

    async fn enforcement_checks_loaded(&self) {
        let at = self.advance_on_load.load(Ordering::SeqCst);
        if at > 0
            && let Some(clock) = self.clock.lock().unwrap().as_ref()
        {
            clock.next.store(at, Ordering::SeqCst);
        }
    }

    fn enforcement_check_finished(&self, permit: bool, durable_start: bool) {
        self.enforcement_checks.record(permit, durable_start);
    }
}

/// Holds every Invocation that reaches `approval_waiting` until released.
struct MultiApprovalWaitGate {
    arrived: AtomicUsize,
    released: watch::Sender<bool>,
}

impl MultiApprovalWaitGate {
    fn holding() -> Arc<Self> {
        Arc::new(Self {
            arrived: AtomicUsize::new(0),
            released: watch::channel(false).0,
        })
    }

    async fn until_arrived(&self, count: usize) {
        wait_until(|| self.arrived.load(Ordering::SeqCst) >= count).await;
    }

    fn release(&self) {
        self.released.send_replace(true);
    }
}

#[async_trait]
impl InvocationObserver for MultiApprovalWaitGate {
    async fn approval_waiting(&self) -> Result<(), Error> {
        self.arrived.fetch_add(1, Ordering::SeqCst);
        until_released(&self.released).await;
        Ok(())
    }
}

/// Publishes a second credential-free Provider whose `POST /publish` operation
/// (`publishPost`) defaults to `ApprovalRequired` with no explicit policy rule.
async fn publish_default_approval_tool(
    fixture: &TestModules,
    tool: &ToolFixture,
    namespace: &str,
    operation_id: &str,
) -> ProviderId {
    let context = change(tool.user.clone(), 42, '5');
    let document = serde_json::json!({
        "openapi": "3.1.0",
        "info": {"title": namespace, "version": "1"},
        "servers": [{"url": "https://upstream.example"}],
        "security": [],
        "paths": {
            "/publish": {
                "post": {
                    "operationId": operation_id,
                    "responses": {"200": {"description": "Published"}}
                }
            }
        }
    });
    let setup = fixture
        .providers
        .prepare_openapi_fixture(
            &context,
            &tool.workspace_id,
            OpenApiDocument::parse(&document.to_string()).unwrap(),
        )
        .await
        .unwrap();
    let publication = fixture
        .providers
        .publish_workspace_provider(
            &context,
            WorkspaceProviderPublicationRequest::new(
                ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                tool.workspace_id.clone(),
                setup.id().clone(),
                ProviderNamespace::parse(namespace).unwrap(),
                CredentialRoute::None,
            ),
        )
        .await
        .unwrap()
        .skip_search();
    publication.published_provider().unwrap().id().clone()
}

#[tokio::test]
async fn approval_waits_for_the_invoking_user_and_commits_one_decision() {
    let upstream = Arc::new(ScriptedUpstream::json(
        200,
        serde_json::json!({"temperature": 18}),
    ));
    let mut fixture = TestModules::with_upstream(v8_engine(), upstream.clone()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:approving-user", "Require approval")
        .await;
    set_user_name(&fixture.database, tool.user.user_id(), "Reviewing user", 20).await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(INVOKE_WEATHER),
        )
        .await
        .unwrap();
    let pending = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_eq!(pending.state, ApprovalState::Pending);
    assert_eq!(pending.provider_id, tool.provider_id);
    assert_eq!(pending.invoking_principal, *tool.principal.principal());
    assert_eq!(upstream.sends.load(Ordering::SeqCst), 0);

    let approved = approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &pending.id,
            ApprovalDecision::Approve,
            None,
            &trace('a'),
        )
        .await
        .unwrap();
    assert_eq!(approved.state, ApprovalState::Approved);
    assert_eq!(approved.approver_name.as_deref(), Some("Reviewing user"));

    let repeated = approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &pending.id,
            ApprovalDecision::Decline,
            Some("too late"),
            &trace('b'),
        )
        .await
        .unwrap();
    assert_eq!(repeated, approved);

    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_eq!(terminal.state(), RunState::Succeeded);
    assert_eq!(upstream.sends.load(Ordering::SeqCst), 1);

    let events = approvals
        .list_lifecycle_events(&tool.principal, &tool.workspace_id, &pending.id)
        .await
        .unwrap();
    let [event] = events.as_slice() else {
        panic!("one lifecycle event: {events:?}");
    };
    assert_eq!(event.actor.as_ref(), Some(tool.principal.principal()));
    assert_eq!(event.state, ApprovalState::Approved);
    assert_eq!(event.changed_field_paths, vec!["state".to_string()]);
}

#[tokio::test]
async fn declining_commits_invocation_failure_with_the_winning_decision() {
    let telemetry = super::trace::telemetry();
    let mut fixture = TestModules::new(v8_engine()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:declining-user", "Decline approval")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let source = "try { await coral.providers.weather.getForecast({city:'argument-canary'}); return 'unexpected'; } catch (e) { return e.code; }";
    let accepted = fixture
        .runs
        .start(&tool.principal, &tool.workspace_id, submission(source))
        .await
        .unwrap();
    let pending = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_eq!(
        pending.arguments,
        serde_json::json!({"city": "argument-canary"})
    );

    let declined = approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &pending.id,
            ApprovalDecision::Decline,
            Some("comment-canary"),
            &trace('d'),
        )
        .await
        .unwrap();
    assert_eq!(declined.state, ApprovalState::Declined);

    let events_after_decline = retained_events(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert!(
        events_after_decline
            .iter()
            .any(|event| matches!(event.kind(), RunEventKind::InvocationEnded { .. })),
        "decline durably settles its child Invocation before returning: {events_after_decline:?}"
    );

    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_final_code(&terminal, "approval_declined");

    let events = approvals
        .list_lifecycle_events(&tool.principal, &tool.workspace_id, &pending.id)
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    assert!(!format!("{events:?}").contains("canary"));
    telemetry.assert_holds_none_of(["argument-canary", "comment-canary"]);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "checks concealment across every unauthorized principal and absent/cross-workspace ids"
)]
async fn a_users_approval_is_concealed_from_everyone_else() {
    let mut fixture = TestModules::new(v8_engine()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:approval-creator", "Private approval")
        .await;
    fixture.require_approval(&tool).await;
    let designated = AuthenticatedPrincipal::user(
        fixture
            .workspace_user(
                &tool.workspace_id,
                &tool.user,
                "user:designated-owner",
                WorkspaceRole::Owner,
            )
            .await,
    );
    let member = AuthenticatedPrincipal::user(
        fixture
            .workspace_user(
                &tool.workspace_id,
                &tool.user,
                "user:workspace-member",
                WorkspaceRole::Member,
            )
            .await,
    );
    let org_owner_user = organization_user(
        fixture.database.clone(),
        "user:org-owner-no-membership",
        OrganizationRole::Owner,
    )
    .await;
    let elsewhere = fixture
        .workspaces
        .create(
            &change(org_owner_user.clone(), 15, '2'),
            WorkspaceDisplayName::parse("Elsewhere").unwrap(),
        )
        .await
        .unwrap()
        .id()
        .clone();
    let org_owner = AuthenticatedPrincipal::user(org_owner_user);
    let agent = registered_agent(&fixture.workspaces, &tool.principal, &tool.workspace_id).await;

    let approvals = fixture.approvals();
    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(INVOKE_WEATHER),
        )
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    let absent = ApprovalId::parse("00000000-0000-4000-8000-000000000099").unwrap();

    for other in [&designated, &org_owner, &member, &agent] {
        for id in [&request.id, &absent] {
            assert!(matches!(
                approvals.get(other, &tool.workspace_id, id).await,
                Err(Error::ApprovalNotFound)
            ));
            assert!(matches!(
                approvals
                    .decide(
                        other,
                        &tool.workspace_id,
                        id,
                        ApprovalDecision::Approve,
                        None,
                        &trace('c'),
                    )
                    .await,
                Err(Error::ApprovalNotFound)
            ));
            assert!(matches!(
                approvals
                    .list_lifecycle_events(other, &tool.workspace_id, id)
                    .await,
                Err(Error::ApprovalNotFound)
            ));
        }
        assert!(matches!(
            approvals
                .list_for_run(other, &tool.workspace_id, accepted.run_id())
                .await,
            Err(Error::ApprovalNotFound)
        ));
    }
    assert!(matches!(
        approvals.get(&org_owner, &elsewhere, &request.id).await,
        Err(Error::ApprovalNotFound)
    ));
    assert_eq!(
        approvals
            .get(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap(),
        request
    );

    fixture
        .runs
        .cancel(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_user_decides_their_own_approval_as_an_ordinary_member() {
    let mut fixture = TestModules::new(v8_engine()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:demoted-self", "Own approval as member")
        .await;
    fixture.require_approval(&tool).await;
    let admin = fixture.workspace_admin(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(CATCH_FORECAST),
        )
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;

    fixture
        .workspaces
        .set_membership(
            &admin,
            &tool.workspace_id,
            &tool.user,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();

    let declined = approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &request.id,
            ApprovalDecision::Decline,
            None,
            &trace('1'),
        )
        .await
        .unwrap();
    assert_eq!(declined.state, ApprovalState::Declined);

    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_final_code(&terminal, "approval_declined");
}

#[tokio::test]
async fn a_new_approval_request_and_its_decision_each_ring_the_notification_queue() {
    let mut fixture = TestModules::new(v8_engine()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:approval-signal", "Notification queue rings")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let mut queue = fixture
        .database
        .subscribe_signal(crate::history_repository::NOTIFICATION_QUEUE)
        .expect("subscribe to the notification queue signal");

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(CATCH_FORECAST),
        )
        .await
        .unwrap();
    tokio::time::timeout(EVENTUALLY, queue.changed())
        .await
        .expect("a new Approval Request rings the notification queue")
        .expect("signal available");

    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &request.id,
            ApprovalDecision::Decline,
            None,
            &trace('2'),
        )
        .await
        .unwrap();
    tokio::time::timeout(EVENTUALLY, queue.changed())
        .await
        .expect("a decision on an Approval Request rings the notification queue")
        .expect("signal available");

    wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "checks Agent approval visibility across owners, non-owners, and owner demotion"
)]
async fn an_agents_approval_belongs_to_current_workspace_owners() {
    let mut fixture = TestModules::new(v8_engine()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:agent-owner-creator", "Agent approval owners")
        .await;
    fixture.require_approval(&tool).await;
    let designated_user = fixture
        .workspace_user(
            &tool.workspace_id,
            &tool.user,
            "user:agent-designated-owner",
            WorkspaceRole::Owner,
        )
        .await;
    let designated = AuthenticatedPrincipal::user(designated_user.clone());
    let member = AuthenticatedPrincipal::user(
        fixture
            .workspace_user(
                &tool.workspace_id,
                &tool.user,
                "user:agent-workspace-member",
                WorkspaceRole::Member,
            )
            .await,
    );
    let org_owner = AuthenticatedPrincipal::user(
        organization_user(
            fixture.database.clone(),
            "user:agent-org-owner",
            OrganizationRole::Owner,
        )
        .await,
    );
    let agent = registered_agent(&fixture.workspaces, &tool.principal, &tool.workspace_id).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(&agent, &tool.workspace_id, submission(INVOKE_WEATHER))
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_eq!(
        approvals
            .get(&designated, &tool.workspace_id, &request.id)
            .await
            .unwrap(),
        request
    );

    for unauthorized in [&agent, &member, &org_owner] {
        assert!(matches!(
            approvals
                .get(unauthorized, &tool.workspace_id, &request.id)
                .await,
            Err(Error::ApprovalNotFound)
        ));
        assert!(matches!(
            approvals
                .decide(
                    unauthorized,
                    &tool.workspace_id,
                    &request.id,
                    ApprovalDecision::Approve,
                    None,
                    &trace('3'),
                )
                .await,
            Err(Error::ApprovalNotFound)
        ));
    }

    fixture
        .workspaces
        .set_membership(
            &change(tool.user.clone(), 50, '5'),
            &tool.workspace_id,
            &designated_user,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    assert!(matches!(
        approvals
            .decide(
                &designated,
                &tool.workspace_id,
                &request.id,
                ApprovalDecision::Approve,
                None,
                &trace('4'),
            )
            .await,
        Err(Error::ApprovalNotFound)
    ));
    assert_eq!(
        approvals
            .get(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap(),
        request
    );

    fixture
        .runs
        .cancel(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "follows a Workspace Owner through demotion, Organization Owner promotion, and restoration"
)]
async fn organization_ownership_does_not_restore_agent_approval_to_a_demoted_owner() {
    let mut fixture = TestModules::new(v8_engine()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:org-role-creator", "Demoted owner promoted in org")
        .await;
    fixture.require_approval(&tool).await;
    let designated_user = fixture
        .workspace_user(
            &tool.workspace_id,
            &tool.user,
            "user:demoted-then-org-owner",
            WorkspaceRole::Owner,
        )
        .await;
    let agent = registered_agent(&fixture.workspaces, &tool.principal, &tool.workspace_id).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(&agent, &tool.workspace_id, submission(CATCH_FORECAST))
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;

    fixture
        .workspaces
        .set_membership(
            &change(tool.user.clone(), 50, '5'),
            &tool.workspace_id,
            &designated_user,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let organization = coral_workspace::OrganizationModule::new(fixture.database.clone());
    let admin = organization_admin(&fixture).await;
    organization
        .set_role(
            &admin,
            designated_user.user_id(),
            &IfMatch::any(),
            OrganizationRole::Owner,
        )
        .await
        .unwrap();
    let designated = AuthenticatedPrincipal::user(AuthenticatedUser::organization_member(
        designated_user.user_id().clone(),
        OrganizationRole::Owner,
    ));

    assert!(matches!(
        approvals
            .decide(
                &designated,
                &tool.workspace_id,
                &request.id,
                ApprovalDecision::Approve,
                None,
                &trace('5'),
            )
            .await,
        Err(Error::ApprovalNotFound)
    ));
    assert_eq!(
        approvals
            .get(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap(),
        request
    );

    fixture
        .workspaces
        .set_membership(
            &change(tool.user.clone(), 60, '6'),
            &tool.workspace_id,
            &designated_user,
            WorkspaceRole::Owner,
        )
        .await
        .unwrap();
    let declined = approvals
        .decide(
            &designated,
            &tool.workspace_id,
            &request.id,
            ApprovalDecision::Decline,
            None,
            &trace('6'),
        )
        .await
        .unwrap();
    assert_eq!(declined.state, ApprovalState::Declined);

    let events = approvals
        .list_lifecycle_events(&tool.principal, &tool.workspace_id, &request.id)
        .await
        .unwrap();
    let [event] = events.as_slice() else {
        panic!("one lifecycle event: {events:?}");
    };
    assert_eq!(event.actor.as_ref(), Some(designated.principal()));

    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_final_code(&terminal, "approval_declined");
}

#[tokio::test]
async fn destructive_lifecycle_keeps_exact_agent_invocation_and_approval_history() {
    let mut fixture = TestModules::new(v8_engine()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:destructive-history", "Retain after deletion")
        .await;
    fixture.require_approval(&tool).await;
    let agent = registered_agent(&fixture.workspaces, &tool.principal, &tool.workspace_id).await;
    let approvals = fixture.approvals();

    let source = "try { await coral.providers.weather.getForecast({city:'private-argument'}); } catch (e) { return e.code; }";
    let accepted = fixture
        .runs
        .start(&agent, &tool.workspace_id, submission(source))
        .await
        .unwrap();
    let pending = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    let decision = approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &pending.id,
            ApprovalDecision::Decline,
            Some("private-comment"),
            &trace('e'),
        )
        .await
        .unwrap();
    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    let events = approvals
        .list_lifecycle_events(&tool.principal, &tool.workspace_id, &pending.id)
        .await
        .unwrap();

    let context = change(tool.user.clone(), 50, '5');
    let lifecycle = coral_administration::AccessLifecycleModule::new(
        fixture.database.clone(),
        fixture.workspaces.clone(),
    );
    lifecycle
        .delete_agent(
            &context,
            &tool.workspace_id,
            agent.principal().id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();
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

    assert_eq!(
        approvals
            .get(&tool.principal, &tool.workspace_id, &decision.id)
            .await
            .unwrap(),
        ApprovalRequest {
            provider_label: None,
            ..decision.clone()
        }
    );
    assert_eq!(decision.invoking_principal, *agent.principal());
    assert_eq!(
        approvals
            .list_lifecycle_events(&tool.principal, &tool.workspace_id, &decision.id)
            .await
            .unwrap(),
        events
    );
    assert_eq!(
        wait_for_terminal(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await,
        terminal
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn racing_decisions_have_one_durable_winner_and_event() {
    let upstream = Arc::new(ScriptedUpstream::json(
        200,
        serde_json::json!({"temperature": 18}),
    ));
    let mut fixture = TestModules::with_upstream(v8_engine(), upstream.clone()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:racing-decisions", "One durable winner")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(CATCH_FORECAST),
        )
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;

    let first_trace = trace('1');
    let second_trace = trace('2');
    let (first, second) = tokio::join!(
        approvals.decide(
            &tool.principal,
            &tool.workspace_id,
            &request.id,
            ApprovalDecision::Approve,
            Some("first-canary"),
            &first_trace,
        ),
        approvals.decide(
            &tool.principal,
            &tool.workspace_id,
            &request.id,
            ApprovalDecision::Decline,
            Some("second-canary"),
            &second_trace,
        ),
    );
    let winner = first.unwrap();
    assert_eq!(second.unwrap(), winner);
    assert!(matches!(
        winner.state,
        ApprovalState::Approved | ApprovalState::Declined
    ));

    wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_eq!(
        upstream.sends.load(Ordering::SeqCst),
        usize::from(winner.state == ApprovalState::Approved)
    );
    let ended_events = retained_events(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await
    .into_iter()
    .filter(|event| matches!(event.kind(), RunEventKind::InvocationEnded { .. }))
    .count();
    assert_eq!(ended_events, 1);
    let lifecycle = approvals
        .list_lifecycle_events(&tool.principal, &tool.workspace_id, &request.id)
        .await
        .unwrap();
    assert_eq!(lifecycle.len(), 1);
}

#[tokio::test]
async fn approval_deadline_follows_the_run_timeout_and_stays_decidable_until_it() {
    let upstream = Arc::new(ScriptedUpstream::json(
        200,
        serde_json::json!({"temperature": 18}),
    ));
    let mut fixture = TestModules::with_upstream(v8_engine(), upstream.clone()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:deadline-timeout", "Run timeout deadline")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            RunSubmission::new(
                ProgramSource::parse(INVOKE_WEATHER).unwrap(),
                RunTimeout::from_millis(900_000).unwrap(),
            ),
        )
        .await
        .unwrap();
    let pending = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    let started_at = fixture
        .run_record(&tool.workspace_id, accepted.run_id())
        .await
        .execution_started_at_unix_nanos
        .expect("started Run");
    assert_eq!(pending.deadline_at_unix_nanos, started_at + 900_000_000_000);
    assert_eq!(upstream.sends.load(Ordering::SeqCst), 0);

    fixture
        .clock
        .next
        .store(started_at + 70_000_000_000, Ordering::SeqCst);
    let later = approvals
        .get(&tool.principal, &tool.workspace_id, &pending.id)
        .await
        .unwrap();
    assert_eq!(later.state, ApprovalState::Pending);
    assert!(later.actionable);
    assert_eq!(later.deadline_at_unix_nanos, pending.deadline_at_unix_nanos);

    let approved = approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &pending.id,
            ApprovalDecision::Approve,
            None,
            &trace('a'),
        )
        .await
        .unwrap();
    assert_eq!(approved.state, ApprovalState::Approved);
    let decided_at = approved.decided_at_unix_nanos.expect("decided timestamp");
    assert!(
        decided_at > started_at + 60_000_000_000 && decided_at < pending.deadline_at_unix_nanos
    );

    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_eq!(terminal.state(), RunState::Succeeded);
    assert_eq!(upstream.sends.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies timer expiry across approval detail, action queues, inspection, late decision, and lifecycle evidence"
)]
async fn an_approval_deadline_timer_expires_the_request_and_a_later_decision_reads_expired() {
    let wait = Duration::from_secs(30);
    let (fixture, probe) = probed_fixture(
        ExecutionPolicy::testing_with_approval_wait(wait)
            .with_wakeups(Duration::from_secs(3600), Duration::from_secs(1)),
    )
    .await;
    let tool = fixture
        .user_tool("user:approval-timer", "Approval deadline timer")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            RunSubmission::new(
                ProgramSource::parse(CATCH_FORECAST).unwrap(),
                RunTimeout::from_millis(900_000).unwrap(),
            ),
        )
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    probe.until_parked(1).await;

    let started = fixture
        .run_record(&tool.workspace_id, accepted.run_id())
        .await
        .execution_started_at_unix_nanos
        .expect("started Run");
    let wait_nanos = i64::try_from(wait.as_nanos()).unwrap();
    let created = request.deadline_at_unix_nanos - wait_nanos;
    let now = fixture.clock.next.load(Ordering::SeqCst);
    assert!(
        (started..=now).contains(&created),
        "created {created} outside {started}..={now}"
    );

    let before_revision =
        approval_revision(&fixture.runs, &tool.principal, &tool.workspace_id).await;
    fixture
        .runs
        .loops
        .get(accepted.run_id())
        .expect("live loop")
        .send(Message::Timer(Timer::Approval(request.id.clone())));

    wait_until_async(async || {
        approvals
            .get(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap()
            .state
            != ApprovalState::Pending
    })
    .await;
    assert_ne!(
        approval_revision(&fixture.runs, &tool.principal, &tool.workspace_id).await,
        before_revision
    );

    let expired = approvals
        .get(&tool.principal, &tool.workspace_id, &request.id)
        .await
        .unwrap();
    assert_eq!(expired.state, ApprovalState::Expired);
    assert_eq!(expired.approver, None);
    assert!(!expired.actionable);
    assert_eq!(
        expired.decided_at_unix_nanos,
        Some(request.deadline_at_unix_nanos)
    );

    let queue = fixture
        .runs
        .required_actions(&tool.principal, Some(&tool.workspace_id), None, 100)
        .await
        .unwrap();
    assert_eq!(queue.action_count, 0);
    assert!(queue.actions.is_empty());
    assert_eq!(
        fixture
            .runs
            .required_action_counts(&tool.principal, Some(&tool.workspace_id))
            .await
            .unwrap()
            .total(),
        0
    );

    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_final_code(&terminal, "approval_expired");
    assert_eq!(terminal.required_actions(), []);

    let detail = fixture
        .runs
        .inspect_run(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &crate::RunInspection::default(),
        )
        .await
        .unwrap();
    let action_page = detail.summary.action_page.expect("action page");
    assert_eq!(action_page.total, 0);
    assert!(action_page.actions.is_empty());

    let late = approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &request.id,
            ApprovalDecision::Approve,
            None,
            &trace('7'),
        )
        .await
        .unwrap();
    assert_eq!(late, expired);

    let events = approvals
        .list_lifecycle_events(&tool.principal, &tool.workspace_id, &request.id)
        .await
        .unwrap();
    let [event] = events.as_slice() else {
        panic!("one lifecycle event: {events:?}");
    };
    assert_eq!(event.state, ApprovalState::Expired);
    assert_eq!(event.actor, None);
    assert_eq!(event.occurred_at_unix_nanos, request.deadline_at_unix_nanos);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "checks every reader surface past the deadline without recording expiry"
)]
async fn a_request_past_its_deadline_reads_pending_until_the_loop_records_its_expiry() {
    let timers = Arc::new(TimerProbe::default());
    let mut fixture = TestModules::with_execution_adapters(
        v8_engine(),
        Arc::new(RejectingUpstream),
        Arc::new(NoopInvocationObserver),
        timers.clone(),
    )
    .await;
    fixture.runs.execution_policy =
        ExecutionPolicy::testing_with_approval_wait(Duration::from_secs(30))
            .with_wakeups(Duration::from_secs(3600), Duration::from_secs(1));
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:read-past-deadline", "Read past deadline")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(INVOKE_WEATHER),
        )
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    wait_until(|| timers.armed(&Timer::Approval(request.id.clone())).is_some()).await;

    fixture
        .clock
        .next
        .store(request.deadline_at_unix_nanos + 1, Ordering::SeqCst);

    let read = approvals
        .get(&tool.principal, &tool.workspace_id, &request.id)
        .await
        .unwrap();
    assert_eq!(read.state, ApprovalState::Pending);
    assert!(read.actionable);
    assert_eq!(read.deadline_at_unix_nanos, request.deadline_at_unix_nanos);
    assert_eq!(read.decided_at_unix_nanos, None);

    let queue = fixture
        .runs
        .required_actions(&tool.principal, Some(&tool.workspace_id), None, 100)
        .await
        .unwrap();
    assert_eq!(queue.action_count, 1);
    let [queued] = queue.actions.as_slice() else {
        panic!("one queued action: {:?}", queue.actions);
    };
    assert_eq!(
        queued.action.request,
        RequiredActionRequest::InvocationApproval(request.id.clone())
    );
    assert_eq!(
        queued.action.deadline_at_unix_nanos,
        request.deadline_at_unix_nanos
    );

    let detail = fixture
        .runs
        .inspect_run(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &crate::RunInspection::default(),
        )
        .await
        .unwrap();
    assert_eq!(detail.summary.action_page.expect("action page").total, 1);

    let observed = fixture
        .runs
        .observe(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
    let [action] = observed.required_actions() else {
        panic!("one required action: {:?}", observed.required_actions());
    };
    assert_eq!(
        action.deadline_at_unix_nanos,
        request.deadline_at_unix_nanos
    );
    assert_eq!(
        approvals
            .list_lifecycle_events(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap(),
        []
    );

    fixture
        .runs
        .cancel(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "verifies account binding and non-reusability across both Caller and Fixed credential routes"
)]
async fn approval_binds_the_selected_account_and_is_not_reusable_by_another_invocation() {
    let engine = v8_engine();
    let run_case = async |fixed: bool| {
        let server = MockServer::start().await;
        forecast_once(&server, "approval-secret-canary").await;
        let policy =
            DestinationPolicy::default().with_loopback(coral_outbound::NetworkAccess::HttpAndHttps);
        let upstream = Arc::new(crate::invocation::ProductionUpstream::new(policy).unwrap());
        let mut fixture = TestModules::with_upstream(engine.clone(), upstream).await;
        let mut tool = fixture
            .user_tool_at(
                if fixed {
                    "user:approval-bind-fixed"
                } else {
                    "user:approval-bind-caller"
                },
                "Bind selected account",
                &server.uri(),
            )
            .await;
        let (_dir, accounts) = if fixed {
            configure_shared_account(&fixture, &mut tool, &server.uri(), "approval-secret-canary")
                .await
        } else {
            configure_user_caller(&fixture, &tool, &server.uri()).await
        };
        fixture.require_approval(&tool).await;
        let mut runs = fixture.runs.clone().with_accounts(accounts.clone());
        runs.execution_policy = runs
            .execution_policy
            .with_wakeups(Duration::from_millis(20), Duration::from_millis(10));
        fixture.replace_runs(runs).await;
        let approvals = fixture.approvals();

        let first = fixture
            .runs
            .start(
                &tool.principal,
                &tool.workspace_id,
                submission(INVOKE_WEATHER),
            )
            .await
            .unwrap();
        let account_id = if fixed {
            accounts
                .get_account(
                    &change(tool.user.clone(), 40, '4'),
                    &tool.workspace_id,
                    &tool.provider_id,
                    &coral_provider::account::AccountScope::Shared,
                )
                .await
                .unwrap()
                .account
                .expect("shared account")
                .id
        } else {
            wait_for_connection(&accounts, &tool).await;
            assert!(
                approvals
                    .list_for_run(&tool.principal, &tool.workspace_id, first.run_id())
                    .await
                    .unwrap()
                    .is_empty(),
                "approval is created only after Account selection"
            );
            connect_caller(&accounts, &tool, "approval-secret-canary").await;
            accounts
                .get_account(
                    &change(tool.user.clone(), 40, '4'),
                    &tool.workspace_id,
                    &tool.provider_id,
                    &coral_provider::account::AccountScope::User,
                )
                .await
                .unwrap()
                .account
                .expect("caller account")
                .id
        };

        let request = wait_for_approval(
            &approvals,
            &tool.principal,
            &tool.workspace_id,
            first.run_id(),
        )
        .await;
        assert_eq!(request.provider_account_id, Some(account_id));
        assert_eq!(
            request.credential_route,
            if fixed {
                CredentialRoute::Fixed
            } else {
                CredentialRoute::Caller
            }
        );
        assert!(server.received_requests().await.unwrap().is_empty());

        approvals
            .decide(
                &tool.principal,
                &tool.workspace_id,
                &request.id,
                ApprovalDecision::Approve,
                None,
                &trace('a'),
            )
            .await
            .unwrap();
        let terminal = wait_for_terminal(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            first.run_id(),
        )
        .await;
        assert_eq!(terminal.state(), RunState::Succeeded);
        assert!(!format!("{terminal:?}{request:?}").contains("approval-secret-canary"));

        let second = fixture
            .runs
            .start(
                &tool.principal,
                &tool.workspace_id,
                submission(INVOKE_WEATHER),
            )
            .await
            .unwrap();
        let new_request = wait_for_approval(
            &approvals,
            &tool.principal,
            &tool.workspace_id,
            second.run_id(),
        )
        .await;
        assert_eq!(new_request.state, ApprovalState::Pending);
        assert_ne!(new_request.id, request.id);
        assert_ne!(new_request.invocation_id, request.invocation_id);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);

        fixture
            .runs
            .cancel(
                &tool.principal,
                &tool.workspace_id,
                second.run_id(),
                &immediate(None, 100),
            )
            .await
            .unwrap();
        wait_for_terminal(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            second.run_id(),
        )
        .await;
    };

    tokio::join!(run_case(false), run_case(true));
}

#[tokio::test]
async fn approval_does_not_bypass_a_later_restrictive_policy_at_the_enforcement_point() {
    let upstream = Arc::new(ScriptedUpstream::json(
        200,
        serde_json::json!({"temperature": 18}),
    ));
    let (gate, release) = EnforcementGate::blocking();
    let mut fixture =
        TestModules::with_invocation_adapters(v8_engine(), upstream.clone(), gate.clone()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:approval-disabled", "Policy still governs")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(CATCH_FORECAST),
        )
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &request.id,
            ApprovalDecision::Approve,
            None,
            &trace('a'),
        )
        .await
        .unwrap();
    wait_until(|| gate.entered()).await;

    fixture
        .policies
        .set_access_state(
            &change(tool.user.clone(), 50, '5'),
            tool.policy_target.clone(),
            ToolAccessState::Disabled,
        )
        .await
        .unwrap();
    release.send(()).unwrap();

    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_final_code(&terminal, "tool_disabled");
    assert_eq!(upstream.sends.load(Ordering::SeqCst), 0);
    assert_eq!(
        approvals
            .get(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap()
            .state,
        ApprovalState::Approved
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "seeds a prior event, injects a portable unique-index fault, verifies rollback, and cleans up"
)]
async fn a_decision_persistence_fault_leaves_the_run_waiting_and_records_no_partial_decision() {
    let mut fixture = TestModules::new(v8_engine()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:decision-fault", "Persistence fault on decide")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let first = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(CATCH_FORECAST),
        )
        .await
        .unwrap();
    let first_request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        first.run_id(),
    )
    .await;
    approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &first_request.id,
            ApprovalDecision::Decline,
            None,
            &trace('1'),
        )
        .await
        .unwrap();
    wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        first.run_id(),
    )
    .await;

    fixture
        .inject_fault(
            "CREATE UNIQUE INDEX reject_second_decided_approval_event \
             ON approval_lifecycle_events(workspace_id) WHERE state <> 'closed'",
        )
        .await;

    let second = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(INVOKE_WEATHER),
        )
        .await
        .unwrap();
    let second_request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        second.run_id(),
    )
    .await;

    let refused = approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &second_request.id,
            ApprovalDecision::Approve,
            None,
            &trace('2'),
        )
        .await
        .unwrap_err();
    assert!(refused.database_error().is_some(), "{refused:?}");

    let still_pending = approvals
        .get(&tool.principal, &tool.workspace_id, &second_request.id)
        .await
        .unwrap();
    assert_eq!(still_pending.state, ApprovalState::Pending);
    assert_eq!(still_pending.approver, None);

    fixture
        .inject_fault("DROP INDEX reject_second_decided_approval_event")
        .await;

    fixture
        .runs
        .cancel(
            &tool.principal,
            &tool.workspace_id,
            second.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        second.run_id(),
    )
    .await;
    assert_eq!(terminal.state(), RunState::Canceled);

    let events = approvals
        .list_lifecycle_events(&tool.principal, &tool.workspace_id, &second_request.id)
        .await
        .unwrap();
    assert_eq!(
        events.iter().map(|event| event.state).collect::<Vec<_>>(),
        vec![ApprovalState::Closed]
    );
    let result_kinds = retained_events(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        second.run_id(),
    )
    .await
    .into_iter()
    .filter_map(|event| match event.kind() {
        RunEventKind::InvocationEnded { result_kind, .. } => Some(*result_kind),
        _ => None,
    })
    .collect::<Vec<_>>();
    assert_eq!(
        result_kinds,
        vec![crate::InvocationResultKind::RunTerminated]
    );
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "tests all three deadline-versus-decision-time placements concurrently"
)]
async fn an_approval_counts_by_its_decision_time_whenever_the_dispatch_comes() {
    #[derive(Clone, Copy)]
    enum DeadlinePlacement {
        PassesBeforeTheGate,
        PassesDuringFinalChecks,
        BeforeTheDecision,
    }

    let engine = v8_engine();
    let run_case = async |placement: DeadlinePlacement| {
        let upstream = Arc::new(ScriptedUpstream::json(
            200,
            serde_json::json!({"temperature": 18}),
        ));
        let (observer, release_wait, release_enforcement) = ApprovalEnforcementExpiry::blocking();
        let mut fixture = TestModules::with_invocation_adapters(
            engine.clone(),
            upstream.clone(),
            observer.clone(),
        )
        .await;
        // Keep the request deadline well ahead of the Run's 60 s timeout so
        // advancing the clock past the approval deadline never trips the Run deadline.
        fixture.runs.execution_policy =
            ExecutionPolicy::testing_with_approval_wait(Duration::from_secs(30));
        fixture.serve().await;
        let user = match placement {
            DeadlinePlacement::PassesBeforeTheGate => "user:approval-passes-before-gate",
            DeadlinePlacement::PassesDuringFinalChecks => "user:approval-passes-during-checks",
            DeadlinePlacement::BeforeTheDecision => "user:approval-before-decision",
        };
        let tool = fixture.user_tool(user, "Decision time governs").await;
        fixture.require_approval(&tool).await;
        let approvals = fixture.approvals();

        let accepted = fixture
            .runs
            .start(
                &tool.principal,
                &tool.workspace_id,
                submission(CATCH_FORECAST),
            )
            .await
            .unwrap();
        wait_until(|| observer.wait_entered()).await;
        let request = wait_for_approval(
            &approvals,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await;
        let approved = approvals
            .decide(
                &tool.principal,
                &tool.workspace_id,
                &request.id,
                ApprovalDecision::Approve,
                None,
                &trace('a'),
            )
            .await
            .unwrap();
        let decided_at = approved.decided_at_unix_nanos.expect("decided timestamp");

        let dispatches = match placement {
            DeadlinePlacement::PassesBeforeTheGate => {
                let deadline = fixture.clock.next.load(Ordering::SeqCst);
                crate::approval_repository::set_approval_deadline(
                    &fixture.database,
                    &tool.workspace_id,
                    &request.id,
                    deadline,
                )
                .await
                .unwrap();
                fixture.clock.next.store(deadline + 10, Ordering::SeqCst);
                release_wait.send(()).unwrap();
                release_enforcement.send(()).unwrap();
                true
            }
            DeadlinePlacement::PassesDuringFinalChecks => {
                release_wait.send(()).unwrap();
                wait_until(|| observer.enforcement_entered()).await;
                observer
                    .advance_clock_on_load(fixture.clock.clone(), request.deadline_at_unix_nanos);
                release_enforcement.send(()).unwrap();
                true
            }
            DeadlinePlacement::BeforeTheDecision => {
                crate::approval_repository::set_approval_deadline(
                    &fixture.database,
                    &tool.workspace_id,
                    &request.id,
                    decided_at - 1,
                )
                .await
                .unwrap();
                release_wait.send(()).unwrap();
                release_enforcement.send(()).unwrap();
                false
            }
        };

        let terminal = wait_for_terminal(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await;
        if dispatches {
            assert_final_code(&terminal, "dispatched");
            assert_eq!(upstream.sends.load(Ordering::SeqCst), 1);
        } else {
            assert_final_code(&terminal, "approval_expired");
            assert_eq!(upstream.sends.load(Ordering::SeqCst), 0);
            observer.enforcement_checks.assert_no_dispatch();
        }
        assert_eq!(
            approvals
                .get(&tool.principal, &tool.workspace_id, &request.id)
                .await
                .unwrap()
                .state,
            ApprovalState::Approved
        );
    };

    tokio::join!(
        run_case(DeadlinePlacement::PassesBeforeTheGate),
        run_case(DeadlinePlacement::PassesDuringFinalChecks),
        run_case(DeadlinePlacement::BeforeTheDecision),
    );
}

#[tokio::test]
async fn a_decline_after_a_policy_change_is_recorded_as_the_decline() {
    let (gate, release) = ApprovalFailureGate::blocking();
    let mut fixture = TestModules::with_invocation_adapters(
        v8_engine(),
        Arc::new(RejectingUpstream),
        gate.clone(),
    )
    .await;
    fixture.runs.execution_policy = fixture
        .runs
        .execution_policy
        .with_wakeups(Duration::from_millis(20), Duration::from_millis(10));
    fixture.serve().await;
    let tool = fixture
        .user_tool(
            "user:decline-after-policy",
            "Decline wins before failure commit",
        )
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(CATCH_FORECAST),
        )
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;

    fixture
        .policies
        .set_access_state(
            &change(tool.user.clone(), 50, '5'),
            tool.policy_target.clone(),
            ToolAccessState::Disabled,
        )
        .await
        .unwrap();
    wait_until(|| gate.entered()).await;

    let declined = approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &request.id,
            ApprovalDecision::Decline,
            None,
            &trace('d'),
        )
        .await
        .unwrap();
    assert_eq!(declined.state, ApprovalState::Declined);
    release.send(()).unwrap();

    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_final_code(&terminal, "approval_declined");

    let ended_events = retained_events(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await
    .into_iter()
    .filter(|event| matches!(event.kind(), RunEventKind::InvocationEnded { .. }))
    .count();
    assert_eq!(ended_events, 1);
}

#[tokio::test]
async fn an_unrelated_commit_while_an_approval_is_pending_causes_no_enforcement_check_and_no_read()
{
    let wake_gap = Duration::from_millis(30);
    let (fixture, probe) =
        probed_fixture(ExecutionPolicy::testing().with_wakeups(Duration::from_secs(15), wake_gap))
            .await;
    let tool = fixture
        .user_tool("user:approval-quiet", "Quiet pending approval")
        .await;
    let bystander = fixture
        .user_tool("user:approval-bystander", "Unrelated workspace")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(INVOKE_WEATHER),
        )
        .await
        .unwrap();
    wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    probe.until_parked(1).await;
    let held_before = probe.held();
    let checks_before = probe.enforcement_checks();

    commit_elsewhere(&fixture, &bystander, 50, ToolAccessState::Disabled).await;
    commit_elsewhere(&fixture, &bystander, 51, ToolAccessState::Enabled).await;
    commit_elsewhere(&fixture, &bystander, 52, ToolAccessState::ApprovalRequired).await;
    tokio::time::sleep(Duration::from_millis(90)).await;

    assert_eq!(probe.held() - held_before, 0);
    assert_eq!(probe.enforcement_checks() - checks_before, 0);
    assert_eq!(probe.parked(), 1);
    assert!(probe.prechecks().is_empty(), "{:?}", probe.prechecks());

    fixture
        .runs
        .cancel(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
    wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
}

#[tokio::test]
async fn a_wait_that_became_moot_is_found_by_the_periodic_precheck_and_its_request_closed() {
    let (fixture, probe) = probed_fixture(
        ExecutionPolicy::testing().with_wakeups(Duration::from_millis(30), Duration::from_secs(1)),
    )
    .await;
    let tool = fixture
        .user_tool("user:moot-precheck", "Periodic precheck closes moot wait")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(CATCH_FORECAST),
        )
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    probe.until_parked(1).await;
    let held_before = probe.held();

    fixture
        .workspaces
        .archive(
            &change(tool.user.clone(), 50, '5'),
            &tool.workspace_id,
            &IfMatch::any(),
        )
        .await
        .unwrap();

    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_final_code(&terminal, "dispatch_authority_lost");

    let prechecks = probe.prechecks();
    assert_ne!(prechecks, []);
    assert!(
        prechecks.iter().all(|(check, _)| *check == Check::Periodic),
        "{prechecks:?}"
    );
    assert_eq!(prechecks.last(), Some(&(Check::Periodic, 1)));
    assert_eq!(probe.held() - held_before, 1);
    assert_eq!(probe.enforcement_checks(), 0);
    assert_eq!(
        approvals
            .get(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap()
            .state,
        ApprovalState::Closed
    );
}

#[tokio::test]
async fn a_pending_approval_expires_at_its_deadline_by_the_loops_timer() {
    let (fixture, probe) = probed_fixture(
        ExecutionPolicy::testing_with_approval_wait(Duration::from_millis(50))
            .with_wakeups(Duration::from_secs(15), Duration::from_secs(1)),
    )
    .await;
    let tool = fixture
        .user_tool("user:loop-timer-expiry", "Loop timer expires approval")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            RunSubmission::new(
                ProgramSource::parse(CATCH_FORECAST).unwrap(),
                RunTimeout::from_millis(900_000).unwrap(),
            ),
        )
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;

    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_final_code(&terminal, "approval_expired");
    assert_eq!(
        approvals
            .get(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap()
            .state,
        ApprovalState::Expired
    );
    assert_eq!(probe.parked(), 1);
    assert!(probe.prechecks().is_empty(), "{:?}", probe.prechecks());
}

#[tokio::test]
async fn a_run_timeout_expires_its_pending_approval() {
    let (fixture, probe) = probed_fixture(
        ExecutionPolicy::testing().with_wakeups(Duration::from_secs(15), Duration::from_secs(1)),
    )
    .await;
    let tool = fixture
        .user_tool("user:run-timeout-expiry", "Run timeout expires approval")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let accepted = fixture
        .runs
        .start(
            &tool.principal,
            &tool.workspace_id,
            submission(INVOKE_WEATHER),
        )
        .await
        .unwrap();
    let request = wait_for_approval(
        &approvals,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    probe.until_parked(1).await;

    fixture
        .runs
        .loops
        .get(accepted.run_id())
        .expect("live loop")
        .send(Message::Timer(Timer::RunDeadline));

    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_eq!(terminal.state(), RunState::TimedOut);

    let expired = approvals
        .get(&tool.principal, &tool.workspace_id, &request.id)
        .await
        .unwrap();
    assert_eq!(expired.state, ApprovalState::Expired);
    assert_eq!(expired.approver, None);
    assert_eq!(
        expired.decided_at_unix_nanos,
        Some(request.deadline_at_unix_nanos)
    );

    let rows = fixture
        .invocation_rows(&tool.workspace_id, accepted.run_id())
        .await;
    let [row] = rows.as_slice() else {
        panic!("one invocation row: {rows:?}");
    };
    assert_eq!(row.failure_code.as_deref(), Some("approval_expired"));

    let events = approvals
        .list_lifecycle_events(&tool.principal, &tool.workspace_id, &request.id)
        .await
        .unwrap();
    let [event] = events.as_slice() else {
        panic!("one lifecycle event: {events:?}");
    };
    assert_eq!(event.state, ApprovalState::Expired);
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "arranges approved, declined, closed, expired, and newer approvals to verify ordering and cursor stability"
)]
async fn settled_approvals_list_decisions_and_expiries_newest_first_and_page_stably() {
    let (fixture, probe) = probed_fixture(
        ExecutionPolicy::testing().with_wakeups(Duration::from_secs(15), Duration::from_secs(1)),
    )
    .await;
    let tool = fixture
        .user_tool("user:settled-approvals", "Settled approval history")
        .await;
    fixture.require_approval(&tool).await;
    let approvals = fixture.approvals();

    let start_pending = async || {
        let accepted = fixture
            .runs
            .start(
                &tool.principal,
                &tool.workspace_id,
                submission(CATCH_FORECAST),
            )
            .await
            .unwrap();
        let request = wait_for_approval(
            &approvals,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await;
        (accepted.run_id().clone(), request)
    };

    let (
        (approved_run, approved),
        (declined_run, declined),
        (closed_run, closed),
        (expired_run, expiry),
    ) = tokio::join!(
        start_pending(),
        start_pending(),
        start_pending(),
        start_pending(),
    );
    probe.until_parked(4).await;

    approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &approved.id,
            ApprovalDecision::Approve,
            None,
            &trace('1'),
        )
        .await
        .unwrap();
    approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &declined.id,
            ApprovalDecision::Decline,
            None,
            &trace('2'),
        )
        .await
        .unwrap();
    fixture
        .runs
        .cancel(
            &tool.principal,
            &tool.workspace_id,
            &closed_run,
            &immediate(None, 100),
        )
        .await
        .unwrap();
    fixture
        .runs
        .loops
        .get(&expired_run)
        .expect("live loop")
        .send(Message::Timer(Timer::RunDeadline));

    let (_, _, _, expired_terminal) = tokio::join!(
        wait_for_terminal(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            &approved_run,
        ),
        wait_for_terminal(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            &declined_run,
        ),
        wait_for_terminal(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            &closed_run,
        ),
        wait_for_terminal(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            &expired_run,
        ),
    );
    assert_eq!(expired_terminal.state(), RunState::TimedOut);
    assert_eq!(
        approvals
            .get(&tool.principal, &tool.workspace_id, &closed.id)
            .await
            .unwrap()
            .state,
        ApprovalState::Closed
    );

    let all = settled_approvals(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        None,
        100,
    )
    .await
    .unwrap();
    assert_eq!(all.next, None);
    let summary = all
        .approvals
        .iter()
        .map(|row| (row.approval.clone(), row.outcome, row.approver.is_some()))
        .collect::<Vec<_>>();
    assert_eq!(
        summary,
        vec![
            (expiry.id.clone(), SettledOutcome::Expired, false),
            (declined.id.clone(), SettledOutcome::Declined, true),
            (approved.id.clone(), SettledOutcome::Approved, true),
        ]
    );
    let [expired_row, declined_row, _approved_row] = all.approvals.as_slice() else {
        panic!("three settled rows: {:?}", all.approvals);
    };
    assert_eq!(
        expired_row.settled_at_unix_nanos,
        expiry.deadline_at_unix_nanos
    );
    assert_eq!(
        declined_row
            .approver
            .as_ref()
            .expect("declined approver")
            .principal,
        *tool.principal.principal()
    );

    let page1 = settled_approvals(&fixture.runs, &tool.principal, &tool.workspace_id, None, 2)
        .await
        .unwrap();
    let cursor = page1.next.clone().expect("continuation cursor");

    let (newer_run, newer) = start_pending().await;
    approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &newer.id,
            ApprovalDecision::Approve,
            None,
            &trace('3'),
        )
        .await
        .unwrap();
    wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        &newer_run,
    )
    .await;

    let page2 = settled_approvals(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        Some(&cursor),
        2,
    )
    .await
    .unwrap();
    assert_eq!(page2.next, None);
    let chained = page1
        .approvals
        .iter()
        .chain(&page2.approvals)
        .map(|row| row.approval.clone())
        .collect::<Vec<_>>();
    assert_eq!(chained, vec![expiry.id.clone(), declined.id, approved.id]);

    let fresh = settled_approvals(&fixture.runs, &tool.principal, &tool.workspace_id, None, 2)
        .await
        .unwrap();
    assert_eq!(
        fresh
            .approvals
            .iter()
            .map(|row| row.approval.clone())
            .collect::<Vec<_>>(),
        vec![expiry.id, newer.id]
    );

    for invalid_limit in [0, 101] {
        assert!(matches!(
            settled_approvals(
                &fixture.runs,
                &tool.principal,
                &tool.workspace_id,
                None,
                invalid_limit,
            )
            .await,
            Err(Error::InvalidInput(_))
        ));
    }
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "covers both in-flight dispatch cancellation and already-terminal cancellation concurrently"
)]
async fn a_decision_on_a_terminated_run_closes_the_obsolete_request_and_records_no_approval() {
    let engine = v8_engine();
    let dispatch_in_flight = async {
        let upstream = Arc::new(BlockingUpstream::new(HttpOutcome::new(
            200,
            serde_json::json!({"temperature": 18}),
        )));
        let mut fixture = TestModules::with_upstream(engine.clone(), upstream.clone()).await;
        fixture.serve().await;
        let tool = fixture
            .user_tool("user:terminated-in-flight", "Obsolete while dispatching")
            .await;
        fixture.require_approval(&tool).await;
        let approvals = fixture.approvals();

        let source = "await Promise.all([coral.providers.weather.getForecast({city:'first'}), coral.providers.weather.getForecast({city:'second'})]);";
        let accepted = fixture
            .runs
            .start(&tool.principal, &tool.workspace_id, submission(source))
            .await
            .unwrap();
        let run_id = accepted.run_id().clone();
        wait_until_async(async || {
            approvals
                .list_for_run(&tool.principal, &tool.workspace_id, &run_id)
                .await
                .unwrap()
                .len()
                == 2
        })
        .await;
        let requests = approvals
            .list_for_run(&tool.principal, &tool.workspace_id, &run_id)
            .await
            .unwrap();
        let first = requests
            .iter()
            .find(|request| request.arguments == serde_json::json!({"city": "first"}))
            .expect("first request")
            .clone();
        let obsolete = requests
            .iter()
            .find(|request| request.arguments == serde_json::json!({"city": "second"}))
            .expect("second request")
            .clone();

        approvals
            .decide(
                &tool.principal,
                &tool.workspace_id,
                &first.id,
                ApprovalDecision::Approve,
                None,
                &trace('1'),
            )
            .await
            .unwrap();
        wait_until(|| upstream.entered.load(Ordering::SeqCst)).await;

        let runs = fixture.runs.clone();
        let principal = tool.principal.clone();
        let workspace = tool.workspace_id.clone();
        let cancel_run = run_id.clone();
        let cancel = tokio::spawn(async move {
            runs.cancel(&principal, &workspace, &cancel_run, &immediate(None, 100))
                .await
                .unwrap()
        });
        wait_until_async(async || {
            fixture
                .run_record(&tool.workspace_id, &run_id)
                .await
                .state
                .is_terminal()
        })
        .await;

        let closed = approvals
            .decide(
                &tool.principal,
                &tool.workspace_id,
                &obsolete.id,
                ApprovalDecision::Approve,
                None,
                &trace('2'),
            )
            .await
            .unwrap();
        assert_eq!(closed.state, ApprovalState::Closed);
        assert_eq!(closed.approver, None);
        assert!(!closed.actionable);
        let events = approvals
            .list_lifecycle_events(&tool.principal, &tool.workspace_id, &obsolete.id)
            .await
            .unwrap();
        assert_eq!(
            events.iter().map(|event| event.state).collect::<Vec<_>>(),
            vec![ApprovalState::Closed]
        );

        upstream.release();
        assert_eq!(cancel.await.unwrap().state(), RunState::Canceled);
        assert_eq!(
            approvals
                .get(&tool.principal, &tool.workspace_id, &obsolete.id)
                .await
                .unwrap()
                .state,
            ApprovalState::Closed
        );
        assert_eq!(upstream.sends.load(Ordering::SeqCst), 1);
    };

    let once_terminal = async {
        let mut fixture = TestModules::new(engine.clone()).await;
        fixture.serve().await;
        let tool = fixture
            .user_tool("user:terminated-once-terminal", "Obsolete once terminal")
            .await;
        fixture.require_approval(&tool).await;
        let approvals = fixture.approvals();

        let accepted = fixture
            .runs
            .start(
                &tool.principal,
                &tool.workspace_id,
                submission(INVOKE_WEATHER),
            )
            .await
            .unwrap();
        let request = wait_for_approval(
            &approvals,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await;
        fixture
            .runs
            .cancel(
                &tool.principal,
                &tool.workspace_id,
                accepted.run_id(),
                &immediate(None, 100),
            )
            .await
            .unwrap();
        assert_eq!(
            wait_for_terminal(
                &fixture.runs,
                &tool.principal,
                &tool.workspace_id,
                accepted.run_id(),
            )
            .await
            .state(),
            RunState::Canceled
        );
        let before = fixture
            .run_record(&tool.workspace_id, accepted.run_id())
            .await;

        let closed = approvals
            .decide(
                &tool.principal,
                &tool.workspace_id,
                &request.id,
                ApprovalDecision::Approve,
                None,
                &trace('3'),
            )
            .await
            .unwrap();
        assert_eq!(closed.state, ApprovalState::Closed);
        assert_eq!(closed.approver, None);
        let events = approvals
            .list_lifecycle_events(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap();
        assert_eq!(
            events.iter().map(|event| event.state).collect::<Vec<_>>(),
            vec![ApprovalState::Closed]
        );
        assert_eq!(
            fixture
                .run_record(&tool.workspace_id, accepted.run_id())
                .await,
            before
        );
    };

    tokio::join!(dispatch_in_flight, once_terminal);
}

#[tokio::test]
async fn a_pending_request_with_no_valid_stored_id_is_corrupt_data_to_its_reader() {
    let held = HeldApproval::new("user:corrupt-approval-id").await;
    let before = held
        .fixture
        .run_record(&held.tool.workspace_id, &held.run)
        .await;
    assert_eq!(
        held.fixture
            .inject_fault(&format!(
                "UPDATE invocation_approvals SET id = 'unknown' WHERE run_id = '{}'",
                held.run
            ))
            .await,
        1
    );
    assert!(matches!(
        held.fixture
            .runs
            .observe(
                &held.actor,
                &held.tool.workspace_id,
                &held.run,
                &immediate(None, 100),
            )
            .await,
        Err(Error::CorruptData(_))
    ));
    assert_eq!(
        held.fixture
            .run_record(&held.tool.workspace_id, &held.run)
            .await,
        before
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies per-request state, actionability, and approver names across five concurrent requests"
)]
async fn a_runs_approval_list_shows_each_request_its_own_decision_and_approver() {
    let mut fixture = TestModules::new(v8_engine()).await;
    // Keep periodic prechecks out of the snapshot check after policy changes.
    fixture.runs.execution_policy = ExecutionPolicy::testing()
        .with_wakeups(Duration::from_secs(3600), Duration::from_secs(3600));
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:list-creator", "Two tools two approvers")
        .await;
    fixture.require_approval(&tool).await;
    publish_default_approval_tool(&fixture, &tool, "public", "publishPost").await;

    let first_owner_user = fixture
        .workspace_user(
            &tool.workspace_id,
            &tool.user,
            "user:first-approver",
            WorkspaceRole::Owner,
        )
        .await;
    let second_owner_user = fixture
        .workspace_user(
            &tool.workspace_id,
            &tool.user,
            "user:second-approver",
            WorkspaceRole::Owner,
        )
        .await;
    set_user_name(
        &fixture.database,
        first_owner_user.user_id(),
        "First approver",
        20,
    )
    .await;
    set_user_name(
        &fixture.database,
        second_owner_user.user_id(),
        "Second approver",
        21,
    )
    .await;
    let first_owner = AuthenticatedPrincipal::user(first_owner_user);
    let second_owner = AuthenticatedPrincipal::user(second_owner_user);
    let agent = registered_agent(&fixture.workspaces, &tool.principal, &tool.workspace_id).await;
    let approvals = fixture.approvals();

    let source = "\
        await Promise.all([\
            coral.providers.weather.getForecast({city:'w1'}).catch(() => null),\
            coral.providers.weather.getForecast({city:'w2'}).catch(() => null),\
            coral.providers.public.publishPost({}).catch(() => null),\
            coral.providers.public.publishPost({}).catch(() => null),\
            coral.providers.public.publishPost({}).catch(() => null),\
        ]);";
    let accepted = fixture
        .runs
        .start(&agent, &tool.workspace_id, submission(source))
        .await
        .unwrap();
    wait_until_async(async || {
        approvals
            .list_for_run(&first_owner, &tool.workspace_id, accepted.run_id())
            .await
            .unwrap()
            .len()
            == 5
    })
    .await;

    let initial = approvals
        .list_for_run(&first_owner, &tool.workspace_id, accepted.run_id())
        .await
        .unwrap();
    assert_eq!(initial.len(), 5);
    assert!(
        initial
            .iter()
            .all(|request| request.state == ApprovalState::Pending && request.actionable)
    );

    let weather_ids = initial
        .iter()
        .filter(|request| request.call_path == "coral.providers.weather.getForecast")
        .map(|request| request.id.clone())
        .collect::<Vec<_>>();
    let public_ids = initial
        .iter()
        .filter(|request| request.call_path == "coral.providers.public.publishPost")
        .map(|request| request.id.clone())
        .collect::<Vec<_>>();
    assert_eq!(weather_ids.len(), 2);
    let [public_first, public_second, public_undecided] = public_ids.as_slice() else {
        panic!("three public requests: {public_ids:?}");
    };

    approvals
        .decide(
            &first_owner,
            &tool.workspace_id,
            public_first,
            ApprovalDecision::Decline,
            None,
            &trace('1'),
        )
        .await
        .unwrap();
    approvals
        .decide(
            &second_owner,
            &tool.workspace_id,
            public_second,
            ApprovalDecision::Decline,
            None,
            &trace('2'),
        )
        .await
        .unwrap();
    fixture
        .policies
        .set_access_state(
            &change(tool.user.clone(), 50, '5'),
            tool.policy_target.clone(),
            ToolAccessState::Enabled,
        )
        .await
        .unwrap();

    let listed = approvals
        .list_for_run(&first_owner, &tool.workspace_id, accepted.run_id())
        .await
        .unwrap();
    assert_eq!(listed.len(), 5);
    let by_id = listed
        .iter()
        .map(|request| (request.id.clone(), request))
        .collect::<std::collections::HashMap<_, _>>();
    for weather_id in &weather_ids {
        let item = by_id.get(weather_id).expect("weather request");
        assert_eq!(
            (item.state, item.actionable, item.approver_name.as_deref()),
            (ApprovalState::Pending, false, None)
        );
    }
    let undecided_public = by_id.get(public_undecided).expect("undecided public");
    assert_eq!(
        (
            undecided_public.state,
            undecided_public.actionable,
            undecided_public.approver_name.as_deref(),
        ),
        (ApprovalState::Pending, true, None)
    );
    let first_declined = by_id.get(public_first).expect("first declined");
    assert_eq!(
        (
            first_declined.state,
            first_declined.actionable,
            first_declined.approver_name.as_deref(),
        ),
        (ApprovalState::Declined, false, Some("First approver"))
    );
    let second_declined = by_id.get(public_second).expect("second declined");
    assert_eq!(
        (
            second_declined.state,
            second_declined.actionable,
            second_declined.approver_name.as_deref(),
        ),
        (ApprovalState::Declined, false, Some("Second approver"))
    );

    for item in &listed {
        assert_eq!(
            approvals
                .get(&first_owner, &tool.workspace_id, &item.id)
                .await
                .unwrap(),
            *item
        );
    }

    fixture
        .runs
        .cancel(
            &first_owner,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "runs all five live-recheck outcomes concurrently against one shared upstream"
)]
async fn pending_approval_rechecks_live_policy_authority_and_run_termination() {
    #[derive(Clone, Copy)]
    enum RecheckCase {
        Enable,
        Disable,
        Revoke,
        Archive,
        Cancel,
    }

    let upstream = Arc::new(ScriptedUpstream::json(
        200,
        serde_json::json!({"temperature": 18}),
    ));
    let mut fixture = TestModules::with_upstream(v8_engine(), upstream.clone()).await;
    fixture.runs.execution_policy = fixture
        .runs
        .execution_policy
        .with_wakeups(Duration::from_millis(20), Duration::from_millis(10));
    fixture.serve().await;
    let approvals = fixture.approvals();

    let source = "try { await coral.providers.weather.getForecast({}); return 'sent'; } catch (e) { return e.code; }";
    let fixture = &fixture;
    let approvals = &approvals;
    let run_case = async |case: RecheckCase| {
        let user = match case {
            RecheckCase::Enable => "user:recheck-enable",
            RecheckCase::Disable => "user:recheck-disable",
            RecheckCase::Revoke => "user:recheck-revoke",
            RecheckCase::Archive => "user:recheck-archive",
            RecheckCase::Cancel => "user:recheck-cancel",
        };
        let tool = fixture.user_tool(user, "Live approval recheck").await;
        fixture.require_approval(&tool).await;

        let accepted = fixture
            .runs
            .start(&tool.principal, &tool.workspace_id, submission(source))
            .await
            .unwrap();
        let request = wait_for_approval(
            approvals,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await;
        let context = change(tool.user.clone(), 50, '5');

        match case {
            RecheckCase::Enable => {
                fixture
                    .policies
                    .set_access_state(
                        &context,
                        tool.policy_target.clone(),
                        ToolAccessState::Enabled,
                    )
                    .await
                    .unwrap();
            }
            RecheckCase::Disable => {
                fixture
                    .policies
                    .set_access_state(
                        &context,
                        tool.policy_target.clone(),
                        ToolAccessState::Disabled,
                    )
                    .await
                    .unwrap();
            }
            RecheckCase::Revoke => {
                fixture
                    .providers
                    .disable_provider(
                        &context,
                        &tool.workspace_id,
                        &tool.provider_id,
                        &IfMatch::any(),
                    )
                    .await
                    .unwrap();
            }
            RecheckCase::Archive => {
                fixture
                    .workspaces
                    .archive(&context, &tool.workspace_id, &IfMatch::any())
                    .await
                    .unwrap();
            }
            RecheckCase::Cancel => {
                fixture
                    .runs
                    .cancel(
                        &tool.principal,
                        &tool.workspace_id,
                        accepted.run_id(),
                        &immediate(None, 100),
                    )
                    .await
                    .unwrap();
            }
        }

        let terminal = wait_for_terminal(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await;
        match case {
            RecheckCase::Enable => assert_final_code(&terminal, "sent"),
            RecheckCase::Disable => assert_final_code(&terminal, "tool_disabled"),
            RecheckCase::Revoke | RecheckCase::Archive => {
                assert_final_code(&terminal, "dispatch_authority_lost");
            }
            RecheckCase::Cancel => assert_eq!(terminal.state(), RunState::Canceled),
        }

        assert_eq!(
            approvals
                .get(&tool.principal, &tool.workspace_id, &request.id)
                .await
                .unwrap()
                .state,
            ApprovalState::Closed
        );
        let events = approvals
            .list_lifecycle_events(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap();
        let [event] = events.as_slice() else {
            panic!("one lifecycle event: {events:?}");
        };
        assert_eq!(event.state, ApprovalState::Closed);
    };

    tokio::join!(
        run_case(RecheckCase::Enable),
        run_case(RecheckCase::Disable),
        run_case(RecheckCase::Revoke),
        run_case(RecheckCase::Archive),
        run_case(RecheckCase::Cancel),
    );
    assert_eq!(upstream.sends.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "covers all four policy-order and actor-kind combinations against one held wait gate"
)]
async fn first_durable_decision_wins_against_policy_changes_before_the_worker_observes_them() {
    let gate = MultiApprovalWaitGate::holding();
    let mut fixture = TestModules::with_invocation_adapters(
        v8_engine(),
        Arc::new(RejectingUpstream),
        gate.clone(),
    )
    .await;
    fixture.serve().await;
    let approvals = fixture.approvals();

    let mut cases = Vec::new();
    for (index, (policy_first, agent_case)) in
        [(false, false), (false, true), (true, false), (true, true)]
            .into_iter()
            .enumerate()
    {
        let tool = fixture
            .user_tool(&format!("user:first-wins-{index}"), "First decision wins")
            .await;
        fixture.require_approval(&tool).await;
        let caller = if agent_case {
            registered_agent(&fixture.workspaces, &tool.principal, &tool.workspace_id).await
        } else {
            tool.principal.clone()
        };
        let accepted = fixture
            .runs
            .start(&caller, &tool.workspace_id, submission(CATCH_FORECAST))
            .await
            .unwrap();
        cases.push((
            policy_first,
            agent_case,
            tool,
            caller,
            accepted.run_id().clone(),
        ));
    }

    gate.until_arrived(cases.len()).await;

    for (policy_first, agent_case, tool, caller, run_id) in &cases {
        let request =
            wait_for_approval(&approvals, &tool.principal, &tool.workspace_id, run_id).await;
        let context = change(tool.user.clone(), 50, '5');
        let apply_policy_change = async || {
            if *agent_case {
                fixture
                    .workspaces
                    .set_agent_state(
                        &context,
                        &tool.workspace_id,
                        caller.principal().id(),
                        &IfMatch::any(),
                        coral_workspace::AgentState::Disabled,
                    )
                    .await
                    .unwrap();
            } else {
                fixture
                    .policies
                    .set_access_state(
                        &context,
                        tool.policy_target.clone(),
                        ToolAccessState::Disabled,
                    )
                    .await
                    .unwrap();
            }
        };

        if *policy_first {
            apply_policy_change().await;
            let queue = fixture
                .runs
                .required_actions(&tool.principal, Some(&tool.workspace_id), None, 100)
                .await
                .unwrap();
            assert_eq!(queue.action_count, 0);
            let detail = fixture
                .runs
                .inspect_run(
                    &tool.principal,
                    &tool.workspace_id,
                    run_id,
                    &crate::RunInspection::default(),
                )
                .await
                .unwrap();
            assert!(
                detail
                    .summary
                    .action_page
                    .expect("action page")
                    .actions
                    .is_empty()
            );
            assert!(
                !approvals
                    .get(&tool.principal, &tool.workspace_id, &request.id)
                    .await
                    .unwrap()
                    .actionable
            );
            let declined = approvals
                .decide(
                    &tool.principal,
                    &tool.workspace_id,
                    &request.id,
                    ApprovalDecision::Decline,
                    None,
                    &trace('d'),
                )
                .await
                .unwrap();
            assert_eq!(declined.state, ApprovalState::Declined);
        } else {
            let declined = approvals
                .decide(
                    &tool.principal,
                    &tool.workspace_id,
                    &request.id,
                    ApprovalDecision::Decline,
                    None,
                    &trace('d'),
                )
                .await
                .unwrap();
            assert_eq!(declined.state, ApprovalState::Declined);
            apply_policy_change().await;
        }
    }

    gate.release();

    let [c0, c1, c2, c3] = cases.as_slice() else {
        unreachable!("four policy/actor combinations");
    };
    let wait_case = async |(_, _, tool, _, run_id): &(
        bool,
        bool,
        ToolFixture,
        AuthenticatedPrincipal,
        crate::RunId,
    )| {
        wait_for_terminal(&fixture.runs, &tool.principal, &tool.workspace_id, run_id).await
    };
    let (t0, t1, t2, t3) = tokio::join!(wait_case(c0), wait_case(c1), wait_case(c2), wait_case(c3));
    for terminal in [t0, t1, t2, t3] {
        assert_final_code(&terminal, "approval_declined");
    }
}

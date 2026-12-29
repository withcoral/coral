use super::run_stream_reconnect::finish_with;
use super::run_streams::{Scripted, ended, take};
use super::*;
use coral_catalog::AuthoredToolKind;
use coral_run_executor::wire::v1::RunEnd as WireEnd;
use coral_workspace::{
    AgentDisplayName, AgentRegistrationId, AgentState, IfMatch, RequestId, WorkspaceId,
};

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one Agent is followed from a running Program through deletion to its retained history"
)]
async fn deleting_agent_removes_current_work_but_retains_attribution() {
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let (workspace, owner) = fixture.user_scope("user:deletion-owner", "Deletion").await;
    let agent = registered_agent(&fixture.workspaces, &owner, &workspace).await;
    let saved = PrivateToolModule::new(
        fixture.database.clone(),
        fixture.workspaces.clone(),
        crate::IsolateLimits::default(),
        coral_test_support::TEST_COMPILATION_TIMEOUT,
    )
    .unwrap();
    let path = PrivateToolPath::parse("snapshots.value").unwrap();
    saved
        .save(
            &private_tool_change(agent.clone(), 20, '1'),
            &workspace,
            PrivateToolSave::new(
                path.clone(),
                AuthoredToolDescription::parse("Answer").unwrap(),
                AuthoredToolSource::parse("export default () => 42;").unwrap(),
            ),
        )
        .await
        .unwrap();
    let run = fixture
        .runs
        .start(
            &agent,
            &workspace,
            submission("return coral.private.snapshots.value();"),
        )
        .await
        .unwrap();
    let claim = take(&fixture.runs).await;
    let mut stream = Scripted::open(&fixture.runs, &run.run_id().to_string(), &claim);
    stream.start().await;
    let lifecycle = coral_administration::AccessLifecycleModule::new(
        fixture.database.clone(),
        fixture.workspaces.clone(),
    );
    let context = change(owner.authenticated_user().unwrap().clone(), 30, '2');
    lifecycle
        .delete_agent(
            &context,
            &workspace,
            agent.principal().id(),
            &IfMatch::any(),
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .workspaces
            .list_agents(context.actor(), &workspace)
            .await
            .unwrap(),
        [] as [coral_workspace::Agent; 0]
    );
    assert!(matches!(
        fixture
            .workspaces
            .get_agent_registration(context.actor(), &workspace, agent.principal().id())
            .await,
        Err(coral_workspace::Error::AgentNotFound)
    ));
    assert!(matches!(
        fixture
            .workspaces
            .set_agent_state(
                &context,
                &workspace,
                agent.principal().id(),
                &IfMatch::any(),
                AgentState::Enabled,
            )
            .await,
        Err(coral_workspace::Error::AgentNotFound)
    ));
    assert!(matches!(
        coral_tools::PrivateToolInspection::new(
            fixture.database.clone(),
            fixture.workspaces.clone()
        )
        .get_agent(&owner, &workspace, agent.principal().id(), &path)
        .await,
        Err(ToolsError::NotFound(AuthoredToolKind::Private))
    ));
    // The Run Executor runs the Program from the package it holds; here the
    // scripted stream stands in for it. What Coral owns is asserted: the Run
    // started before the deletion still ends, under its Agent's attribution.
    stream.request(1, finish_with("42"));
    stream
        .until(|read| read.contains(&ended(WireEnd::Succeeded)))
        .await;
    let terminal = wait_for_terminal(&fixture.runs, &owner, &workspace, run.run_id()).await;
    assert!(
        matches!(terminal.terminal_outcome(), Some(RunTerminalOutcome::Succeeded {
        final_value: FinalValue::Present(value)
    }) if value.as_json() == &serde_json::json!(42))
    );
    assert_eq!(
        wait_for_terminal(&fixture.runs, &owner, &workspace, run.run_id()).await,
        terminal
    );
    assert!(
        fixture
            .workspaces
            .list_lifecycle_events(context.actor(), &workspace)
            .await
            .unwrap()
            .iter()
            .any(|event| event.action() == coral_workspace::LifecycleAction::AgentDeleted)
    );
}

#[derive(Debug, Clone, Copy)]
pub(super) enum AgentLoss {
    AgentDisabled,
    Deleted,
    RegistrationDisabled,
    ExpirationSet,
    DeadlineElapsed,
}

impl AgentLoss {
    pub(super) const ALL: [Self; 5] = [
        Self::AgentDisabled,
        Self::Deleted,
        Self::RegistrationDisabled,
        Self::ExpirationSet,
        Self::DeadlineElapsed,
    ];

    /// The exact current-authority rejection a later start from the Agent returns.
    const fn denies(self, error: &coral_workspace::Error) -> bool {
        match self {
            Self::Deleted => matches!(error, coral_workspace::Error::AgentNotFound),
            Self::AgentDisabled | Self::RegistrationDisabled => {
                matches!(error, coral_workspace::Error::AgentDisabled)
            }
            Self::ExpirationSet | Self::DeadlineElapsed => {
                matches!(error, coral_workspace::Error::AgentRegistrationExpired)
            }
        }
    }

    pub(super) async fn apply(
        self,
        fixture: &TestModules,
        owner: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
        agent: &AuthenticatedPrincipal,
        registration: &AgentRegistrationId,
    ) {
        let context = change(owner.authenticated_user().unwrap().clone(), 30, '2');
        match self {
            Self::Deleted => {
                coral_administration::AccessLifecycleModule::new(
                    fixture.database.clone(),
                    fixture.workspaces.clone(),
                )
                .delete_agent(
                    &context,
                    workspace_id,
                    agent.principal().id(),
                    &IfMatch::any(),
                )
                .await
                .unwrap();
            }
            Self::AgentDisabled => {
                fixture
                    .workspaces
                    .set_agent_state(
                        &context,
                        workspace_id,
                        agent.principal().id(),
                        &IfMatch::any(),
                        AgentState::Disabled,
                    )
                    .await
                    .unwrap();
            }
            Self::RegistrationDisabled => {
                fixture
                    .workspaces
                    .update_agent_registration(
                        &context,
                        workspace_id,
                        registration,
                        &IfMatch::any(),
                        false,
                        None,
                    )
                    .await
                    .unwrap();
            }
            Self::ExpirationSet => {
                fixture
                    .workspaces
                    .update_agent_registration(
                        &context,
                        workspace_id,
                        registration,
                        &IfMatch::any(),
                        true,
                        Some(coral_db::UnixNanos::new(0)),
                    )
                    .await
                    .unwrap();
            }
            Self::DeadlineElapsed => {
                fixture.clock.next.store(1_000_000, Ordering::SeqCst);
            }
        }
    }
}

pub(super) async fn agent_scope(
    fixture: &TestModules,
    owner: &AuthenticatedPrincipal,
    workspace_id: &WorkspaceId,
) -> (AuthenticatedPrincipal, AgentRegistrationId) {
    let issued = fixture
        .workspaces
        .create_agent(
            &change(owner.authenticated_user().unwrap().clone(), 10, '1'),
            &RequestId::generate(),
            workspace_id,
            AgentDisplayName::parse("Worker").unwrap(),
            Some(coral_db::UnixNanos::new(1_000_000)),
        )
        .await
        .unwrap();
    let actor = fixture
        .workspaces
        .authenticate_agent(
            workspace_id,
            issued.credential.expose(),
            coral_db::UnixNanos::new(11),
        )
        .await
        .unwrap();
    (actor, issued.inspection.registration.id().clone())
}

struct ExpireApprovalAuthority(Arc<TestClock>);

#[async_trait]
impl InvocationObserver for ExpireApprovalAuthority {
    fn approval_authority_checked(&self) {
        // Advance past Registration expiry after authority was read, keeping
        // the Run deadline current.
        self.0.next.store(1_000_000, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn agent_expiry_during_approval_check_is_catchable_and_preserves_computation() {
    let upstream = Arc::new(ScriptedUpstream::json(200, serde_json::json!({})));
    let mut fixture = TestModules::with_upstream(
        Arc::new(crate::engine::V8ProgramEngine::new(crate::IsolateLimits::default()).unwrap()),
        upstream.clone(),
    )
    .await;
    fixture
        .runs
        .set_invocation_observer(Arc::new(ExpireApprovalAuthority(fixture.clock.clone())));
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:owner", "Approval expiry race")
        .await;
    fixture.require_approval(&tool).await;
    let (agent, _) = agent_scope(&fixture, &tool.principal, &tool.workspace_id).await;
    let accepted = fixture.runs.start(&agent, &tool.workspace_id, submission("try { await coral.providers.weather.getForecast(); } catch (error) { if (error.code !== 'dispatch_authority_lost') throw error; } coral.emit('still computing'); return 42;",
    )).await.unwrap();
    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_eq!(upstream.sends.load(Ordering::SeqCst), 0);
    assert!(
        matches!(terminal.terminal_outcome(), Some(RunTerminalOutcome::Succeeded { final_value: FinalValue::Present(value) }) if value.as_json() == &serde_json::json!(42)),
        "Registration expiry must reject only the Invocation: {terminal:?}"
    );
    assert!(
        terminal
            .events()
            .iter()
            .any(|event| matches!(event.kind(), RunEventKind::ProgramEmitted { .. }))
    );
    assert!(
        retained_events(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            terminal.run_id()
        )
        .await
        .iter()
        .any(|event| matches!(
            event.kind(),
            RunEventKind::InvocationEnded {
                result_kind: crate::InvocationResultKind::CoralFailure,
                ..
            }
        ))
    );
}

#[tokio::test]
async fn agent_expiry_during_final_checks_blocks_dispatch_but_not_computation() {
    let upstream = Arc::new(ScriptedUpstream::json(200, serde_json::json!({})));
    let mut fixture = TestModules::with_upstream(
        Arc::new(crate::engine::V8ProgramEngine::new(crate::IsolateLimits::default()).unwrap()),
        upstream.clone(),
    )
    .await;
    let observer = AdvanceEnforcementTime::new(fixture.clock.clone(), 1_000_000);
    fixture.runs.set_invocation_observer(observer.clone());
    fixture.serve().await;
    let tool = fixture.user_tool("user:owner", "Final expiry race").await;
    let (agent, _) = agent_scope(&fixture, &tool.principal, &tool.workspace_id).await;
    let run = fixture.runs.start(&agent, &tool.workspace_id, submission("try { await coral.providers.weather.getForecast(); } catch (e) { coral.emit('still computing'); return e.code; } return 'unexpected dispatch';",
    )).await.unwrap();
    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        run.run_id(),
    )
    .await;
    observer.enforcement_checks.assert_no_dispatch();
    assert_eq!(upstream.sends.load(Ordering::SeqCst), 0);
    assert!(
        matches!(terminal.terminal_outcome(), Some(RunTerminalOutcome::Succeeded {
        final_value: FinalValue::Present(value)
    }) if value.as_json() == &serde_json::json!("dispatch_authority_lost"))
    );
    assert!(
        terminal
            .events()
            .iter()
            .any(|event| matches!(event.kind(), RunEventKind::ProgramEmitted { .. }))
    );
}

#[tokio::test]
async fn rotation_during_a_pending_invocation_changes_neither_authority_nor_history() {
    let (gate, release) = EnforcementGate::blocking();
    let upstream = Arc::new(ScriptedUpstream::json(200, serde_json::json!({})));
    let mut fixture =
        TestModules::with_invocation_adapters(v8_engine(), upstream.clone(), gate.clone()).await;
    fixture.serve().await;
    let tool = fixture.user_tool("user:owner", "Rotate during work").await;
    let (agent, registration) = agent_scope(&fixture, &tool.principal, &tool.workspace_id).await;
    let accepted = fixture
        .runs
        .start(&agent, &tool.workspace_id, submission(INVOKE_WEATHER))
        .await
        .unwrap();
    wait_until(|| gate.entered()).await;
    let before = fixture
        .runs
        .observe(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
    let rotated = fixture
        .workspaces
        .rotate_agent_credential(
            &change(tool.user.clone(), 30, '2'),
            &RequestId::generate(),
            &tool.workspace_id,
            &registration,
            &IfMatch::any(),
        )
        .await
        .unwrap();
    let after = fixture
        .runs
        .observe(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
    assert_eq!(
        before, after,
        "credential rotation leaves Run observation unchanged"
    );
    let new_authentication = fixture
        .workspaces
        .authenticate_agent(
            &tool.workspace_id,
            rotated.credential.expose(),
            coral_db::UnixNanos::new(31),
        )
        .await
        .unwrap();
    assert_eq!(agent, new_authentication);
    release.send(()).unwrap();
    let terminal = wait_for_terminal(
        &fixture.runs,
        &new_authentication,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_eq!(terminal.state(), RunState::Succeeded);
    assert_eq!(upstream.sends.load(Ordering::SeqCst), 1);
}

async fn count_runs(database: &coral_db::Database) -> i64 {
    let (count,): (i64,) = database
        .fetch_all(
            Query::select()
                .expr(Expr::col(sea_query::Asterisk).count())
                .from(Alias::new("program_run_records"))
                .to_owned(),
        )
        .await
        .expect("count Runs")
        .into_iter()
        .next()
        .expect("one count row");
    count
}

#[derive(Clone, Default)]
struct ArmableCompileGateEngine {
    compiling: Arc<AtomicBool>,
    release: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
}

impl ArmableCompileGateEngine {
    fn arm(&self) -> oneshot::Sender<()> {
        let (sender, receiver) = oneshot::channel();
        self.compiling.store(false, Ordering::SeqCst);
        *self.release.lock().expect("compile gate lock") = Some(receiver);
        sender
    }

    fn entered(&self) -> bool {
        self.compiling.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ProgramEngine for ArmableCompileGateEngine {
    async fn compile(
        &self,
        _deadline: std::time::Instant,
        source: &str,
        _linked: &[coral_tools::LinkedToolSelection],
        _builtin_tools: &coral_v8::BuiltinTools,
        _callable: Option<&[String]>,
    ) -> Result<ProgramPackage, PackageFailure> {
        let receiver = self.release.lock().expect("compile gate lock").take();
        if let Some(receiver) = receiver {
            self.compiling.store(true, Ordering::SeqCst);
            receiver.await.map_err(|_closed| CompileFailure::Stopped)?;
        }
        Ok(ProgramPackage::scripted(source))
    }
}

#[derive(Default)]
struct ReusableEnforcementGate {
    entered: AtomicBool,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    enforcement_checks: ObservedEnforcementChecks,
    failure_code: Mutex<Option<&'static str>>,
}

impl ReusableEnforcementGate {
    fn arm(&self) -> oneshot::Sender<()> {
        let (sender, receiver) = oneshot::channel();
        self.entered.store(false, Ordering::SeqCst);
        self.enforcement_checks.0.lock().unwrap().clear();
        *self.failure_code.lock().unwrap() = None;
        *self.release.lock().expect("gate lock") = Some(receiver);
        sender
    }

    fn entered(&self) -> bool {
        self.entered.load(Ordering::SeqCst)
    }

    fn failure_code(&self) -> Option<&'static str> {
        *self.failure_code.lock().unwrap()
    }
}

#[async_trait]
impl InvocationObserver for ReusableEnforcementGate {
    async fn before_enforcement(&self) -> Result<(), Error> {
        let receiver = self.release.lock().expect("gate lock").take();
        if let Some(receiver) = receiver {
            self.entered.store(true, Ordering::SeqCst);
            receiver
                .await
                .map_err(|_closed| Error::ProgramHostTerminated)?;
        }
        Ok(())
    }

    fn enforcement_check_finished(&self, permit: bool, durable_start: bool) {
        self.enforcement_checks.record(permit, durable_start);
    }

    fn invocation_failure_committed(&self, code: &'static str) {
        *self.failure_code.lock().unwrap() = Some(code);
    }
}

struct ReusableBlockingUpstream {
    sends: AtomicUsize,
    entered: AtomicBool,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    outcome: HttpOutcome,
}

impl ReusableBlockingUpstream {
    fn new(outcome: HttpOutcome) -> Self {
        Self {
            sends: AtomicUsize::new(0),
            entered: AtomicBool::new(false),
            release: Mutex::new(None),
            outcome,
        }
    }

    fn arm(&self) -> oneshot::Sender<()> {
        let (sender, receiver) = oneshot::channel();
        self.entered.store(false, Ordering::SeqCst);
        *self.release.lock().expect("upstream lock") = Some(receiver);
        sender
    }

    fn entered(&self) -> bool {
        self.entered.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl UpstreamSender for ReusableBlockingUpstream {
    async fn send(
        &self,
        _dispatch: ReadyDispatch,
        _stop: Arc<ExecutionStop>,
    ) -> Result<UpstreamOutcome, crate::invocation::UpstreamSendError> {
        self.sends.fetch_add(1, Ordering::SeqCst);
        let receiver = self.release.lock().expect("upstream lock").take();
        if let Some(receiver) = receiver {
            self.entered.store(true, Ordering::SeqCst);
            let _released = receiver.await;
        }
        Ok(UpstreamOutcome::Http(self.outcome.clone()))
    }
}

#[derive(Debug, Clone, Copy)]
enum ApprovalChange {
    Agent(AgentLoss),
    Policy(ToolAccessState),
    WorkspaceArchived,
}

// 4.1 Action Queue & Approval Decisions Agree After Authority or Policy Changes
#[tokio::test]
async fn action_queue_and_approval_decisions_agree_after_authority_or_policy_changes() {
    use super::run_streams::invoke_forecast;

    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let approvals = fixture.approvals();

    // Run `DeadlineElapsed` last because it advances `fixture.clock` to 1_000_000.
    let changes = [
        ApprovalChange::Agent(AgentLoss::AgentDisabled),
        ApprovalChange::Agent(AgentLoss::Deleted),
        ApprovalChange::Agent(AgentLoss::RegistrationDisabled),
        ApprovalChange::Agent(AgentLoss::ExpirationSet),
        ApprovalChange::Policy(ToolAccessState::Enabled),
        ApprovalChange::Policy(ToolAccessState::Disabled),
        ApprovalChange::WorkspaceArchived,
        ApprovalChange::Agent(AgentLoss::DeadlineElapsed),
    ];

    for (index, kind) in changes.into_iter().enumerate() {
        let tool = fixture
            .user_tool(&format!("user:agree-{index}"), "Approval agreement")
            .await;
        fixture.require_approval(&tool).await;
        let (agent, registration) =
            agent_scope(&fixture, &tool.principal, &tool.workspace_id).await;
        let accepted = fixture
            .runs
            .start(&agent, &tool.workspace_id, submission(INVOKE_WEATHER))
            .await
            .unwrap();
        let claim = take(&fixture.runs).await;
        let mut stream = Scripted::open(&fixture.runs, &accepted.run_id().to_string(), &claim);
        stream.start().await;
        stream.request(1, invoke_forecast());

        let request = wait_for_approval(
            &approvals,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await;

        let before_total = fixture
            .runs
            .required_action_counts(&tool.principal, None)
            .await
            .unwrap()
            .total();
        let before_actionable = approvals
            .get(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap()
            .actionable;
        assert_eq!(
            (before_total, before_actionable),
            (1, true),
            "{kind:?}: must start actionable"
        );

        let ctx = change(tool.user.clone(), 45, '5');
        match kind {
            ApprovalChange::Agent(loss) => {
                loss.apply(
                    &fixture,
                    &tool.principal,
                    &tool.workspace_id,
                    &agent,
                    &registration,
                )
                .await;
            }
            ApprovalChange::Policy(state) => {
                fixture
                    .policies
                    .set_access_state(&ctx, tool.policy_target.clone(), state)
                    .await
                    .unwrap();
            }
            ApprovalChange::WorkspaceArchived => {
                fixture
                    .workspaces
                    .archive(&ctx, &tool.workspace_id, &IfMatch::any())
                    .await
                    .unwrap();
            }
        }

        let after_total = fixture
            .runs
            .required_action_counts(&tool.principal, None)
            .await
            .unwrap()
            .total();
        let after_actionable = approvals
            .get(&tool.principal, &tool.workspace_id, &request.id)
            .await
            .unwrap()
            .actionable;
        assert_eq!(
            (after_total != 0, after_actionable),
            (false, false),
            "{kind:?}: queue and approval detail must agree after change"
        );

        drop(stream);
    }
}

// 4.2 Agent Lifecycle Loss During Compilation Rejects Admission Without Creating a Run
#[tokio::test]
async fn agent_lifecycle_loss_during_compilation_rejects_admission_without_a_run() {
    let engine = ArmableCompileGateEngine::default();
    let fixture = TestModules::new(Arc::new(engine.clone())).await;
    let (workspace_id, owner) = fixture
        .user_scope("user:compile-loss", "Compile loss")
        .await;

    for loss in AgentLoss::ALL {
        let (agent, registration) = agent_scope(&fixture, &owner, &workspace_id).await;
        let runs_before = count_runs(&fixture.database).await;
        let release = engine.arm();

        let runs = fixture.runs.clone();
        let agent_for_start = agent.clone();
        let workspace_for_start = workspace_id.clone();
        let start = tokio::spawn(async move {
            runs.start(
                &agent_for_start,
                &workspace_for_start,
                submission("return 1;"),
            )
            .await
        });

        wait_until(|| engine.entered()).await;
        loss.apply(&fixture, &owner, &workspace_id, &agent, &registration)
            .await;
        release.send(()).unwrap();

        let result = start.await.expect("join start");
        assert!(
            matches!(&result, Err(Error::Workspace(err)) if loss.denies(err)),
            "{loss:?} returned unexpected admission result: {result:?}"
        );
        assert_eq!(
            count_runs(&fixture.database).await,
            runs_before,
            "{loss:?} must not create a Run"
        );
    }
}

// 4.3 Agent Lifecycle Loss Before Dispatch Blocks Send, Allows Secret-Free Computation
#[tokio::test]
async fn agent_lifecycle_loss_before_dispatch_blocks_send_but_allows_secret_free_computation() {
    let gate = Arc::new(ReusableEnforcementGate::default());
    let upstream = Arc::new(ScriptedUpstream::json(200, serde_json::json!({})));
    let mut fixture =
        TestModules::with_invocation_adapters(v8_engine(), upstream.clone(), gate.clone()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:pre-dispatch-loss", "Pre-dispatch Agent loss")
        .await;
    let source = "try { await coral.providers.weather.getForecast(); } catch (error) { if (error.code !== 'dispatch_authority_lost') throw error; } coral.emit('still computing'); return 42;";

    for loss in AgentLoss::ALL {
        let (agent, registration) =
            agent_scope(&fixture, &tool.principal, &tool.workspace_id).await;
        let release = gate.arm();
        let accepted = fixture
            .runs
            .start(&agent, &tool.workspace_id, submission(source))
            .await
            .unwrap();

        wait_until(|| gate.entered()).await;
        loss.apply(
            &fixture,
            &tool.principal,
            &tool.workspace_id,
            &agent,
            &registration,
        )
        .await;
        release.send(()).unwrap();

        let terminal = wait_for_terminal(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await;
        gate.enforcement_checks.assert_no_dispatch();
        assert_eq!(upstream.sends.load(Ordering::SeqCst), 0, "{loss:?}");
        assert_eq!(
            gate.failure_code(),
            Some("dispatch_authority_lost"),
            "{loss:?}"
        );
        assert!(
            matches!(
                terminal.terminal_outcome(),
                Some(RunTerminalOutcome::Succeeded {
                    final_value: FinalValue::Present(value)
                }) if value.as_json() == &serde_json::json!(42)
            ),
            "{loss:?}: {terminal:?}"
        );
        assert!(
            terminal
                .events()
                .iter()
                .any(|event| matches!(event.kind(), RunEventKind::ProgramEmitted { .. })),
            "{loss:?}: expected ProgramEmitted"
        );

        let runs_before = count_runs(&fixture.database).await;
        let denied = fixture
            .runs
            .start(&agent, &tool.workspace_id, submission("return 1;"))
            .await;
        assert!(
            matches!(&denied, Err(Error::Workspace(err)) if loss.denies(err)),
            "{loss:?}: subsequent start returned {denied:?}"
        );
        assert_eq!(
            count_runs(&fixture.database).await,
            runs_before,
            "{loss:?}: denied restart must create no Run"
        );
    }
}

// 4.4 Post-Enforcement Agent Loss Commits During Upstream Send & Blocks Only Later Dispatch
#[tokio::test]
async fn post_enforcement_agent_loss_commits_during_upstream_send_and_blocks_only_later_dispatch() {
    let upstream = Arc::new(ReusableBlockingUpstream::new(HttpOutcome::new(
        200,
        serde_json::json!({ "temperature": 20 }),
    )));
    let mut fixture = TestModules::with_upstream(v8_engine(), upstream.clone()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:post-enforcement-loss", "Post-enforcement Agent loss")
        .await;
    let source = "await coral.providers.weather.getForecast(); try { await coral.providers.weather.getForecast(); return 'unexpected'; } catch (e) { return e.code; }";

    for loss in AgentLoss::ALL {
        let (agent, registration) =
            agent_scope(&fixture, &tool.principal, &tool.workspace_id).await;
        let sends_before = upstream.sends.load(Ordering::SeqCst);
        let release = upstream.arm();

        let accepted = fixture
            .runs
            .start(&agent, &tool.workspace_id, submission(source))
            .await
            .unwrap();
        wait_until(|| upstream.entered()).await;

        tokio::time::timeout(
            Duration::from_secs(2),
            loss.apply(
                &fixture,
                &tool.principal,
                &tool.workspace_id,
                &agent,
                &registration,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("{loss:?} must commit without waiting on upstream send"));

        release.send(()).unwrap();
        let terminal = wait_for_terminal(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await;

        assert_eq!(
            upstream.sends.load(Ordering::SeqCst) - sends_before,
            1,
            "{loss:?}: only the first dispatch may send"
        );
        assert_final_code(&terminal, "dispatch_authority_lost");
        let ended_count = retained_events(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
        )
        .await
        .iter()
        .filter(|event| matches!(event.kind(), RunEventKind::InvocationEnded { .. }))
        .count();
        assert_eq!(
            ended_count, 2,
            "{loss:?}: expected exactly 2 InvocationEnded events"
        );
    }
}

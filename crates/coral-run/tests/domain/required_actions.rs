use super::*;
use crate::approval::ApprovalDecision;

const WAIT_FOR_ACCOUNT: &str = "await coral.providers.weather.getForecast({});";

/// A Run that waited on its User's Account connection request.
struct RetainedConnection {
    fixture: TestModules,
    tool: ToolFixture,
    _directory: tempfile::TempDir,
    accounts: coral_provider::account::AccountModule,
    runs: RunModule,
    run: crate::RunId,
    original: coral_provider::account::ConnectionRequestId,
}

impl RetainedConnection {
    async fn new() -> Self {
        let fixture = TestModules::new(Arc::new(
            crate::engine::V8ProgramEngine::new(crate::IsolateLimits::default()).unwrap(),
        ))
        .await;
        let tool = fixture
            .user_tool("user:retained-connection", "Retained connection selection")
            .await;
        let (directory, accounts) =
            configure_user_caller(&fixture, &tool, "https://upstream.example").await;
        let runs = fixture
            .served(fixture.runs.clone().with_accounts(accounts.clone()))
            .await;
        let (run, original) = Self::waiting_run(&runs, &tool.principal, &tool.workspace_id).await;
        Self {
            fixture,
            tool,
            _directory: directory,
            accounts,
            runs,
            run,
            original,
        }
    }

    /// Starts a Run as `actor` and returns it with the request it waits on.
    async fn waiting_run(
        runs: &RunModule,
        actor: &AuthenticatedPrincipal,
        workspace: &coral_workspace::WorkspaceId,
    ) -> (crate::RunId, coral_provider::account::ConnectionRequestId) {
        let run = runs
            .start(actor, workspace, submission(WAIT_FOR_ACCOUNT))
            .await
            .unwrap()
            .run_id()
            .clone();
        let waiting = wait_for_actions(runs, actor, workspace, &run, 1, 1).await;
        let crate::RequiredActionRequest::AccountConnection(request) =
            waiting.required_actions().first().unwrap().request
        else {
            panic!("the Run waits on an Account connection")
        };
        (run, request)
    }

    /// Cancels the waiting Run and declines its request.
    async fn end_original(&self) {
        self.runs
            .cancel(
                &self.tool.principal,
                &self.tool.workspace_id,
                &self.run,
                &immediate(None, 1),
            )
            .await
            .unwrap();
        self.accounts
            .decline_connection(
                &change(self.tool.user.clone(), 50, '5'),
                &self.tool.workspace_id,
                self.original,
            )
            .await
            .unwrap();
    }

    /// The Run detail when `actor` selects `request` on `run`.
    async fn select(
        &self,
        actor: &AuthenticatedPrincipal,
        run: &crate::RunId,
        request: coral_provider::account::ConnectionRequestId,
    ) -> Result<crate::RunDetail, Error> {
        self.runs
            .inspect_run(
                actor,
                &self.tool.workspace_id,
                run,
                &crate::RunInspection {
                    account_connection: Some(request),
                    ..Default::default()
                },
            )
            .await
    }

    async fn selected(
        &self,
        run: &crate::RunId,
        request: coral_provider::account::ConnectionRequestId,
    ) -> Option<coral_provider::account::ConnectionRequestId> {
        self.select(&self.tool.principal, run, request)
            .await
            .unwrap()
            .account_connection
    }
}

/// A Run keeps its connection selection after it stops waiting and after the
/// request is resolved, though nothing is actionable any more.
#[tokio::test(flavor = "multi_thread")]
async fn connection_selection_survives_detachment_and_resolution() {
    let retained = RetainedConnection::new().await;
    let (user, run, original) = (&retained.tool.principal, &retained.run, retained.original);
    retained
        .runs
        .cancel(user, &retained.tool.workspace_id, run, &immediate(None, 1))
        .await
        .unwrap();
    let detached = retained.select(user, run, original).await.unwrap();
    assert_eq!(detached.account_connection, Some(original));
    assert_eq!(detached.summary.action_page.unwrap().total, 0);
    retained.end_original().await;
    assert_eq!(
        retained.selected(run, original).await,
        Some(original),
        "historical selection does not require a live waiter or pending state"
    );
}

/// A selection applies only to the Run that waited on that request, and only
/// its User can make it.
#[tokio::test(flavor = "multi_thread")]
async fn connection_selection_matches_only_the_run_that_waited_on_it() {
    let retained = RetainedConnection::new().await;
    let (user, workspace) = (&retained.tool.principal, &retained.tool.workspace_id);
    let unrelated = retained
        .runs
        .start(user, workspace, submission("return 42;"))
        .await
        .unwrap();
    assert_eq!(
        retained
            .selected(unrelated.run_id(), retained.original)
            .await,
        None
    );
    let other_user = organization_user(
        retained.fixture.database.clone(),
        "user:other-connection",
        OrganizationRole::Member,
    )
    .await;
    retained
        .fixture
        .workspaces
        .set_membership(
            &change(retained.tool.user.clone(), 60, '6'),
            workspace,
            &other_user,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    let other = AuthenticatedPrincipal::user(other_user);
    let (_, other_request) =
        RetainedConnection::waiting_run(&retained.runs, &other, workspace).await;
    assert_eq!(
        retained.selected(&retained.run, other_request).await,
        None,
        "another User's request never matches"
    );
    assert!(matches!(
        retained
            .select(&other, &retained.run, retained.original)
            .await,
        Err(Error::RunNotFound)
    ));
}

/// A later Run's replacement request never retargets the original Run, and a
/// request's recorded expiry removes its actionability but not its retained
/// reference. The deadline passing on the clock records nothing: the request
/// stays a current action until a holder records its expiry.
#[tokio::test(flavor = "multi_thread")]
async fn connection_selection_never_retargets_to_a_replacement_request() {
    let retained = RetainedConnection::new().await;
    retained.end_original().await;
    let (user, workspace) = (&retained.tool.principal, &retained.tool.workspace_id);
    let (replacement_run, replacement) =
        RetainedConnection::waiting_run(&retained.runs, user, workspace).await;
    assert_ne!(replacement, retained.original);
    assert_eq!(
        retained.selected(&retained.run, replacement).await,
        None,
        "never retarget the original Run to the current replacement"
    );
    assert_eq!(
        retained.selected(&replacement_run, replacement).await,
        Some(replacement)
    );
    let deadline = retained
        .runs
        .observe(user, workspace, &replacement_run, &immediate(None, 1))
        .await
        .unwrap()
        .required_actions()
        .first()
        .unwrap()
        .deadline_at_unix_nanos;
    retained
        .fixture
        .clock
        .next
        .store(deadline, Ordering::SeqCst);
    let past_deadline = retained
        .select(user, &replacement_run, replacement)
        .await
        .unwrap();
    assert_eq!(
        past_deadline.summary.action_page.unwrap().total,
        1,
        "a reader shows the recorded pending request beside its deadline"
    );
    // The User's own read of the request records its expiry.
    assert_eq!(
        retained
            .accounts
            .get_connection_request(
                &change(retained.tool.user.clone(), deadline, '7'),
                workspace,
                replacement,
            )
            .await
            .unwrap()
            .state,
        coral_provider::account::ConnectionState::Expired
    );
    let expired = retained
        .select(user, &replacement_run, replacement)
        .await
        .unwrap();
    assert_eq!(
        expired.account_connection,
        Some(replacement),
        "request expiry removes actionability, not the retained reference"
    );
    assert_eq!(expired.summary.action_page.unwrap().total, 0);
    assert_eq!(
        retained.selected(&retained.run, retained.original).await,
        Some(retained.original),
        "a terminal historical decision keeps its original identity"
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one gated observation checks action-only wake-up, unchanged wait expiry, and terminal cleanup"
)]
async fn required_actions_show_pending_approval_and_clear_without_a_run_event() {
    let (gate, release) = EnforcementGate::blocking();
    let mut fixture = TestModules::with_invocation_adapters(
        v8_engine(),
        Arc::new(RejectingUpstream),
        Arc::new(ApprovalWaitGate(gate.clone())),
    )
    .await;
    fixture.serve().await;
    let tool = fixture.user_tool("user:actions", "Required actions").await;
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
    wait_until(|| gate.entered()).await;
    let waiting = fixture
        .runs
        .observe(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
    assert_eq!(waiting.state(), RunState::Running);
    assert_eq!(waiting.required_actions().len(), 1);
    let queue = fixture
        .runs
        .required_actions(&tool.principal, None, None, 1)
        .await
        .unwrap();
    assert_eq!(queue.action_count, 1);
    assert_eq!(queue.actions.first().unwrap().run.id, *accepted.run_id());
    assert!(queue.next.is_none());
    let requests = approvals
        .list_for_run(&tool.principal, &tool.workspace_id, accepted.run_id())
        .await
        .unwrap();
    let observation = immediate(Some(waiting.next_cursor().clone()), 100)
        .with_wait(Duration::from_secs(2))
        .unwrap();
    let pending = fixture.runs.observe(
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
        &observation,
    );
    tokio::pin!(pending);
    let activity_before =
        retained_activity(&fixture.database, &tool.workspace_id, accepted.run_id()).await;
    tokio::time::timeout(Duration::from_millis(20), &mut pending)
        .await
        .expect_err("unchanged actions keep observation waiting");
    approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &requests.first().unwrap().id,
            ApprovalDecision::Approve,
            None,
            &TraceId::parse(&"a".repeat(32)).unwrap(),
        )
        .await
        .unwrap();
    let activity_after =
        retained_activity(&fixture.database, &tool.workspace_id, accepted.run_id()).await;
    assert!(
        activity_after > activity_before,
        "approval decisions count without fabricating Run Events"
    );
    approvals
        .decide(
            &tool.principal,
            &tool.workspace_id,
            &requests.first().unwrap().id,
            ApprovalDecision::Decline,
            None,
            &TraceId::parse(&"b".repeat(32)).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        retained_activity(&fixture.database, &tool.workspace_id, accepted.run_id()).await,
        activity_after,
        "reads and repeated no-op decisions do not renew retention"
    );
    let resolved = tokio::time::timeout(Duration::from_secs(1), pending)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resolved.required_actions(), []);
    assert_eq!(
        fixture
            .runs
            .required_actions(&tool.principal, None, None, 1)
            .await
            .unwrap()
            .action_count,
        0
    );
    assert_eq!(resolved.events(), []);
    assert_ne!(resolved.next_cursor(), waiting.next_cursor());
    let no_change = immediate(Some(resolved.next_cursor().clone()), 100)
        .with_wait(Duration::from_millis(30))
        .unwrap();
    let deadline_update = fixture
        .runs
        .observe(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &no_change,
        )
        .await
        .unwrap();
    assert_eq!(
        deadline_update, resolved,
        "wait expiry returns the current unchanged snapshot"
    );
    immediate(None, 1)
        .with_wait(Duration::from_secs(31))
        .expect_err("bounded observation wait");
    let terminal_wait = immediate(Some(resolved.next_cursor().clone()), 100)
        .with_wait(Duration::from_secs(2))
        .unwrap();
    release.send(()).unwrap();
    let changed = tokio::time::timeout(
        Duration::from_secs(1),
        fixture.runs.observe(
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            &terminal_wait,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        changed.state().is_terminal(),
        "terminal state wakes observation without lifecycle chatter"
    );
    assert_eq!(changed.events(), []);
    let terminal = wait_for_terminal(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
    )
    .await;
    assert_eq!(terminal.required_actions(), []);
}

/// The spec requires that reads and streams do not renew retention. A wake-up
/// rereads authority and deadlines; a heartbeat rereads only the authority part.
#[tokio::test]
async fn activity_observation_rereads_do_not_renew_retention() {
    let held = HeldApproval::new("user:retention").await;
    let (fixture, tool) = (&held.fixture, &held.tool);
    let retained =
        async || retained_activity(&fixture.database, &tool.workspace_id, &held.run).await;
    let before = retained().await;
    let mut observation = fixture
        .runs
        .observe_activity(&tool.principal)
        .await
        .unwrap();
    // A committed policy change wakes the observer, which reschedules deadlines.
    fixture
        .policies
        .set_access_state(
            &change(tool.user.clone(), 41, '4'),
            tool.policy_target.clone(),
            ToolAccessState::Enabled,
        )
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), observation.next())
            .await
            .unwrap()
            .unwrap(),
        crate::ActivityWake::Changed
    );
    assert_eq!(retained().await, before);
}

/// Action windows seek by request identity, so resolving the anchor or its
/// predecessors never skips or repeats a later action.
#[tokio::test(flavor = "multi_thread")]
async fn action_window_cursor_survives_resolution_of_its_anchor_and_predecessor() {
    let mut fixture = TestModules::new(Arc::new(
        crate::engine::V8ProgramEngine::new(crate::IsolateLimits::default()).unwrap(),
    ))
    .await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:action-window", "Action window")
        .await;
    publish_approval_provider(&fixture, &tool).await;
    let (actor, workspace) = (&tool.principal, &tool.workspace_id);
    // Settle each call independently so resolved approvals leave the Run running.
    let accepted = fixture
        .runs
        .start(
            actor,
            workspace,
            submission(
                "await Promise.allSettled([1, 2, 3].map(() => coral.providers.public.getForecast({})));",
            ),
        )
        .await
        .unwrap();
    let run = accepted.run_id();
    wait_for_actions(&fixture.runs, actor, workspace, run, 3, 3).await;
    let window = async |after: Option<&crate::ActionSummary>| {
        fixture
            .runs
            .inspect_run(
                actor,
                workspace,
                run,
                &crate::RunInspection {
                    action_after: after.map(|action| crate::ActionCursor(action.request.clone())),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .summary
            .action_page
            .unwrap()
    };
    let requests = |page: &crate::ActionPage| {
        page.actions
            .iter()
            .map(|action| action.request.clone())
            .collect::<Vec<_>>()
    };
    let all = window(None).await;
    assert_eq!(all.total, 3);
    assert!(all.next_action.is_none());
    let [first, anchor, last] = all.actions.as_slice() else {
        panic!("three current approvals")
    };
    assert_eq!(
        requests(&window(Some(anchor)).await),
        std::slice::from_ref(&last.request)
    );
    let approvals = fixture.approvals();
    for action in [first, anchor] {
        let crate::RequiredActionRequest::InvocationApproval(id) = &action.request else {
            panic!("approval")
        };
        approvals
            .decide(
                actor,
                workspace,
                id,
                ApprovalDecision::Decline,
                None,
                &TraceId::parse(&"c".repeat(32)).unwrap(),
            )
            .await
            .unwrap();
    }
    let resolved = window(Some(anchor)).await;
    assert_eq!(resolved.total, 1);
    assert_eq!(requests(&resolved), std::slice::from_ref(&last.request));
    assert!(resolved.next_action.is_none());
    assert!(matches!(
        crate::ActionCursor::parse("not-an-action-cursor"),
        Err(Error::InvalidInput(_))
    ));
    fixture
        .runs
        .cancel(actor, workspace, run, &immediate(None, 1))
        .await
        .unwrap();
}

/// A Run's action window holds at most 100 cards, but its total counts every
/// current request and the cursor reaches the rest.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_action_window_is_bounded_but_counts_every_request() {
    let mut fixture = TestModules::new(Arc::new(
        crate::engine::V8ProgramEngine::new(crate::IsolateLimits::default()).unwrap(),
    ))
    .await;
    fixture.serve().await;
    let tool = fixture.user_tool("user:action-bound", "Action bound").await;
    publish_approval_provider(&fixture, &tool).await;
    let (actor, workspace) = (&tool.principal, &tool.workspace_id);
    let accepted = fixture
        .runs
        .start(
            actor,
            workspace,
            submission(
                "await Promise.allSettled(Array.from({length: 101}, () => coral.providers.public.getForecast({})));",
            ),
        )
        .await
        .unwrap();
    let run = accepted.run_id();
    let window = async |after: Option<crate::ActionCursor>| {
        fixture
            .runs
            .inspect_run(
                actor,
                workspace,
                run,
                &crate::RunInspection {
                    action_after: after,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .summary
            .action_page
            .unwrap()
    };
    // Each observation wakes on the next change to the Run's current actions.
    let mut cursor = None;
    let first = loop {
        let page = window(None).await;
        if page.total == 101 {
            break page;
        }
        let update = fixture
            .runs
            .observe(
                actor,
                workspace,
                run,
                &immediate(cursor, 100)
                    .with_wait(Duration::from_secs(5))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(update.state(), RunState::Running, "{update:?}");
        cursor = Some(update.next_cursor().clone());
    };
    assert_eq!(first.actions.len(), 100);
    let rest = window(first.next_action.clone()).await;
    assert_eq!(rest.total, 101);
    let [last] = rest.actions.as_slice() else {
        panic!("the 101st action remains reachable: {rest:?}")
    };
    assert!(rest.next_action.is_none());
    assert!(
        !first
            .actions
            .iter()
            .any(|action| action.request == last.request)
    );
    let expected = first
        .actions
        .iter()
        .chain(&rest.actions)
        .map(|item| format!("{workspace}/{}", item.request))
        .collect();
    assert_notification_snapshot_survives_cancellation(&fixture.runs, &tool, run, expected).await;
}

/// Cancel after the first 100 requests. A new snapshot for the last page
/// would silently lose the remaining request.
async fn assert_notification_snapshot_survives_cancellation(
    runs: &RunModule,
    tool: &ToolFixture,
    run: &crate::RunId,
    mut expected: Vec<String>,
) {
    let (actor, workspace) = (&tool.principal, &tool.workspace_id);
    let (gate, release) = BlockingGate::new();
    let pause = Arc::new(NotificationPageGate(gate));
    let mut reader = runs.clone();
    reader.execution_observer = pause.clone();
    let cancel_between_pages = async {
        wait_until(|| pause.0.entered.load(Ordering::SeqCst)).await;
        runs.cancel(actor, workspace, run, &immediate(None, 1))
            .await
            .unwrap();
        release.send(()).unwrap();
    };
    let (snapshot, ()) = tokio::join!(
        reader.required_action_notifications(actor),
        cancel_between_pages
    );
    let mut ids: Vec<_> = snapshot.unwrap().into_iter().map(|item| item.id).collect();
    ids.sort_unstable();
    expected.sort_unstable();
    assert_eq!(ids, expected);
    let refreshed = reader.required_action_notifications(actor).await.unwrap();
    assert_eq!(refreshed, []);
}

struct NotificationPageGate(BlockingGate);

#[async_trait]
impl ExecutionObserver for NotificationPageGate {
    async fn before_next_notification_page(&self) {
        self.0.hold().await.unwrap();
    }
}

/// One Run whose four concurrent Invocations wait on human work: two share one
/// Account connection request and two wait for approval.
struct MixedActions {
    fixture: TestModules,
    tool: ToolFixture,
    _directory: tempfile::TempDir,
    accounts: coral_provider::account::AccountModule,
    runs: RunModule,
    run: crate::RunId,
    /// The Run's update once all three requests are visible.
    waiting: crate::RunUpdate,
    request: coral_provider::account::ConnectionRequest,
}

impl MixedActions {
    async fn new() -> Self {
        let fixture = TestModules::new(Arc::new(
            crate::engine::V8ProgramEngine::new(crate::IsolateLimits::default()).unwrap(),
        ))
        .await;
        let tool = fixture
            .user_tool("user:concurrent-actions", "Concurrent human actions")
            .await;
        let (directory, accounts) =
            configure_user_caller(&fixture, &tool, "https://upstream.example").await;
        publish_approval_provider(&fixture, &tool).await;
        fixture.require_approval(&tool).await;
        let runs = fixture
            .served(fixture.runs.clone().with_accounts(accounts.clone()))
            .await;
        let accepted = runs.start(&tool.principal, &tool.workspace_id, submission("await Promise.all([coral.providers.weather.getForecast({}), coral.providers.weather.getForecast({}), coral.providers.public.getForecast({}), coral.providers.public.getForecast({})]);"
        )).await.unwrap();
        let run = accepted.run_id().clone();
        let waiting =
            wait_for_actions(&runs, &tool.principal, &tool.workspace_id, &run, 3, 4).await;
        let request = wait_for_connection(&accounts, &tool).await;
        Self {
            fixture,
            tool,
            _directory: directory,
            accounts,
            runs,
            run,
            waiting,
            request,
        }
    }

    fn user(&self) -> &AuthenticatedPrincipal {
        &self.tool.principal
    }

    fn scope(&self) -> &coral_workspace::WorkspaceId {
        &self.tool.workspace_id
    }

    /// Activity rows once every Invocation, including the second Account
    /// waiter, shows that it requires action.
    async fn waiting_rows(&self) -> crate::RunEntries {
        tokio::time::timeout(EVENTUALLY, async {
            loop {
                let page = self
                    .runs
                    .activity_entries(
                        self.user(),
                        self.scope(),
                        &self.run,
                        &crate::RunEntryWindow::Start,
                        &crate::RunEntryLevel::Every,
                        100,
                        None,
                    )
                    .await
                    .unwrap();
                let waiting = page
                    .entries
                    .iter()
                    .filter(|entry| {
                        matches!(entry, crate::RunEntry::Invocation(row) if row.requires_action)
                    })
                    .count();
                if waiting == 4 {
                    break page;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the shared request attaches its second waiter")
    }

    /// The User connects; both Account waiters then wait for approval.
    async fn connect(&self) -> crate::RunUpdate {
        let context = change(self.tool.user.clone(), 50, '5');
        let authorization = self
            .accounts
            .start_user_authorization(
                &context,
                self.scope(),
                &self.tool.provider_id,
                ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                None,
            )
            .await
            .unwrap();
        self.accounts
            .submit_secret(
                &context,
                self.scope(),
                authorization.id,
                coral_credentials::CredentialValues::token(
                    coral_credentials::Secret::new("required-action-secret-canary".into()).unwrap(),
                ),
            )
            .await
            .unwrap();
        wait_for_actions(&self.runs, self.user(), self.scope(), &self.run, 4, 4).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn own_notifications_use_only_safe_labels_and_the_assistants_link() {
    let mixed = Box::pin(MixedActions::new()).await;
    let page = mixed
        .runs
        .required_actions(mixed.user(), None, None, 10)
        .await
        .unwrap();
    assert_eq!(page.actions.len(), mixed.waiting.required_actions().len());
    for queued in page.actions {
        let action = mixed
            .waiting
            .required_actions()
            .iter()
            .find(|action| action.request == queued.action.request)
            .unwrap();
        let (title, body) = match action.request {
            crate::RequiredActionRequest::InvocationApproval(_) => (
                "Approve tool call",
                "Public weather: public.getForecast · Concurrent human actions",
            ),
            crate::RequiredActionRequest::AccountConnection(_) => {
                ("Connect Private weather", "In Concurrent human actions")
            }
        };
        let notification = queued.notification;
        assert_eq!(notification.title, title);
        assert_eq!(notification.body, body);
        assert_eq!(notification.delay, Duration::from_secs(10));
        assert_eq!(notification.action_path, action.action_path);
        assert_eq!(
            notification.id,
            format!("{}/{}", mixed.scope(), action.request)
        );
        assert_eq!(
            notification.deadline.get(),
            queued.action.deadline_at_unix_nanos
        );
    }
}

/// The queue lists each current request once, most urgent first: two waiters
/// on one Account connection and a second Run joining it add no entries, on
/// any page, and detaching that Run leaves the request actionable.
#[tokio::test(flavor = "multi_thread")]
async fn the_queue_counts_each_shared_request_once_across_waiters_runs_and_pages() {
    let mixed = Box::pin(MixedActions::new()).await;
    let (runs, user, scope) = (&mixed.runs, mixed.user(), mixed.scope());
    let rows = mixed.waiting_rows().await;
    assert_eq!(
        rows.entries.len(),
        4,
        "both Account waiters and both approvals remain child rows"
    );
    assert!(rows.run.requires_action);
    let queue = runs.required_actions(user, None, None, 10).await.unwrap();
    assert_eq!(queue.action_count, 3, "count requests, not Runs or waiters");
    assert_eq!(queue.actions.len(), 3, "one entry per request");
    assert!(
        queue
            .actions
            .iter()
            .zip(queue.actions.iter().skip(1))
            .all(|(earlier, later)| earlier.action.deadline_at_unix_nanos
                <= later.action.deadline_at_unix_nanos),
        "most urgent first"
    );
    assert!(queue.actions.iter().all(|queued| {
        queued.run.id == mixed.run && queued.run.workspace_label == "Concurrent human actions"
    }));
    let connection = |page: crate::RequiredActions| {
        let mut connections = page.actions.into_iter().filter(|queued| {
            matches!(
                queued.action.request,
                crate::RequiredActionRequest::AccountConnection(_)
            )
        });
        let shared = connections.next().unwrap();
        assert!(connections.next().is_none(), "only one shared connection");
        shared
    };
    let original = connection(queue).notification;

    let second = runs
        .start(
            user,
            scope,
            RunSubmission::new(
                ProgramSource::parse(WAIT_FOR_ACCOUNT).unwrap(),
                RunTimeout::from_millis(30_000).unwrap(),
            ),
        )
        .await
        .unwrap();
    wait_for_actions(runs, user, scope, second.run_id(), 1, 1).await;
    mixed
        .fixture
        .providers
        .rename_provider(
            &change(mixed.tool.user.clone(), 50, '5'),
            scope,
            &mixed.tool.provider_id,
            &IfMatch::any(),
            coral_provider::ProviderDisplayName::parse("Forecasts").unwrap(),
        )
        .await
        .unwrap()
        .skip_search();
    let changed = connection(runs.required_actions(user, None, None, 10).await.unwrap());
    assert_eq!(changed.run.id, *second.run_id());
    assert_eq!(changed.notification.id, original.id);
    assert_eq!(changed.notification.action_path, original.action_path);
    assert_eq!(changed.notification.title, "Connect Forecasts");
    assert!(changed.notification.deadline < original.deadline);
    let bounded = runs.required_actions(user, None, None, 1).await.unwrap();
    assert_eq!(bounded.actions.len(), 1);
    assert!(bounded.next.is_some());
    assert_eq!(
        bounded.action_count, 3,
        "the shared connection counts once across Runs and pages"
    );
    for workspace in [None, Some(scope)] {
        let counts = runs.required_action_counts(user, workspace).await.unwrap();
        assert_eq!((counts.approvals, counts.connections), (2, 1));
    }
    runs.cancel(user, scope, second.run_id(), &immediate(None, 1))
        .await
        .unwrap();
    for workspace in [None, Some(scope)] {
        assert_eq!(
            runs.required_action_counts(user, workspace)
                .await
                .unwrap()
                .total(),
            3,
            "detaching one Run leaves the shared request actionable"
        );
    }
}

/// A Workspace's count starts from its pending Invocations, not from every
/// Invocation it ever ran, and leaves the state out of its binds. A bound state
/// would make `SQLite` prepare the statement again on every execution.
#[tokio::test(flavor = "multi_thread")]
async fn a_workspace_count_reads_only_pending_invocations_on_sqlite() {
    let mixed = Box::pin(MixedActions::new()).await;
    if mixed.fixture.database.system() != coral_db::DatabaseSystem::Sqlite {
        return;
    }
    let mut tx = mixed.fixture.database.begin_read_snapshot().await.unwrap();
    let authority = mixed
        .fixture
        .workspaces
        .action_history_authority_in_transaction(&mut tx, mixed.user(), Some(mixed.scope()))
        .await
        .unwrap();
    let (sql, values) = crate::required_actions_repository::distinct_requests(&authority, 0)
        .build(sea_query::SqliteQueryBuilder);
    assert!(!sql.contains(r#""i"."state" = ?"#), "{sql}");
    let plan: Vec<(i64, i64, i64, String)> = tx
        .fetch_all_sql(&format!("EXPLAIN QUERY PLAN {sql}"), values)
        .await
        .unwrap();
    let invocations: Vec<&str> = plan
        .iter()
        .map(|(.., detail)| detail.as_str())
        .filter(|detail| detail.contains(" i "))
        .collect();
    assert_eq!(invocations.len(), 2, "one read per kind: {plan:?}");
    assert!(
        invocations
            .iter()
            .all(|detail| detail.contains("idx_tool_invocations_pending")),
        "{plan:?}"
    );
}

/// A wait returns when what names an entry changes, as a renamed Provider
/// does, though the request itself stays the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_wait_returns_when_the_waiting_tools_provider_is_renamed() {
    let mut fixture = TestModules::new(Arc::new(
        crate::engine::V8ProgramEngine::new(crate::IsolateLimits::default()).unwrap(),
    ))
    .await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:renamed-provider", "Rename while waiting")
        .await;
    fixture.require_approval(&tool).await;
    let (user, scope) = (&tool.principal, &tool.workspace_id);
    let runs = fixture.runs.clone();
    let accepted = runs
        .start(user, scope, submission(WAIT_FOR_ACCOUNT))
        .await
        .unwrap();
    let waiting = wait_for_actions(&runs, user, scope, accepted.run_id(), 1, 1).await;
    let [before] = waiting.required_actions() else {
        panic!("one action: {waiting:?}")
    };
    let before = before.clone();
    let observation = RunObservation::immediate(Some(waiting.next_cursor().clone()), 1)
        .unwrap()
        .with_wait(Duration::from_secs(20))
        .unwrap();
    let wait = tokio::spawn({
        let (runs, user, scope, run) = (
            runs.clone(),
            user.clone(),
            scope.clone(),
            accepted.run_id().clone(),
        );
        async move { runs.observe(&user, &scope, &run, &observation).await }
    });
    let _renamed = fixture
        .providers
        .rename_provider(
            &change(tool.user.clone(), 50, '5'),
            scope,
            &tool.provider_id,
            &IfMatch::any(),
            coral_provider::ProviderDisplayName::parse("Forecasts").unwrap(),
        )
        .await
        .unwrap();
    let woken = tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .expect("the rename ends the wait before its 20 s")
        .unwrap()
        .unwrap();
    let [after] = woken.required_actions() else {
        panic!("one action: {woken:?}")
    };
    assert_eq!(after.request, before.request, "the same request waits");
    assert_eq!(after.provider_label.as_deref(), Some("Forecasts"));
}

/// One connection request that calls to different Tools wait on names no
/// Tool, but still names its Provider.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_request_shared_by_different_tools_names_no_tool() {
    let fixture = TestModules::new(Arc::new(
        crate::engine::V8ProgramEngine::new(crate::IsolateLimits::default()).unwrap(),
    ))
    .await;
    let tool = fixture
        .user_tool("user:mixed-tools", "Calls to two Tools")
        .await;
    let (_directory, accounts) = configure_user_caller_paths(
        &fixture,
        &tool,
        "https://upstream.example",
        serde_json::json!({
            "/forecast": {"get": {"operationId": "getForecast", "responses": {"200": {"description": "Forecast"}}}},
            "/alerts": {"get": {"operationId": "getAlerts", "responses": {"200": {"description": "Alerts"}}}}
        }),
    )
    .await;
    let runs = fixture
        .served(fixture.runs.clone().with_accounts(accounts))
        .await;
    let (user, scope) = (&tool.principal, &tool.workspace_id);
    let accepted = runs
        .start(user, scope, submission(
            "await Promise.all([coral.providers.weather.getForecast({}), coral.providers.weather.getAlerts({})]);",
        ))
        .await
        .unwrap();
    wait_for_actions(&runs, user, scope, accepted.run_id(), 1, 2).await;
    // The second call joins the request after it starts, so read until both wait on it.
    let action = tokio::time::timeout(EVENTUALLY, async {
        loop {
            let update = runs
                .observe(user, scope, accepted.run_id(), &immediate(None, 1))
                .await
                .unwrap();
            if let [action] = update.required_actions()
                && action.call_path.is_none()
            {
                return action.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the shared request names no Tool once both calls wait on it");
    assert!(matches!(
        action.request,
        crate::RequiredActionRequest::AccountConnection(_)
    ));
    assert_eq!(action.provider_label.as_deref(), Some("Private weather"));
}

/// Each action names its exact request, the invoking User and its own page,
/// and is the same on every Event page. Waiting adds no Run Events.
#[tokio::test(flavor = "multi_thread")]
async fn required_actions_name_their_request_and_ignore_event_paging() {
    let mixed = Box::pin(MixedActions::new()).await;
    let (runs, user, scope, waiting) = (&mixed.runs, mixed.user(), mixed.scope(), &mixed.waiting);
    let connection_actions = waiting
        .required_actions()
        .iter()
        .filter(|action| {
            matches!(
                action.request,
                crate::RequiredActionRequest::AccountConnection(_)
            )
        })
        .collect::<Vec<_>>();
    let [connection_action] = connection_actions.as_slice() else {
        panic!("one shared Account connection action")
    };
    assert_eq!(
        connection_action.request,
        crate::RequiredActionRequest::AccountConnection(mixed.request.id)
    );
    assert_eq!(
        connection_action.deadline_at_unix_nanos,
        mixed.request.expires_at.get()
    );
    assert_eq!(
        connection_action.call_path.as_deref(),
        Some("coral.providers.weather.getForecast"),
        "a shared connection request of one Tool names it"
    );
    for action in waiting.required_actions() {
        assert_eq!(action.required_actor, crate::RequiredActor::InvokingUser);
        let (path, tool, provider) = match &action.request {
            crate::RequiredActionRequest::InvocationApproval(id) => (
                format!("/workspaces/{scope}/approvals/{id}"),
                "coral.providers.public.getForecast",
                "Public weather",
            ),
            crate::RequiredActionRequest::AccountConnection(_) => (
                format!("/workspaces/{scope}/accounts/{}", mixed.request.provider_id),
                "coral.providers.weather.getForecast",
                "Private weather",
            ),
        };
        assert_eq!(
            action.action_path, path,
            "an approval links its review, a connection the account page"
        );
        assert_eq!(action.call_path.as_deref(), Some(tool), "{action:?}");
        assert_eq!(
            action.provider_label.as_deref(),
            Some(provider),
            "{action:?}"
        );
    }
    let replay = runs
        .observe(user, scope, &mixed.run, &immediate(None, 1))
        .await
        .unwrap();
    assert_eq!(
        replay.required_actions(),
        waiting.required_actions(),
        "actions are independent of Event paging"
    );
    assert_eq!(
        replay.event_prefix(0).required_actions(),
        waiting.required_actions()
    );
    assert_eq!(waiting.events(), []);
    let kinds = retained_events(runs, user, scope, &mixed.run)
        .await
        .iter()
        .map(|event| match event.kind() {
            RunEventKind::Started => "started",
            RunEventKind::InvocationStarted { .. } => "invocation",
            _ => "other",
        })
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        [
            "started",
            "invocation",
            "invocation",
            "invocation",
            "invocation"
        ],
        "waiting for humans adds no Run Event"
    );
}

/// Neither another designated Owner nor an Agent in the Workspace sees another
/// User's actions or their Run.
#[tokio::test(flavor = "multi_thread")]
async fn human_actions_are_concealed_from_owners_and_agents() {
    let mixed = Box::pin(MixedActions::new()).await;
    let (runs, scope) = (&mixed.runs, mixed.scope());
    let other_owner = AuthenticatedPrincipal::user(
        mixed
            .fixture
            .workspace_user(
                scope,
                &mixed.tool.user,
                "user:action-outsider",
                WorkspaceRole::Owner,
            )
            .await,
    );
    let agent = registered_agent(&mixed.fixture.workspaces, mixed.user(), scope).await;
    assert_eq!(
        runs.required_actions(&other_owner, None, None, 10)
            .await
            .unwrap()
            .action_count,
        0,
        "ownership never exposes another User's actions"
    );
    for workspace in [None, Some(scope)] {
        assert_eq!(
            runs.required_action_counts(&other_owner, workspace)
                .await
                .unwrap()
                .total(),
            0
        );
    }
    let denied = runs.required_action_counts(&agent, None).await;
    assert!(
        matches!(
            denied,
            Err(Error::Workspace(coral_workspace::Error::PermissionDenied(
                _
            )))
        ),
        "Agent callers cannot read human counts: {denied:?}"
    );
    for outsider in [&other_owner, &agent] {
        assert_run_concealed(runs, outsider, scope, &mixed.run).await;
        assert_run_concealed(
            runs,
            outsider,
            scope,
            &crate::RunId::parse("00000000-0000-0000-0000-000000000001").unwrap(),
        )
        .await;
        assert!(matches!(
            runs.observe(
                outsider,
                scope,
                &mixed.run,
                &immediate(Some(mixed.waiting.next_cursor().clone()), 1)
            )
            .await,
            Err(Error::RunNotFound)
        ));
    }
}

/// Connecting hands both Account waiters to their approvals. The handoff adds
/// no Run Event and exposes no credential.
#[tokio::test(flavor = "multi_thread")]
async fn connecting_hands_waiting_invocations_to_approval_without_a_run_event() {
    let mixed = Box::pin(MixedActions::new()).await;
    let (runs, user, scope) = (&mixed.runs, mixed.user(), mixed.scope());
    let before = retained_events(runs, user, scope, &mixed.run).await;
    let handoff = mixed.connect().await;
    assert!(handoff.required_actions().iter().all(|action| matches!(
        action.request,
        crate::RequiredActionRequest::InvocationApproval(_)
    )));
    assert_eq!(
        retained_events(runs, user, scope, &mixed.run).await,
        before,
        "Account-to-approval handoff creates no Run Event"
    );
    assert_ne!(handoff.next_cursor(), mixed.waiting.next_cursor());
    assert!(!format!("{handoff:?}").contains("canary"));
    assert_eq!(
        mixed
            .accounts
            .list_connection_requests(&change(mixed.tool.user.clone(), 50, '5'), scope)
            .await
            .unwrap(),
        vec![],
        "the connected request is no longer pending"
    );
}

/// Cancellation clears every action, but each Invocation keeps the requests it
/// waited on, and the Run detail stays bound to the original connection.
#[tokio::test(flavor = "multi_thread")]
async fn cancellation_clears_actions_but_keeps_each_invocations_requests() {
    let mixed = Box::pin(MixedActions::new()).await;
    let (runs, user, scope) = (&mixed.runs, mixed.user(), mixed.scope());
    let rows = mixed.waiting_rows().await;
    mixed.connect().await;
    let terminal = runs
        .cancel(
            user,
            scope,
            &mixed.run,
            &immediate(Some(mixed.waiting.next_cursor().clone()), 1),
        )
        .await
        .unwrap();
    assert_eq!(terminal.state(), RunState::Canceled);
    assert_eq!(terminal.required_actions(), []);
    let ended = runs
        .activity_entries(
            user,
            scope,
            &mixed.run,
            &crate::RunEntryWindow::Start,
            &crate::RunEntryLevel::Every,
            100,
            None,
        )
        .await
        .unwrap();
    assert!(!ended.run.requires_action);
    assert!(
        ended
            .entries
            .iter()
            .all(|entry| !matches!(entry, crate::RunEntry::Invocation(row) if row.requires_action))
    );
    let detail = runs
        .inspect_run(
            user,
            scope,
            &mixed.run,
            &crate::RunInspection {
                event_limit: 100,
                account_connection: Some(mixed.request.id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        detail.account_connection,
        Some(mixed.request.id),
        "the connected selection stays bound to the original request after detachment"
    );
    assert!(detail.events.iter().any(|event| matches!(event.kind(), RunEventKind::CancellationRequested { principal } if principal == user.principal())));
    assert!(matches!(
        detail.terminal,
        Some(RunTerminalOutcome::Canceled)
    ));
    let mut retained_connections = 0;
    for entry in rows.entries {
        let crate::RunEntry::Invocation(row) = entry else {
            panic!("tool row")
        };
        let exact = runs.inspect_invocation(user, scope, &row.id).await.unwrap();
        assert!(!exact.summary.requires_action);
        if exact
            .requests
            .contains(&crate::RequiredActionRequest::AccountConnection(
                mixed.request.id,
            ))
        {
            retained_connections += 1;
        }
    }
    assert_eq!(
        retained_connections, 2,
        "both Account waiters keep their connection reference"
    );
    assert_eq!(
        mixed
            .accounts
            .get_connection_request(
                &change(mixed.tool.user.clone(), 50, '5'),
                scope,
                mixed.request.id
            )
            .await
            .unwrap()
            .state,
        coral_provider::account::ConnectionState::Connected
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one observation scenario proves Agent summaries, Owner visibility, and mid-wait authority loss"
)]
async fn required_actions_disclose_owner_work_to_agents_without_granting_approval_access() {
    let mut fixture = TestModules::new(v8_engine()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:agent-owner", "Agent required actions")
        .await;
    fixture.require_approval(&tool).await;
    let agent = registered_agent(&fixture.workspaces, &tool.principal, &tool.workspace_id).await;
    let accepted = fixture
        .runs
        .start(&agent, &tool.workspace_id, submission(INVOKE_WEATHER))
        .await
        .unwrap();
    wait_for_actions(
        &fixture.runs,
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
        1,
        1,
    )
    .await;
    let waiting = fixture
        .runs
        .observe(
            &agent,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(None, 100),
        )
        .await
        .unwrap();
    let [action] = waiting.required_actions() else {
        panic!("one Agent approval action")
    };
    assert_eq!(action.required_actor, crate::RequiredActor::WorkspaceOwner);
    let crate::RequiredActionRequest::InvocationApproval(id) = &action.request else {
        panic!("Agents never receive Account connection actions")
    };
    let denied = fixture.runs.required_actions(&agent, None, None, 10).await;
    assert!(
        matches!(
            denied,
            Err(Error::Workspace(coral_workspace::Error::PermissionDenied(
                _
            )))
        ),
        "{denied:?}"
    );
    let queue = fixture
        .runs
        .required_actions(&tool.principal, None, None, 10)
        .await
        .unwrap();
    assert_eq!(queue.actions.len(), 1);
    assert_eq!(queue.action_count, 1);
    assert_eq!(
        fixture
            .runs
            .required_action_counts(&tool.principal, Some(&tool.workspace_id))
            .await
            .unwrap()
            .total(),
        1
    );
    let [queued] = queue.actions.as_slice() else {
        panic!("one Agent approval")
    };
    assert_eq!(queued.run.id, *accepted.run_id());
    assert_eq!(queued.run.agent_label.as_deref(), Some("Worker"));
    assert_eq!(queued.notification.title, "Worker needs approval");
    assert_eq!(
        queued.notification.body,
        "Weather: weather.getForecast · Agent required actions"
    );
    assert_eq!(queued.notification.delay, Duration::ZERO);
    assert_eq!(queued.notification.action_path, action.action_path);
    assert_eq!(
        queued.action.request,
        crate::RequiredActionRequest::InvocationApproval(id.clone())
    );
    let approvals = fixture.approvals();
    assert!(matches!(
        approvals.get(&agent, &tool.workspace_id, id).await,
        Err(Error::ApprovalNotFound)
    ));
    assert!(matches!(
        approvals
            .decide(
                &agent,
                &tool.workspace_id,
                id,
                ApprovalDecision::Approve,
                None,
                &TraceId::parse(&"a".repeat(32)).unwrap()
            )
            .await,
        Err(Error::ApprovalNotFound)
    ));
    let second_owner = fixture
        .workspace_user(
            &tool.workspace_id,
            &tool.user,
            "user:second-owner",
            WorkspaceRole::Owner,
        )
        .await;
    for owner in [
        &tool.principal,
        &AuthenticatedPrincipal::user(second_owner.clone()),
    ] {
        let page = fixture
            .runs
            .required_actions(owner, None, None, 10)
            .await
            .unwrap();
        assert_eq!(
            page.actions.first().unwrap().notification,
            queued.notification
        );
        let update = fixture
            .runs
            .observe(
                owner,
                &tool.workspace_id,
                accepted.run_id(),
                &immediate(None, 100),
            )
            .await
            .unwrap();
        assert_eq!(
            update, waiting,
            "every designated Owner sees the same safe snapshot"
        );
    }
    let observation = immediate(Some(waiting.next_cursor().clone()), 100)
        .with_wait(Duration::from_secs(2))
        .unwrap();
    let observing = fixture.runs.observe(
        &tool.principal,
        &tool.workspace_id,
        accepted.run_id(),
        &observation,
    );
    tokio::pin!(observing);
    tokio::time::timeout(Duration::from_millis(20), &mut observing)
        .await
        .expect_err("unchanged snapshot waits");
    fixture
        .workspaces
        .set_membership(
            &change(second_owner, 50, '5'),
            &tool.workspace_id,
            &tool.user,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            tokio::time::timeout(Duration::from_secs(1), observing)
                .await
                .unwrap(),
            Err(Error::RunNotFound)
        ),
        "a cursor does not cache Owner authority"
    );
    assert_eq!(
        fixture
            .runs
            .required_action_counts(&tool.principal, None)
            .await
            .unwrap()
            .total(),
        0
    );
    assert!(
        fixture
            .runs
            .required_actions(&tool.principal, None, None, 10)
            .await
            .unwrap()
            .actions
            .is_empty()
    );
    let terminal = fixture
        .runs
        .cancel(
            &agent,
            &tool.workspace_id,
            accepted.run_id(),
            &immediate(Some(waiting.next_cursor().clone()), 100),
        )
        .await
        .unwrap();
    assert_eq!(terminal.state(), RunState::Canceled);
    assert_eq!(terminal.required_actions(), []);
}

/// The one pending approval of `update`.
fn pending_approval(update: &crate::RunUpdate) -> crate::approval::ApprovalId {
    let [action] = update.required_actions() else {
        panic!("one pending approval")
    };
    let crate::RequiredActionRequest::InvocationApproval(id) = &action.request else {
        panic!("the fixture Tool asks for approval")
    };
    id.clone()
}

/// The rows of `notification_recipients`: request, User, stamp and the
/// invoking Principal's kind.
async fn notification_recipients(
    database: &coral_db::Database,
    now: i64,
) -> Vec<(String, String, coral_db::UnixNanos, String)> {
    use crate::history_repository::{
        notification_recipient_column as column, notification_recipients,
    };
    use coral_db::col;

    let rows: Vec<(String, String, String, coral_db::UnixNanos, String)> = database
        .fetch_all(
            Query::select()
                .from_subquery(
                    notification_recipients(coral_db::UnixNanos::new(now)),
                    Alias::new("q"),
                )
                .expr(col("q", column::KIND))
                .expr(col("q", column::REQUEST))
                .expr(col("q", column::USER))
                .expr(col("q", column::STAMP))
                .expr(col("q", column::PRINCIPAL))
                .order_by(Alias::new(column::USER), sea_query::Order::Asc)
                .order_by(Alias::new(column::KIND), sea_query::Order::Asc)
                .order_by(Alias::new(column::REQUEST), sea_query::Order::Asc)
                .to_owned(),
        )
        .await
        .unwrap();
    rows.into_iter()
        .map(|(kind, request, user, stamp, principal)| {
            (format!("{kind}/{request}"), user, stamp, principal)
        })
        .collect()
}

/// Web Push holds a User's own request and tells only that User. A second row
/// for a shared connection request, or a changed identity when another Run or
/// a new label shows beside it, would notify the User twice.
#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one journey of a shared request across two Runs"
)]
async fn a_users_own_requests_name_that_user_once_each_with_the_hold() {
    let mixed = Box::pin(MixedActions::new()).await;
    let (runs, user, scope) = (&mixed.runs, mixed.user(), mixed.scope());
    let invoker = mixed.tool.user.user_id();
    mixed
        .fixture
        .workspace_user(
            scope,
            &mixed.tool.user,
            "user:other-owner",
            WorkspaceRole::Owner,
        )
        .await;
    let now = mixed.fixture.clock.now_unix_nanos();
    let recipients = async || notification_recipients(&mixed.fixture.database, now).await;
    let queued = async || {
        let mut queue = runs
            .required_actions(user, None, None, 10)
            .await
            .unwrap()
            .actions;
        queue.sort_by_key(|queued| queued.action.request.to_string());
        queue
    };
    let rechecked = async |who: &coral_workspace::UserId, queue: &[crate::QueuedAction]| {
        let mut tx = mixed.fixture.database.begin_read_snapshot().await.unwrap();
        let mut found = Vec::new();
        for queued in queue {
            found.push(
                crate::RequiredActionNotification::current_in_transaction(
                    &mut tx,
                    who,
                    scope,
                    &queued.action.request,
                    coral_db::UnixNanos::new(now),
                )
                .await
                .unwrap(),
            );
        }
        tx.commit().await.unwrap();
        found
    };
    let sent = |queue: &[crate::QueuedAction]| {
        queue
            .iter()
            .map(|queued| Some(queued.notification.clone()))
            .collect::<Vec<_>>()
    };

    let queue = queued().await;
    let expected: Vec<_> = queue
        .iter()
        .map(|queued| {
            (
                queued.action.request.to_string(),
                invoker.as_str().to_owned(),
                coral_db::UnixNanos::new(0),
                "user".to_owned(),
            )
        })
        .collect();
    assert_eq!(expected.len(), 3);
    assert_eq!(
        recipients().await,
        expected,
        "only the invoking User, and the shared connection once"
    );
    assert_eq!(
        rechecked(invoker, &queue).await,
        sent(&queue),
        "the send says what Reef shows"
    );

    let second = runs
        .start(
            user,
            scope,
            RunSubmission::new(
                ProgramSource::parse(WAIT_FOR_ACCOUNT).unwrap(),
                RunTimeout::from_millis(30_000).unwrap(),
            ),
        )
        .await
        .unwrap();
    wait_for_actions(runs, user, scope, second.run_id(), 1, 1).await;
    assert_eq!(
        recipients().await,
        expected,
        "another waiting Run adds no recipient"
    );
    let changed = queued().await;
    assert_eq!(
        rechecked(invoker, &changed).await,
        sent(&changed),
        "the Run with the first deadline dates the send"
    );

    let other = coral_workspace::UserId::parse("user:other-owner").unwrap();
    assert_eq!(
        rechecked(&other, &changed).await,
        [None, None, None],
        "another Owner cannot act on a User's request"
    );

    for run in [&mixed.run, second.run_id()] {
        runs.cancel(user, scope, run, &immediate(None, 1))
            .await
            .unwrap();
    }
    assert_eq!(recipients().await, [], "an ended Run asks for nothing");
    assert_eq!(rechecked(invoker, &changed).await, [None, None, None]);
}

/// Web Push reads its recipients here. A Member, or an Owner's own request,
/// in the result would send an approval to someone who cannot decide it.
#[tokio::test]
async fn an_agents_approval_names_each_current_owner_with_no_hold() {
    let mut fixture = TestModules::new(v8_engine()).await;
    fixture.serve().await;
    let tool = fixture
        .user_tool("user:push-owner", "Agent approval recipients")
        .await;
    let scope = &tool.workspace_id;
    fixture.require_approval(&tool).await;
    let agent = registered_agent(&fixture.workspaces, &tool.principal, scope).await;
    let second = fixture
        .workspace_user(scope, &tool.user, "user:push-second", WorkspaceRole::Owner)
        .await;
    let member = fixture
        .workspace_user(scope, &tool.user, "user:push-member", WorkspaceRole::Member)
        .await;

    let own = fixture
        .runs
        .start(&tool.principal, scope, submission(INVOKE_WEATHER))
        .await
        .unwrap();
    let own = pending_approval(
        &wait_for_actions(&fixture.runs, &tool.principal, scope, own.run_id(), 1, 1).await,
    );
    assert_eq!(
        notification_recipients(&fixture.database, fixture.clock.now_unix_nanos()).await,
        [(
            format!("approval/{own}"),
            tool.user.user_id().as_str().to_owned(),
            coral_db::UnixNanos::new(0),
            "user".to_owned(),
        )],
        "an Owner's own request is not an Agent's: no other Owner is told"
    );

    let asked = fixture
        .runs
        .start(&agent, scope, submission(INVOKE_WEATHER))
        .await
        .unwrap();
    let approval = pending_approval(
        &wait_for_actions(&fixture.runs, &tool.principal, scope, asked.run_id(), 1, 1).await,
    );
    let owners = async || {
        notification_recipients(&fixture.database, fixture.clock.now_unix_nanos())
            .await
            .into_iter()
            .filter(|(_, _, _, principal)| principal == "agent")
            .map(|(request, user, stamp, _)| {
                assert_eq!(request, format!("approval/{approval}"));
                (user, stamp)
            })
            .collect::<Vec<_>>()
    };
    let users = |rows: &[(String, coral_db::UnixNanos)]| {
        rows.iter()
            .map(|(user, _)| user.clone())
            .collect::<Vec<_>>()
    };
    let (first, other) = (tool.user.user_id().as_str(), second.user_id().as_str());
    let both = owners().await;
    assert_eq!(users(&both), [first, other], "each Owner once, no Member");

    let now = coral_db::UnixNanos::new(fixture.clock.now_unix_nanos());
    let mut tx = fixture.database.begin_read_snapshot().await.unwrap();
    for (user, id, title) in [
        (&tool.user, &approval, Some("Worker needs approval")),
        (&second, &approval, Some("Worker needs approval")),
        (&member, &approval, None),
        (&tool.user, &own, Some("Approve tool call")),
        (&second, &own, None),
        (&member, &own, None),
    ] {
        let found = crate::RequiredActionNotification::current_in_transaction(
            &mut tx,
            user.user_id(),
            scope,
            &crate::RequiredActionRequest::InvocationApproval(id.clone()),
            now,
        )
        .await
        .unwrap();
        assert_eq!(found.map(|found| found.title).as_deref(), title);
    }
    tx.commit().await.unwrap();

    let set_role = async |role, at| {
        fixture
            .workspaces
            .set_membership(&change(tool.user.clone(), at, '6'), scope, &second, role)
            .await
            .unwrap();
    };
    set_role(WorkspaceRole::Member, 60).await;
    assert_eq!(users(&owners().await), [first], "a demoted Owner leaves");
    set_role(WorkspaceRole::Owner, 70).await;
    let again = owners().await;
    assert_eq!(users(&again), [first, other]);
    let ([kept, old], [same, new]) = (both.as_slice(), again.as_slice()) else {
        panic!("two Owners before and after")
    };
    assert_eq!(same, kept, "an unchanged Membership keeps its stamp");
    assert_ne!(new.1, old.1, "a new Membership is a new recipient");
}

/// Publishes `public.getForecast` as POST, so it needs approval by default.
pub(super) async fn publish_approval_provider(fixture: &TestModules, tool: &ToolFixture) {
    let context = change(tool.user.clone(), 40, '4');
    let setup = fixture.providers.prepare_openapi_fixture(&context, &tool.workspace_id,
        OpenApiDocument::parse(r#"{"openapi":"3.1.0","info":{"title":"Public weather","version":"1"},"servers":[{"url":"https://upstream.example"}],"paths":{"/forecast":{"post":{"operationId":"getForecast","responses":{"200":{"description":"Forecast"}}}}}}"#).unwrap(),
    ).await.unwrap();
    fixture
        .providers
        .publish_workspace_provider(
            &context,
            WorkspaceProviderPublicationRequest::new(
                ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                tool.workspace_id.clone(),
                setup.id().clone(),
                ProviderNamespace::parse("public").unwrap(),
                CredentialRoute::None,
            ),
        )
        .await
        .unwrap()
        .skip_search()
        .published_provider()
        .expect("public Provider");
}

async fn retained_activity(
    database: &coral_db::Database,
    workspace: &coral_workspace::WorkspaceId,
    run: &crate::RunId,
) -> i64 {
    let mut tx = database.begin().await.unwrap();
    let time = crate::retention::hold_in_transaction(&mut tx, workspace, run)
        .await
        .unwrap()
        .unwrap()
        .last_activity_at_unix_nanos();
    tx.commit().await.unwrap();
    time
}

#[tokio::test(flavor = "multi_thread")]
async fn the_queue_lists_each_request_most_urgent_first_across_runs() {
    let mut fixture = TestModules::new(v8_engine()).await;
    fixture.serve().await;
    let tool = fixture.user_tool("user:queue-order", "Queue order").await;
    fixture.require_approval(&tool).await;
    let (user, workspace) = (&tool.principal, &tool.workspace_id);
    let mut runs = Vec::new();
    for timeout in [60_000, 10_000, 30_000_u64] {
        let accepted = fixture
            .runs
            .start(
                user,
                workspace,
                RunSubmission::new(
                    ProgramSource::parse(INVOKE_WEATHER).unwrap(),
                    RunTimeout::from_millis(timeout).unwrap(),
                ),
            )
            .await
            .unwrap();
        wait_for_actions(&fixture.runs, user, workspace, accepted.run_id(), 1, 1).await;
        runs.push((timeout, accepted.run_id().clone()));
    }
    runs.sort_by_key(|(timeout, _)| *timeout);
    let by_deadline = runs.into_iter().map(|(_, run)| run).collect::<Vec<_>>();
    let first = fixture
        .runs
        .required_actions(user, None, None, 2)
        .await
        .unwrap();
    assert_eq!(first.action_count, 3);
    let rest = fixture
        .runs
        .required_actions(user, None, first.next.as_ref(), 2)
        .await
        .unwrap();
    assert!(rest.next.is_none());
    let order = first
        .actions
        .iter()
        .chain(&rest.actions)
        .map(|queued| queued.run.id.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        order, by_deadline,
        "the shortest deadline comes first, whatever the Run identity"
    );
    let cursor = first.next.unwrap();
    assert_eq!(
        crate::QueueCursor::parse(&cursor.to_string()).unwrap(),
        cursor
    );
}

/// A Run summary without its duration, which is the time of its read.
fn undated(run: &crate::RunSummary) -> String {
    format!(
        "{:?}",
        crate::RunSummary {
            duration: 0,
            ..run.clone()
        }
    )
}

/// An Invocation summary without its duration, which is the time of its read.
fn undated_invocation(call: &crate::InvocationSummary) -> String {
    format!(
        "{:?}",
        crate::InvocationSummary {
            duration: 0,
            ..call.clone()
        }
    )
}

/// A read of many rows.
#[derive(Debug, Clone, Copy)]
enum PageRead {
    /// The Approval Requests of one Run.
    RunApprovals,
    /// The Required Actions that wait on a person, across Runs.
    RequiredActions,
    /// The Tool calls among one Run's Activity entries.
    ActivityEntries,
    /// The settled Approval Requests.
    SettledApprovals,
}

/// The rows one [`PageRead`] returned.
enum PageRows {
    Requests(Vec<crate::approval::ApprovalRequest>),
    Actions(Vec<crate::QueuedAction>),
    Calls(Vec<crate::InvocationSummary>),
    Settled(Vec<crate::SettledApproval>),
}

impl PageRows {
    fn len(&self) -> usize {
        match self {
            Self::Requests(rows) => rows.len(),
            Self::Actions(rows) => rows.len(),
            Self::Calls(rows) => rows.len(),
            Self::Settled(rows) => rows.len(),
        }
    }
}

/// Runs whose every [`PageRead`] has a short page and a long one.
struct ManyRows {
    fixture: TestModules,
    tool: ToolFixture,
    approvals: crate::approval::ApprovalModule,
    /// A Run with [`Self::SHORT`] Approval Requests: one declined, the rest
    /// pending.
    short: crate::RunId,
    /// A Run with [`Self::LONG`] Approval Requests: one declined, the rest
    /// pending.
    long: crate::RunId,
}

impl ManyRows {
    const SHORT: usize = 2;
    const LONG: usize = 12;

    /// Starts the two Runs, and a third whose [`Self::LONG`] requests the
    /// User declines, so that [`Self::LONG`] requests wait and more are
    /// settled.
    async fn new() -> Self {
        let mut fixture = TestModules::new(Arc::new(
            crate::engine::V8ProgramEngine::new(crate::IsolateLimits::default()).unwrap(),
        ))
        .await;
        fixture.serve().await;
        let tool = fixture.user_tool("user:page-reads", "Page reads").await;
        publish_approval_provider(&fixture, &tool).await;
        let approvals = fixture.approvals();
        let (actor, workspace) = (&tool.principal, &tool.workspace_id);
        // Each call waits for its own approval.
        let waiting = async |calls: usize| {
            let source = format!(
                "await Promise.allSettled(Array.from({{length: {calls}}}, () => coral.providers.public.getForecast({{}})));"
            );
            let accepted = fixture.runs.start(actor, workspace, submission(&source));
            let run = accepted.await.unwrap().run_id().clone();
            let requests = async || {
                approvals
                    .list_for_run(actor, workspace, &run)
                    .await
                    .unwrap()
            };
            wait_until_async(async || requests().await.len() == calls).await;
            let requests = requests().await;
            (run, requests)
        };
        let (short, short_requests) = waiting(Self::SHORT).await;
        let (long, long_requests) = waiting(Self::LONG).await;
        let (_, declined_requests) = waiting(Self::LONG).await;
        let declined = declined_requests
            .iter()
            .chain(short_requests.first())
            .chain(long_requests.first());
        for request in declined {
            approvals
                .decide(
                    actor,
                    workspace,
                    &request.id,
                    ApprovalDecision::Decline,
                    None,
                    &TraceId::parse(&"d".repeat(32)).unwrap(),
                )
                .await
                .unwrap();
        }
        Self {
            fixture,
            tool,
            approvals,
            short,
            long,
        }
    }

    /// Reads the long page of `read`, or the short one.
    async fn read(
        &self,
        tx: &mut coral_db::Transaction<'_>,
        authority: &coral_workspace::HistoryAuthority,
        read: PageRead,
        long: bool,
    ) -> PageRows {
        let (actor, workspace) = (&self.tool.principal, &self.tool.workspace_id);
        let limit = u16::try_from(if long { Self::LONG } else { Self::SHORT }).unwrap();
        match read {
            PageRead::RunApprovals => {
                let run = if long { &self.long } else { &self.short };
                let requests = self
                    .approvals
                    .list_for_run_in_transaction(tx, actor, workspace, run);
                PageRows::Requests(requests.await.unwrap())
            }
            PageRead::RequiredActions => {
                let page = self
                    .fixture
                    .runs
                    .required_actions_in_transaction(tx, authority, None, None, limit);
                PageRows::Actions(page.await.unwrap().actions)
            }
            PageRead::ActivityEntries => {
                let page = self.fixture.runs.activity_entries_in_transaction(
                    tx,
                    actor,
                    workspace,
                    &self.long,
                    &crate::RunEntryWindow::Start,
                    &crate::RunEntryLevel::Every,
                    limit,
                    None,
                );
                let calls = page.await.unwrap().entries.into_iter();
                PageRows::Calls(
                    calls
                        .filter_map(|entry| match entry {
                            crate::RunEntry::Invocation(call) => Some(*call),
                            crate::RunEntry::Event { .. } => None,
                        })
                        .collect(),
                )
            }
            PageRead::SettledApprovals => {
                let page = self
                    .fixture
                    .runs
                    .settled_approvals_in_transaction(tx, actor, authority, None, limit);
                PageRows::Settled(page.await.unwrap().approvals)
            }
        }
    }

    /// Asserts that each of `rows` is what the read of that row alone
    /// returns, and that an ordered read's rows keep its order.
    async fn assert_each_is_the_row_read_alone(
        &self,
        tx: &mut coral_db::Transaction<'_>,
        authority: &coral_workspace::HistoryAuthority,
        rows: &PageRows,
    ) {
        let (actor, workspace) = (&self.tool.principal, &self.tool.workspace_id);
        let now = self.fixture.clock.now_unix_nanos();
        let alone = async |tx: &mut coral_db::Transaction<'_>, run: &crate::RunSummary| {
            let run =
                crate::history_repository::run_summary(tx, authority, &run.workspace, &run.id, now);
            undated(&run.await.unwrap())
        };
        match rows {
            PageRows::Requests(requests) => {
                for request in requests {
                    let alone = self.approvals.get(actor, workspace, &request.id).await;
                    assert_eq!(request, &alone.unwrap());
                }
            }
            PageRows::Actions(actions) => {
                let urgency = actions.iter().map(|queued| {
                    let action = &queued.action;
                    (action.deadline_at_unix_nanos, action.request.to_string())
                });
                assert!(
                    urgency.is_sorted(),
                    "the long page keeps the order: the most urgent request first"
                );
                for queued in actions {
                    let crate::RequiredActionRequest::InvocationApproval(id) =
                        &queued.action.request
                    else {
                        panic!("an Approval Request: {:?}", queued.action.request)
                    };
                    let request = self.approvals.get(actor, workspace, id).await.unwrap();
                    assert_eq!(queued.run.id, request.run_id, "a request has its own Run");
                    assert_eq!(undated(&queued.run), alone(tx, &queued.run).await);
                }
            }
            PageRows::Calls(calls) => {
                let events = retained_events(&self.fixture.runs, actor, workspace, &self.long);
                let started: Vec<_> = events
                    .await
                    .iter()
                    .filter_map(|event| match event.kind() {
                        RunEventKind::InvocationStarted { invocation_id } => {
                            Some(invocation_id.clone())
                        }
                        _ => None,
                    })
                    .take(calls.len())
                    .collect();
                assert_eq!(
                    calls.iter().map(|call| call.id.clone()).collect::<Vec<_>>(),
                    started,
                    "the calls are in the order of the Run's Events"
                );
                for call in calls {
                    let alone = crate::history_repository::exact_invocation(
                        tx, workspace, &self.long, &call.id, now,
                    );
                    assert_eq!(
                        undated_invocation(call),
                        undated_invocation(&alone.await.unwrap())
                    );
                }
            }
            PageRows::Settled(settled) => {
                let oldest_first = settled
                    .iter()
                    .rev()
                    .map(|row| (row.settled_at_unix_nanos, row.approval.to_string()));
                assert!(
                    oldest_first.is_sorted(),
                    "the long page keeps the order: the newest decision first"
                );
                for row in settled {
                    let request = self.approvals.get(actor, workspace, &row.approval).await;
                    let request = request.unwrap();
                    assert_eq!(row.run.id, request.run_id, "a request has its own Run");
                    assert_eq!(
                        row.approver.as_ref().map(|approver| &approver.principal),
                        request.approver.as_ref()
                    );
                    assert_eq!(undated(&row.run), alone(tx, &row.run).await);
                }
            }
        }
    }
}

/// Catches: a read that sends a statement, or several, for each row of its
/// page, so that a long page is many round trips inside one read snapshot;
/// and a read of many rows that returns other rows than the read of one row
/// at a time, or the right rows in another order.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_page_sends_the_statements_of_a_short_one() {
    let rows = ManyRows::new().await;
    // The Runs that wait keep sending statements on the fixture's handle:
    // their loops recheck parked waits. The reads run on a
    // peer handle, which counts only its own statements.
    let reads = rows.fixture.test_database.connect_peer().await.unwrap();
    let mut tx = reads.begin_read_snapshot().await.unwrap();
    let authority = rows
        .fixture
        .workspaces
        .action_history_authority_in_transaction(&mut tx, &rows.tool.principal, None)
        .await
        .unwrap();
    for read in [
        PageRead::RunApprovals,
        PageRead::RequiredActions,
        PageRead::ActivityEntries,
        PageRead::SettledApprovals,
    ] {
        let before = reads.statements_sent();
        let short = rows.read(&mut tx, &authority, read, false).await;
        let short_sent = reads.statements_sent() - before;
        let before = reads.statements_sent();
        let long = rows.read(&mut tx, &authority, read, true).await;
        let long_sent = reads.statements_sent() - before;
        assert!(
            short.len() < long.len(),
            "{read:?}: the long page has more rows: {} and {}",
            short.len(),
            long.len()
        );
        assert_eq!(
            short_sent,
            long_sent,
            "{read:?}: {} rows send the statements of {}",
            long.len(),
            short.len()
        );
        rows.assert_each_is_the_row_read_alone(&mut tx, &authority, &long)
            .await;
    }
    tx.commit().await.unwrap();
}

// Catches: approval_revision or connection_revision failing to track changes
// to each kind's pending set (including same-count swaps, approval decisions,
// policy-driven closure, shared connection requests, and unrelated Runs).
#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "verifies the complete approval and connection revision state machine in one sequence"
)]
async fn required_action_revisions_follow_each_kinds_pending_set() {
    let upstream = Arc::new(ScriptedUpstream::json(200, serde_json::json!({})));
    let fixture = TestModules::with_upstream(v8_engine(), upstream).await;
    let tool = fixture
        .user_tool("user:revisions", "Required action revisions")
        .await;
    let (_vault_dir, accounts) =
        configure_user_caller(&fixture, &tool, "https://upstream.example").await;
    publish_approval_provider(&fixture, &tool).await;
    let runs = fixture
        .served(fixture.runs.clone().with_accounts(accounts.clone()))
        .await;
    let approvals = runs.approvals();
    let (actor, workspace) = (&tool.principal, &tool.workspace_id);

    let counts = async || runs.required_action_counts(actor, None).await.unwrap();

    // 1. Idle state: action_count == 0, repeated reads identical.
    let idle1 = counts().await;
    let idle2 = counts().await;
    assert_eq!(idle1.total(), 0);
    assert_eq!(idle1.approval_revision, idle2.approval_revision);
    assert_eq!(idle1.connection_revision, idle2.connection_revision);

    // 2. Creating a pending Approval Request changes approval_revision, not connection_revision.
    let approval_program = "await coral.providers.public.getForecast({}); return 'done';";
    let first_approval = runs
        .start(actor, workspace, submission(approval_program))
        .await
        .unwrap()
        .run_id()
        .clone();
    wait_for_actions(&runs, actor, workspace, &first_approval, 1, 1).await;
    let after_one = counts().await;
    assert_eq!(after_one.approvals, 1);
    assert_ne!(after_one.approval_revision, idle1.approval_revision);
    assert_eq!(after_one.connection_revision, idle1.connection_revision);

    // 3. Unrelated Run activity creating no request changes neither revision.
    let unrelated = runs
        .start(actor, workspace, submission("return 42;"))
        .await
        .unwrap()
        .run_id()
        .clone();
    wait_for_terminal(&runs, actor, workspace, &unrelated).await;
    let after_unrelated = counts().await;
    assert_eq!(
        after_unrelated.approval_revision,
        after_one.approval_revision
    );
    assert_eq!(
        after_unrelated.connection_revision,
        after_one.connection_revision
    );

    // 4. Adding a second pending Approval Request changes approval_revision;
    // canceling the first brings approval_count back to 1 with a different revision.
    let second_approval = runs
        .start(actor, workspace, submission(approval_program))
        .await
        .unwrap()
        .run_id()
        .clone();
    wait_for_actions(&runs, actor, workspace, &second_approval, 1, 1).await;
    let after_two = counts().await;
    assert_eq!(after_two.approvals, 2);
    assert_ne!(after_two.approval_revision, after_one.approval_revision);
    assert_eq!(after_two.connection_revision, idle1.connection_revision);

    runs.cancel(actor, workspace, &first_approval, &immediate(None, 100))
        .await
        .unwrap();
    wait_for_terminal(&runs, actor, workspace, &first_approval).await;
    let after_swap = counts().await;
    assert_eq!(after_swap.approvals, 1);
    assert_ne!(
        after_swap.approval_revision, after_one.approval_revision,
        "same count with a different pending set must yield a different approval_revision"
    );
    assert_ne!(after_swap.approval_revision, after_two.approval_revision);
    assert_eq!(after_swap.connection_revision, idle1.connection_revision);

    // 5. Deciding an Approval Request (Approve) while another pending Approval
    // Request keeps approval_count at 1 changes approval_revision.
    let third_approval = runs
        .start(actor, workspace, submission(approval_program))
        .await
        .unwrap()
        .run_id()
        .clone();
    wait_for_actions(&runs, actor, workspace, &third_approval, 1, 1).await;
    let req2 = wait_for_approval(&approvals, actor, workspace, &second_approval).await;
    approvals
        .decide(
            actor,
            workspace,
            &req2.id,
            ApprovalDecision::Approve,
            None,
            &TraceId::parse(&"e".repeat(32)).unwrap(),
        )
        .await
        .unwrap();
    wait_for_terminal(&runs, actor, workspace, &second_approval).await;
    let after_approve = counts().await;
    assert_eq!(after_approve.approvals, 1);
    assert_ne!(
        after_approve.approval_revision,
        after_swap.approval_revision
    );
    assert_eq!(after_approve.connection_revision, idle1.connection_revision);

    // 6. Closing a pending Approval Request by changing Tool policy to Enabled
    // changes approval_revision and drops pending actions to 0.
    let public_provider = fixture
        .providers
        .inspect_provider_configuration(
            &tool.user,
            workspace,
            &ProviderNamespace::parse("public").unwrap(),
        )
        .await
        .unwrap()
        .provider;
    fixture
        .policies
        .set_access_state(
            &change(tool.user.clone(), 90, '9'),
            ToolPolicyTarget::new(
                workspace.clone(),
                public_provider.id().clone(),
                ToolKey::parse("getForecast").unwrap(),
            ),
            ToolAccessState::Enabled,
        )
        .await
        .unwrap();
    wait_for_terminal(&runs, actor, workspace, &third_approval).await;
    let after_policy_close = counts().await;
    assert_eq!(after_policy_close.total(), 0);
    assert_ne!(
        after_policy_close.approval_revision,
        after_approve.approval_revision
    );
    assert_eq!(
        after_policy_close.connection_revision,
        idle1.connection_revision
    );

    // 7. Creating a pending Account Connection Request changes connection_revision
    // and leaves approval_revision unchanged.
    let conn_run1 = runs
        .start(actor, workspace, submission(WAIT_FOR_ACCOUNT))
        .await
        .unwrap()
        .run_id()
        .clone();
    let conn_req = wait_for_connection(&accounts, &tool).await;
    wait_for_actions(&runs, actor, workspace, &conn_run1, 1, 1).await;
    let after_conn1 = counts().await;
    assert_eq!(after_conn1.connections, 1);
    assert_eq!(
        after_conn1.approval_revision,
        after_policy_close.approval_revision
    );
    assert_ne!(after_conn1.connection_revision, idle1.connection_revision);

    // 8. A second Run waiting on the same pending Account Connection Request
    // changes neither revision.
    let conn_run2 = runs
        .start(actor, workspace, submission(WAIT_FOR_ACCOUNT))
        .await
        .unwrap()
        .run_id()
        .clone();
    wait_for_actions(&runs, actor, workspace, &conn_run2, 1, 1).await;
    let after_conn2 = counts().await;
    assert_eq!(after_conn2.connections, 1);
    assert_eq!(after_conn2.approval_revision, after_conn1.approval_revision);
    assert_eq!(
        after_conn2.connection_revision,
        after_conn1.connection_revision
    );

    // 9. Declining the Account Connection Request drops pending actions to 0
    // and changes connection_revision.
    accounts
        .decline_connection(&change(tool.user.clone(), 95, 'a'), workspace, conn_req.id)
        .await
        .unwrap();
    wait_for_terminal(&runs, actor, workspace, &conn_run1).await;
    wait_for_terminal(&runs, actor, workspace, &conn_run2).await;
    let after_decline = counts().await;
    assert_eq!(after_decline.total(), 0);
    assert_eq!(
        after_decline.approval_revision,
        after_policy_close.approval_revision
    );
    assert_ne!(
        after_decline.connection_revision,
        after_conn1.connection_revision
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies all six notification label sanitization and payload-budget cases on one shared fixture"
)]
async fn notification_labels_keep_visible_text_and_fit_the_payload() {
    use super::run_streams::{Scripted, invoke_forecast, take};

    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;

    let open_waiting_agent_run = async |user_id: &str, workspace_label: &str, agent_name: &str| {
        let tool = fixture.user_tool(user_id, workspace_label).await;
        fixture.require_approval(&tool).await;
        let agent = registered_agent_named(
            &fixture.workspaces,
            &tool.principal,
            &tool.workspace_id,
            agent_name,
        )
        .await;
        let accepted = fixture
            .runs
            .start(&agent, &tool.workspace_id, submission(INVOKE_WEATHER))
            .await
            .unwrap();
        let claim = take(&fixture.runs).await;
        let mut stream = Scripted::open(&fixture.runs, &accepted.run_id().to_string(), &claim);
        stream.start().await;
        stream.request(1, invoke_forecast());
        wait_for_actions(
            &fixture.runs,
            &tool.principal,
            &tool.workspace_id,
            accepted.run_id(),
            1,
            1,
        )
        .await;
        let queue = fixture
            .runs
            .required_actions(&tool.principal, Some(&tool.workspace_id), None, 10)
            .await
            .unwrap();
        let [queued] = queue.actions.as_slice() else {
            panic!("expected one Agent approval for {user_id}: {queue:?}");
        };
        assert_eq!(queued.run.workspace_label, workspace_label);
        assert_eq!(queued.run.agent_label.as_deref(), Some(agent_name));
        let notification = queued.notification.clone();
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
        drop(stream);
        notification
    };

    // 1. Bidi and zero-width control characters fall back when invisible and preserve visible text.
    for (index, (workspace_invisible, agent_invisible)) in
        [("\u{202e}", "\u{2066}"), ("\u{200b}", "\u{200b}")]
            .into_iter()
            .enumerate()
    {
        let agent_visible = format!("{}Worker", agent_invisible.repeat(64));
        let note = open_waiting_agent_run(
            &format!("user:notif-invis-ws-{index}"),
            workspace_invisible,
            &agent_visible,
        )
        .await;
        assert_eq!(note.title, "Worker needs approval");
        assert_eq!(note.body, "Weather: weather.getForecast · Workspace");

        let workspace_visible = format!("{}Sales", workspace_invisible.repeat(64));
        let note = open_waiting_agent_run(
            &format!("user:notif-invis-agent-{index}"),
            &workspace_visible,
            agent_invisible,
        )
        .await;
        assert_eq!(note.title, "An agent needs approval");
        assert_eq!(note.body, "Weather: weather.getForecast · Sales");
    }

    // 2. Unicode line and paragraph separators collapse into single spaces.
    let note = open_waiting_agent_run(
        "user:notif-separators",
        "North\u{2028}Sales",
        "Report\u{2029}Worker",
    )
    .await;
    assert_eq!(note.title, "Report Worker needs approval");
    assert_eq!(note.body, "Weather: weather.getForecast · North Sales");

    // 3. Very long multibyte emoji and JSON-escaped names truncate cleanly and fit < 2048 bytes.
    let long_workspace = format!("\u{202e}{}", "🪸".repeat(600));
    let long_agent = format!("Worker\u{2066}{}", "\"\\".repeat(1200));
    let note = open_waiting_agent_run("user:notif-long", &long_workspace, &long_agent).await;
    assert!(
        note.body.starts_with("Weather: weather.getForecast · 🪸"),
        "unexpected body: {}",
        note.body
    );
    assert!(note.body.ends_with('…'), "unexpected body: {}", note.body);
    assert!(
        note.title.starts_with("Worker\"\\"),
        "unexpected title: {}",
        note.title
    );
    assert!(
        note.title.ends_with("… needs approval"),
        "unexpected title: {}",
        note.title
    );
    assert!(
        note.title.chars().count() < 40,
        "title too long ({} chars): {}",
        note.title.chars().count(),
        note.title
    );
    let payload = serde_json::json!({
        "title": note.title,
        "body": note.body,
        "tag": note.id,
        "navigate": note.action_path,
    });
    let payload_bytes = serde_json::to_vec(&payload).unwrap().len();
    assert!(
        payload_bytes < 2048,
        "notification payload must fit under 2048 bytes, got {payload_bytes}"
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "single warm fixture testing all 4 (deadline, expire) shared connection cleanup races"
)]
async fn required_actions_cleanup_shared_requests_under_termination_and_resolution_races() {
    use coral_provider::account::ConnectionState;

    let catch_program = "try { await coral.providers.weather.getForecast({}); return 'sent'; } catch (e) { return e.code; }";
    let fixture = TestModules::new(v8_engine()).await;
    let (_vault_dir, accounts) = fixture.accounts();
    let mut runs = fixture.runs.clone().with_accounts(accounts.clone());
    runs.execution_policy = runs.execution_policy.with_test_wakeups();
    let runs = fixture.served(runs).await;

    for (index, (deadline, expire)) in [(false, false), (false, true), (true, false), (true, true)]
        .into_iter()
        .enumerate()
    {
        let label = format!("deadline={deadline}, expire={expire}");
        let tool = fixture
            .user_tool(
                &format!("user:shared-conn-race-{index}"),
                &format!("Shared connection race {index}"),
            )
            .await;

        let setup_ctx = change(tool.user.clone(), 40, '4');
        let document = serde_json::json!({
            "openapi": "3.1.0",
            "info": { "title": "Private weather", "version": "1" },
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
        });
        let update_setup = fixture
            .providers
            .prepare_update_fixture(
                &setup_ctx,
                &tool.workspace_id,
                &tool.provider_id,
                OpenApiDocument::parse(&document.to_string()).unwrap(),
            )
            .await
            .unwrap();
        fixture
            .providers
            .regenerate_provider(
                &setup_ctx,
                &IfMatch::any(),
                ProviderRegenerationRequest::new(
                    ManagementRequestId::parse(&uuid::Uuid::new_v4().to_string()).unwrap(),
                    tool.workspace_id.clone(),
                    tool.provider_id.clone(),
                    update_setup.id().clone(),
                    2,
                )
                .with_account_setting(CredentialRoute::Caller)
                .with_incompatible_configuration_confirmation(),
            )
            .await
            .unwrap()
            .skip_search();

        let first_id = runs
            .start(
                &tool.principal,
                &tool.workspace_id,
                RunSubmission::new(
                    ProgramSource::parse(WAIT_FOR_ACCOUNT).unwrap(),
                    RunTimeout::from_millis(10_000).unwrap(),
                ),
            )
            .await
            .unwrap()
            .run_id()
            .clone();
        let second_id = runs
            .start(
                &tool.principal,
                &tool.workspace_id,
                submission(catch_program),
            )
            .await
            .unwrap()
            .run_id()
            .clone();

        let first_waiting =
            wait_for_actions(&runs, &tool.principal, &tool.workspace_id, &first_id, 1, 1).await;
        let second_waiting =
            wait_for_actions(&runs, &tool.principal, &tool.workspace_id, &second_id, 1, 1).await;

        let crate::RequiredActionRequest::AccountConnection(id) =
            first_waiting.required_actions().first().unwrap().request
        else {
            panic!("{label}: expected AccountConnection on first Run");
        };
        assert_eq!(
            second_waiting.required_actions().first().unwrap().request,
            crate::RequiredActionRequest::AccountConnection(id),
            "{label}: both Runs share the same AccountConnection request"
        );

        let page = runs
            .required_actions(&tool.principal, None, None, 10)
            .await
            .unwrap();
        assert_eq!(page.action_count, 1, "{label}: single shared action");
        assert_eq!(page.actions.len(), 1, "{label}: single page entry");
        assert!(page.next.is_none(), "{label}: no extra page");

        let read_now = fixture.clock.next.load(Ordering::SeqCst);
        let request = accounts
            .get_connection_request(
                &change(tool.user.clone(), read_now, '3'),
                &tool.workspace_id,
                id,
            )
            .await
            .unwrap();

        let stop = async {
            if deadline {
                fixture
                    .clock
                    .next
                    .fetch_add(20_000_000_000, Ordering::SeqCst);
            }
            runs.cancel(
                &tool.principal,
                &tool.workspace_id,
                &first_id,
                &immediate(None, 1),
            )
            .await
            .unwrap()
        };
        let resolve = async {
            if expire {
                accounts
                    .get_connection_request(
                        &change(
                            tool.user.clone(),
                            request.expires_at.get() + 1_000_000_000,
                            '4',
                        ),
                        &tool.workspace_id,
                        id,
                    )
                    .await
                    .unwrap()
            } else {
                accounts
                    .decline_connection(
                        &change(tool.user.clone(), read_now + 50, '4'),
                        &tool.workspace_id,
                        id,
                    )
                    .await
                    .unwrap()
            }
        };

        let (_canceled, resolved) = tokio::join!(stop, resolve);

        let expected_state = if expire {
            ConnectionState::Expired
        } else {
            ConnectionState::Declined
        };
        assert_eq!(resolved.state, expected_state, "{label}");

        if expire {
            let id_str = id.to_string();
            let events = accounts
                .list_user_lifecycle_events(
                    &change(tool.user.clone(), read_now + 55, '5'),
                    &tool.workspace_id,
                )
                .await
                .unwrap();
            let expiry_event = events
                .iter()
                .find(|event| event.target_id() == id_str)
                .unwrap_or_else(|| panic!("{label}: missing expiry lifecycle event in {events:?}"));
            assert_eq!(
                expiry_event.occurred_at(),
                request.expires_at,
                "{label}: observation time must not overwrite expiry timestamp"
            );
        }

        let first_terminal =
            wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, &first_id).await;
        assert!(first_terminal.state().is_terminal(), "{label}");
        assert_eq!(first_terminal.required_actions(), [], "{label}");

        let mut tx = fixture.database.begin().await.unwrap();
        crate::retention::delete_in_transaction(
            &mut tx,
            &tool.workspace_id,
            &first_id,
            tool.principal.principal(),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();

        let retained = accounts
            .get_connection_request(
                &change(tool.user.clone(), read_now + 60, '5'),
                &tool.workspace_id,
                id,
            )
            .await
            .unwrap();
        assert_eq!(
            retained.state, expected_state,
            "{label}: deleting first Run retains shared connection request"
        );

        let second_terminal =
            wait_for_terminal(&runs, &tool.principal, &tool.workspace_id, &second_id).await;
        assert_eq!(second_terminal.state(), RunState::Succeeded, "{label}");
        assert_eq!(second_terminal.required_actions(), [], "{label}");
        assert_final_code(
            &second_terminal,
            if expire {
                "account_connection_expired"
            } else {
                "account_connection_declined"
            },
        );
    }
}

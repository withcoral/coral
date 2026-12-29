use std::sync::Arc;
use std::time::Duration;

use coral_db::UnixNanos;
use coral_test_support::ManualClock;
use tracing_subscriber::layer::SubscriberExt as _;

use super::*;

const START: UnixNanos = UnixNanos::new(1_700_000_000_000_000_000);
const DAY: Duration = Duration::from_hours(24);

struct Step {
    label: &'static str,
    at: UnixNanos,
    expected: ExpiredHistory,
    gone_tasks: Vec<TaskId>,
    gone_runs: Vec<coral_run::RunId>,
}

async fn start_task_at(
    fixture: &Fixture,
    clock: &ManualClock,
    workspace: &coral_workspace::WorkspaceId,
    intent: &str,
    at: UnixNanos,
) -> Task {
    clock.set(at);
    fixture
        .tasks
        .start(
            &fixture.actor,
            workspace,
            TaskIntent::parse(intent).unwrap(),
            at,
        )
        .await
        .unwrap()
}

async fn submit_standalone(
    fixture: &Fixture,
    workspace: &coral_workspace::WorkspaceId,
    source: &str,
) -> coral_run::RunId {
    fixture
        .runs
        .start(
            &fixture.actor,
            workspace,
            coral_run::RunSubmission::new(
                coral_run::ProgramSource::parse(source).unwrap(),
                coral_run::RunTimeout::from_millis(60_000).unwrap(),
            ),
        )
        .await
        .unwrap()
        .run_id()
        .clone()
}

fn expired_counts(metrics: &coral_telemetry::testing::MetricCapture) -> (f64, f64) {
    let mut groups = 0.0;
    let mut standalone = 0.0;
    for point in metrics.named("coral.history.expired") {
        match point
            .attributes
            .get("history.unit.kind")
            .map(String::as_str)
        {
            Some("task_group") => groups = point.value,
            Some("standalone_run") => standalone = point.value,
            other => panic!("unexpected history.unit.kind: {other:?}"),
        }
    }
    (groups, standalone)
}

async fn publish_notes_provider(fixture: &Fixture) -> coral_provider::Provider {
    fixture
        .publish_openapi(
            "notes",
            &serde_json::json!({
                "openapi": "3.1.0",
                "info": {"title": "Notes", "version": "1"},
                "servers": [{"url": "https://notes.example"}],
                "paths": {
                    "/notes": {"post": {"operationId": "createNote",
                        "responses": {"200": {"description": "OK"}}}}
                }
            }),
        )
        .await
}

const SPINS_AFTER_EMIT: &str = "coral.emit('spinning'); while (true) {}";

async fn wait_for_spinning(fixture: &Fixture, run: &coral_run::RunId) {
    let mut cursor = None;
    loop {
        let observation = coral_run::RunObservation::immediate(cursor.clone(), 10)
            .unwrap()
            .with_wait(Duration::from_secs(30))
            .unwrap();
        let observed = fixture
            .runs
            .observe(&fixture.actor, &fixture.workspace, run, &observation)
            .await
            .unwrap();
        assert!(!observed.state().is_terminal(), "{observed:?}");
        if !observed.events().is_empty() {
            return;
        }
        cursor = Some(observed.next_cursor().clone());
    }
}

async fn run_exists(
    fixture: &Fixture,
    workspace: &coral_workspace::WorkspaceId,
    run: &coral_run::RunId,
) -> bool {
    let immediate = coral_run::RunObservation::immediate(None, 10).unwrap();
    match fixture
        .runs
        .observe(&fixture.actor, workspace, run, &immediate)
        .await
    {
        Ok(_) => true,
        Err(coral_run::Error::RunNotFound) => false,
        Err(other) => panic!("unexpected Run observe error: {other:?}"),
    }
}

async fn task_exists(
    fixture: &Fixture,
    workspace: &coral_workspace::WorkspaceId,
    task: &TaskId,
) -> bool {
    match fixture.tasks.get(&fixture.actor, workspace, task).await {
        Ok(_) => true,
        Err(Error::TaskNotFound) => false,
        Err(other) => panic!("unexpected Task get error: {other:?}"),
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one table covers cutoff boundaries, open goals, unknown attempts, nonterminal Run protection, and qualifying vs non-qualifying activity"
)]
async fn task_groups_and_standalone_runs_follow_their_clocks_and_activity_rules() {
    let clock = ManualClock::starting_at(START);
    let fixture = Fixture::at(Arc::new(clock.clone())).await;
    let metrics = coral_telemetry::testing::MetricCapture::default();
    let _measured = tracing::subscriber::set_default(metrics.subscriber());

    publish_notes_provider(&fixture).await;

    // 1. Open unfinished Task with no attempts: due at START + 30d.
    let idle_open = fixture
        .tasks
        .start(
            &fixture.actor,
            &fixture.workspace,
            TaskIntent::parse("Idle open Task").unwrap(),
            START,
        )
        .await
        .unwrap();

    // 2. Open Task with an abandoned `unknown` attempt at START + 1d: due at START + 1d + 30d.
    let unknown_task = fixture
        .tasks
        .start(
            &fixture.actor,
            &fixture.workspace,
            TaskIntent::parse("Abandoned attempt Task").unwrap(),
            START,
        )
        .await
        .unwrap();
    let unknown_at = START.checked_add(DAY).unwrap();
    clock.set(unknown_at);
    fixture.commands.control.arm(Checkpoint::AfterBegin);
    let commands = fixture.commands.clone();
    let abandoned_call = fixture.call(&unknown_task, "Interrupted submission");
    let mut abandoned =
        tokio::spawn(async move { commands.submit(&abandoned_call, "return 0;", 60_000).await });
    fixture.commands.control.reached_by(&mut abandoned).await;
    abandoned.abort();
    assert!(abandoned.await.unwrap_err().is_cancelled());

    // 3. Standalone Run terminal at START + 2d: due at START + 2d + 30d.
    let standalone_at = START.checked_add(DAY * 2).unwrap();
    clock.set(standalone_at);
    let standalone = submit_standalone(&fixture, &fixture.workspace, "return 2;").await;
    fixture.wait_for_terminal(&standalone).await;

    // 4. Task ended at START + 3d; later repeated `end_task` and reads must NOT extend it.
    let ended_task = fixture
        .tasks
        .start(
            &fixture.actor,
            &fixture.workspace,
            TaskIntent::parse("First ending fixes clock").unwrap(),
            START,
        )
        .await
        .unwrap();
    let first_end_at = START.checked_add(DAY * 3).unwrap();
    clock.set(first_end_at);
    fixture
        .tasks
        .end(
            &fixture.actor,
            &fixture.workspace,
            ended_task.id(),
            TaskOutcome::Success,
            Some("Done"),
            first_end_at,
        )
        .await
        .unwrap();

    // 5. Task started at START whose older Run finishes at START, and whose second Run
    // waits on approval, gets declined at START + 8d (Run-owned Required Action activity!),
    // while `task_records.last_activity_at_unix_nanos` stays at START + 4d (submission).
    // Proves: older Run never expires on its own, Run-owned activity extends the group
    // clock to START + 8d + 30d, and ending the Task at START + 4d does not end the Run
    // or make it due before START + 8d + 30d.
    clock.set(START);
    let (grouped_task, older_run) = fixture
        .commands
        .submit_new_task(
            &NewTaskCommand::new(
                fixture.actor.clone(),
                fixture.workspace.clone(),
                TaskIntent::parse("Grouped Run activity").unwrap(),
                TaskIntent::parse("Older Run").unwrap(),
            ),
            "return 'old';",
            60_000,
        )
        .await
        .unwrap();
    let older_run = older_run.unwrap().run_id().clone();
    fixture.wait_for_terminal(&older_run).await;

    let second_submitted_at = START.checked_add(DAY * 4).unwrap();
    clock.set(second_submitted_at);
    let approval_run = fixture
        .commands
        .submit(
            &fixture.call(&grouped_task, "Needs approval"),
            "try { await coral.providers.notes.createNote({}); } catch (e) { return e.code; }",
            60_000,
        )
        .await
        .unwrap()
        .run_id()
        .clone();
    let waiting = fixture
        .runs
        .observe(
            &fixture.actor,
            &fixture.workspace,
            &approval_run,
            &coral_run::RunObservation::initial(Duration::from_secs(30)).unwrap(),
        )
        .await
        .unwrap();
    let coral_run::RequiredActionRequest::InvocationApproval(approval_id) =
        &waiting.required_actions().first().unwrap().request
    else {
        panic!("expected approval action");
    };
    let approval_id = approval_id.clone();
    // Ending the Task while `approval_run` is nonterminal leaves the Run running.
    fixture
        .tasks
        .end(
            &fixture.actor,
            &fixture.workspace,
            grouped_task.id(),
            TaskOutcome::Failure,
            None,
            second_submitted_at,
        )
        .await
        .unwrap();

    // 6. Task started and ended at START whose Run stays nonterminal throughout:
    // sits at the very head of `task_records.last_activity_at_unix_nanos` (START),
    // yet must remain protected across every pass while units behind it expire!
    clock.set(START);
    let (protected_task, spinning_run) = fixture
        .commands
        .submit_new_task(
            &NewTaskCommand::new(
                fixture.actor.clone(),
                fixture.workspace.clone(),
                TaskIntent::parse("Protected by active Run").unwrap(),
                TaskIntent::parse("Keep spinning").unwrap(),
            ),
            SPINS_AFTER_EMIT,
            60_000,
        )
        .await
        .unwrap();
    let spinning_run = spinning_run.unwrap().run_id().clone();
    wait_for_spinning(&fixture, &spinning_run).await;
    fixture
        .tasks
        .end(
            &fixture.actor,
            &fixture.workspace,
            protected_task.id(),
            TaskOutcome::Failure,
            None,
            START,
        )
        .await
        .unwrap();

    // At START + 8d, decline the approval so `approval_run` finishes at START + 8d,
    // and exercise non-qualifying reads, polling, unauthorized probes, repeated
    // no-op `end_task`, and unrelated configuration changes at START + 20d.
    let run_ended_at = START.checked_add(DAY * 8).unwrap();
    clock.set(run_ended_at);
    fixture
        .runs
        .decide_approval(
            &fixture.actor,
            &fixture.workspace,
            &approval_id,
            coral_run::approval::ApprovalDecision::Decline,
            None,
            &coral_test_support::trace('4'),
        )
        .await
        .unwrap();
    fixture.wait_for_terminal(&approval_run).await;

    let noise_at = START.checked_add(DAY * 20).unwrap();
    clock.set(noise_at);
    for task in [&idle_open, &unknown_task, &ended_task, &grouped_task] {
        fixture
            .tasks
            .get(&fixture.actor, &fixture.workspace, task.id())
            .await
            .unwrap();
        fixture
            .tasks
            .interactions(&fixture.actor, &fixture.workspace, task.id(), None, 10)
            .await
            .unwrap();
    }
    fixture
        .tasks
        .list(&fixture.actor, &fixture.workspace)
        .await
        .unwrap();
    fixture
        .tasks
        .activity_roots(
            &fixture.runs,
            &fixture.actor,
            &coral_workspace::HistoryScope::Personal(None),
            &ActivityWindow::Edge,
            20,
            None,
        )
        .await
        .unwrap();
    let immediate = coral_run::RunObservation::immediate(None, 10).unwrap();
    fixture
        .runs
        .observe(&fixture.actor, &fixture.workspace, &standalone, &immediate)
        .await
        .unwrap();
    // Repeated no-op terminal Task decision at DAY 20 must not extend `ended_task`.
    fixture
        .tasks
        .end(
            &fixture.actor,
            &fixture.workspace,
            ended_task.id(),
            TaskOutcome::Failure,
            Some("Ignored repeat"),
            noise_at,
        )
        .await
        .unwrap();
    // Unauthorized probe by an outsider creates no attempt and extends no clock.
    let interactions_before = fixture
        .tasks
        .interactions(&fixture.actor, &fixture.workspace, idle_open.id(), None, 10)
        .await
        .unwrap();
    let outsider = AuthenticatedPrincipal::user(
        provision_user(
            fixture.tasks.database.clone(),
            "user:outsider",
            OrganizationRole::Member,
        )
        .await,
    );
    assert!(matches!(
        fixture
            .commands
            .search(
                &fixture.search,
                &AttributedCommand::new(
                    outsider,
                    fixture.workspace.clone(),
                    idle_open.id().clone(),
                    TaskIntent::parse("Unauthorized probe").unwrap(),
                ),
                coral_search::SearchInput::default(),
            )
            .await,
        Err(Error::Workspace(coral_workspace::Error::WorkspaceNotFound))
    ));
    assert_eq!(
        fixture
            .tasks
            .interactions(&fixture.actor, &fixture.workspace, idle_open.id(), None, 10)
            .await
            .unwrap(),
        interactions_before
    );
    // Unrelated Workspace configuration change at DAY 20 extends no Task or Run.
    fixture.publish_provider("weather").await;

    let due = |at: UnixNanos| at.checked_add(HISTORY_RETENTION).unwrap();
    let before = |at: UnixNanos| due(at).checked_sub(Duration::from_nanos(1)).unwrap();

    let steps = [
        Step {
            label: "1ns before idle open Task cutoff",
            at: before(START),
            expected: ExpiredHistory::default(),
            gone_tasks: vec![],
            gone_runs: vec![],
        },
        Step {
            label: "at idle open Task cutoff (protected spinning Task at same timestamp survives)",
            at: due(START),
            expected: ExpiredHistory {
                groups: 1,
                standalone_runs: 0,
                reached_bound: false,
            },
            gone_tasks: vec![idle_open.id().clone()],
            gone_runs: vec![],
        },
        Step {
            label: "1ns before unknown-attempt Task cutoff",
            at: before(unknown_at),
            expected: ExpiredHistory::default(),
            gone_tasks: vec![],
            gone_runs: vec![],
        },
        Step {
            label: "at unknown-attempt Task cutoff",
            at: due(unknown_at),
            expected: ExpiredHistory {
                groups: 1,
                standalone_runs: 0,
                reached_bound: false,
            },
            gone_tasks: vec![unknown_task.id().clone()],
            gone_runs: vec![],
        },
        Step {
            label: "1ns before standalone Run cutoff",
            at: before(standalone_at),
            expected: ExpiredHistory::default(),
            gone_tasks: vec![],
            gone_runs: vec![],
        },
        Step {
            label: "at standalone Run cutoff",
            at: due(standalone_at),
            expected: ExpiredHistory {
                groups: 0,
                standalone_runs: 1,
                reached_bound: false,
            },
            gone_tasks: vec![],
            gone_runs: vec![standalone.clone()],
        },
        Step {
            label: "at first-ending Task cutoff (repeated end_task at DAY 20 ignored)",
            at: due(first_end_at),
            expected: ExpiredHistory {
                groups: 1,
                standalone_runs: 0,
                reached_bound: false,
            },
            gone_tasks: vec![ended_task.id().clone()],
            gone_runs: vec![],
        },
        Step {
            label: "30d after Task submission/closure is still <30d since Run ended at DAY 8",
            at: due(second_submitted_at),
            expected: ExpiredHistory::default(),
            gone_tasks: vec![],
            gone_runs: vec![],
        },
        Step {
            label: "1ns before grouped Run's full 30 days",
            at: before(run_ended_at),
            expected: ExpiredHistory::default(),
            gone_tasks: vec![],
            gone_runs: vec![],
        },
        Step {
            label: "at grouped Run's full 30 days: Task and both Runs expire together",
            at: due(run_ended_at),
            expected: ExpiredHistory {
                groups: 1,
                standalone_runs: 0,
                reached_bound: false,
            },
            gone_tasks: vec![grouped_task.id().clone()],
            gone_runs: vec![older_run.clone(), approval_run.clone()],
        },
    ];

    for step in steps {
        let got = fixture.tasks.expire_history(step.at, 500).await.unwrap();
        assert_eq!(got, step.expected, "{}", step.label);
        for task_id in &step.gone_tasks {
            assert!(
                !task_exists(&fixture, &fixture.workspace, task_id).await,
                "{}: {task_id}",
                step.label
            );
        }
        for run_id in &step.gone_runs {
            assert!(
                !run_exists(&fixture, &fixture.workspace, run_id).await,
                "{}: {run_id}",
                step.label
            );
        }
        // `protected_task` and its nonterminal `spinning_run` survive every pass.
        assert!(
            task_exists(&fixture, &fixture.workspace, protected_task.id()).await,
            "{}",
            step.label
        );
        assert!(
            run_exists(&fixture, &fixture.workspace, &spinning_run).await,
            "{}",
            step.label
        );
    }

    assert_eq!(expired_counts(&metrics), (4.0, 1.0));

    // Once the nonterminal Run finally ends, it gets its full 30 days too.
    let canceled_at = START.checked_add(DAY * 50).unwrap();
    clock.set(canceled_at);
    fixture.cancel(&spinning_run).await;
    assert_eq!(
        fixture
            .tasks
            .expire_history(before(canceled_at), 500)
            .await
            .unwrap(),
        ExpiredHistory::default(),
    );
    assert_eq!(
        fixture
            .tasks
            .expire_history(due(canceled_at), 500)
            .await
            .unwrap(),
        ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: false,
        }
    );
    assert!(!task_exists(&fixture, &fixture.workspace, protected_task.id()).await);
    assert!(!run_exists(&fixture, &fixture.workspace, &spinning_run).await);
}

#[derive(Default)]
struct StubSubAgentRetention {
    states:
        std::sync::Mutex<std::collections::HashMap<TaskId, Result<SubAgentTurnEvidence, String>>>,
}

impl StubSubAgentRetention {
    fn set(&self, task: &TaskId, outcome: Result<SubAgentTurnEvidence, &str>) {
        self.states
            .lock()
            .unwrap()
            .insert(task.clone(), outcome.map_err(str::to_owned));
    }
}

impl SubAgentRetention for StubSubAgentRetention {
    fn hold_turn_evidence<'a, 'tx>(
        &'a self,
        _transaction: &'a mut coral_db::Transaction<'tx>,
        _workspace: &'a coral_workspace::WorkspaceId,
        task: &'a TaskId,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<SubAgentTurnEvidence, Error>> + Send + 'a>,
    > {
        let outcome = match self.states.lock().unwrap().get(task).cloned() {
            Some(Ok(evidence)) => Ok(evidence),
            Some(Err(reason)) => Err(Error::CorruptData(reason)),
            None => Ok(SubAgentTurnEvidence::default()),
        };
        Box::pin(async move { outcome })
    }
}

// Catches: `expire_group` deleting a Task group while a Sub-agent Turn holds an
// active lease, expiring a finished Turn before its 30-day window, or retaining
// an abandoned crashed Turn forever after its lease lapsed.
#[tokio::test]
async fn sub_agent_turns_protect_while_running_and_extend_group_clock_until_lapsed_or_ended() {
    let clock = ManualClock::starting_at(START);
    let fixture = Fixture::at(Arc::new(clock.clone())).await;
    let sub_agents = Arc::new(StubSubAgentRetention::default());
    fixture.tasks.set_sub_agent_retention(sub_agents.clone());

    let active_task =
        start_task_at(&fixture, &clock, &fixture.workspace, "Active Turn", START).await;
    let crashed_task =
        start_task_at(&fixture, &clock, &fixture.workspace, "Crashed Turn", START).await;

    let due_from_start = START.checked_add(HISTORY_RETENTION).unwrap();
    let active_lease = due_from_start.checked_add(Duration::from_secs(30)).unwrap();
    let crashed_lease = START.checked_add(Duration::from_secs(30)).unwrap();

    sub_agents.set(
        active_task.id(),
        Ok(SubAgentTurnEvidence {
            latest_running_lease_expires_at: Some(active_lease),
            latest_turn_timestamp: Some(START),
        }),
    );
    sub_agents.set(
        crashed_task.id(),
        Ok(SubAgentTurnEvidence {
            latest_running_lease_expires_at: Some(crashed_lease),
            latest_turn_timestamp: Some(START),
        }),
    );

    // At START + 30d: `active_task` has an unexpired Turn lease, and `crashed_task`
    // lapsed at START + 30s (so it is 30s short of its 30-day window).
    assert_eq!(
        fixture
            .tasks
            .expire_history(due_from_start, 500)
            .await
            .unwrap(),
        ExpiredHistory::default()
    );

    // At (START + 30s) + 30d: `crashed_task`'s lapsed Turn expires, while `active_task`
    // (whose lease is renewed past `crashed_due`) still survives.
    let crashed_due = crashed_lease.checked_add(HISTORY_RETENTION).unwrap();
    let renewed_lease = crashed_due.checked_add(Duration::from_secs(30)).unwrap();
    sub_agents.set(
        active_task.id(),
        Ok(SubAgentTurnEvidence {
            latest_running_lease_expires_at: Some(renewed_lease),
            latest_turn_timestamp: Some(START),
        }),
    );
    assert_eq!(
        fixture
            .tasks
            .expire_history(crashed_due, 500)
            .await
            .unwrap(),
        ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: false,
        }
    );
    assert!(!task_exists(&fixture, &fixture.workspace, crashed_task.id()).await);
    assert!(task_exists(&fixture, &fixture.workspace, active_task.id()).await);

    // Complete `active_task`'s Turn at `turn_ended_at`: it gets a full 30 days from `turn_ended_at`.
    let turn_ended_at = crashed_due.checked_add(Duration::from_mins(5)).unwrap();
    sub_agents.set(
        active_task.id(),
        Ok(SubAgentTurnEvidence {
            latest_running_lease_expires_at: None,
            latest_turn_timestamp: Some(turn_ended_at),
        }),
    );
    let active_due = turn_ended_at.checked_add(HISTORY_RETENTION).unwrap();
    let before_active_due = active_due.checked_sub(Duration::from_nanos(1)).unwrap();
    assert_eq!(
        fixture
            .tasks
            .expire_history(before_active_due, 500)
            .await
            .unwrap(),
        ExpiredHistory::default()
    );
    assert_eq!(
        fixture.tasks.expire_history(active_due, 500).await.unwrap(),
        ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: false,
        }
    );
    assert!(!task_exists(&fixture, &fixture.workspace, active_task.id()).await);
}

// Catches: `expire_group` swallowing `CorruptData` from the Sub-agent retention
// facet as ended history and cascade-deleting a corrupt Task group.
#[tokio::test]
async fn corrupt_sub_agent_turn_state_fails_closed_and_skips_task_group() {
    let clock = ManualClock::starting_at(START);
    let fixture = Fixture::at(Arc::new(clock.clone())).await;
    let sub_agents = Arc::new(StubSubAgentRetention::default());
    fixture.tasks.set_sub_agent_retention(sub_agents.clone());

    let corrupt_task =
        start_task_at(&fixture, &clock, &fixture.workspace, "Corrupt Turn", START).await;
    let valid_at = START.checked_add(Duration::from_secs(1)).unwrap();
    let valid_task =
        start_task_at(&fixture, &clock, &fixture.workspace, "Valid Task", valid_at).await;

    let lapsed_lease = START.checked_add(Duration::from_secs(30)).unwrap();
    sub_agents.set(
        corrupt_task.id(),
        Err("Sub-agent Turn has invalid persisted state"),
    );

    let pass_time = lapsed_lease.checked_add(HISTORY_RETENTION).unwrap();
    assert!(matches!(
        fixture
            .tasks
            .expire_group(&fixture.workspace, corrupt_task.id(), pass_time)
            .await,
        Err(Error::CorruptData(_))
    ));
    assert_eq!(
        fixture.tasks.expire_history(pass_time, 500).await.unwrap(),
        ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: false,
        }
    );
    assert!(task_exists(&fixture, &fixture.workspace, corrupt_task.id()).await);
    assert!(!task_exists(&fixture, &fixture.workspace, valid_task.id()).await);
}

// Catches: `record_open_activity_in_transaction` reading the clock before
// acquiring locks, letting an Agent Registration that expired during the lock
// wait authorize activity or extend Task retention.
#[tokio::test]
async fn record_open_activity_rechecks_authority_after_lock_wait_without_extending_retention() {
    let clock = ManualClock::starting_at(START);
    let fixture = Fixture::at(Arc::new(clock.clone())).await;
    let expiry = START.checked_add(Duration::from_secs(10)).unwrap();
    let agent = expiring_agent(&fixture, START, expiry).await;
    let goal = fixture
        .tasks
        .start(
            &agent,
            &fixture.workspace,
            TaskIntent::parse("Agent Task").unwrap(),
            START,
        )
        .await
        .unwrap();

    fixture
        .tasks
        .retention_control
        .arm(Checkpoint::OpenActivityLocked);
    let tasks = fixture.tasks.clone();
    let workspace = fixture.workspace.clone();
    let goal_id = goal.id().clone();
    let attempt_clock = clock.clone();
    let mut attempt = tokio::spawn(async move {
        let mut tx = tasks.database.begin().await.unwrap();
        let res = tasks
            .record_open_activity_in_transaction(
                &mut tx,
                &agent,
                &workspace,
                &goal_id,
                &attempt_clock,
            )
            .await;
        if res.is_ok() {
            tx.commit().await.unwrap();
        }
        res
    });

    fixture
        .tasks
        .retention_control
        .reached_by(&mut attempt)
        .await;
    clock.set(expiry);
    fixture.tasks.retention_control.release.notify_one();

    let refused = attempt
        .await
        .unwrap()
        .expect_err("expired Registration after lock acquisition must be refused");
    assert!(
        matches!(
            refused,
            Error::Workspace(coral_workspace::Error::AgentRegistrationExpired)
        ),
        "{refused:?}"
    );

    // Retention expires `goal` at `START + 30d`, proving the refused probe did
    // not advance `last_activity_at` to `expiry`.
    let due_at_start = START.checked_add(HISTORY_RETENTION).unwrap();
    assert_eq!(
        fixture
            .tasks
            .expire_history(due_at_start, 10)
            .await
            .unwrap(),
        ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: false,
        }
    );
    assert!(!task_exists(&fixture, &fixture.workspace, goal.id()).await);
}

#[tokio::test]
async fn backlog_drains_oldest_first_across_workspaces_in_consecutive_bounded_passes() {
    let clock = ManualClock::starting_at(START);
    let fixture = Fixture::at(Arc::new(clock.clone())).await;
    let second_workspace = fixture.owned_workspace("Second Workspace").await;

    // Place a refused Task at START (oldest timestamp) so every bounded pass must step past it.
    let (protected, spinning) = fixture
        .commands
        .submit_new_task(
            &NewTaskCommand::new(
                fixture.actor.clone(),
                fixture.workspace.clone(),
                TaskIntent::parse("Head-of-line active Task").unwrap(),
                TaskIntent::parse("Spin").unwrap(),
            ),
            SPINS_AFTER_EMIT,
            60_000,
        )
        .await
        .unwrap();
    let spinning = spinning.unwrap().run_id().clone();
    wait_for_spinning(&fixture, &spinning).await;
    // Also give `protected` a finished Run at START so `program_run_records` has an old
    // Task-associated terminal Run at the head of its order too.
    let associated_old_run = fixture
        .commands
        .submit(
            &fixture.call(&protected, "Finished child"),
            "return 0;",
            60_000,
        )
        .await
        .unwrap()
        .run_id()
        .clone();
    fixture.wait_for_terminal(&associated_old_run).await;

    // Five due units interleaved across two Workspaces and both kinds, at days 1..=5.
    let u1_task_ws1 = start_task_at(
        &fixture,
        &clock,
        &fixture.workspace,
        "Unit 1",
        START.checked_add(DAY).unwrap(),
    )
    .await;

    clock.set(START.checked_add(DAY * 2).unwrap());
    let u2_run_ws2 = submit_standalone(&fixture, &second_workspace, "return 'u2';").await;
    fixture
        .wait_for_terminal_in(&second_workspace, &u2_run_ws2)
        .await;

    let u3_task_ws2 = start_task_at(
        &fixture,
        &clock,
        &second_workspace,
        "Unit 3",
        START.checked_add(DAY * 3).unwrap(),
    )
    .await;

    clock.set(START.checked_add(DAY * 4).unwrap());
    let u4_run_ws1 = submit_standalone(&fixture, &fixture.workspace, "return 'u4';").await;
    fixture.wait_for_terminal(&u4_run_ws1).await;

    let t5_at = START.checked_add(DAY * 5).unwrap();
    let u5_task_ws1 = start_task_at(&fixture, &clock, &fixture.workspace, "Unit 5", t5_at).await;

    let pass_time = t5_at.checked_add(HISTORY_RETENTION).unwrap();

    // Pass 1 (bound = 2): inspects `protected` (refused) and `u1` (deleted), and scans past
    // `associated_old_run`.
    assert_eq!(
        fixture.tasks.expire_history(pass_time, 2).await.unwrap(),
        ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: true,
        }
    );
    assert!(!task_exists(&fixture, &fixture.workspace, u1_task_ws1.id()).await);
    assert!(run_exists(&fixture, &second_workspace, &u2_run_ws2).await);
    assert!(task_exists(&fixture, &second_workspace, u3_task_ws2.id()).await);

    // Pass 2 (bound = 2): resumes past `protected`/`u1`/`associated_old_run`, expiring
    // `u2` (standalone Run in ws2) and `u3` (Task in ws2).
    assert_eq!(
        fixture.tasks.expire_history(pass_time, 2).await.unwrap(),
        ExpiredHistory {
            groups: 1,
            standalone_runs: 1,
            reached_bound: true,
        }
    );
    assert!(!run_exists(&fixture, &second_workspace, &u2_run_ws2).await);
    assert!(!task_exists(&fixture, &second_workspace, u3_task_ws2.id()).await);
    assert!(run_exists(&fixture, &fixture.workspace, &u4_run_ws1).await);
    assert!(task_exists(&fixture, &fixture.workspace, u5_task_ws1.id()).await);

    // Pass 3 (bound = 2): expires `u4` (standalone Run in ws1) and `u5` (Task in ws1),
    // and lookahead confirms both streams are exhausted (`reached_bound` is false).
    assert_eq!(
        fixture.tasks.expire_history(pass_time, 2).await.unwrap(),
        ExpiredHistory {
            groups: 1,
            standalone_runs: 1,
            reached_bound: false,
        }
    );
    assert!(!run_exists(&fixture, &fixture.workspace, &u4_run_ws1).await);
    assert!(!task_exists(&fixture, &fixture.workspace, u5_task_ws1.id()).await);
    assert!(task_exists(&fixture, &fixture.workspace, protected.id()).await);
    assert!(run_exists(&fixture, &fixture.workspace, &associated_old_run).await);

    fixture.cancel(&spinning).await;
}

async fn corrupt_head_rows(
    fixture: &Fixture,
    bad_id_task: &TaskId,
    bad_id_run: &coral_run::RunId,
    corrupt_task_run: &coral_run::RunId,
    corrupt_standalone: &coral_run::RunId,
) {
    // Delete child rows referencing `bad_id_run` first so the PK update violates no FK,
    // leaving only the undecodable `program_run_records` row at the head of the index.
    for statement in [
        format!("UPDATE task_records SET id = 'bad-id' WHERE id = '{bad_id_task}'"),
        format!("DELETE FROM program_run_events WHERE run_id = '{bad_id_run}'"),
        format!("DELETE FROM program_run_packages WHERE run_id = '{bad_id_run}'"),
        format!("UPDATE program_run_records SET id = 'bad-run-id' WHERE id = '{bad_id_run}'"),
        format!(
            "UPDATE program_run_records SET principal_id = 'user:someone-else' WHERE id = '{corrupt_task_run}'"
        ),
        format!(
            "UPDATE program_run_records SET principal_id = '' WHERE id = '{corrupt_standalone}'"
        ),
    ] {
        fixture
            .test_database
            .execute_fixture_sql(&statement)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn corrupt_units_are_logged_and_skipped_while_a_database_failure_ends_the_pass() {
    let clock = ManualClock::starting_at(START);
    let fixture = Fixture::at(Arc::new(clock.clone())).await;
    let logs = coral_telemetry::testing::ExportCapture::default();
    let metrics = coral_telemetry::testing::MetricCapture::default();
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(logs.log_layer())
            .with(metrics.layer()),
    );

    // Rows at `START - 1s` whose primary-key `id` itself will be corrupted so it does
    // not decode as a TaskId / RunId, testing keyset cursor advancement past bad IDs.
    let head_at = START.checked_sub(Duration::from_secs(1)).unwrap();
    let bad_id_task = start_task_at(
        &fixture,
        &clock,
        &fixture.workspace,
        "Corrupt ID Task",
        head_at,
    )
    .await;
    let bad_id_run = submit_standalone(&fixture, &fixture.workspace, "return 0;").await;
    fixture.wait_for_terminal(&bad_id_run).await;

    // Oldest decodable-ID Task group (will be corrupted via mismatched Run attribution).
    clock.set(START);
    let (corrupt_task, corrupt_task_run) = fixture
        .commands
        .submit_new_task(
            &NewTaskCommand::new(
                fixture.actor.clone(),
                fixture.workspace.clone(),
                TaskIntent::parse("Corrupt Task at head").unwrap(),
                TaskIntent::parse("Mismatched Run").unwrap(),
            ),
            "return 1;",
            60_000,
        )
        .await
        .unwrap();
    let corrupt_task_run = corrupt_task_run.unwrap().run_id().clone();
    fixture.wait_for_terminal(&corrupt_task_run).await;

    // Oldest standalone Run (will be corrupted via undecodable principal_id).
    clock.set(START.checked_add(Duration::from_secs(1)).unwrap());
    let corrupt_standalone = submit_standalone(&fixture, &fixture.workspace, "return 2;").await;
    fixture.wait_for_terminal(&corrupt_standalone).await;

    // Valid Task group and valid standalone Run after the corrupt ones.
    let valid_at = START.checked_add(DAY).unwrap();
    let valid_task = start_task_at(
        &fixture,
        &clock,
        &fixture.workspace,
        "Valid Task behind corrupt units",
        valid_at,
    )
    .await;
    let valid_standalone = submit_standalone(&fixture, &fixture.workspace, "return 3;").await;
    fixture.wait_for_terminal(&valid_standalone).await;

    corrupt_head_rows(
        &fixture,
        bad_id_task.id(),
        &bad_id_run,
        &corrupt_task_run,
        &corrupt_standalone,
    )
    .await;

    let pass_time = valid_at.checked_add(HISTORY_RETENTION).unwrap();

    // Inject a database failure on `task_records` delete: the pass fails immediately
    // with a database error without expiring the valid standalone Run after `valid_task`.
    fixture
        .test_database
        .fail_deletes("task_records", true)
        .await
        .unwrap();
    let db_error = fixture
        .tasks
        .expire_history(pass_time, 500)
        .await
        .expect_err("database failure must end the pass");
    assert!(db_error.database_error().is_some(), "{db_error:?}");
    assert!(task_exists(&fixture, &fixture.workspace, valid_task.id()).await);
    assert!(run_exists(&fixture, &fixture.workspace, &valid_standalone).await);
    assert_eq!(expired_counts(&metrics), (0.0, 0.0));

    fixture
        .test_database
        .fail_deletes("task_records", false)
        .await
        .unwrap();

    // Now the pass logs and skips both corrupt head units and expires both valid units.
    assert_eq!(
        fixture.tasks.expire_history(pass_time, 500).await.unwrap(),
        ExpiredHistory {
            groups: 1,
            standalone_runs: 1,
            reached_bound: false,
        }
    );
    assert!(!task_exists(&fixture, &fixture.workspace, valid_task.id()).await);
    assert!(!run_exists(&fixture, &fixture.workspace, &valid_standalone).await);
    assert!(task_exists(&fixture, &fixture.workspace, corrupt_task.id()).await);
    assert_eq!(expired_counts(&metrics), (1.0, 1.0));
    let exported = logs.text();
    assert!(
        exported.contains("History Expiry skipped a corrupt Task group")
            && exported.contains("History Expiry skipped a corrupt standalone Run")
            && exported.contains("corrupt_data"),
        "{exported}"
    );
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies every preserved dependency class alongside grouped and standalone deletion in one cohesive scenario"
)]
async fn expiry_preserves_authored_tools_lifecycle_events_configuration_and_shared_requests() {
    let clock = ManualClock::starting_at(START);
    let fixture = Fixture::at(Arc::new(clock.clone())).await;
    fixture.install_shared_provider().await;

    // 1. Publish a Private Tool and a Shared Tool, plus a Provider requiring approval
    // and a `caller`-routed Provider producing a shared Account Connection Request.
    let setup_goal = fixture
        .tasks
        .start(
            &fixture.actor,
            &fixture.workspace,
            TaskIntent::parse("Authoring context").unwrap(),
            START,
        )
        .await
        .unwrap();
    let setup_call = fixture.call(&setup_goal, "Save private tool");
    fixture
        .save_private_tool(
            &setup_call,
            "helper",
            "Current private helper",
            "export default () => 21;",
        )
        .await
        .unwrap();

    let change_ctx =
        ChangeContext::new(fixture.user.clone(), START, coral_test_support::trace('3'));
    fixture
        .shared_tools
        .publish_as_reviewed(
            &change_ctx,
            &fixture.workspace,
            coral_tools::SharedToolPublish::review(
                coral_tools::SharedToolPath::parse("double").unwrap(),
                coral_tools::SharedToolOrigin::PrivateTool {
                    owner: fixture.actor.principal().clone(),
                    path: coral_tools::PrivateToolPath::parse("helper").unwrap(),
                },
                coral_tools::AuthoredToolDescription::parse("Shared double").unwrap(),
                coral_tools::AuthoredToolSource::parse(
                    "export default ({ n }: { n: number }) => n * 2;",
                )
                .unwrap(),
                coral_policy::ToolAccessState::Enabled,
                0,
            ),
            None,
        )
        .await
        .unwrap();

    let notes_provider = publish_notes_provider(&fixture).await;
    let policy_module = coral_policy::ToolPolicyModule::new(
        fixture.tasks.database.clone(),
        fixture.tasks.workspaces.clone(),
    );
    policy_module
        .set_access_state(
            &change_ctx,
            coral_policy::ToolPolicyTarget::new(
                fixture.workspace.clone(),
                notes_provider.id().clone(),
                coral_catalog::ToolKey::parse("createNote").unwrap(),
            ),
            coral_policy::ToolAccessState::ApprovalRequired,
        )
        .await
        .unwrap();

    fixture
        .publish_openapi_with_route(
            "mail",
            &serde_json::json!({
                "openapi": "3.1.0",
                "info": {"title": "Mail", "version": "1"},
                "servers": [{"url": "https://mail.example"}],
                "components": {"securitySchemes": {"bearer": {"type": "http", "scheme": "bearer"}}},
                "security": [{"bearer": []}],
                "paths": {
                    "/inbox": {"get": {"operationId": "listInbox",
                        "responses": {"200": {"description": "OK"}}}}
                }
            }),
            coral_provider::access::CredentialRoute::Caller,
        )
        .await;

    // 2. Due Task group whose Run links both Private and Shared Tools and has a settled
    // Approval Request, plus a due standalone Run that attaches to a shared Account
    // Connection Request before being canceled at START.
    let (due_task, due_task_run) = fixture
        .commands
        .submit_new_task(
            &NewTaskCommand::new(
                fixture.actor.clone(),
                fixture.workspace.clone(),
                TaskIntent::parse("Due Task with snapshots and approval").unwrap(),
                TaskIntent::parse("Link tools and ask approval").unwrap(),
            ),
            "const base = await coral.private.helper({}); const v = await coral.shared.double({ n: base }); try { await coral.providers.notes.createNote({}); } catch (e) { return v; }",
            60_000,
        )
        .await
        .unwrap();
    let due_task_run = due_task_run.unwrap().run_id().clone();
    let wait = coral_run::RunObservation::initial(Duration::from_secs(30)).unwrap();
    let due_waiting = fixture
        .runs
        .observe(&fixture.actor, &fixture.workspace, &due_task_run, &wait)
        .await
        .unwrap();
    let coral_run::RequiredActionRequest::InvocationApproval(due_approval) =
        &due_waiting.required_actions().first().unwrap().request
    else {
        panic!("expected due Run approval");
    };
    let due_approval = due_approval.clone();
    fixture
        .runs
        .decide_approval(
            &fixture.actor,
            &fixture.workspace,
            &due_approval,
            coral_run::approval::ApprovalDecision::Decline,
            Some("Declined 30d ago"),
            &coral_test_support::trace('5'),
        )
        .await
        .unwrap();
    fixture.wait_for_terminal(&due_task_run).await;

    let due_standalone = submit_standalone(
        &fixture,
        &fixture.workspace,
        "const v = await coral.shared.double({ n: await coral.private.helper({}) }); return await coral.providers.mail.listInbox({});",
    )
    .await;
    let conn_waiting = fixture
        .runs
        .observe(&fixture.actor, &fixture.workspace, &due_standalone, &wait)
        .await
        .unwrap();
    let coral_run::RequiredActionRequest::AccountConnection(shared_connection) =
        &conn_waiting.required_actions().first().unwrap().request
    else {
        panic!("expected account connection request");
    };
    let shared_connection = *shared_connection;

    // A second, recent standalone Run attaches to the SAME `shared_connection` and also
    // creates its own Approval Request on a recent Run, before `due_standalone` is canceled.
    let sibling_conn_run = submit_standalone(
        &fixture,
        &fixture.workspace,
        "return await coral.providers.mail.listInbox({});",
    )
    .await;
    let sibling_waiting = fixture
        .runs
        .observe(&fixture.actor, &fixture.workspace, &sibling_conn_run, &wait)
        .await
        .unwrap();
    assert_eq!(
        &sibling_waiting.required_actions().first().unwrap().request,
        &coral_run::RequiredActionRequest::AccountConnection(shared_connection),
        "both Runs share the one AccountConnectionRequest"
    );
    fixture.cancel(&due_standalone).await;

    let recent_at = START.checked_add(DAY * 25).unwrap();
    clock.set(recent_at);
    let recent_approval_run = submit_standalone(
        &fixture,
        &fixture.workspace,
        "try { await coral.providers.notes.createNote({}); } catch (e) { return e.code; }",
    )
    .await;
    let recent_waiting = fixture
        .runs
        .observe(
            &fixture.actor,
            &fixture.workspace,
            &recent_approval_run,
            &wait,
        )
        .await
        .unwrap();
    let coral_run::RequiredActionRequest::InvocationApproval(recent_approval) =
        &recent_waiting.required_actions().first().unwrap().request
    else {
        panic!("expected recent approval");
    };
    let recent_approval = recent_approval.clone();
    fixture
        .runs
        .decide_approval(
            &fixture.actor,
            &fixture.workspace,
            &recent_approval,
            coral_run::approval::ApprovalDecision::Decline,
            Some("Keep recent approval"),
            &coral_test_support::trace('6'),
        )
        .await
        .unwrap();
    fixture.wait_for_terminal(&recent_approval_run).await;

    let private_events_before = fixture
        .functions
        .list_lifecycle_events(&fixture.actor, &fixture.workspace)
        .await
        .unwrap()
        .len();
    let shared_events_before = fixture
        .shared_tools
        .list_lifecycle_events(
            &fixture.actor,
            &fixture.workspace,
            None,
            &coral_test_support::page_request(None, 100),
        )
        .await
        .unwrap()
        .items
        .len();
    let provider_events_before = fixture
        .providers
        .list_lifecycle_events(&fixture.user, &fixture.workspace)
        .await
        .unwrap()
        .len();
    let policy_events_before = policy_module
        .list_lifecycle_events(&fixture.user, &fixture.workspace)
        .await
        .unwrap()
        .len();

    // Advance 30 days past START (`setup_goal`, `due_task`, and `due_standalone` are due;
    // `sibling_conn_run` is nonterminal and `recent_approval_run` is only 5 days old).
    let pass_time = START.checked_add(HISTORY_RETENTION).unwrap();
    clock.set(pass_time);
    assert_eq!(
        fixture.tasks.expire_history(pass_time, 500).await.unwrap(),
        ExpiredHistory {
            groups: 2,
            standalone_runs: 1,
            reached_bound: false,
        }
    );

    assert!(!task_exists(&fixture, &fixture.workspace, due_task.id()).await);
    assert!(!run_exists(&fixture, &fixture.workspace, &due_task_run).await);
    assert!(!run_exists(&fixture, &fixture.workspace, &due_standalone).await);
    assert!(matches!(
        fixture
            .runs
            .inspect_approval(&fixture.actor, &fixture.workspace, &due_approval)
            .await,
        Err(coral_run::Error::ApprovalNotFound)
    ));

    // Preserved: current Private Tool, Shared Tool, Provider, policy rule, lifecycle events,
    // the other Run's Approval Request, and the shared Account Connection Request.
    fixture
        .functions
        .get(
            &fixture.actor,
            &fixture.workspace,
            &coral_tools::PrivateToolPath::parse("helper").unwrap(),
        )
        .await
        .unwrap();
    fixture
        .shared_tools
        .get(
            &fixture.actor,
            &fixture.workspace,
            &coral_tools::SharedToolPath::parse("double").unwrap(),
        )
        .await
        .unwrap();
    fixture
        .providers
        .inspect_provider(&fixture.user, &fixture.workspace, notes_provider.id())
        .await
        .unwrap();
    assert_eq!(
        policy_module
            .rules(&fixture.actor, &fixture.workspace, None, pass_time)
            .await
            .unwrap(),
        std::collections::BTreeMap::from([(
            "coral.providers.notes.createNote".to_owned(),
            coral_policy::ToolAccessState::ApprovalRequired,
        )])
    );
    assert_eq!(
        fixture
            .functions
            .list_lifecycle_events(&fixture.actor, &fixture.workspace)
            .await
            .unwrap()
            .len(),
        private_events_before
    );
    assert_eq!(
        fixture
            .shared_tools
            .list_lifecycle_events(
                &fixture.actor,
                &fixture.workspace,
                None,
                &coral_test_support::page_request(None, 100),
            )
            .await
            .unwrap()
            .items
            .len(),
        shared_events_before
    );
    assert_eq!(
        fixture
            .providers
            .list_lifecycle_events(&fixture.user, &fixture.workspace)
            .await
            .unwrap()
            .len(),
        provider_events_before
    );
    assert_eq!(
        policy_module
            .list_lifecycle_events(&fixture.user, &fixture.workspace)
            .await
            .unwrap()
            .len(),
        policy_events_before
    );
    assert_eq!(
        fixture
            .runs
            .inspect_approval(&fixture.actor, &fixture.workspace, &recent_approval)
            .await
            .unwrap()
            .comment
            .as_deref(),
        Some("Keep recent approval")
    );
    let requests = fixture
        .accounts
        .list_connection_requests(
            &ChangeContext::new(fixture.user.clone(), START, coral_test_support::trace('9')),
            &fixture.workspace,
        )
        .await
        .unwrap();
    assert!(
        requests.iter().any(|req| req.id == shared_connection),
        "shared AccountConnectionRequest must survive"
    );

    fixture.cancel(&sibling_conn_run).await;
}

#[tokio::test]
async fn two_coral_instances_and_concurrent_transitions_expire_each_due_unit_once() {
    let clock = ManualClock::starting_at(START);
    let fixture = Fixture::at(Arc::new(clock.clone())).await;
    let metrics = coral_telemetry::testing::MetricCapture::default();
    let _measured = tracing::subscriber::set_default(metrics.subscriber());

    let mut tasks_created = Vec::new();
    let mut runs_created = Vec::new();
    for index in 0..6_u32 {
        let at = START
            .checked_add(Duration::from_secs(u64::from(index)))
            .unwrap();
        clock.set(at);
        let task = fixture
            .tasks
            .start(
                &fixture.actor,
                &fixture.workspace,
                TaskIntent::parse(&format!("Concurrent group {index}")).unwrap(),
                at,
            )
            .await
            .unwrap();
        tasks_created.push(task);
        let run = submit_standalone(&fixture, &fixture.workspace, "return 1;").await;
        fixture.wait_for_terminal(&run).await;
        runs_created.push(run);
    }

    let peer_db = Arc::new(fixture.test_database.connect_peer().await.unwrap());
    let peer_workspaces = WorkspaceModule::new(peer_db.clone());
    let second_instance =
        TaskModule::new(peer_db, peer_workspaces).with_clock(Arc::new(clock.clone()));

    let pass_time = START
        .checked_add(Duration::from_secs(10))
        .unwrap()
        .checked_add(HISTORY_RETENTION)
        .unwrap();
    clock.set(pass_time);

    let (first_pass, second_pass) = tokio::join!(
        fixture.tasks.expire_history(pass_time, 500),
        second_instance.expire_history(pass_time, 500),
    );
    let first_pass = first_pass.unwrap();
    let second_pass = second_pass.unwrap();
    assert_eq!(first_pass.groups + second_pass.groups, 6);
    assert_eq!(first_pass.standalone_runs + second_pass.standalone_runs, 6);
    assert_eq!(expired_counts(&metrics), (6.0, 6.0));
    for task in &tasks_created {
        assert!(!task_exists(&fixture, &fixture.workspace, task.id()).await);
    }
    for run in &runs_created {
        assert!(!run_exists(&fixture, &fixture.workspace, run).await);
    }

    assert_submission_races(&fixture, &clock, pass_time).await;
}

async fn assert_submission_races(fixture: &Fixture, clock: &ManualClock, pass_time: UnixNanos) {
    // Race 1: `expire_history` selects the stale due Task before `submit` commits,
    // then `submit` commits just before `expire_group` takes the Task lock ->
    // the held recheck sees the new activity and preserves the Task and its Run.
    let revived = start_task_at(
        fixture,
        clock,
        &fixture.workspace,
        "Revived before lock",
        START,
    )
    .await;
    clock.set(pass_time);
    fixture.commands.control.arm(Checkpoint::BeforeBeginCommit);
    fixture
        .tasks
        .retention_control
        .arm(Checkpoint::CleanupSelected);
    let commands = fixture.commands.clone();
    let revived_call = fixture.call(&revived, "Fresh Run wins");
    let mut submit =
        tokio::spawn(async move { commands.submit(&revived_call, "return 7;", 60_000).await });
    fixture.commands.control.reached_by(&mut submit).await;
    let tasks = fixture.tasks.clone();
    let mut expiry = tokio::spawn(async move { tasks.expire_history(pass_time, 500).await });
    fixture
        .tasks
        .retention_control
        .reached_by(&mut expiry)
        .await;
    fixture.commands.control.release.notify_one();
    let accepted = submit.await.unwrap().unwrap();
    fixture.tasks.retention_control.release.notify_one();
    assert_eq!(expiry.await.unwrap().unwrap(), ExpiredHistory::default());
    fixture.wait_for_terminal(accepted.run_id()).await;
    assert!(task_exists(fixture, &fixture.workspace, revived.id()).await);
    assert!(run_exists(fixture, &fixture.workspace, accepted.run_id()).await);

    // Race 2: `expire_history` locks and deletes a due Task while a late submission
    // waits right before its lock -> the Task expires, the late submission gets
    // `TaskNotFound`, and no orphan Run is created.
    let losing = start_task_at(
        fixture,
        clock,
        &fixture.workspace,
        "Expires under lock",
        START,
    )
    .await;
    clock.set(pass_time);
    let mut runs_before = fixture.run_ids().await;
    runs_before.sort();
    fixture.commands.control.arm(Checkpoint::BeforeBeginLock);
    let commands = fixture.commands.clone();
    let losing_call = fixture.call(&losing, "Too late");
    let mut late_submit =
        tokio::spawn(async move { commands.submit(&losing_call, "return 8;", 60_000).await });
    fixture.commands.control.reached_by(&mut late_submit).await;
    fixture
        .tasks
        .retention_control
        .arm(Checkpoint::CleanupLocked);
    let tasks = fixture.tasks.clone();
    let mut expiry = tokio::spawn(async move { tasks.expire_history(pass_time, 500).await });
    fixture
        .tasks
        .retention_control
        .reached_by(&mut expiry)
        .await;
    fixture.tasks.retention_control.release.notify_one();
    assert_eq!(
        expiry.await.unwrap().unwrap(),
        ExpiredHistory {
            groups: 1,
            standalone_runs: 0,
            reached_bound: false,
        }
    );
    fixture.commands.control.release.notify_one();
    assert!(matches!(
        late_submit.await.unwrap(),
        Err(Error::TaskNotFound)
    ));
    let mut runs_after = fixture.run_ids().await;
    runs_after.sort();
    assert_eq!(
        runs_after, runs_before,
        "late submission leaves no orphan Run"
    );
    assert!(!task_exists(fixture, &fixture.workspace, losing.id()).await);
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies O(bound) statement scaling, resume past skipped rows, oldest-first ordering, and bytewise ID tie-breaking on one shared fixture"
)]
async fn bounded_pass_caps_statements_resumes_past_skipped_rows_and_orders_ids_bytewise() {
    use sea_query::{Alias, Expr, ExprTrait as _, Query};

    type RunTemplate = (
        i64,
        Option<i64>,
        Option<String>,
        Option<i64>,
        Option<String>,
        i64,
        i64,
        i64,
        String,
    );

    let clock = ManualClock::starting_at(START);
    let fixture = Fixture::at(Arc::new(clock.clone())).await;
    let sub_agents = Arc::new(StubSubAgentRetention::default());
    fixture.tasks.set_sub_agent_retention(sub_agents.clone());

    let host_task = start_task_at(
        &fixture,
        &clock,
        &fixture.workspace,
        "Protected host Task",
        START,
    )
    .await;

    let valid_run_at = START.checked_add(Duration::from_hours(2)).unwrap();
    let valid_task_at = START.checked_add(DAY).unwrap();
    let tie_at = START.checked_add(DAY * 2).unwrap();
    let pass_time = valid_task_at.checked_add(HISTORY_RETENTION).unwrap();
    let tie_pass_time = tie_at.checked_add(HISTORY_RETENTION).unwrap();

    // Protect `host_task` past both `pass_time` and `tie_pass_time`.
    sub_agents.set(
        host_task.id(),
        Ok(SubAgentTurnEvidence {
            latest_running_lease_expires_at: Some(
                tie_pass_time.checked_add(Duration::from_secs(60)).unwrap(),
            ),
            latest_turn_timestamp: Some(START),
        }),
    );

    // One real terminal associated Run at START + 1s serves as the schema-exact template.
    let first_at = START.checked_add(Duration::from_secs(1)).unwrap();
    clock.set(first_at);
    let template_run = fixture
        .commands
        .submit(
            &fixture.call(&host_task, "Associated Run 1"),
            "return 0;",
            60_000,
        )
        .await
        .unwrap()
        .run_id()
        .clone();
    fixture.wait_for_terminal(&template_run).await;

    // Read template columns for portable cloning of remaining associated Runs.
    let (
        tpl_accepted,
        tpl_deadline,
        tpl_claim,
        tpl_exec_started,
        tpl_final_value,
        tpl_next_seq,
        tpl_output_bytes,
        tpl_grace,
        tpl_limits,
    ): RunTemplate = fixture
        .tasks
        .database
        .fetch_all(
            Query::select()
                .columns([
                    Alias::new("accepted_at_unix_nanos"),
                    Alias::new("deadline_at_unix_nanos"),
                    Alias::new("execution_claim_id"),
                    Alias::new("execution_started_at_unix_nanos"),
                    Alias::new("final_value_json"),
                    Alias::new("next_event_sequence"),
                    Alias::new("accumulated_output_bytes"),
                    Alias::new("shutdown_grace_nanos"),
                    Alias::new("value_limits_json"),
                ])
                .from(Alias::new("program_run_records"))
                .and_where(Expr::col(Alias::new("id")).eq(template_run.to_string()))
                .to_owned(),
        )
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();

    let (tpl_evidence_json,): (String,) = fixture
        .tasks
        .database
        .fetch_all(
            Query::select()
                .column(Alias::new("evidence_json"))
                .from(Alias::new("task_interactions"))
                .and_where(Expr::col(Alias::new("run_id")).eq(template_run.to_string()))
                .to_owned(),
        )
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();

    let (tpl_event_seq, tpl_event_type, tpl_event_state, tpl_event_bytes): (
        i64,
        String,
        Option<String>,
        i64,
    ) = fixture
        .tasks
        .database
        .fetch_all(
            Query::select()
                .columns([
                    Alias::new("sequence"),
                    Alias::new("event_type"),
                    Alias::new("terminal_state"),
                    Alias::new("output_bytes"),
                ])
                .from(Alias::new("program_run_events"))
                .and_where(Expr::col(Alias::new("run_id")).eq(template_run.to_string()))
                .order_by(Alias::new("sequence"), sea_query::Order::Desc)
                .limit(1)
                .to_owned(),
        )
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();

    let insert_skipped_range = async |range: std::ops::RangeInclusive<u64>,
                                      skip_first_run: bool| {
        let mut tx = fixture.tasks.database.begin().await.unwrap();
        let mut bad_tasks = Query::insert();
        bad_tasks.into_table(Alias::new("task_records")).columns([
            Alias::new("id"),
            Alias::new("workspace_id"),
            Alias::new("principal_id"),
            Alias::new("principal_kind"),
            Alias::new("intent"),
            Alias::new("started_at_unix_nanos"),
            Alias::new("last_activity_at_unix_nanos"),
        ]);
        let mut run_insert = Query::insert();
        run_insert
            .into_table(Alias::new("program_run_records"))
            .columns([
                Alias::new("id"),
                Alias::new("workspace_id"),
                Alias::new("principal_id"),
                Alias::new("principal_kind"),
                Alias::new("state"),
                Alias::new("accepted_at_unix_nanos"),
                Alias::new("deadline_at_unix_nanos"),
                Alias::new("execution_claim_id"),
                Alias::new("execution_started_at_unix_nanos"),
                Alias::new("terminal_at_unix_nanos"),
                Alias::new("final_value_json"),
                Alias::new("next_event_sequence"),
                Alias::new("accumulated_output_bytes"),
                Alias::new("shutdown_grace_nanos"),
                Alias::new("value_limits_json"),
            ]);
        let mut event_insert = Query::insert();
        event_insert
            .into_table(Alias::new("program_run_events"))
            .columns([
                Alias::new("workspace_id"),
                Alias::new("run_id"),
                Alias::new("sequence"),
                Alias::new("event_type"),
                Alias::new("occurred_at_unix_nanos"),
                Alias::new("terminal_state"),
                Alias::new("output_bytes"),
            ]);
        let mut interaction_insert = Query::insert();
        interaction_insert
            .into_table(Alias::new("task_interactions"))
            .columns([
                Alias::new("id"),
                Alias::new("workspace_id"),
                Alias::new("task_id"),
                Alias::new("principal_id"),
                Alias::new("principal_kind"),
                Alias::new("kind"),
                Alias::new("intent"),
                Alias::new("started_at_unix_nanos"),
                Alias::new("completed_at_unix_nanos"),
                Alias::new("outcome"),
                Alias::new("evidence_json"),
                Alias::new("response_bytes"),
                Alias::new("run_id"),
            ]);
        let mut inserted_runs = false;
        for index in range {
            let at = START.checked_add(Duration::from_secs(index)).unwrap().get();
            bad_tasks.values_panic([
                Expr::val(format!("bad-task-{index:03}")),
                Expr::val(fixture.workspace.to_string()),
                Expr::val(fixture.actor.principal().id().as_str()),
                Expr::val(fixture.actor.principal().kind().as_storage_str()),
                Expr::val(format!("Corrupt skipped Task {index}")),
                Expr::val(at),
                Expr::val(at),
            ]);
            if skip_first_run && index == 1 {
                continue;
            }
            inserted_runs = true;
            let run_id = uuid::Uuid::new_v4().to_string();
            let evidence = tpl_evidence_json.replace(&template_run.to_string(), &run_id);
            run_insert.values_panic([
                Expr::val(run_id.clone()),
                Expr::val(fixture.workspace.to_string()),
                Expr::val(fixture.actor.principal().id().as_str()),
                Expr::val(fixture.actor.principal().kind().as_storage_str()),
                Expr::val("succeeded"),
                Expr::val(at),
                Expr::val(tpl_deadline.map(|d| at + Ord::max(d - tpl_accepted, 1))),
                Expr::val(tpl_claim.clone()),
                Expr::val(tpl_exec_started.map(|_| at)),
                Expr::val(Some(at)),
                Expr::val(tpl_final_value.clone()),
                Expr::val(tpl_next_seq),
                Expr::val(tpl_output_bytes),
                Expr::val(tpl_grace),
                Expr::val(tpl_limits.clone()),
            ]);
            event_insert.values_panic([
                Expr::val(fixture.workspace.to_string()),
                Expr::val(run_id.clone()),
                Expr::val(tpl_event_seq),
                Expr::val(tpl_event_type.as_str()),
                Expr::val(at),
                Expr::val(tpl_event_state.clone()),
                Expr::val(tpl_event_bytes),
            ]);
            interaction_insert.values_panic([
                Expr::val(uuid::Uuid::new_v4().to_string()),
                Expr::val(fixture.workspace.to_string()),
                Expr::val(host_task.id().to_string()),
                Expr::val(fixture.actor.principal().id().as_str()),
                Expr::val(fixture.actor.principal().kind().as_storage_str()),
                Expr::val("submit"),
                Expr::val(format!("Associated Run {index}")),
                Expr::val(at),
                Expr::val(Some(at)),
                Expr::val("succeeded"),
                Expr::val(Some(evidence)),
                Expr::val(Some(0_i64)),
                Expr::val(Some(run_id)),
            ]);
        }
        tx.execute(bad_tasks).await.unwrap();
        if inserted_runs {
            tx.execute(run_insert).await.unwrap();
            tx.execute(event_insert).await.unwrap();
            tx.execute(interaction_insert).await.unwrap();
        }
        tx.commit().await.unwrap();
    };

    // Valid older standalone Run at START + 2h and valid newer tail Task at START + 1d.
    clock.set(valid_run_at);
    let valid_run = submit_standalone(&fixture, &fixture.workspace, "return 'standalone';").await;
    fixture.wait_for_terminal(&valid_run).await;
    let valid_task = start_task_at(
        &fixture,
        &clock,
        &fixture.workspace,
        "Valid tail Task",
        valid_task_at,
    )
    .await;

    // Populate N = 3 skipped rows (corrupt Tasks + associated Runs) and measure on a peer
    // connection so background RunExecutor traffic never skews `statements_sent()`.
    insert_skipped_range(1..=3, true).await;
    let peer = Arc::new(fixture.test_database.connect_peer().await.unwrap());
    let measure_first_pass = async || {
        let probe = TaskModule::new(peer.clone(), WorkspaceModule::new(peer.clone()))
            .with_clock(Arc::new(clock.clone()));
        probe.set_sub_agent_retention(sub_agents.clone());
        let before = peer.statements_sent();
        let outcome = probe.expire_history(pass_time, 1).await.unwrap();
        let sent = peer.statements_sent() - before;
        assert_eq!(
            outcome,
            ExpiredHistory {
                groups: 0,
                standalone_runs: 0,
                reached_bound: true,
            }
        );
        assert!(task_exists(&fixture, &fixture.workspace, valid_task.id()).await);
        assert!(run_exists(&fixture, &fixture.workspace, &valid_run).await);
        sent
    };
    let statements_n3 = measure_first_pass().await;

    // Grow skipped backlog 10x to N = 30 and confirm statement count is identical.
    insert_skipped_range(4..=30, false).await;
    let statements_n30 = measure_first_pass().await;
    assert_eq!(
        statements_n3, statements_n30,
        "bounded pass statement count must stay O(bound) regardless of skipped backlog depth"
    );

    // Consecutive bounded passes resume past all 30 corrupt Tasks and 30 associated Runs,
    // expiring the older standalone `valid_run` before the newer `valid_task`.
    let mut deleted_groups = 0;
    let mut deleted_runs = 0;
    let mut saw_run_before_task = false;
    let mut exhausted = false;
    for _ in 0..100 {
        let step = fixture.tasks.expire_history(pass_time, 1).await.unwrap();
        deleted_groups += step.groups;
        deleted_runs += step.standalone_runs;
        if deleted_runs == 1 && deleted_groups == 0 {
            assert!(
                !run_exists(&fixture, &fixture.workspace, &valid_run).await,
                "valid_run expired"
            );
            assert!(
                task_exists(&fixture, &fixture.workspace, valid_task.id()).await,
                "older standalone valid_run must expire before newer valid_task"
            );
            saw_run_before_task = true;
        }
        if !step.reached_bound {
            exhausted = true;
            break;
        }
    }
    assert!(
        exhausted,
        "draining N=30 backlog must finish within 100 passes"
    );
    assert!(saw_run_before_task);
    assert_eq!((deleted_groups, deleted_runs), (1, 1));
    assert!(!task_exists(&fixture, &fixture.workspace, valid_task.id()).await);
    assert!(!run_exists(&fixture, &fixture.workspace, &valid_run).await);

    // Bytewise ID tie-breaking: two expired Tasks at equal timestamp expire in
    // deterministic bytewise ID order (min first while max remains).
    let t_a = start_task_at(&fixture, &clock, &fixture.workspace, "Tie A", tie_at).await;
    let t_b = start_task_at(&fixture, &clock, &fixture.workspace, "Tie B", tie_at).await;
    let (first_id, second_id) = if t_a.id().as_str() < t_b.id().as_str() {
        (t_a.id(), t_b.id())
    } else {
        (t_b.id(), t_a.id())
    };
    let mut expired_first = false;
    for _ in 0..100 {
        let step = fixture
            .tasks
            .expire_history(tie_pass_time, 1)
            .await
            .unwrap();
        if step.groups == 1 {
            expired_first = true;
            break;
        }
        assert!(step.reached_bound, "must reach tie-breaking Tasks");
    }
    assert!(expired_first);
    assert!(!task_exists(&fixture, &fixture.workspace, first_id).await);
    assert!(task_exists(&fixture, &fixture.workspace, second_id).await);
}

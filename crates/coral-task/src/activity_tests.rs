//! Current hierarchy contracts, replacing tests for superseded filters and sort modes.
use super::*;
use coral_db::UnixNanos;
use coral_workspace::{HistoryScope, RequestId, WorkspaceRole};

#[tokio::test]
async fn activity_observation_wakes_for_task_creation_interactions_and_ending() {
    use std::time::Duration;
    let f = Fixture::new().await;
    let mut observation = f.runs.observe_activity(&f.actor).await.unwrap();
    let goal = f.goal().await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), observation.next())
            .await
            .unwrap()
            .unwrap(),
        coral_run::ActivityWake::Changed
    );
    f.commands
        .search(
            &f.search,
            &f.call(&goal, "Find tools"),
            coral_search::SearchInput::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), observation.next())
            .await
            .unwrap()
            .unwrap(),
        coral_run::ActivityWake::Changed
    );
    f.tasks
        .end(
            &f.actor,
            &f.workspace,
            goal.id(),
            TaskOutcome::Success,
            None,
            UnixNanos::new(wall_time()),
        )
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), observation.next())
            .await
            .unwrap()
            .unwrap(),
        coral_run::ActivityWake::Changed
    );
}

/// A retained `save` Attempt's source.
const REPORT: &str = "export default () => 42;";

#[tokio::test]
async fn context_impact_task_total_includes_unloaded_measurements_and_ignores_non_applicable_commands()
 {
    let f = Fixture::new().await;
    let goal = f.goal().await;
    let call = f.call(&goal, "Find tools");
    for _ in 0..2 {
        f.commands
            .search(&f.search, &call, coral_search::SearchInput::default())
            .await
            .unwrap();
    }
    let run = f
        .commands
        .submit(&call, "return 'é';", 30_000)
        .await
        .unwrap();
    f.wait_for_terminal(run.run_id()).await;
    let save = crate::RetainedChange::Save {
        path: "report",
        description: "Save",
        source: REPORT,
    };
    for change in [save, crate::RetainedChange::Delete { path: "report" }] {
        f.commands
            .record_retained(&f.functions, &call, change)
            .await
            .unwrap();
    }
    f.tasks
        .end(
            &f.actor,
            &f.workspace,
            goal.id(),
            TaskOutcome::Success,
            Some("Found an answer"),
            UnixNanos::new(wall_time()),
        )
        .await
        .unwrap();
    let identity = TaskIdentity {
        workspace: f.workspace.clone(),
        task: goal.id().clone(),
    };
    let mut window = InteractionWindow::Start;
    let mut bytes = Vec::new();
    let mut task_totals = Vec::new();
    loop {
        let page = f
            .tasks
            .activity_interactions(&f.runs, &f.actor, &identity, &window, 1, None)
            .await
            .unwrap();
        task_totals.push(page.task.context_impact_bytes());
        bytes.extend(page.rows.iter().map(|row| {
            row.run
                .as_ref()
                .map_or(row.interaction.context_impact_bytes, |run| {
                    run.context_impact_bytes
                })
        }));
        let Some(after) = page.next_after else {
            break;
        };
        window = InteractionWindow::After(after);
    }
    // Searches and the Run's JSON result are measured; retained function authoring is not.
    let [
        Some(first_search),
        Some(second_search),
        Some(run_result),
        None,
        None,
    ] = bytes[..]
    else {
        panic!("unexpected child measurements: {bytes:?}");
    };
    assert_eq!(first_search, second_search);
    assert_eq!(
        usize::try_from(run_result).unwrap(),
        serde_json::to_string("é").unwrap().len()
    );
    let total = Some(first_search + second_search + run_result);
    assert!(
        task_totals.iter().all(|task_total| *task_total == total),
        "every page reports the Task total, including unloaded children: {task_totals:?}"
    );
    let roots = f
        .tasks
        .activity_roots(
            &f.runs,
            &f.actor,
            &HistoryScope::Personal(None),
            &ActivityWindow::Edge,
            1,
            None,
        )
        .await
        .unwrap();
    let ActivityRoot::Task(task) = roots.rows.first().unwrap() else {
        panic!("goal root")
    };
    assert_eq!(task.context_impact_bytes(), total);
}

/// The summary counts context as Activity does: discovery responses add to it, so
/// each caller's share matches their Task total, not their Runs alone.
#[tokio::test]
async fn activity_summary_counts_context_as_the_task_total_does() {
    let f = Fixture::new().await;
    let owner = f.actor.authenticated_user().unwrap().clone();
    let issued = f
        .tasks
        .workspaces
        .create_agent(
            &ChangeContext::new(owner, UnixNanos::new(1), coral_test_support::trace('1')),
            &RequestId::generate(),
            &f.workspace,
            coral_workspace::AgentDisplayName::parse("Worker").unwrap(),
            None,
        )
        .await
        .unwrap();
    let agent = f
        .tasks
        .workspaces
        .authenticate_agent(&f.workspace, issued.credential.expose(), UnixNanos::new(2))
        .await
        .unwrap();
    let goal = f.goal().await;
    let call = f.call(&goal, "Find tools");
    f.commands
        .search(&f.search, &call, coral_search::SearchInput::default())
        .await
        .unwrap();
    let run = f
        .commands
        .submit(&call, "return 'é';", 30_000)
        .await
        .unwrap();
    f.wait_for_terminal(run.run_id()).await;
    let agent_goal = f
        .tasks
        .start(
            &agent,
            &f.workspace,
            TaskIntent::parse("Agent goal").unwrap(),
            UnixNanos::new(3),
        )
        .await
        .unwrap();
    let agent_call = AttributedCommand::new(
        agent.clone(),
        f.workspace.clone(),
        agent_goal.id().clone(),
        TaskIntent::parse("Find agent tools").unwrap(),
    );
    f.commands
        .search(&f.search, &agent_call, coral_search::SearchInput::default())
        .await
        .unwrap();

    let (Some(owner_total), false) = task_impact(&f, &goal).await else {
        panic!("a measured, finished Task")
    };
    let summary = f
        .tasks
        .activity_summary(&f.runs, &f.actor, &f.workspace, 1)
        .await
        .unwrap();
    let share = |principal: &coral_workspace::Principal| {
        summary
            .actors
            .iter()
            .find(|share| share.principal == *principal)
            .map(|share| (share.bytes, share.agent_label.clone()))
    };
    assert_eq!(share(f.actor.principal()), Some((owner_total, None)));
    let agent_total = task_read(&f, &agent_goal)
        .await
        .context_impact_bytes()
        .unwrap();
    assert_eq!(
        share(agent.principal()),
        Some((agent_total, Some("Worker".to_owned())))
    );
    assert_eq!(summary.actors.len(), 2);
    assert_eq!(
        summary.context_impact_bytes,
        Some(owner_total + agent_total)
    );

    let denied = f
        .tasks
        .activity_summary(&f.runs, &agent, &f.workspace, 1)
        .await;
    assert!(
        matches!(
            denied,
            Err(Error::Workspace(coral_workspace::Error::PermissionDenied(
                _
            )))
        ),
        "an Agent cannot read the summary"
    );
}

#[tokio::test]
async fn child_viewports_seek_bounded_history_and_refresh_around_an_authorized_anchor() {
    let f = Fixture::new().await;
    let goal = f.goal().await;
    let call = f.call(&goal, "Read a continuous history");
    let identity = TaskIdentity {
        workspace: f.workspace.clone(),
        task: goal.id().clone(),
    };
    for _ in 0..8 {
        f.commands
            .search(&f.search, &call, coral_search::SearchInput::default())
            .await
            .unwrap();
    }
    let window = InteractionWindow::Viewport {
        offset: 4,
        anchor: None,
        preceding: 1,
    };
    let page = f
        .tasks
        .activity_interactions(&f.runs, &f.actor, &identity, &window, 3, None)
        .await
        .unwrap();
    assert_eq!(page.offset, 4);
    assert_eq!(page.total, 8);
    assert_eq!(page.rows.len(), 3);
    let anchor = page
        .rows
        .get(1)
        .expect("middle child")
        .interaction
        .id
        .clone();
    f.commands
        .search(&f.search, &call, coral_search::SearchInput::default())
        .await
        .unwrap();
    let refreshed = f
        .tasks
        .activity_interactions(
            &f.runs,
            &f.actor,
            &identity,
            &InteractionWindow::Viewport {
                offset: 0,
                anchor: Some(anchor.clone()),
                preceding: 1,
            },
            3,
            None,
        )
        .await
        .unwrap();
    assert_eq!(refreshed.offset, 4);
    assert_eq!(
        refreshed.rows.get(1).expect("middle child").interaction.id,
        anchor
    );
    assert_eq!(refreshed.total, 9);
    let beyond = f
        .tasks
        .activity_interactions(
            &f.runs,
            &f.actor,
            &identity,
            &InteractionWindow::Viewport {
                offset: 99,
                anchor: None,
                preceding: 0,
            },
            3,
            None,
        )
        .await
        .unwrap();
    assert_eq!(beyond.offset, 6);
    assert_eq!(beyond.rows.len(), 3);
}

#[tokio::test]
async fn context_impact_is_partial_while_a_run_runs_and_skips_an_unmeasured_child() {
    let f = Fixture::new().await;
    let goal = f.goal().await;
    assert_eq!(task_impact(&f, &goal).await, (Some(0), false), "empty goal");
    f.commands
        .search(
            &f.search,
            &f.call(&goal, "Find tools"),
            coral_search::SearchInput::default(),
        )
        .await
        .unwrap();
    let (Some(finished), false) = task_impact(&f, &goal).await else {
        panic!("a finished search is measured")
    };
    let running = f
        .commands
        .submit(
            &f.call(&goal, "Wait for execution"),
            "await coral.emit('é'); while (true) {}",
            30_000,
        )
        .await
        .unwrap();
    // The emission is durable, but the running Run still withholds its bytes.
    f.runs
        .observe(
            &f.actor,
            &f.workspace,
            running.run_id(),
            &coral_run::RunObservation::immediate(Some(running.next_cursor().clone()), 1)
                .unwrap()
                .with_wait(std::time::Duration::from_secs(10))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        task_impact(&f, &goal).await,
        (Some(finished), true),
        "a running Run leaves the finished children's partial sum"
    );
    f.cancel(running.run_id()).await;
    let (Some(ended), false) = task_impact(&f, &goal).await else {
        panic!("the ended Run completes the total")
    };
    assert_eq!(
        usize::try_from(ended - finished).unwrap(),
        serde_json::to_string("é").unwrap().len(),
        "the total gains the ended Run's emission"
    );
    let waiting = f
        .commands
        .submit(&f.call(&goal, "Wait again"), "while (true) {}", 30_000)
        .await
        .unwrap();
    f.commands
        .search(
            &f.search,
            &f.call(&goal, "Invalid search"),
            coral_search::SearchInput {
                limit: Some(0),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    let page = f
        .tasks
        .activity_interactions(
            &f.runs,
            &f.actor,
            &TaskIdentity {
                workspace: f.workspace.clone(),
                task: goal.id().clone(),
            },
            &InteractionWindow::Start,
            100,
            None,
        )
        .await
        .unwrap();
    let rejected = &page.rows.last().unwrap().interaction;
    assert_eq!(
        (rejected.kind, rejected.context_impact_bytes),
        (AttemptKind::Search, None),
        "a rejected search is an unmeasured child"
    );
    assert_eq!(
        task_impact(&f, &goal).await,
        (Some(ended), true),
        "an unmeasurable child adds nothing to the measured children's sum"
    );
    f.cancel(waiting.run_id()).await;
}

/// The Task's context impact and partial flag, which both Task reads must agree on.
async fn task_impact(f: &Fixture, goal: &Task) -> (Option<i64>, bool) {
    let roots = f
        .tasks
        .activity_roots(
            &f.runs,
            &f.actor,
            &HistoryScope::Personal(None),
            &ActivityWindow::Edge,
            1,
            None,
        )
        .await
        .unwrap();
    let ActivityRoot::Task(root) = roots.rows.first().unwrap() else {
        panic!("goal root")
    };
    let task = task_read(f, goal).await;
    let impact = (root.context_impact_bytes(), root.context_impact_partial());
    assert_eq!(
        (task.context_impact_bytes(), task.context_impact_partial()),
        impact,
        "Task reads disagree"
    );
    impact
}

/// The owner's read of one Task, as its interaction page carries it.
async fn task_read(f: &Fixture, goal: &Task) -> Task {
    f.tasks
        .activity_interactions(
            &f.runs,
            &f.actor,
            &TaskIdentity {
                workspace: f.workspace.clone(),
                task: goal.id().clone(),
            },
            &InteractionWindow::Start,
            1,
            None,
        )
        .await
        .unwrap()
        .task
}

/// Six goals with tied timestamps in two Workspaces, newest-first by qualified identity.
struct TiedRoots {
    second: coral_workspace::WorkspaceId,
    goals: Vec<Task>,
}

impl TiedRoots {
    async fn new(f: &Fixture) -> Self {
        let second = f.owned_workspace("Second").await;
        let mut goals = Vec::new();
        for workspace in [&f.workspace, &second] {
            for _ in 0..3 {
                goals.push(
                    f.tasks
                        .start(
                            &f.actor,
                            workspace,
                            TaskIntent::parse("Equal intent É_%").unwrap(),
                            UnixNanos::new(10),
                        )
                        .await
                        .unwrap(),
                );
            }
        }
        // All timestamps tie: qualified identity, never intent text, determines the order.
        goals.sort_by_key(|task| (task.workspace_id().to_string(), task.id().to_string()));
        goals.reverse();
        Self { second, goals }
    }

    fn names<'a>(
        tasks: impl IntoIterator<Item = &'a Task>,
    ) -> Vec<(coral_workspace::WorkspaceId, TaskId)> {
        tasks
            .into_iter()
            .map(|task| (task.workspace_id().clone(), task.id().clone()))
            .collect()
    }

    fn in_second(&self) -> impl Iterator<Item = &Task> {
        self.goals
            .iter()
            .filter(|goal| goal.workspace_id() == &self.second)
    }
}

fn root_names(rows: &[ActivityRoot]) -> Vec<(coral_workspace::WorkspaceId, TaskId)> {
    rows.iter()
        .map(|row| match row {
            ActivityRoot::Task(task) => (task.workspace_id().clone(), task.id().clone()),
            ActivityRoot::Run(_) => panic!("Task-only fixture"),
        })
        .collect()
}

#[tokio::test]
async fn root_windows_page_in_qualified_order_around_anchors() {
    let f = Fixture::new().await;
    let roots = TiedRoots::new(&f).await;
    let scope = HistoryScope::Personal(None);
    let window = |window: ActivityWindow| {
        let (tasks, runs, actor, scope) = (&f.tasks, &f.runs, &f.actor, &scope);
        async move {
            tasks
                .activity_roots(runs, actor, scope, &window, 2, None)
                .await
                .unwrap()
        }
    };
    let first = window(ActivityWindow::Edge).await;
    assert!(!first.anchor_unavailable);
    assert!(!first.has_before && first.has_after);
    assert_eq!(
        root_names(&first.rows),
        TiedRoots::names(roots.goals.iter().take(2))
    );
    let next = window(ActivityWindow::After(first.rows.last().unwrap().identity())).await;
    assert!(next.has_before && next.has_after);
    assert_eq!(
        root_names(&next.rows),
        TiedRoots::names(roots.goals.iter().skip(2).take(2))
    );
    let revealed = window(ActivityWindow::At(next.rows.first().unwrap().identity())).await;
    assert!(!revealed.anchor_unavailable);
    assert_eq!(root_names(&revealed.rows), root_names(&next.rows));
    assert!(revealed.has_before && revealed.has_after);
    let previous = window(ActivityWindow::Before(
        next.rows.first().unwrap().identity(),
    ))
    .await;
    assert_eq!(root_names(&previous.rows), root_names(&first.rows));
    assert!(!previous.has_before && previous.has_after);
    assert!(!previous.anchor_unavailable);
}

#[tokio::test]
async fn root_windows_keep_their_rows_when_new_roots_arrive() {
    let f = Fixture::new().await;
    TiedRoots::new(&f).await;
    let scope = HistoryScope::Personal(None);
    let first = f
        .tasks
        .activity_roots(&f.runs, &f.actor, &scope, &ActivityWindow::Edge, 2, None)
        .await
        .unwrap();
    let after = ActivityWindow::After(first.rows.last().unwrap().identity());
    let next = f
        .tasks
        .activity_roots(&f.runs, &f.actor, &scope, &after, 2, None)
        .await
        .unwrap();
    f.tasks
        .start(
            &f.actor,
            &f.workspace,
            TaskIntent::parse("New arrival").unwrap(),
            UnixNanos::new(20),
        )
        .await
        .unwrap();
    let refreshed = f
        .tasks
        .activity_roots(&f.runs, &f.actor, &scope, &after, 2, None)
        .await
        .unwrap();
    assert!(refreshed.has_before && refreshed.has_after);
    assert!(!refreshed.anchor_unavailable);
    assert_eq!(root_names(&refreshed.rows), root_names(&next.rows));
    let retained = ActivityWindow::Records(next.rows.iter().map(ActivityRoot::identity).collect());
    let reading = f
        .tasks
        .activity_roots(&f.runs, &f.actor, &scope, &retained, 2, None)
        .await
        .unwrap();
    assert_eq!(
        root_names(&reading.rows),
        root_names(&next.rows),
        "incoming roots cannot evict retained readers"
    );
    assert!(reading.has_before && reading.has_after);
    assert!(!reading.anchor_unavailable);
    assert!(matches!(
        f.tasks
            .activity_roots(&f.runs, &f.actor, &scope, &retained, 1, None)
            .await,
        Err(Error::InvalidInput(_))
    ));
    for size in [0, 101] {
        assert!(matches!(
            f.tasks
                .activity_roots(&f.runs, &f.actor, &scope, &ActivityWindow::Edge, size, None)
                .await,
            Err(Error::InvalidInput(_))
        ));
    }
}

#[tokio::test]
async fn root_windows_conceal_another_users_private_anchor() {
    let f = Fixture::new().await;
    TiedRoots::new(&f).await;
    let scope = HistoryScope::Personal(None);
    let owner = f.workspace_user("root-owner", WorkspaceRole::Owner).await;
    let private = f
        .tasks
        .start(
            &AuthenticatedPrincipal::user(owner),
            &f.workspace,
            TaskIntent::parse("Other User's private goal").unwrap(),
            UnixNanos::new(30),
        )
        .await
        .unwrap();
    let identity = ActivityIdentity::Task(f.workspace.clone(), private.id().clone());
    for window in [
        ActivityWindow::At(identity.clone()),
        ActivityWindow::Records(vec![identity]),
    ] {
        let concealed = f
            .tasks
            .activity_roots(&f.runs, &f.actor, &scope, &window, 2, None)
            .await
            .unwrap();
        assert!(concealed.anchor_unavailable && concealed.rows.is_empty());
        assert!(!concealed.has_before && !concealed.has_after);
    }
}

#[tokio::test]
async fn root_windows_reauthorize_rows_and_anchors_after_membership_loss() {
    let f = Fixture::new().await;
    let roots = TiedRoots::new(&f).await;
    let scope = HistoryScope::Personal(None);
    let owner = f.workspace_user("root-owner", WorkspaceRole::Owner).await;
    coral_administration::AccessLifecycleModule::new(
        f.tasks.database.clone(),
        f.tasks.workspaces.clone(),
    )
    .remove_workspace_member(
        &ChangeContext::new(owner, UnixNanos::new(40), coral_test_support::trace('1')),
        &f.workspace,
        f.actor.authenticated_user().unwrap().user_id(),
        &IfMatch::any(),
    )
    .await
    .unwrap();
    let lost_task = roots
        .goals
        .iter()
        .find(|goal| goal.workspace_id() == &f.workspace)
        .unwrap()
        .id()
        .clone();
    let lost = ActivityIdentity::Task(f.workspace.clone(), lost_task.clone());
    let surviving = roots.in_second().next().unwrap();
    let retained = f
        .tasks
        .activity_roots(
            &f.runs,
            &f.actor,
            &scope,
            &ActivityWindow::Records(vec![
                lost.clone(),
                ActivityIdentity::Task(surviving.workspace_id().clone(), surviving.id().clone()),
            ]),
            2,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        root_names(&retained.rows),
        TiedRoots::names([surviving]),
        "retained references do not authorize lost content or fill the gap"
    );
    assert!(!retained.anchor_unavailable);
    assert!(!retained.has_before && retained.has_after);
    for window in [
        ActivityWindow::At(lost.clone()),
        ActivityWindow::Records(vec![lost]),
    ] {
        let unavailable = f
            .tasks
            .activity_roots(&f.runs, &f.actor, &scope, &window, 2, None)
            .await
            .unwrap();
        assert!(unavailable.anchor_unavailable && unavailable.rows.is_empty());
        assert!(!unavailable.has_before && !unavailable.has_after);
    }
    assert!(matches!(
        f.tasks
            .activity_interactions(
                &f.runs,
                &f.actor,
                &TaskIdentity {
                    workspace: f.workspace.clone(),
                    task: lost_task,
                },
                &InteractionWindow::Start,
                2,
                None
            )
            .await,
        Err(Error::TaskNotFound)
    ));
    let remaining = f
        .tasks
        .activity_roots(&f.runs, &f.actor, &scope, &ActivityWindow::Edge, 100, None)
        .await
        .unwrap();
    assert_eq!(
        root_names(&remaining.rows),
        TiedRoots::names(roots.in_second())
    );
    assert!(!remaining.has_before && !remaining.has_after && !remaining.anchor_unavailable);
}

#[tokio::test]
async fn empty_root_windows_distinguish_boundaries_from_lost_retained_identities() {
    let f = Fixture::new().await;
    let scope = HistoryScope::Personal(None);
    for window in [ActivityWindow::Edge, ActivityWindow::Records(vec![])] {
        let empty = f
            .tasks
            .activity_roots(&f.runs, &f.actor, &scope, &window, 10, None)
            .await
            .unwrap();
        assert!(empty.rows.is_empty());
        assert!(!empty.anchor_unavailable && !empty.has_before && !empty.has_after);
    }
    let goal = f.goal().await;
    let identity = ActivityIdentity::Task(f.workspace.clone(), goal.id().clone());
    for window in [
        ActivityWindow::Before(identity.clone()),
        ActivityWindow::After(identity.clone()),
        ActivityWindow::Records(vec![]),
    ] {
        let empty = f
            .tasks
            .activity_roots(&f.runs, &f.actor, &scope, &window, 10, None)
            .await
            .unwrap();
        assert!(empty.rows.is_empty());
        assert!(!empty.anchor_unavailable && !empty.has_before && !empty.has_after);
    }
    let retained = f
        .tasks
        .activity_roots(
            &f.runs,
            &f.actor,
            &scope,
            &ActivityWindow::Records(vec![identity.clone()]),
            10,
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(retained.rows.as_slice(), [ActivityRoot::Task(task)] if task.id() == goal.id())
    );
    assert!(!retained.anchor_unavailable && !retained.has_before && !retained.has_after);
    assert!(
        f.tasks
            .expire_group(
                &f.workspace,
                goal.id(),
                UnixNanos::new(20 + HISTORY_RETENTION_NANOS)
            )
            .await
            .unwrap()
    );
    for (window, unavailable) in [
        (ActivityWindow::Edge, false),
        (ActivityWindow::Records(vec![]), false),
        (ActivityWindow::Records(vec![identity.clone()]), true),
        (ActivityWindow::At(identity.clone()), true),
        (ActivityWindow::Before(identity.clone()), true),
        (ActivityWindow::After(identity), true),
    ] {
        let empty = f
            .tasks
            .activity_roots(&f.runs, &f.actor, &scope, &window, 10, None)
            .await
            .unwrap();
        assert!(empty.rows.is_empty());
        assert_eq!(empty.anchor_unavailable, unavailable);
        assert!(!empty.has_before && !empty.has_after);
    }
}

#[tokio::test]
async fn root_and_child_reads_do_not_renew_retention_and_expired_anchors_do_not_fall_back() {
    let f = Fixture::new().await;
    let goal = f.goal().await;
    let identity = TaskIdentity {
        workspace: f.workspace.clone(),
        task: goal.id().clone(),
    };
    let scope = HistoryScope::Personal(None);
    let roots = f
        .tasks
        .activity_roots(&f.runs, &f.actor, &scope, &ActivityWindow::Edge, 10, None)
        .await
        .unwrap();
    let children = f
        .tasks
        .activity_interactions(
            &f.runs,
            &f.actor,
            &identity,
            &InteractionWindow::Start,
            10,
            Some(&scope),
        )
        .await
        .unwrap();
    assert!(matches!(roots.rows.as_slice(), [ActivityRoot::Task(task)] if task.id() == goal.id()));
    assert!(!roots.has_before && !roots.has_after && !roots.anchor_unavailable);
    assert!(children.rows.is_empty() && children.next_after.is_none());
    assert!(
        f.tasks
            .expire_group(
                &f.workspace,
                goal.id(),
                UnixNanos::new(20 + HISTORY_RETENTION_NANOS)
            )
            .await
            .unwrap()
    );
    let expired = f
        .tasks
        .activity_roots(
            &f.runs,
            &f.actor,
            &scope,
            &ActivityWindow::At(roots.rows.first().unwrap().identity()),
            10,
            None,
        )
        .await
        .unwrap();
    assert!(!expired.has_before && !expired.has_after);
    assert!(expired.anchor_unavailable && expired.rows.is_empty());
    assert!(matches!(
        f.tasks
            .activity_interactions(
                &f.runs,
                &f.actor,
                &identity,
                &InteractionWindow::Start,
                10,
                Some(&scope)
            )
            .await,
        Err(Error::TaskNotFound)
    ));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one Agent hierarchy verifies Owner-only authority, exact scope, deletion and owner demotion"
)]
async fn agent_hierarchy_remains_owner_only_after_deletion_and_never_joins_personal_work() {
    let f = Fixture::new().await;
    let owner = f.actor.authenticated_user().unwrap().clone();
    let issued = f
        .tasks
        .workspaces
        .create_agent(
            &ChangeContext::new(
                owner.clone(),
                UnixNanos::new(1),
                coral_test_support::trace('1'),
            ),
            &RequestId::generate(),
            &f.workspace,
            coral_workspace::AgentDisplayName::parse("Worker").unwrap(),
            None,
        )
        .await
        .unwrap();
    let agent = f
        .tasks
        .workspaces
        .authenticate_agent(&f.workspace, issued.credential.expose(), UnixNanos::new(2))
        .await
        .unwrap();
    let goal = f
        .tasks
        .start(
            &agent,
            &f.workspace,
            TaskIntent::parse("Agent goal").unwrap(),
            UnixNanos::new(3),
        )
        .await
        .unwrap();
    let call = AttributedCommand::new(
        agent.clone(),
        f.workspace.clone(),
        goal.id().clone(),
        TaskIntent::parse("Agent submission").unwrap(),
    );
    let run = f
        .commands
        .submit(&call, "return 42;", 60_000)
        .await
        .unwrap();
    let second = f
        .workspace_user("second-history-owner", WorkspaceRole::Owner)
        .await;
    let second_owner = AuthenticatedPrincipal::user(second.clone());
    let scope = HistoryScope::Agent {
        workspace: f.workspace.clone(),
        agent: agent.principal().id().clone(),
    };
    let task = TaskIdentity {
        workspace: f.workspace.clone(),
        task: goal.id().clone(),
    };
    for actor in [&f.actor, &second_owner] {
        let roots = f
            .tasks
            .activity_roots(&f.runs, actor, &scope, &ActivityWindow::Edge, 10, None)
            .await
            .unwrap();
        assert!(
            matches!(roots.rows.as_slice(), [ActivityRoot::Task(task)] if task.id() == goal.id())
        );
        assert!(!roots.has_before && !roots.has_after && !roots.anchor_unavailable);
        let page = f
            .tasks
            .activity_interactions(
                &f.runs,
                actor,
                &task,
                &InteractionWindow::Start,
                1,
                Some(&scope),
            )
            .await
            .unwrap();
        assert_eq!(page.rows.len(), 1);
        assert!(page.next_after.is_none());
        assert_eq!(
            page.rows.first().unwrap().interaction.principal,
            *agent.principal()
        );
        assert!(
            f.tasks
                .activity_roots(
                    &f.runs,
                    actor,
                    &HistoryScope::Personal(None),
                    &ActivityWindow::Edge,
                    10,
                    None
                )
                .await
                .unwrap()
                .rows
                .is_empty()
        );
        assert!(matches!(
            f.tasks
                .activity_interactions(
                    &f.runs,
                    actor,
                    &task,
                    &InteractionWindow::Start,
                    1,
                    Some(&HistoryScope::Personal(None))
                )
                .await,
            Err(Error::TaskNotFound)
        ));
    }
    // An Organization Owner without a Membership is denied like any non-Member.
    for (id, role) in [
        ("organization-owner", OrganizationRole::Owner),
        ("organization-member", OrganizationRole::Member),
    ] {
        let non_member =
            AuthenticatedPrincipal::user(provision_user(f.tasks.database.clone(), id, role).await);
        assert!(matches!(
            f.tasks
                .activity_roots(
                    &f.runs,
                    &non_member,
                    &scope,
                    &ActivityWindow::Edge,
                    10,
                    None
                )
                .await,
            Err(Error::Workspace(coral_workspace::Error::WorkspaceNotFound))
        ));
        assert!(matches!(
            f.tasks
                .activity_interactions(
                    &f.runs,
                    &non_member,
                    &task,
                    &InteractionWindow::Start,
                    1,
                    Some(&scope),
                )
                .await,
            Err(Error::Workspace(coral_workspace::Error::WorkspaceNotFound))
        ));
    }
    assert!(matches!(
        f.tasks
            .activity_roots(&f.runs, &agent, &scope, &ActivityWindow::Edge, 10, None)
            .await,
        Err(Error::Workspace(coral_workspace::Error::PermissionDenied(
            _
        )))
    ));
    assert!(matches!(
        f.tasks
            .inspect_run(
                &f.runs,
                &agent,
                &f.workspace,
                run.run_id(),
                &coral_run::RunInspection {
                    event_limit: 1,
                    ..Default::default()
                }
            )
            .await,
        Err(Error::Run(coral_run::Error::RunNotFound))
    ));
    let wrong_agent = HistoryScope::Agent {
        workspace: f.workspace.clone(),
        agent: coral_workspace::PrincipalId::parse("other-agent").unwrap(),
    };
    assert!(matches!(
        f.tasks
            .activity_interactions(
                &f.runs,
                &f.actor,
                &task,
                &InteractionWindow::Start,
                1,
                Some(&wrong_agent)
            )
            .await,
        Err(Error::TaskNotFound)
    ));
    f.tasks
        .workspaces
        .set_membership(
            &ChangeContext::new(
                second.clone(),
                UnixNanos::new(10),
                coral_test_support::trace('1'),
            ),
            &f.workspace,
            &owner,
            WorkspaceRole::Member,
        )
        .await
        .unwrap();
    assert!(matches!(
        f.tasks
            .activity_roots(&f.runs, &f.actor, &scope, &ActivityWindow::Edge, 10, None)
            .await,
        Err(Error::Workspace(coral_workspace::Error::PermissionDenied(
            _
        )))
    ));
    assert!(matches!(
        f.tasks
            .inspect_run(
                &f.runs,
                &f.actor,
                &f.workspace,
                run.run_id(),
                &coral_run::RunInspection {
                    event_limit: 1,
                    ..Default::default()
                }
            )
            .await,
        Err(Error::Run(coral_run::Error::RunNotFound))
    ));
    coral_administration::AccessLifecycleModule::new(
        f.tasks.database.clone(),
        f.tasks.workspaces.clone(),
    )
    .delete_agent(
        &ChangeContext::new(second, UnixNanos::new(20), coral_test_support::trace('1')),
        &f.workspace,
        agent.principal().id(),
        &IfMatch::any(),
    )
    .await
    .unwrap();
    let roots = f
        .tasks
        .activity_roots(
            &f.runs,
            &second_owner,
            &scope,
            &ActivityWindow::Edge,
            10,
            None,
        )
        .await
        .unwrap();
    assert!(matches!(roots.rows.as_slice(), [ActivityRoot::Task(task)] if task.id() == goal.id()));
    assert!(!roots.has_before && !roots.has_after && !roots.anchor_unavailable);
    let retained = f
        .tasks
        .inspect_run(
            &f.runs,
            &second_owner,
            &f.workspace,
            run.run_id(),
            &coral_run::RunInspection {
                event_limit: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(retained.execution.submitted_source, "return 42;");
    assert_eq!(retained.submission.unwrap().task.task, *goal.id());
}

#[tokio::test]
async fn activity_roots_and_interactions_send_a_constant_number_of_statements_across_page_sizes() {
    let f = Fixture::new().await;
    let submit_and_finish = async |goal: &Task| {
        let run = f
            .commands
            .submit(&f.call(goal, "Run step"), "return 1;", 60_000)
            .await
            .unwrap();
        f.wait_for_terminal(run.run_id()).await;
    };
    let standalone_and_finish = async || {
        let submission = coral_run::RunSubmission::new(
            coral_run::ProgramSource::parse("return 1;").unwrap(),
            coral_run::RunTimeout::from_millis(60_000).unwrap(),
        );
        let run = f
            .runs
            .start(&f.actor, &f.workspace, submission)
            .await
            .unwrap();
        f.wait_for_terminal(run.run_id()).await;
    };
    let search = async |goal: &Task, intent: &str| {
        f.commands
            .search(
                &f.search,
                &f.call(goal, intent),
                coral_search::SearchInput::default(),
            )
            .await
            .unwrap();
    };

    let goal = f.goal().await;
    search(&goal, "Find tools").await;
    submit_and_finish(&goal).await;
    standalone_and_finish().await;

    let scope = HistoryScope::Personal(Some(f.workspace.clone()));
    let identity = TaskIdentity {
        workspace: f.workspace.clone(),
        task: goal.id().clone(),
    };
    let measure = async |expected_roots: usize, expected_interactions: usize| {
        let before = f.test_database.statements_sent();
        let roots = f
            .tasks
            .activity_roots(&f.runs, &f.actor, &scope, &ActivityWindow::Edge, 20, None)
            .await
            .unwrap();
        let root_statements = f.test_database.statements_sent() - before;
        assert_eq!(roots.rows.len(), expected_roots);

        let before = f.test_database.statements_sent();
        let interactions = f
            .tasks
            .activity_interactions(
                &f.runs,
                &f.actor,
                &identity,
                &InteractionWindow::Start,
                20,
                None,
            )
            .await
            .unwrap();
        let interaction_statements = f.test_database.statements_sent() - before;
        assert_eq!(interactions.rows.len(), expected_interactions);
        (root_statements, interaction_statements)
    };

    let (small_roots, small_interactions) = measure(2, 2).await;

    search(&goal, "Find more tools").await;
    for _ in 0..9 {
        submit_and_finish(&goal).await;
    }
    for index in 0..5 {
        let extra = f.goal().await;
        if index % 2 == 0 {
            search(&extra, "Search extra").await;
        }
        standalone_and_finish().await;
    }

    let (large_roots, large_interactions) = measure(12, 12).await;
    assert_eq!(small_roots, large_roots);
    assert_eq!(small_interactions, large_interactions);
}

// Catches: measuring a Task's context totals or reading a bounded child window
// scaling with per-row scans or extra statements when the Task holds hundreds
// of terminal Runs instead of non-Run search records, on SQLite or Postgres.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "populates 355 terminal Runs and 355 search records via portable batch inserts and verifies bounded statements and timing"
)]
async fn a_bounded_activity_read_costs_about_the_same_for_runs_as_for_records() {
    use sea_query::{Alias, Expr, ExprTrait as _, Query};

    type RunTemplateRow = (
        i64,
        Option<i64>,
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<String>,
        i64,
        i64,
        i64,
        String,
    );

    const WINDOW: u16 = 5;
    const TRAILING: usize = 350;
    const TOTAL: usize = (WINDOW as usize) + TRAILING;

    let f = Fixture::new().await;

    let start_goal = async |intent: &str, started_at: i64| {
        f.tasks
            .start(
                &f.actor,
                &f.workspace,
                TaskIntent::parse(intent).unwrap(),
                UnixNanos::new(started_at),
            )
            .await
            .unwrap()
    };

    // 1. Create one real terminal Run and one real search record to use as
    // schema-exact templates for bulk trailing rows.
    let small_runs_goal = start_goal("Small runs", 20).await;
    let first_run = f
        .commands
        .submit(
            &f.call(&small_runs_goal, "Leading run"),
            "return 'ok';",
            60_000,
        )
        .await
        .unwrap();
    f.wait_for_terminal(first_run.run_id()).await;

    let (
        accepted_at,
        deadline_at,
        claim_id,
        exec_started_at,
        terminal_at,
        final_value_json,
        next_event_seq,
        accum_bytes,
        shutdown_grace,
        value_limits_json,
    ): RunTemplateRow = f
        .tasks
        .database
        .fetch_all(
            Query::select()
                .columns([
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
                ])
                .from(Alias::new("program_run_records"))
                .and_where(Expr::col(Alias::new("id")).eq(first_run.run_id().to_string()))
                .to_owned(),
        )
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();

    let (run_evidence_json,): (String,) = f
        .tasks
        .database
        .fetch_all(
            Query::select()
                .column(Alias::new("evidence_json"))
                .from(Alias::new("task_interactions"))
                .and_where(Expr::col(Alias::new("run_id")).eq(first_run.run_id().to_string()))
                .to_owned(),
        )
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();

    let (term_seq, term_event_type, term_state, term_output_bytes): (
        i64,
        String,
        Option<String>,
        i64,
    ) = f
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
                .and_where(Expr::col(Alias::new("run_id")).eq(first_run.run_id().to_string()))
                .and_where(Expr::col(Alias::new("output_bytes")).gt(0_i64))
                .to_owned(),
        )
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();

    // Populate the remaining WINDOW - 1 runs in small_runs_goal, and TOTAL
    // runs in runs_goal, using portable sea_query batch inserts.
    let insert_runs = async |goal: &Task, count: usize, base_time: i64| {
        let mut tx = f.tasks.database.begin().await.unwrap();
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
        for i in 0..count {
            let offset = i64::try_from(i).unwrap() + 1;
            let run_id = uuid::Uuid::new_v4().to_string();
            let started = base_time + offset * 10;
            let completed = started + 5;
            let evidence = run_evidence_json.replace(&first_run.run_id().to_string(), &run_id);
            run_insert.values_panic([
                Expr::val(run_id.clone()),
                Expr::val(f.workspace.to_string()),
                Expr::val(f.actor.principal().id().as_str()),
                Expr::val(f.actor.principal().kind().as_storage_str()),
                Expr::val("succeeded"),
                Expr::val(started),
                Expr::val(deadline_at.map(|d| started + Ord::max(d - accepted_at, 1))),
                Expr::val(claim_id.clone()),
                Expr::val(exec_started_at.map(|_| started + 1)),
                Expr::val(terminal_at.map(|_| completed)),
                Expr::val(final_value_json.clone()),
                Expr::val(next_event_seq),
                Expr::val(accum_bytes),
                Expr::val(shutdown_grace),
                Expr::val(value_limits_json.clone()),
            ]);
            event_insert.values_panic([
                Expr::val(f.workspace.to_string()),
                Expr::val(run_id.clone()),
                Expr::val(term_seq),
                Expr::val(term_event_type.as_str()),
                Expr::val(completed),
                Expr::val(term_state.clone()),
                Expr::val(term_output_bytes),
            ]);
            interaction_insert.values_panic([
                Expr::val(uuid::Uuid::new_v4().to_string()),
                Expr::val(f.workspace.to_string()),
                Expr::val(goal.id().to_string()),
                Expr::val(f.actor.principal().id().as_str()),
                Expr::val(f.actor.principal().kind().as_storage_str()),
                Expr::val("submit"),
                Expr::val("Run step"),
                Expr::val(started),
                Expr::val(completed),
                Expr::val("succeeded"),
                Expr::val(evidence),
                Expr::val(Option::<i64>::None),
                Expr::val(Some(run_id)),
            ]);
        }
        tx.execute(run_insert).await.unwrap();
        tx.execute(event_insert).await.unwrap();
        tx.execute(interaction_insert).await.unwrap();
        tx.commit().await.unwrap();
    };

    insert_runs(&small_runs_goal, usize::from(WINDOW) - 1, accepted_at + 100).await;

    let runs_goal = start_goal("Many runs", 30).await;
    insert_runs(&runs_goal, TOTAL, accepted_at + 10_000).await;

    let records_goal = start_goal("Many records", 40).await;
    f.commands
        .search(
            &f.search,
            &f.call(&records_goal, "Search step"),
            coral_search::SearchInput::default(),
        )
        .await
        .unwrap();
    let (search_evidence_json, search_response_bytes, search_started_at): (
        String,
        Option<i64>,
        i64,
    ) = f
        .tasks
        .database
        .fetch_all(
            Query::select()
                .columns([
                    Alias::new("evidence_json"),
                    Alias::new("response_bytes"),
                    Alias::new("started_at_unix_nanos"),
                ])
                .from(Alias::new("task_interactions"))
                .and_where(Expr::col(Alias::new("task_id")).eq(records_goal.id().to_string()))
                .to_owned(),
        )
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    {
        let mut tx = f.tasks.database.begin().await.unwrap();
        let mut insert = Query::insert();
        insert.into_table(Alias::new("task_interactions")).columns([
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
        for i in 1..TOTAL {
            let offset = i64::try_from(i).unwrap();
            let started = search_started_at + offset * 10;
            insert.values_panic([
                Expr::val(uuid::Uuid::new_v4().to_string()),
                Expr::val(f.workspace.to_string()),
                Expr::val(records_goal.id().to_string()),
                Expr::val(f.actor.principal().id().as_str()),
                Expr::val(f.actor.principal().kind().as_storage_str()),
                Expr::val("search"),
                Expr::val("Search step"),
                Expr::val(started),
                Expr::val(started + 5),
                Expr::val("succeeded"),
                Expr::val(search_evidence_json.clone()),
                Expr::val(search_response_bytes),
                Expr::val(Option::<String>::None),
            ]);
        }
        tx.execute(insert).await.unwrap();
        tx.commit().await.unwrap();
    }

    let per_run_bytes = i64::try_from(final_value_json.as_deref().unwrap().len()).unwrap();
    let per_search_bytes = search_response_bytes.expect("search response bytes");
    let scope = HistoryScope::Personal(Some(f.workspace.clone()));
    let small_runs_id = TaskIdentity {
        workspace: f.workspace.clone(),
        task: small_runs_goal.id().clone(),
    };
    let runs_id = TaskIdentity {
        workspace: f.workspace.clone(),
        task: runs_goal.id().clone(),
    };
    let records_id = TaskIdentity {
        workspace: f.workspace.clone(),
        task: records_goal.id().clone(),
    };

    // Measure statements sent on a dedicated peer connection so background
    // executor statements never skew the count.
    let reads = std::sync::Arc::new(f.test_database.connect_peer().await.unwrap());
    let read_tasks = TaskModule::new(reads.clone(), WorkspaceModule::new(reads.clone()));
    let read_runs = coral_run::RunModule::new(
        coral_outbound::DestinationPolicy::default(),
        reads.clone(),
        WorkspaceModule::new(reads.clone()),
        coral_provider::ProviderModule::with_running_catalog(
            coral_outbound::DestinationPolicy::default(),
            reads.clone(),
            WorkspaceModule::new(reads.clone()),
        ),
        coral_run::RuntimeLimits::default(),
        coral_run::CoralInstanceId::generate(),
    )
    .unwrap();

    let measure_interactions = async |identity: &TaskIdentity| {
        let before = reads.statements_sent();
        let started = std::time::Instant::now();
        let page = read_tasks
            .activity_interactions(
                &read_runs,
                &f.actor,
                identity,
                &InteractionWindow::Start,
                WINDOW,
                None,
            )
            .await
            .unwrap();
        (page, reads.statements_sent() - before, started.elapsed())
    };

    let (small_page, small_stmts, _) = measure_interactions(&small_runs_id).await;
    let (runs_page, runs_stmts, runs_elapsed) = measure_interactions(&runs_id).await;
    let (records_page, records_stmts, records_elapsed) = measure_interactions(&records_id).await;

    let total_i64 = i64::try_from(TOTAL).unwrap();
    assert_eq!(small_page.rows.len(), usize::from(WINDOW));
    assert_eq!(runs_page.rows.len(), usize::from(WINDOW));
    assert_eq!(runs_page.total, total_i64);
    assert!(runs_page.next_after.is_some());
    assert_eq!(
        runs_page.task.context_impact_bytes(),
        Some(total_i64 * per_run_bytes),
        "all trailing Runs are included in the Task total"
    );

    assert_eq!(records_page.rows.len(), usize::from(WINDOW));
    assert_eq!(records_page.total, total_i64);
    assert!(records_page.next_after.is_some());
    assert_eq!(
        records_page.task.context_impact_bytes(),
        Some(i64::try_from(TOTAL).unwrap() * per_search_bytes),
        "all trailing search records are included in the Task total"
    );

    assert_eq!(
        small_stmts, runs_stmts,
        "355 Runs must send the exact same number of statements as 5 Runs"
    );
    assert!(
        runs_stmts <= records_stmts + 2,
        "bounded Run interaction read ({runs_stmts} stmts) must stay bounded vs search records ({records_stmts} stmts)"
    );

    // Measure newest root read (`activity_roots` with limit 1) for both a
    // Runs-heavy Task and a search-records-heavy Task.
    let before = reads.statements_sent();
    let records_roots = read_tasks
        .activity_roots(&read_runs, &f.actor, &scope, &ActivityWindow::Edge, 1, None)
        .await
        .unwrap();
    let records_root_stmts = reads.statements_sent() - before;
    let ActivityRoot::Task(newest_records) = records_roots.rows.first().unwrap() else {
        panic!("records_goal should be the newest root")
    };
    assert_eq!(newest_records.id(), records_goal.id());
    assert_eq!(
        newest_records.context_impact_bytes(),
        Some(i64::try_from(TOTAL).unwrap() * per_search_bytes)
    );

    // Add a newer Runs-heavy Task as the newest root and measure again.
    let newest_runs_goal = start_goal("Newest many runs", 50).await;
    insert_runs(&newest_runs_goal, TOTAL, accepted_at + 100_000).await;
    let before = reads.statements_sent();
    let runs_roots = read_tasks
        .activity_roots(&read_runs, &f.actor, &scope, &ActivityWindow::Edge, 1, None)
        .await
        .unwrap();
    let runs_root_stmts = reads.statements_sent() - before;
    let ActivityRoot::Task(newest_runs) = runs_roots.rows.first().unwrap() else {
        panic!("newest_runs_goal should be the newest root")
    };
    assert_eq!(newest_runs.id(), newest_runs_goal.id());
    assert_eq!(
        newest_runs.context_impact_bytes(),
        Some(i64::try_from(TOTAL).unwrap() * per_run_bytes)
    );
    assert_eq!(
        runs_root_stmts, records_root_stmts,
        "activity_roots for a 355-Run Task must send the same statements as for a 355-record Task"
    );

    // Key lookups keep bounded Run reads in the same order of magnitude as
    // non-Run record reads rather than degrading quadratically.
    let floor = std::time::Duration::from_millis(50);
    assert!(
        runs_elapsed <= records_elapsed.max(floor) * 10,
        "355-Run bounded read ({runs_elapsed:?}) should stay close to 355-record read ({records_elapsed:?})"
    );
}

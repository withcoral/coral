//! Intent search (issue #2760): which roots a query keeps and the matching Runs
//! it names, on both databases.
use super::*;
use coral_db::UnixNanos;
use coral_workspace::HistoryScope;

impl Fixture {
    /// Starts a goal one tick after the previous one, so roots order by start.
    async fn goal_with(&self, intent: &str) -> Task {
        static CLOCK: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(20);
        self.tasks
            .start(
                &self.actor,
                &self.workspace,
                TaskIntent::parse(intent).unwrap(),
                UnixNanos::new(CLOCK.fetch_add(1, std::sync::atomic::Ordering::Relaxed)),
            )
            .await
            .unwrap()
    }

    async fn standalone_run(&self) -> coral_run::RunId {
        self.runs
            .start(
                &self.actor,
                &self.workspace,
                coral_run::RunSubmission::new(
                    coral_run::ProgramSource::parse("return 1;").unwrap(),
                    coral_run::RunTimeout::from_millis(60_000).unwrap(),
                ),
            )
            .await
            .unwrap()
            .run_id()
            .clone()
    }

    async fn searched_roots(
        &self,
        query: &str,
        window: &ActivityWindow,
        limit: u16,
    ) -> ActivityRoots {
        self.tasks
            .activity_roots(
                &self.runs,
                &self.actor,
                &HistoryScope::Personal(None),
                window,
                limit,
                Some(&IntentQuery::parse(query).unwrap()),
            )
            .await
            .unwrap()
    }
}

fn task_matches(rows: &[ActivityRoot]) -> Vec<(TaskId, Option<bool>)> {
    rows.iter()
        .map(|row| match row {
            ActivityRoot::Task(task) => (task.id().clone(), task.intent_matches()),
            ActivityRoot::Run(run) => panic!("standalone Run {} matched a query", run.id),
        })
        .collect()
}

#[tokio::test]
async fn a_query_keeps_tasks_whose_intent_or_run_submission_intent_contains_it() {
    let f = Fixture::new().await;
    let by_task = f.goal_with("Deploy the BILLING service").await;
    let by_run = f.goal_with("Weekly chores").await;
    f.commands
        .submit(&f.call(&by_run, "Rotate billing keys"), "return 1;", 60_000)
        .await
        .unwrap();
    let by_discovery = f.goal_with("Unrelated goal").await;
    f.commands
        .search(
            &f.call(&by_discovery, "Find billing tools"),
            coral_search::SearchInput::default(),
        )
        .await
        .unwrap();
    f.goal_with("Nothing to see").await;
    f.standalone_run().await;

    let page = f
        .searched_roots("  BiLLing ", &ActivityWindow::Edge, 10)
        .await;

    assert_eq!(
        task_matches(&page.rows),
        [
            (by_run.id().clone(), Some(false)),
            (by_task.id().clone(), Some(true)),
        ],
        "a discovery call's intent, a standalone Run and other goals never match"
    );
    assert!(!page.has_before && !page.has_after && !page.anchor_unavailable);
}

#[tokio::test]
async fn queries_match_literally_and_ignore_unicode_case() {
    let f = Fixture::new().await;
    let intents = [
        "Raise quota to 50% now",
        "Raise quota to 500 now",
        "Rename deploy_url",
        "Rename deployXurl",
        "Match a.c and [x] and (y|z)^$ and a-b and \\d\\d",
        "Match abc and x and yz",
        "Été report",
        "ΣΑΣ ledger",
        "ПРИВЕТ team",
        "kelvin scale",
        "\u{10428}\u{10429}\u{1042a} notes",
        "Straße plan",
        "e\u{301}te\u{301} decomposed",
    ];
    let mut goals = Vec::new();
    for intent in intents {
        goals.push((intent, f.goal_with(intent).await));
    }
    for (query, expected) in [
        ("50% n", vec!["Raise quota to 50% now"]),
        ("DEPLOY_", vec!["Rename deploy_url"]),
        ("a.c", vec![intents[4]]),
        ("[x]", vec![intents[4]]),
        ("(Y|Z)^$", vec![intents[4]]),
        ("a-b", vec![intents[4]]),
        ("\\D\\d", vec![intents[4]]),
        // Every character of the query is one character of the intent, in any case.
        ("été", vec!["Été report"]),
        ("ÉTÉ REPORT", vec!["Été report"]),
        ("σας", vec!["ΣΑΣ ledger"]),
        ("привет", vec!["ПРИВЕТ team"]),
        ("\u{212a}ELVIN", vec!["kelvin scale"]),
        ("\u{10400}\u{10401}\u{10402}", vec![intents[10]]),
        ("STRAßE", vec!["Straße plan"]),
        // Simple case folding: one character never folds to several, and a composed
        // character is not its decomposed sequence.
        ("STRASSE", vec![]),
        ("été dec", vec![]),
    ] {
        let page = f.searched_roots(query, &ActivityWindow::Edge, 20).await;
        let found: Vec<_> = task_matches(&page.rows)
            .into_iter()
            .map(|(id, own)| {
                let (intent, _) = goals
                    .iter()
                    .find(|(_, goal)| goal.id() == &id)
                    .expect("a listed goal");
                assert_eq!(own, Some(true), "query {query:?} on {intent:?}");
                *intent
            })
            .collect();
        assert_eq!(found, expected, "query {query:?}");
    }
}

#[tokio::test]
async fn a_run_submission_matches_in_any_unicode_case() {
    let f = Fixture::new().await;
    let goal = f.goal_with("Weekly chores").await;
    for intent in ["Archive ÉCHÉANCES", "Tidy up"] {
        f.commands
            .submit(&f.call(&goal, intent), "return 1;", 60_000)
            .await
            .unwrap();
    }
    let page = f
        .searched_roots("échéance", &ActivityWindow::Edge, 10)
        .await;
    assert_eq!(task_matches(&page.rows), [(goal.id().clone(), Some(false))]);
}

#[tokio::test]
async fn a_query_of_the_longest_length_reads_without_a_database_error() {
    let f = Fixture::new().await;
    // SQLite reads the pattern only when a row reaches it.
    f.goal_with("Weekly chores").await;
    // A character with four case variants, and a character that needs escaping.
    let longest = "θ]".repeat(512);
    let page = f.searched_roots(&longest, &ActivityWindow::Edge, 10).await;
    assert!(page.rows.is_empty());
}

/// A Task's earliest matching Run, its intent, and how many Runs match.
type Matching = Option<(coral_run::RunId, String, u32)>;

/// The matching Runs of each Task row.
fn matching_runs(rows: &[ActivityRoot]) -> Vec<(TaskId, Matching)> {
    rows.iter()
        .map(|row| match row {
            ActivityRoot::Task(task) => (
                task.id().clone(),
                task.matching_runs().map(|matching| {
                    (
                        matching.run.clone(),
                        matching.intent.as_str().to_owned(),
                        matching.count,
                    )
                }),
            ),
            ActivityRoot::Run(run) => panic!("standalone Run {} matched a query", run.id),
        })
        .collect()
}

async fn submitted(f: &Fixture, goal: &Task, intent: &str) -> coral_run::RunId {
    f.commands
        .submit(&f.call(goal, intent), "return 1;", 60_000)
        .await
        .unwrap()
        .run_id()
        .clone()
}

#[tokio::test]
async fn each_task_on_the_page_names_its_earliest_matching_run_and_counts_them() {
    let f = Fixture::new().await;
    let chores = f.goal_with("Weekly chores").await;
    f.commands
        .search(
            &f.call(&chores, "Find invoice tools"),
            coral_search::SearchInput::default(),
        )
        .await
        .unwrap();
    submitted(&f, &chores, "Rotate keys").await;
    let export = submitted(&f, &chores, "Export INVOICES").await;
    submitted(&f, &chores, "Archive invoices").await;
    let both = f.goal_with("Invoice cleanup").await;
    let drop = submitted(&f, &both, "Drop old invoices").await;
    let own = f.goal_with("Invoice audit").await;
    submitted(&f, &own, "Tidy up").await;

    let page = f.searched_roots("invoice", &ActivityWindow::Edge, 10).await;

    assert_eq!(
        matching_runs(&page.rows),
        [
            (own.id().clone(), None),
            (
                both.id().clone(),
                Some((drop, "Drop old invoices".to_owned(), 1))
            ),
            (
                chores.id().clone(),
                Some((export, "Export INVOICES".to_owned(), 2))
            ),
        ]
    );
}

#[tokio::test]
async fn naming_the_matching_runs_takes_one_statement_whatever_the_page_holds() {
    let f = Fixture::new().await;
    for index in 0..6 {
        let goal = f.goal_with(&format!("Billing step {index}")).await;
        let run = submitted(&f, &goal, "Rotate billing keys").await;
        // A Run still executing would send its own statements between two readings.
        f.wait_for_terminal(&run).await;
    }
    let query = IntentQuery::parse("billing").unwrap();
    let statements = async |limit: u16, query: Option<&IntentQuery>| {
        let before = f.test_database.statements_sent();
        let page = f
            .tasks
            .activity_roots(
                &f.runs,
                &f.actor,
                &HistoryScope::Personal(None),
                &ActivityWindow::Edge,
                limit,
                query,
            )
            .await
            .unwrap();
        assert_eq!(page.rows.len(), usize::from(limit));
        f.test_database.statements_sent() - before
    };

    // Every Task matches and there is no standalone Run, so the filtered and the
    // whole list hold the same rows and differ only by the matching-Run read.
    let small = statements(1, Some(&query)).await - statements(1, None).await;
    let large = statements(5, Some(&query)).await - statements(5, None).await;

    assert_eq!((small, large), (1, 1));
}

#[test]
fn a_query_needs_three_to_1024_characters_after_trimming() {
    for (value, accepted) in [
        ("  ab  ", false),
        ("   ", false),
        ("a\0b", false),
        (&"x".repeat(1025), false),
        ("  abc  ", true),
        ("Été", true),
        (&"x".repeat(1024), true),
    ] {
        assert_eq!(
            IntentQuery::parse(value).is_ok(),
            accepted,
            "query {value:?}"
        );
        if !accepted {
            assert!(matches!(
                IntentQuery::parse(value),
                Err(Error::InvalidInput(_))
            ));
        }
    }
}

#[tokio::test]
async fn query_windows_page_only_through_matching_roots_the_caller_may_read() {
    let f = Fixture::new().await;
    let owner = f
        .workspace_user("search-owner", coral_workspace::WorkspaceRole::Owner)
        .await;
    let mut matching = Vec::new();
    let mut other = Vec::new();
    for index in 0..4 {
        matching.push(f.goal_with(&format!("Billing step {index}")).await);
        other.push(f.goal_with(&format!("Unrelated step {index}")).await);
        f.tasks
            .start(
                &AuthenticatedPrincipal::user(owner.clone()),
                &f.workspace,
                TaskIntent::parse("Another User's billing").unwrap(),
                UnixNanos::new(100 + index),
            )
            .await
            .unwrap();
    }
    f.standalone_run().await;
    matching.reverse();
    let matching: [Task; 4] = matching.try_into().unwrap();
    let other: [Task; 4] = other.try_into().unwrap();
    let expected = |range: std::ops::Range<usize>| -> Vec<(TaskId, Option<bool>)> {
        matching
            .iter()
            .skip(range.start)
            .take(range.len())
            .map(|task| (task.id().clone(), Some(true)))
            .collect()
    };
    let identity = |task: &Task| ActivityIdentity::Task(f.workspace.clone(), task.id().clone());

    let first = f.searched_roots("billing", &ActivityWindow::Edge, 2).await;
    assert_eq!(task_matches(&first.rows), expected(0..2));
    assert!(!first.has_before && first.has_after);
    let next = f
        .searched_roots("billing", &ActivityWindow::After(identity(&matching[1])), 2)
        .await;
    assert_eq!(task_matches(&next.rows), expected(2..4));
    assert!(next.has_before && !next.has_after);
    let previous = f
        .searched_roots(
            "billing",
            &ActivityWindow::Before(identity(&matching[2])),
            2,
        )
        .await;
    assert_eq!(task_matches(&previous.rows), expected(0..2));
    let revealed = f
        .searched_roots("billing", &ActivityWindow::At(identity(&matching[1])), 2)
        .await;
    assert_eq!(task_matches(&revealed.rows), expected(1..3));

    let excluded = f
        .searched_roots("billing", &ActivityWindow::At(identity(&other[0])), 2)
        .await;
    assert!(excluded.anchor_unavailable && excluded.rows.is_empty());
    let retained = f
        .searched_roots(
            "billing",
            &ActivityWindow::Records(vec![identity(&other[1]), identity(&matching[3])]),
            2,
        )
        .await;
    assert_eq!(
        task_matches(&retained.rows),
        [(matching[3].id().clone(), Some(true))]
    );
}

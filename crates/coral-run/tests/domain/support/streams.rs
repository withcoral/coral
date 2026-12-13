//! The fixture's view of [`crate::testing`]: one served Run Module per
//! database at a time.
use crate::tests::*;

pub(crate) use crate::testing::Serving;

/// Serves `runs`'s Runs on a Run Executor in the test process.
pub(crate) async fn serve_runs(runs: RunModule) -> (RunModule, Serving) {
    crate::testing::serve_on_run_executor(runs).await
}

impl TestModules {
    /// Serves `runs`'s Runs for as long as this fixture lives, in place of
    /// any Run Module it served before, and returns it: two take loops on
    /// one database would take each other's Runs.
    pub(crate) async fn served(&self, runs: RunModule) -> RunModule {
        let before = std::mem::take(&mut *self.serving.lock().expect("the serving tasks"));
        for serving in before {
            serving.stop().await;
        }
        let (runs, serving) = serve_runs(runs).await;
        self.serving
            .lock()
            .expect("the serving tasks")
            .push(serving);
        runs
    }

    /// Serves this fixture's own Run Module, configured as it is now.
    pub(crate) async fn serve(&mut self) {
        self.runs = self.served(self.runs.clone()).await;
    }

    /// Makes `runs` this fixture's Run Module, served in place of the one
    /// served before.
    pub(crate) async fn replace_runs(&mut self, runs: RunModule) {
        self.runs = self.served(runs).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn serve_on_run_executor_skips_compiler_isolate_for_runs_and_preserves_compiler_limits() {
    let fixture = TestModules::new(Arc::new(ImmediateEngine)).await;
    let limits = coral_run_executor::RunLimits {
        isolate: crate::IsolateLimits::new(128 * 1024 * 1024, 8 * 1024 * 1024)
            .expect("8 MiB compiler heap limit cannot boot TypeScript"),
        ..coral_run_executor::RunLimits::default()
    };
    let (default_runs, default_serving) =
        crate::testing::serve_on_run_executor(fixture.runs.clone()).await;
    let (workspace_id, principal) = fixture
        .user_scope("user:lazy-harness", "Serve Runs without warming compiler")
        .await;
    let accepted = default_runs
        .start(&principal, &workspace_id, submission("(async () => 42)()"))
        .await
        .expect("accept scripted Run");
    let terminal =
        wait_for_terminal(&default_runs, &principal, &workspace_id, accepted.run_id()).await;
    assert!(
        matches!(
            terminal.terminal_outcome(),
            Some(RunTerminalOutcome::Succeeded {
                final_value: FinalValue::Present(value),
            }) if value.as_json() == &serde_json::json!(42)
        ),
        "{terminal:?}"
    );
    assert!(
        !default_serving.compiler_started(),
        "serve_on_run_executor leaves a Run-only executor without a compiler V8 isolate"
    );
    default_serving.stop().await;

    let (bounded_runs, bounded_serving) =
        crate::testing::serve_on_run_executor_within(fixture.runs.clone(), limits).await;
    let accepted = bounded_runs
        .start(&principal, &workspace_id, submission("(async () => 7)()"))
        .await
        .expect("accept second scripted Run");
    let terminal =
        wait_for_terminal(&bounded_runs, &principal, &workspace_id, accepted.run_id()).await;
    assert!(
        matches!(
            terminal.terminal_outcome(),
            Some(RunTerminalOutcome::Succeeded {
                final_value: FinalValue::Present(value),
            }) if value.as_json() == &serde_json::json!(7)
        ),
        "{terminal:?}"
    );
    assert!(
        !bounded_serving.compiler_started(),
        "Run-only execution never boots the 8 MiB compiler isolate"
    );

    // Relaying a compile to the served executor triggers lazy compiler startup
    // under the configured 8 MiB compiler heap budget, which refuses startup.
    let relay = coral_run_executor::LinkServer::new(
        coral_run_executor::Credentials::new(Vec::new()),
        fixture.database.clone(),
        "coral-relay-caller".to_owned(),
    );
    let relay_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind relay listener");
    let relay_compiler = Arc::new(relay.compiler(None));
    let relay_task = tokio::spawn(relay.serve(relay_listener, std::future::pending()));
    let live = fixture.live_runs_compiling_through(relay_compiler);
    let Err(refusal) = live
        .prepare(&principal, &workspace_id, submission("return 42;"))
        .await
    else {
        panic!("8 MiB compiler heap limit must refuse TypeScript startup");
    };
    assert!(
        bounded_serving.compiler_started(),
        "relayed compile starts the lazy compiler"
    );
    assert!(
        matches!(
            &refusal,
            Error::ProgramAdmission(message) if message == "V8 isolate memory limit exceeded"
        ),
        "expected V8 isolate memory limit exceeded from 8 MiB compiler heap limit, got {refusal:?}"
    );
    relay_task.abort();
    bounded_serving.stop().await;
}

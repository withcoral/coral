//! A [`CompilerClient`] that starts its [`InProcessCompiler`] on the first
//! call, so tests that never compile TypeScript start no V8 isolate and
//! modules that share one client start at most one.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use coral_v8::{
    AnalyzedSource, AuthoredToolCompilation, BuiltinTools, CompiledProgram, CoralDeclarations,
    IsolateLimits, LinkedToolSource, SourceReferences,
};
use tokio::sync::watch;

use crate::{AnalysisError, CompileError, CompilerClient, InProcessCompiler};

type StartupResult = Result<Arc<InProcessCompiler>, CompileError>;

/// A [`CompilerClient`] that starts [`InProcessCompiler::new`] on a detached
/// blocking worker during the first [`analyze`](CompilerClient::analyze),
/// [`compile`](CompilerClient::compile) or [`prepare`](CompilerClient::prepare)
/// call.
///
/// Startup is shared across concurrent callers and survives cancellation of the
/// caller that triggered it, so a timed-out or dropped first request never
/// discards an in-flight V8 startup or boots a second compiler isolate.
pub struct LazyTestCompiler {
    limits: IsolateLimits,
    disk_cache: bool,
    compiler: OnceLock<watch::Receiver<Option<StartupResult>>>,
    #[cfg(test)]
    before_start: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Default for LazyTestCompiler {
    fn default() -> Self {
        Self::new()
    }
}

impl LazyTestCompiler {
    /// Creates an unstarted lazy compiler client with
    /// [`IsolateLimits::defaults`].
    #[must_use]
    pub const fn new() -> Self {
        Self::with_limits(IsolateLimits::defaults())
    }

    /// Creates an unstarted lazy compiler client governed by `limits`.
    #[must_use]
    pub const fn with_limits(limits: IsolateLimits) -> Self {
        Self {
            limits,
            disk_cache: false,
            compiler: OnceLock::new(),
            #[cfg(test)]
            before_start: None,
        }
    }

    /// Returns a shared [`CompilerClient`] handle over a new
    /// [`LazyTestCompiler`] with [`IsolateLimits::defaults`] and the
    /// cross-process disk compilation cache enabled.
    #[must_use]
    pub fn client() -> Arc<dyn CompilerClient> {
        Self::client_with_limits(IsolateLimits::defaults())
    }

    /// Returns a shared [`CompilerClient`] handle over a new
    /// [`LazyTestCompiler`] governed by `limits`.
    ///
    /// Default limits enable the cross-process disk compilation cache so
    /// tests whose subject is not the compiler skip booting a fresh V8
    /// compiler isolate on cache hits. Custom limits always run V8 directly.
    #[must_use]
    pub fn client_with_limits(limits: IsolateLimits) -> Arc<dyn CompilerClient> {
        Arc::new(Self {
            limits,
            disk_cache: limits == IsolateLimits::defaults(),
            compiler: OnceLock::new(),
            #[cfg(test)]
            before_start: None,
        })
    }

    fn uses_disk_cache(&self, time_left: Duration) -> bool {
        self.disk_cache && time_left >= super::cache::MIN_CACHED_TIME_LEFT
    }

    /// Returns whether a compilation request has started the underlying
    /// [`InProcessCompiler`].
    #[must_use]
    pub fn is_started(&self) -> bool {
        self.compiler.get().is_some()
    }

    fn start(&self) -> watch::Receiver<Option<StartupResult>> {
        self.compiler
            .get_or_init(|| {
                let (tx, rx) = watch::channel(None);
                let limits = self.limits;
                #[cfg(test)]
                let before_start = self.before_start.clone();
                drop(tokio::task::spawn_blocking(move || {
                    #[cfg(test)]
                    if let Some(hook) = before_start {
                        hook();
                    }
                    let result = InProcessCompiler::new(limits)
                        .map(Arc::new)
                        .map_err(crate::in_process::compile_error);
                    // `self.compiler` retains a receiver for the lifetime of
                    // `LazyTestCompiler`, so `send_replace` records the result
                    // even if every awaiting caller cancelled mid-startup.
                    let _previous = tx.send_replace(Some(result));
                }));
                rx
            })
            .clone()
    }

    async fn compiler_within(
        &self,
        time_left: Duration,
    ) -> Result<(Arc<InProcessCompiler>, Duration), CompileError> {
        let now = tokio::time::Instant::now();
        let deadline = now.checked_add(time_left);
        let mut rx = self.start();
        let startup = if let Some(result) = rx.borrow().as_ref() {
            result.clone()
        } else {
            let waited = match deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, rx.wait_for(Option::is_some))
                    .await
                    .map_err(|_elapsed| CompileError::TimedOut)?,
                None => rx.wait_for(Option::is_some).await,
            };
            waited
                .map_err(|_closed| crate::compiler::STOPPED)?
                .as_ref()
                .expect("wait_for guarantees Option::is_some")
                .clone()
        };
        let compiler = startup?;
        let remaining = deadline.map_or(time_left, |deadline| {
            deadline.saturating_duration_since(tokio::time::Instant::now())
        });
        Ok((compiler, remaining))
    }
}

#[tonic::async_trait]
impl CompilerClient for LazyTestCompiler {
    async fn analyze(
        &self,
        time_left: Duration,
        sources: &[AnalyzedSource],
    ) -> Result<Vec<SourceReferences>, AnalysisError> {
        let cacheable = self.uses_disk_cache(time_left);
        if cacheable && let Some(cached) = super::cache::get_analyze(sources) {
            return cached;
        }
        let (compiler, remaining) = self
            .compiler_within(time_left)
            .await
            .map_err(|error| AnalysisError { index: 0, error })?;
        let result = compiler.analyze(remaining, sources).await;
        if cacheable {
            super::cache::put_analyze(sources, &result);
        }
        result
    }

    async fn compile(
        &self,
        time_left: Duration,
        source: &str,
        linked_tools: &[LinkedToolSource],
        builtin_tools: &BuiltinTools,
        callable: Option<&[String]>,
    ) -> Result<CompiledProgram, CompileError> {
        let cacheable = self.uses_disk_cache(time_left) && callable.is_none();
        if cacheable
            && let Some(cached) =
                super::cache::get_compile(source, linked_tools, builtin_tools, callable)
        {
            return cached;
        }
        let (compiler, remaining) = self.compiler_within(time_left).await?;
        let result = compiler
            .compile(remaining, source, linked_tools, builtin_tools, callable)
            .await;
        if cacheable {
            super::cache::put_compile(source, linked_tools, builtin_tools, callable, &result);
        }
        result
    }

    async fn prepare(
        &self,
        time_left: Duration,
        source: &str,
        builtin_tools: &BuiltinTools,
        declarations: Option<&CoralDeclarations>,
    ) -> Result<AuthoredToolCompilation, CompileError> {
        let cacheable = self.uses_disk_cache(time_left);
        if cacheable
            && let Some(cached) = super::cache::get_prepare(source, builtin_tools, declarations)
        {
            return cached;
        }
        let (compiler, remaining) = self.compiler_within(time_left).await?;
        let result = compiler
            .prepare(remaining, source, builtin_tools, declarations)
            .await;
        if cacheable {
            super::cache::put_prepare(source, builtin_tools, declarations, &result);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use coral_test_support::TEST_COMPILATION_TIMEOUT;

    use super::*;

    impl LazyTestCompiler {
        fn with_before_start(hook: impl Fn() + Send + Sync + 'static) -> Self {
            Self {
                limits: IsolateLimits::defaults(),
                disk_cache: false,
                compiler: OnceLock::new(),
                before_start: Some(Arc::new(hook)),
            }
        }
    }

    #[tokio::test]
    async fn lazy_compiler_starts_v8_only_on_first_compile_call_and_reuses_it() {
        let lazy = LazyTestCompiler::new();
        assert!(!lazy.is_started());
        assert!(lazy.ready().await.expect("ready").is_none());
        assert!(!lazy.is_started(), "ready probe starts no V8 isolate");

        let builtins = BuiltinTools::default();
        let (compiled, prepared) = tokio::join!(
            lazy.compile(TEST_COMPILATION_TIMEOUT, "return 42;", &[], &builtins, None),
            lazy.prepare(
                TEST_COMPILATION_TIMEOUT,
                "export default function answer(): number { return 42; }",
                &builtins,
                None,
            ),
        );
        compiled.expect("first compile starts V8 without blocking async worker");
        prepared.expect("concurrent prepare awaits and shares the warm compiler");
        let (first, _) = lazy
            .compiler_within(TEST_COMPILATION_TIMEOUT)
            .await
            .expect("initialized compiler");

        lazy.analyze(
            TEST_COMPILATION_TIMEOUT,
            &[AnalyzedSource::Program("return 42;".to_owned())],
        )
        .await
        .expect("analyze reuses warm compiler");
        let (second, _) = lazy
            .compiler_within(TEST_COMPILATION_TIMEOUT)
            .await
            .expect("initialized compiler");
        assert!(Arc::ptr_eq(&first, &second));
    }

    #[tokio::test]
    async fn canceling_first_caller_mid_startup_keeps_single_compiler_for_later_callers() {
        let starts = Arc::new(AtomicUsize::new(0));
        let hook_starts = Arc::clone(&starts);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let entered_tx = std::sync::Mutex::new(Some(entered_tx));
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let release_rx = std::sync::Mutex::new(release_rx);

        let lazy = LazyTestCompiler::with_before_start(move || {
            hook_starts.fetch_add(1, Ordering::SeqCst);
            if let Some(tx) = entered_tx.lock().expect("entered lock").take() {
                let _sent = tx.send(());
            }
            release_rx
                .lock()
                .expect("release lock")
                .recv()
                .expect("release startup");
        });

        let builtins = BuiltinTools::default();
        {
            let mut first =
                Box::pin(lazy.compile(TEST_COMPILATION_TIMEOUT, "return 1;", &[], &builtins, None));
            tokio::select! {
                _ = &mut first => panic!("startup should still be gated"),
                entered = entered_rx => entered.expect("startup task entered"),
            }
            // Drop `first` mid-startup to verify cancellation safety.
        }

        // Another caller whose deadline expires before startup finishes times out
        // without starting a second compiler.
        let timed_out = lazy
            .analyze(
                Duration::from_millis(10),
                &[AnalyzedSource::Program("return 1;".to_owned())],
            )
            .await
            .expect_err("startup exceeds short deadline");
        assert_eq!(
            timed_out,
            AnalysisError {
                index: 0,
                error: CompileError::TimedOut,
            }
        );
        assert_eq!(starts.load(Ordering::SeqCst), 1);

        release_tx.send(()).expect("release single startup");
        lazy.compile(TEST_COMPILATION_TIMEOUT, "return 42;", &[], &builtins, None)
            .await
            .expect("later caller receives the warm compiler from the initial startup");
        assert_eq!(starts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn startup_time_counts_against_caller_deadline() {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let entered_tx = std::sync::Mutex::new(Some(entered_tx));
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let release_rx = std::sync::Mutex::new(release_rx);

        let lazy = LazyTestCompiler::with_before_start(move || {
            if let Some(tx) = entered_tx.lock().expect("entered lock").take() {
                let _sent = tx.send(());
            }
            release_rx
                .lock()
                .expect("release lock")
                .recv()
                .expect("release startup");
        });
        let budget = Duration::from_millis(500);
        let startup_elapsed = Duration::from_millis(40);
        let mut call = Box::pin(lazy.compiler_within(budget));
        tokio::select! {
            _ = &mut call => panic!("startup should wait on synchronization gate"),
            entered = entered_rx => entered.expect("startup task entered"),
        }
        tokio::time::advance(startup_elapsed).await;
        release_tx.send(()).expect("release startup");
        let (_compiler, remaining) = call.await.expect("compiler starts within budget");
        assert_eq!(remaining, budget.saturating_sub(startup_elapsed));
    }

    #[tokio::test]
    async fn with_limits_forwards_compiler_heap_budget() {
        let tiny_compiler_limits =
            IsolateLimits::new(128 * 1024 * 1024, 8 * 1024 * 1024).expect("8 MiB minimum limits");
        let client = LazyTestCompiler::client_with_limits(tiny_compiler_limits);
        assert!(client.ready().await.expect("ready").is_none());

        let result = client
            .compile(
                TEST_COMPILATION_TIMEOUT,
                "return 42;",
                &[],
                &BuiltinTools::default(),
                None,
            )
            .await;
        assert!(
            matches!(result, Err(CompileError::MemoryLimit)),
            "expected 8 MiB compiler heap limit to refuse TypeScript startup: {result:?}"
        );
    }

    #[tokio::test]
    async fn run_executor_with_lazy_compiler_links_without_starting_compiler_isolate() {
        let mut coral = crate::testing::ScriptedCoral::start([crate::testing::Answer::Welcome(
            crate::PROTOCOL_LEVEL,
        )])
        .await;
        let limits = crate::RunLimits::default();
        let lazy = Arc::new(LazyTestCompiler::with_limits(limits.isolate));
        let (retire, task) = crate::testing::spawn_run_executor_with_compiler_at(
            coral.address(),
            2,
            limits,
            lazy.clone(),
            None,
        );
        let _welcomed = coral.next_call().await;
        assert!(
            !lazy.is_started(),
            "Run-only test executor starts no warm Program Compiler isolate"
        );
        drop(retire);
        crate::testing::retired(task).await;
    }

    #[tokio::test]
    async fn disk_cache_reuses_deterministic_compilations_without_starting_v8() {
        let first = LazyTestCompiler {
            limits: IsolateLimits::defaults(),
            disk_cache: true,
            compiler: OnceLock::new(),
            before_start: None,
        };
        let builtins = BuiltinTools::default();
        let source = "return 'disk-cache-roundtrip';";
        let tool = "export default function cachedTool(): string { return 'ok'; }";
        let analyzed = first
            .analyze(
                TEST_COMPILATION_TIMEOUT,
                &[AnalyzedSource::Program(source.to_owned())],
            )
            .await
            .expect("analyze populates cache");
        let compiled = first
            .compile(TEST_COMPILATION_TIMEOUT, source, &[], &builtins, None)
            .await
            .expect("compile populates cache");
        let prepared = first
            .prepare(TEST_COMPILATION_TIMEOUT, tool, &builtins, None)
            .await
            .expect("prepare populates cache");
        let rejected = first
            .compile(TEST_COMPILATION_TIMEOUT, "return (;", &[], &builtins, None)
            .await
            .expect_err("syntax rejection populates cache");

        let second = LazyTestCompiler {
            limits: IsolateLimits::defaults(),
            disk_cache: true,
            compiler: OnceLock::new(),
            before_start: None,
        };
        assert_eq!(
            second
                .analyze(
                    TEST_COMPILATION_TIMEOUT,
                    &[AnalyzedSource::Program(source.to_owned())],
                )
                .await
                .expect("cached analyze"),
            analyzed
        );
        let cached_compiled = second
            .compile(TEST_COMPILATION_TIMEOUT, source, &[], &builtins, None)
            .await
            .expect("cached compile");
        assert_eq!(cached_compiled.javascript(), compiled.javascript());
        assert_eq!(cached_compiled.source_map(), compiled.source_map());
        assert_eq!(
            second
                .prepare(TEST_COMPILATION_TIMEOUT, tool, &builtins, None)
                .await
                .expect("cached prepare"),
            prepared
        );
        assert_eq!(
            second
                .compile(TEST_COMPILATION_TIMEOUT, "return (;", &[], &builtins, None)
                .await
                .expect_err("cached syntax rejection"),
            rejected
        );
        assert!(
            !second.is_started(),
            "cache hits must not start a V8 compiler isolate"
        );
    }

    #[tokio::test]
    async fn checked_compile_is_not_poisoned_by_short_deadline_skipping_validation() {
        let source = "return await coral.providers.github.unknown.call({});";
        let callable = vec!["coral.providers.github.repos.get".to_owned()];
        let builtins = BuiltinTools::default();

        // Warm the compiler first so the 1 s deadline leaves <= 1 s for
        // `unknown_tool_calls` (which skips validation under its 1 s reserve),
        // while still allowing the compilation itself to succeed.
        let first = LazyTestCompiler::client();
        first
            .compile(TEST_COMPILATION_TIMEOUT, "return 1;", &[], &builtins, None)
            .await
            .expect("warm first compiler");
        let short = first
            .compile(
                Duration::from_secs(1),
                source,
                &[],
                &builtins,
                Some(&callable),
            )
            .await;
        assert!(
            short.is_ok(),
            "1 s checked compile skips unknown-Tool validation under the 1 s reserve: {short:?}"
        );

        let second = LazyTestCompiler::client();
        let checked = second
            .compile(
                TEST_COMPILATION_TIMEOUT,
                source,
                &[],
                &builtins,
                Some(&callable),
            )
            .await;
        assert!(
            matches!(
                checked,
                Err(CompileError::Diagnostics(
                    crate::Diagnostics::UnknownTools { .. }
                ))
            ),
            "30 s checked compile must still reject unknown Tool calls: {checked:?}"
        );
    }
}

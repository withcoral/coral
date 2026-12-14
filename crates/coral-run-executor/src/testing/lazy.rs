//! A [`CompilerClient`] that starts its [`InProcessCompiler`] on the first
//! call, so tests that never compile TypeScript start no V8 isolate and
//! modules that share one client start at most one.

use std::sync::Arc;
use std::time::Duration;

use coral_v8::{
    AnalyzedSource, AuthoredToolCompilation, BuiltinTools, CompiledProgram, CoralDeclarations,
    IsolateLimits, LinkedToolSource, SourceReferences,
};
use tokio::sync::OnceCell;

use crate::{AnalysisError, CompileError, CompilerClient, InProcessCompiler};

/// A [`CompilerClient`] that starts [`InProcessCompiler::new`] with
/// [`IsolateLimits::default`] on a blocking worker during the first
/// [`analyze`](CompilerClient::analyze), [`compile`](CompilerClient::compile)
/// or [`prepare`](CompilerClient::prepare) call.
#[derive(Default)]
pub struct LazyTestCompiler {
    compiler: OnceCell<Arc<InProcessCompiler>>,
}

impl LazyTestCompiler {
    /// Creates an unstarted lazy compiler client.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            compiler: OnceCell::const_new(),
        }
    }

    /// Returns a shared [`CompilerClient`] handle over a new [`LazyTestCompiler`].
    #[must_use]
    pub fn client() -> Arc<dyn CompilerClient> {
        Arc::new(Self::new())
    }

    async fn compiler(&self) -> &Arc<InProcessCompiler> {
        self.compiler
            .get_or_init(|| async {
                let compiler =
                    tokio::task::spawn_blocking(
                        || InProcessCompiler::new(IsolateLimits::default()),
                    )
                    .await
                    .expect("lazy in-process test compiler starter task")
                    .expect("start lazy in-process test compiler");
                Arc::new(compiler)
            })
            .await
    }
}

#[tonic::async_trait]
impl CompilerClient for LazyTestCompiler {
    async fn analyze(
        &self,
        time_left: Duration,
        sources: &[AnalyzedSource],
    ) -> Result<Vec<SourceReferences>, AnalysisError> {
        self.compiler().await.analyze(time_left, sources).await
    }

    async fn compile(
        &self,
        time_left: Duration,
        source: &str,
        linked_tools: &[LinkedToolSource],
        builtin_tools: &BuiltinTools,
        callable: Option<&[String]>,
    ) -> Result<CompiledProgram, CompileError> {
        self.compiler()
            .await
            .compile(time_left, source, linked_tools, builtin_tools, callable)
            .await
    }

    async fn prepare(
        &self,
        time_left: Duration,
        source: &str,
        builtin_tools: &BuiltinTools,
        declarations: Option<&CoralDeclarations>,
    ) -> Result<AuthoredToolCompilation, CompileError> {
        self.compiler()
            .await
            .prepare(time_left, source, builtin_tools, declarations)
            .await
    }
}

#[cfg(test)]
mod tests {
    use coral_test_support::TEST_COMPILATION_TIMEOUT;

    use super::*;

    #[tokio::test]
    async fn lazy_compiler_starts_v8_only_on_first_compile_call_and_reuses_it() {
        let lazy = LazyTestCompiler::new();
        assert!(!lazy.compiler.initialized());
        assert!(lazy.ready().await.expect("ready").is_none());
        assert!(
            !lazy.compiler.initialized(),
            "ready probe starts no V8 isolate"
        );

        let builtins = BuiltinTools::default();
        let (compiled, prepared) = tokio::join!(
            lazy.compile(TEST_COMPILATION_TIMEOUT, "return 42;", &[], &builtins, None,),
            lazy.prepare(
                TEST_COMPILATION_TIMEOUT,
                "export default function answer(): number { return 42; }",
                &builtins,
                None,
            ),
        );
        compiled.expect("first compile starts V8 without blocking async worker");
        prepared.expect("concurrent prepare awaits and shares the warm compiler");
        let first = Arc::clone(lazy.compiler.get().expect("initialized compiler"));

        lazy.analyze(
            TEST_COMPILATION_TIMEOUT,
            &[AnalyzedSource::Program("return 42;".to_owned())],
        )
        .await
        .expect("analyze reuses warm compiler");
        let second = lazy.compiler.get().expect("initialized compiler");
        assert!(Arc::ptr_eq(&first, second));
    }

    #[tokio::test]
    async fn run_executor_with_lazy_compiler_links_without_starting_compiler_isolate() {
        let mut coral = crate::testing::ScriptedCoral::start([crate::testing::Answer::Welcome(
            crate::PROTOCOL_LEVEL,
        )])
        .await;
        let lazy = Arc::new(LazyTestCompiler::new());
        let (retire, task) = crate::testing::spawn_run_executor_with_compiler_at(
            coral.address(),
            2,
            crate::RunLimits::default(),
            lazy.clone(),
            None,
        );
        let _welcomed = coral.next_call().await;
        assert!(
            !lazy.compiler.initialized(),
            "Run-only test executor starts no warm Program Compiler isolate"
        );
        drop(retire);
        crate::testing::retired(task).await;
    }
}

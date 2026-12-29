//! Durable Program admission and Run execution for Coral.
//!
//! [`RunModule`] consumes current source selections from `coral-tools` and
//! owns accepted source snapshots and execution. It validates exact
//! Principal and Workspace attribution, compiles outside database write
//! transactions, and atomically accepts one complete Program package with
//! `run.started`. An accepted Run waits, `running`, until a take claims it
//! for a Run Executor (ADR 0027), which executes the Program over a Run
//! stream. The Coral Instance that serves the stream hosts the Run's loop
//! (see the `run_stream::run_loop` module): it appends the Run Ledger on
//! every path the Program takes, in chunks, and runs the Run-bound Tool
//! Invocation and Policy Enforcement Point choreography inside its commits.
//!
//! # Interface
//!
//! - [`RunModule::start`] admits a complete package and returns its first
//!   [`RunUpdate`], without a goal or intent parameter.
//! - [`RunModule::prepare`], [`RunModule::accept_in_transaction`], and
//!   [`RunModule::launch`] expose the same admission to an upper-level
//!   transaction owner. Staged acceptance is not proof of commit; launch
//!   reads durable evidence.
//! - [`RunModule::take_runs`] takes waiting Runs for this Coral Instance's
//!   pull streams, and [`RunModule::run_stream_server`] serves their Run
//!   streams.
//! - [`RunModule::observe`] replays bounded authored Emissions/Logs with current
//!   Principal-filtered required actions and terminal data on the final output page.
//!   Bounded waiting ignores internal lifecycle records. Initial observation batches
//!   authored output until human action, terminal state, or the requested deadline.
//! - [`RunModule::cancel`] ends the Run, through the same Principal-specific
//!   visibility rules, in one chunk under its claim and head, whichever Coral
//!   Instance receives it. The Run's loop learns of it from the Run's head
//!   (see the `run_wake` module) and terminates the Program.
//! - [`RunModule::listed_providers`] reads what `coral.listProviders` returns, without a Run.
//! - [`RunModule::activity_entries`] reads bounded chronological child summaries.
//!   Exact Event/Invocation anchors retain their identities. Upper owners can join
//!   authorized read snapshots through transaction facets without Task dependencies.
//!   Context impact subtracts retained Tool Result UTF-8 bytes from Emission,
//!   Log-message, and Final Value bytes. Counts commit with their evidence; summaries
//!   never load those payloads. The child rows carry Emission, Log and Tool Result
//!   bytes; [`RunModule::inspect_run`] adds the Final Value bytes as [`RunContextImpact`].
//!   Running or indeterminate work has no complete total. This estimates payload
//!   impact, not tokens, protocol envelopes, repeated observations, or actual client usage.
//! - [`RunModule::inspect_run`] and [`RunModule::inspect_invocation`] independently
//!   authorize exact retained source, bounded Events, logical arguments, native outcomes,
//!   and historical request references. These reads never renew retention. Retained
//!   Account references survive active waiter detachment and grant no request authority.
//! - [`RunModule::sweep_runs`] is one pass of the Run sweeper: one Coral
//!   Instance at a time, elected by a lease row, ends the Runs past their
//!   deadline, expires the Approval Requests past theirs, puts back the
//!   taken Runs that never started, and releases the Run Executors whose
//!   lease lapsed. On `SQLite`, [`RunModule::sweep_runs_at_boot`] also
//!   releases the local children's rows, up to the pass limit; later passes
//!   release the rest once their leases lapse.
//!   [`RunModule::release_run_executor`] releases one at once. Coral never
//!   resumes a Run.
//! - [`RunModule::shutdown`] refuses new Runs and drains the Run streams. A
//!   dialed Run Executor's stream moves to another Coral Instance once no
//!   dispatch is in flight on it, or at once at the drain's length, when the
//!   Coral Instance it reopens on ends the calls still in flight
//!   `indeterminate`. A local child's stream cannot move: its Run ends
//!   interrupted, or timed out past its deadline, at the drain's length.
//! - [`approval::ApprovalModule`] exposes human-only exact Invocation decisions;
//!   request validity and lifecycle evidence stay behind that separate Interface.
//!
//! The private Run-bound `ToolInvoker` is the sole Program-to-host Tool
//! seam. It retains exact Run, Workspace, Principal, claim, deadline, and
//! limit context; callers do not coordinate Invocation persistence or dispatch.
//!
//! Access removal is owned by Administration. Run retains live dispatch checks,
//! accepted source snapshots, historical attribution, and pending-work settlement.
//!
//! # Invariants
//!
//! Admission resolves one consistent, bounded transitive
//! source closure, initializes each linked module once before the submitted body,
//! and creates no separate Private Tool execution record. Admission failure creates
//! no Run and starts no execution. The deadline begins at the execution-start mark.
//! Exact submitted and linked source, emitted JavaScript, source map, compiler
//! provenance, limits, Run, and `run.started` evidence commit together.
//! Execution code is always loaded from that durable package. The stream's
//! start is the execution-start mark, written under the take's claim, and
//! after it JavaScript is never resumed or replayed. The loop applies the
//! stream's requests (`coral.emit`, the bounded console, admission and
//! Invocation results) in number order against its exact output total and
//! answers the Program at Applied; each chunk commits when none is in
//! flight, predicated on the claim and the head, and stamps its commit time.
//! Above the Applied cap on unrecorded output the Program waits for the
//! chunk. Emissions and Logs remain observable after a later failure.
//! Invocation admission retains its Provider target, arguments, child
//! record, and `invocation.started` in one chunk. The Policy Enforcement
//! Point is one batched check per chunk commit: inside the chunk's transaction
//! it reads the Workspace, Agent/Registration, Provider, policy and Account
//! facts the chunk's ready Invocations share once, holding their rows shared so
//! enforcement checks of other Runs read beside it and an authority writer
//! waits for it, decides each Invocation in memory against those facts, the Run
//! row as the chunk read it and the approval its gate recorded, at one clock
//! sample after the last read, and records every permitted dispatch start in
//! the same commit; it reads the retained Tool by its Generation id and never
//! the Account's material. Decryption and the upstream send run outside
//! every lock, after the pre-send check; a stop that reaches the loop first
//! ends a permitted Invocation as `run_terminated` instead of sending, and an
//! enforcement check not yet committed answers terminated at once. Missing
//! User caller Accounts attach to durable shared connection
//! requests; each Invocation keeps its Run deadline and detaches on selection
//! or terminal cleanup. Approval is requested only after Account selection and
//! before credential resolution. Its first decision and safe lifecycle
//! evidence commit together; decline and expiry also settle the child
//! atomically. Waiting never replays a Program or changes its selected
//! account. An upstream result settles the Program Promise at Applied; a known
//! failure only once it is recorded. A Run cannot complete while any child
//! Invocation is nonterminal.
//! While a Run is nonterminal it has three writers: the loop that holds its
//! stream, the Coral Instance that receives an outside request for it (an
//! approval decision, a cancellation), and the Run sweeper, each under the
//! Run's head, so the first commit wins. A loop learns of another writer
//! only from the head. Only the loop and the sweeper compare a clock: the
//! loop's Run deadline and Approval Request timers are applied in mailbox
//! order (see the `run_stream::run_loop` module), and the sweeper writes
//! what no stream decided in time. A connection request is Account-owned:
//! the Account module records its expiry when a holder reads it, and the
//! loop's timer at its deadline only wakes the Invocations parked on it.
//! Readers show the recorded state beside a deadline and never derive an
//! expiry or a timeout from `now`. A termination is written first, in one
//! chunk that ends the Run's open Invocations, and the Program hears of it
//! after. The first terminal transaction wins. User work remains private;
//! Workspace Owners can observe and cancel Workspace-owned Agent Runs,
//! while an Agent can address only that same Agent's Run in its fixed
//! Workspace. Run identifiers and cursors grant no authority.

mod activity;
mod activity_observation;
mod admission;
pub use activity::{RunEntries, RunEntry, RunEntryAnchor, RunEntryLevel, RunEntryWindow};
pub use activity_observation::{ActivityObservation, ActivityWake};
pub use admission::{PreparedRun, StagedRun};
pub mod approval;
mod approval_history;
mod approval_history_repository;
pub use approval_history::{
    Approver, SettledApproval, SettledApprovals, SettledCursor, SettledOutcome,
};
mod approval_repository;
mod builtin;
pub use builtin::{PrivateTools, RunStop, SubAgentCaller, SubAgentError, SubAgentTools};
mod enforcement;
mod engine;
mod error;
mod execution;
mod history;
mod human_interface;
pub use history::{
    InvocationParent, InvocationStatus, InvocationSummary, RunSummaries, RunSummary, ToolKind,
};
pub use human_interface::{HumanInterfaceUrl, HumanInterfaceUrlError};
mod instance;
pub use instance::CoralInstanceId;
pub mod history_repository;
mod inspection;
mod inspection_repository;
pub use inspection::{
    InvocationDetail, InvocationOutcome, RunContextImpact, RunDetail, RunEventDetail,
    RunInspection, SharedSourceSnapshot, SourceSnapshot,
};
mod invocation;
mod invocation_lifecycle;
mod invocation_repository;
mod lifecycle;
mod observation;
mod program_output;
mod queue;
pub use queue::RUN_QUEUE_INTERVAL;
mod required_actions;
mod required_actions_repository;
pub mod retention;
mod run_repository;
mod run_stream;
mod run_wake;
mod shutdown;
mod source_location_repository;
mod summary;
mod summary_repository;
mod sweep;
pub mod usage;
pub use sweep::{RUN_SWEEP_INTERVAL, Swept};
mod take;
mod termination;
#[cfg(any(test, feature = "test-support"))]
pub mod testing;
mod tool_result_shape;
pub use tool_result_shape::{ToolResultShape, ToolResultShapes};
mod trace;
mod types;

use std::sync::Arc;
use std::time::Duration;

use coral_db::{Database, Transaction};
use coral_workspace::{
    AuthenticatedPrincipal, WorkspaceAction, WorkspaceId, WorkspaceModule, WorkspaceRole,
};

pub use coral_v8::{IsolateLimits, ProgramError, ProgramToolError};
pub use coral_value::ValueLimits;
use engine::{ProgramEngine, V8ProgramEngine};
pub use error::{CoralFailure, Error, Rejection};
use execution::ExecutionPolicy;
#[cfg(test)]
use execution::{ExecutionObserver, NoopExecutionObserver};
#[cfg(test)]
use invocation::{InvocationObserver, NoopInvocationObserver};
use invocation::{ProductionUpstream, UpstreamSender};
pub use required_actions::{
    ActionCursor, ActionPage, ActionSummary, QueueCursor, QueuedAction, RequiredAction,
    RequiredActionCounts, RequiredActionKind, RequiredActionNotification, RequiredActionRequest,
    RequiredActionSetRevision, RequiredActions, RequiredActor,
};
use run_stream::run_loop::Loops;
pub use summary::{
    ActivitySummary, ActorContext, ApprovalDecisions, CallOutcomes, CallerCalls, MAX_SUMMARY_DAYS,
    StoppedTool, SummaryWindow, ToolAddress, ToolCalls,
};
pub use types::{
    AppliedOutputCap, CHUNK_BYTES_CAP, CHUNK_EVENTS_CAP, COMBINED_TYPESCRIPT_MAX_BYTES,
    COMPILATION_TIMEOUT, EMITTED_JAVASCRIPT_MAX_BYTES, FanOutLimit, FinalValue, HeldRunId,
    InvocationId, InvocationResultKind, LINKED_TOOL_MAX_COUNT, PROGRAM_LOG_MESSAGE_MAX_BYTES,
    PROGRAM_SOURCE_MAX_BYTES, ProgramLogLevel, ProgramSource, ProgramValue, RUN_EVENT_PAGE_MAX,
    RUN_TIMEOUT_MAX_MS, RunCpuBudget, RunCursor, RunEvent, RunEventKind, RunFailure,
    RunFailureCode, RunId, RunObservation, RunOutbound, RunState, RunSubmission,
    RunTerminalOutcome, RunTimeout, RunUpdate, RunUpdatePage, RuntimeLimits, SOURCE_MAP_MAX_BYTES,
    ShutdownDrain, SourceDocument, SourceLocation,
};

#[cfg(test)]
struct TestObservers {
    invocation: Arc<dyn InvocationObserver>,
    execution: Arc<dyn ExecutionObserver>,
}

#[cfg(test)]
impl TestObservers {
    fn new(invocation: Arc<dyn InvocationObserver>, execution: Arc<dyn ExecutionObserver>) -> Self {
        Self {
            invocation,
            execution,
        }
    }
}

/// Shared domain dependencies retained across a [`RunModule`] and its Run-bound
/// [`ToolInvoker`](invocation::ToolInvoker) instances.
#[derive(Clone)]
pub(crate) struct RunShared {
    pub(crate) accounts: Option<coral_provider::account::AccountModule>,
    pub(crate) providers: coral_provider::ProviderModule,
    pub(crate) policies: coral_policy::ToolPolicyModule,
    pub(crate) provider_renamer: Option<Arc<dyn coral_provider::ProviderRenamer>>,
    pub(crate) private_tools: Option<PrivateTools>,
    /// Shared by every clone, so one call wires them all.
    pub(crate) sub_agents: builtin::SubAgentSlot,
    pub(crate) human_interface: Option<HumanInterfaceUrl>,
    /// What `coral.search` discovers through.
    pub(crate) search: coral_search::UniversalSearchModule,
    pub(crate) database: Arc<Database>,
    pub(crate) workspaces: WorkspaceModule,
    pub(crate) upstream: Arc<dyn UpstreamSender>,
    pub(crate) clock: Arc<dyn coral_db::Clock>,
    #[cfg(test)]
    pub(crate) invocation_observer: Arc<dyn InvocationObserver>,
}

/// Durable Program Run lifecycle Module.
#[derive(Clone)]
pub struct RunModule {
    pub(crate) shared: Arc<RunShared>,
    cloud: Option<coral_cloud::CloudModule>,
    engine: Arc<dyn ProgramEngine>,
    execution_policy: ExecutionPolicy,
    value_limits: coral_value::ValueLimits,
    applied_output_cap: AppliedOutputCap,
    fan_out_limit: FanOutLimit,
    shutdown_drain: ShutdownDrain,
    cpu_budget: Option<RunCpuBudget>,
    /// The deadline for one Program compilation, from admission's start.
    compilation_timeout: std::time::Duration,
    /// The Coral Instance this module runs in; a Run row it claims records it.
    instance: CoralInstanceId,
    /// The wake-up reader of the Run streams' loops on this Coral Instance.
    wakes: run_wake::RunWakes,
    /// This Coral Instance's pull streams, which its Shutdown Drain closes.
    pull_streams: Option<coral_run_executor::PullStreams>,
    loops: Loops,
    admission: shutdown::Admission,
    #[cfg(test)]
    execution_observer: Arc<dyn ExecutionObserver>,
}

impl RunModule {
    /// Builds the runtime as [`Self::with_compiler_client`] does for tests.
    ///
    /// With default [`coral_v8::IsolateLimits`], compilation uses a lazy
    /// in-process compiler that boots on first compile (deferring compiler
    /// startup and initialization errors until then). Custom isolate limits
    /// start a dedicated in-process compiler immediately.
    ///
    /// # Errors
    /// Returns an initialization error when the HTTP client cannot start, or
    /// when a custom-limits in-process compiler fails to initialize.
    #[cfg(any(test, feature = "test-support"))]
    pub fn new(
        policy: coral_outbound::DestinationPolicy,
        database: Arc<Database>,
        workspaces: WorkspaceModule,
        providers: coral_provider::ProviderModule,
        limits: RuntimeLimits,
        instance: CoralInstanceId,
    ) -> Result<Self, Error> {
        let compiler: Arc<dyn coral_run_executor::CompilerClient> =
            if limits.isolate() == coral_v8::IsolateLimits::defaults() {
                coral_run_executor::testing::LazyTestCompiler::client()
            } else {
                Arc::new(
                    coral_run_executor::InProcessCompiler::new(limits.isolate())
                        .map_err(|error| Error::ProgramRuntimeUnavailable(error.to_string()))?,
                )
            };
        Self::with_compiler_client(
            RunOutbound::new(policy),
            database,
            workspaces,
            providers,
            limits,
            compiler,
            instance,
        )
    }

    /// Builds the runtime with the deployment's outbound policy, runtime
    /// limits, and `compiler`, the Coral Instance's compiler client. Built-in
    /// Tools prepare Setups through `providers`, the bootstrap's Provider
    /// Module. `instance` is the Coral Instance the process runs as, which
    /// every Run stream it serves records. Each accepted Run waits,
    /// `running`, until a take claims it for a Run Executor (ADR 0027).
    ///
    /// # Errors
    /// Returns an initialization error when the HTTP client cannot start.
    pub fn with_compiler_client(
        outbound: RunOutbound,
        database: Arc<Database>,
        workspaces: WorkspaceModule,
        providers: coral_provider::ProviderModule,
        limits: RuntimeLimits,
        compiler: Arc<dyn coral_run_executor::CompilerClient>,
        instance: CoralInstanceId,
    ) -> Result<Self, Error> {
        let wakes = run_wake::RunWakes::new(database.clone());
        let shared = Arc::new(RunShared {
            accounts: None,
            providers,
            policies: coral_policy::ToolPolicyModule::new(database.clone(), workspaces.clone()),
            provider_renamer: None,
            private_tools: None,
            sub_agents: Arc::default(),
            human_interface: None,
            search: coral_search::UniversalSearchModule::new(database.clone(), workspaces.clone()),
            database,
            workspaces,
            upstream: Arc::new(
                ProductionUpstream::new(outbound.policy())?
                    .with_attribution_headers(outbound.attribution_headers()),
            ),
            clock: Arc::new(coral_db::SystemClock),
            #[cfg(test)]
            invocation_observer: Arc::new(NoopInvocationObserver),
        });
        Ok(Self {
            shared,
            cloud: None,
            engine: Arc::new(V8ProgramEngine::with_compiler(compiler)),
            execution_policy: ExecutionPolicy::production(),
            value_limits: coral_value::ValueLimits::default(),
            applied_output_cap: limits.applied_output_cap(),
            fan_out_limit: limits.fan_out_limit(),
            shutdown_drain: limits.shutdown_drain(),
            cpu_budget: limits.cpu_budget(),
            compilation_timeout: limits.compilation_timeout(),
            instance,
            wakes,
            pull_streams: None,
            loops: Loops::default(),
            admission: shutdown::Admission::default(),
            #[cfg(test)]
            execution_observer: Arc::new(NoopExecutionObserver),
        })
    }

    /// Stamps Run acceptance, deadlines, and sweeps with `clock`.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn coral_db::Clock>) -> Self {
        Arc::make_mut(&mut self.shared).clock = clock;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_adapters(
        database: Arc<Database>,
        workspaces: WorkspaceModule,
        providers: coral_provider::ProviderModule,
        engine: Arc<dyn ProgramEngine>,
        upstream: Arc<dyn UpstreamSender>,
        clock: Arc<dyn coral_db::Clock>,
        observers: TestObservers,
    ) -> Self {
        let wakes = run_wake::RunWakes::new(database.clone());
        let shared = Arc::new(RunShared {
            accounts: None,
            providers,
            policies: coral_policy::ToolPolicyModule::new(database.clone(), workspaces.clone()),
            provider_renamer: None,
            private_tools: None,
            sub_agents: Arc::default(),
            human_interface: None,
            search: coral_search::UniversalSearchModule::new(database.clone(), workspaces.clone()),
            database,
            workspaces,
            upstream,
            clock,
            invocation_observer: observers.invocation,
        });
        Self {
            shared,
            cloud: None,
            engine,
            execution_policy: ExecutionPolicy::testing(),
            value_limits: coral_value::ValueLimits::default(),
            applied_output_cap: AppliedOutputCap::default(),
            fan_out_limit: FanOutLimit::default(),
            shutdown_drain: ShutdownDrain::default(),
            cpu_budget: None,
            compilation_timeout: coral_test_support::TEST_COMPILATION_TIMEOUT,
            instance: CoralInstanceId::generate(),
            wakes,
            pull_streams: None,
            loops: Loops::default(),
            admission: shutdown::Admission::default(),
            execution_observer: observers.execution,
        }
    }

    /// Drains `streams`, this Coral Instance's pull streams, in its Shutdown
    /// Drain ([`Self::shutdown`]).
    #[must_use]
    pub fn with_pull_streams(mut self, streams: coral_run_executor::PullStreams) -> Self {
        self.pull_streams = Some(streams);
        self
    }

    /// Enables fixed/caller credential resolution and User connection waits.
    /// Without this dependency, credential-bearing Invocations fail closed.
    #[must_use]
    pub fn with_accounts(mut self, accounts: coral_provider::account::AccountModule) -> Self {
        Arc::make_mut(&mut self.shared).accounts = Some(accounts);
        self
    }

    /// Lets `coral.updateProvider` rename a Provider, through the
    /// workflow Reef renames with. Without it, such a call fails with
    /// `tool_unavailable`.
    #[must_use]
    pub fn with_provider_renamer(
        mut self,
        renamer: Arc<dyn coral_provider::ProviderRenamer>,
    ) -> Self {
        Arc::make_mut(&mut self.shared).provider_renamer = Some(renamer);
        self
    }

    /// The Coral Instance this module runs in, which its link names too.
    #[must_use]
    pub const fn instance(&self) -> &CoralInstanceId {
        &self.instance
    }

    /// Lets `coral.addCustomTool`, `updateCustomTool` and `removeCustomTool` author the
    /// invoking Principal's Private Tools. Without it, such a call fails
    /// with `tool_unavailable`.
    #[must_use]
    pub fn with_private_tools(mut self, private_tools: PrivateTools) -> Self {
        Arc::make_mut(&mut self.shared).private_tools = Some(private_tools);
        self
    }

    /// Lets `coral.agent` and `coral.cancelAgent` reach the Sub-agent, from
    /// every clone of this module. Only the first call sets it; without it,
    /// such a call fails with `tool_unavailable`.
    pub fn set_sub_agent_tools(&self, tools: Arc<dyn SubAgentTools>) {
        let _already_set = self.shared.sub_agents.set(tools);
    }

    /// Makes `coral.search` discover through `search`, the process's one
    /// search module, so a search inside a Program ranks as every other
    /// search of the process does. Without it, `coral.search` ranks by words
    /// alone.
    #[must_use]
    pub fn with_search(mut self, search: coral_search::UniversalSearchModule) -> Self {
        Arc::make_mut(&mut self.shared).search = search;
        self
    }

    /// Names the Reef origin that built-in Tool Results link to. Only the
    /// runtime that launches Programs needs it; without it, a built-in
    /// Tool fails as `tool_unavailable`.
    #[must_use]
    pub fn with_human_interface(mut self, human_interface: HumanInterfaceUrl) -> Self {
        Arc::make_mut(&mut self.shared).human_interface = Some(human_interface);
        self
    }

    /// Wires managed-service (`[cloud]`) upfront pause checks and durable
    /// 5-minute UTC Execution bucket counting into Program Run acceptance.
    #[must_use]
    pub fn with_cloud(mut self, cloud: coral_cloud::CloudModule) -> Self {
        self.cloud = Some(cloud);
        self
    }

    /// Selects deployment limits for future admissions; existing Runs retain theirs.
    #[must_use]
    pub const fn with_value_limits(mut self, limits: coral_value::ValueLimits) -> Self {
        self.value_limits = limits;
        self
    }

    /// Returns the limits advertised for new Runs.
    #[must_use]
    pub const fn value_limits(&self) -> coral_value::ValueLimits {
        self.value_limits
    }

    /// Replaces the Applied cap on a built module.
    #[cfg(test)]
    pub(crate) const fn with_applied_output_cap(mut self, cap: AppliedOutputCap) -> Self {
        self.applied_output_cap = cap;
        self
    }

    /// Returns the Applied cap new loops decide against.
    #[must_use]
    pub const fn applied_output_cap(&self) -> AppliedOutputCap {
        self.applied_output_cap
    }

    /// Replaces the Fan-out Limit on a built module.
    #[cfg(test)]
    pub(crate) const fn with_fan_out_limit(mut self, limit: FanOutLimit) -> Self {
        self.fan_out_limit = limit;
        self
    }

    /// Replaces the Run CPU Budget on a built module.
    #[cfg(all(test, unix))]
    pub(crate) const fn with_cpu_budget(mut self, budget: RunCpuBudget) -> Self {
        self.cpu_budget = Some(budget);
        self
    }

    /// Returns the Fan-out Limit new loops decide dispatch starts against.
    #[must_use]
    pub const fn fan_out_limit(&self) -> FanOutLimit {
        self.fan_out_limit
    }

    async fn visibility_scope_in_transaction(
        &self,
        transaction: &mut Transaction<'_>,
        actor: &AuthenticatedPrincipal,
        workspace_id: &WorkspaceId,
    ) -> Result<bool, Error> {
        if let Some(user) = actor.authenticated_user() {
            return match self
                .shared
                .workspaces
                .check_in_transaction(transaction, user, workspace_id, WorkspaceAction::Inspect)
                .await
            {
                Ok(evidence) => Ok(evidence.effective_role() == WorkspaceRole::Owner),
                Err(error) if error.denies_access() => Err(Error::RunNotFound),
                Err(error) => Err(error.into()),
            };
        }
        if actor.agent_workspace_id() == Some(workspace_id) {
            Ok(false)
        } else {
            Err(Error::RunNotFound)
        }
    }

    fn now(&self) -> i64 {
        self.shared.clock.now().get()
    }

    /// Whether this process still hosts the Run's loop.
    #[cfg(test)]
    fn has_loop(&self, run_id: &RunId) -> bool {
        self.loops.contains(run_id)
    }

    #[cfg(test)]
    pub(crate) fn set_invocation_observer(&mut self, observer: Arc<dyn InvocationObserver>) {
        Arc::make_mut(&mut self.shared).invocation_observer = observer;
    }

    #[cfg(test)]
    pub(crate) fn set_clock(&mut self, clock: Arc<dyn coral_db::Clock>) {
        Arc::make_mut(&mut self.shared).clock = clock;
    }

    #[cfg(test)]
    async fn count_runs(&self) -> Result<u64, Error> {
        run_repository::count_runs(&self.shared.database).await
    }
}

/// `nanos` as a duration; a negative count is no wait.
fn nanos_duration(nanos: i64) -> Duration {
    Duration::from_nanos(u64::try_from(nanos).unwrap_or(0))
}

#[cfg(test)]
#[path = "../tests/domain/mod.rs"]
mod tests;

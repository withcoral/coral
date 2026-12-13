//! The Program of a Run stream: the Run Executor's requests, read in order
//! on an async task and dispatched through the Run's Tool invoker and
//! output writer. Each request reaches the loop with its number; the
//! answers go back on the stream.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};

use coral_catalog::AuthoredToolKind;
use coral_run_executor::wire::v1::{
    CoralFailure as WireCoralFailure, Fatal, Finish, FinishEnd, InvocationResult, Location,
    LogLevel, Permitted, RunRequest, Started, UpstreamOutcome, complete, finish, invocation_result,
    request, run_request, run_response,
};
use tokio_stream::StreamExt as _;
use tracing::Instrument as _;

mod resume;

use super::{StreamLink, StreamRun};
use crate::engine::{self, ExecutionCompletion};
use crate::execution::ExecutionStop;
use crate::invocation::{
    InvocationHostError, PerformedCall, ToolBody, ToolBodyOutcome, ToolCall, ToolInvoker,
};
use crate::program_output::{ProgramOutputWriteError, ProgramOutputWriter};
use crate::run_stream::run_loop::{LoopHandle, Message, RequestTicket};
use crate::types::{AcceptedRun, HeldRunId, LinkedTool};
use crate::{
    CoralFailure, FinalValue, ProgramLogLevel, Rejection, RunFailure, RunFailureCode, RunModule,
    SourceDocument, SourceLocation,
};

/// The Run Executor's messages on one Run stream.
pub(crate) type Requests = Pin<Box<dyn tokio_stream::Stream<Item = RunRequest> + Send>>;

/// Starts the stream's Program once its start landed: `Started` goes out,
/// and the Run Executor's requests are read until `Finish`, the stream's
/// end, or a message that breaks the protocol.
pub(crate) fn start(
    module: &RunModule,
    accepted: &AcceptedRun,
    stream: &Arc<StreamRun>,
    handle: &LoopHandle,
    invoker: ToolInvoker,
    deadline_at_unix_nanos: i64,
) {
    let Some(requests) = stream
        .requests
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
    else {
        return;
    };
    let now = module.now().unwrap_or(deadline_at_unix_nanos);
    let cpu_budget = module.cpu_budget.and_then(|budget| {
        accepted
            .time_limit_nanos
            .and_then(|limit| budget.below(crate::nanos_duration(limit)))
    });
    stream.link.send(run_response::Message::Started(Started {
        // Rounded up, so the Run Executor's end at the deadline never comes
        // before Coral's: a Finish (deadline reached) times the Run out only
        // once Coral's clock passed it.
        deadline_ms: u64::try_from(
            deadline_at_unix_nanos
                .saturating_sub(now)
                .saturating_add(999_999)
                / 1_000_000,
        )
        .unwrap_or(0),
        cpu_budget_ms: cpu_budget
            .map(|budget| u64::try_from(budget.as_millis()).unwrap_or(u64::MAX)),
    }));
    let span = crate::trace::phase_span(
        accepted.trace.as_ref(),
        &accepted.held_id(),
        crate::trace::Phase::Execute,
    );
    let dispatch = current_subscriber();
    let documents = accepted
        .linked_snapshots
        .iter()
        .filter_map(|(call_path, tool)| {
            let _path = tool.kind.relative_path(call_path)?;
            let tool_id = tool.binding.definition().to_owned();
            let document = match tool.kind {
                AuthoredToolKind::Private => SourceDocument::PrivateTool {
                    private_tool_id: tool_id.clone(),
                },
                AuthoredToolKind::Shared => SourceDocument::SharedTool {
                    shared_tool_id: tool_id.clone(),
                },
            };
            Some((tool_id, document))
        })
        .collect();
    let mut reader = Reader {
        span: span.span().clone(),
        dispatch: dispatch.clone(),
        trace_id: invoker.trace_id(),
        stop: handle.stop(),
        invoker: Arc::new(invoker),
        output: ProgramOutputWriter::new(handle.clone(), accepted.value_limits),
        run_loop: handle.clone(),
        link: stream.link.clone(),
        linked_snapshots: accepted.linked_snapshots.clone(),
        documents,
        performed: Arc::default(),
        completed: HashSet::new(),
        last: 0,
        covered: 0,
    };
    let resume = stream
        .resume
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    if let Some(resume) = resume {
        // Inside the execute span so resumed top-level Performs open their
        // Invocation spans as its children.
        span.span().in_scope(|| reader.resume(resume));
    }
    let value_limits = accepted.value_limits;
    let handle = handle.clone();
    tokio::spawn(with_subscriber(
        dispatch,
        span.instrument(async move {
            let message = match reader.read(requests, value_limits).await {
                // `Finish` reached the loop, or the reader detached it before
                // its calls dropped.
                Read::Finished | Read::Detached => return,
                Read::Violated => {
                    stream_violated(handle.held_id());
                    Message::ProgramEnded(ExecutionCompletion::ProgramHostTerminated)
                }
            };
            handle.send(message);
        }),
    ));
}

pub(super) fn stream_violated(held: &HeldRunId) {
    tracing::warn!(
        coral.run.id = coral_telemetry::safe::id(held),
        "the Run Executor broke the Run stream's protocol; the Run is interrupted"
    );
}

/// The caller's active subscriber when one is set; `None` leaves spawned
/// tasks to find the global subscriber, which may be set later.
fn current_subscriber() -> Option<tracing::Dispatch> {
    tracing::dispatcher::get_default(|dispatch| {
        (!dispatch.is::<tracing::subscriber::NoSubscriber>()).then(|| dispatch.clone())
    })
}

async fn with_subscriber<F: Future>(dispatch: Option<tracing::Dispatch>, future: F) -> F::Output {
    match dispatch {
        Some(dispatch) => {
            tracing::instrument::WithSubscriber::with_subscriber(future, dispatch).await
        }
        None => future.await,
    }
}

/// How reading the requests ended.
enum Read {
    /// `Finish` reached the loop.
    Finished,
    /// The stream ended, or its server retired.
    Detached,
    /// A message broke the protocol.
    Violated,
}

/// A permitted Perform, until `Complete`: the call to complete (or abandon
/// if the Program ends while its body still runs), and its body for child
/// calls.
struct Performed {
    performed: Option<PerformedCall>,
    body: Arc<ToolBody>,
}

impl Performed {
    fn new(performed: PerformedCall) -> Self {
        Self {
            body: performed.body(),
            performed: Some(performed),
        }
    }
}

impl Drop for Performed {
    fn drop(&mut self) {
        if let Some(performed) = self.performed.take() {
            performed.abandon();
        }
    }
}

#[derive(Default)]
struct PerformedCalls {
    inner: Mutex<PerformedState>,
}

#[derive(Default)]
struct PerformedState {
    open: HashMap<u64, Performed>,
    closed: bool,
}

impl PerformedCalls {
    fn insert(&self, number: u64, performed: Performed) {
        let mut state = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if !state.closed {
            state.open.insert(number, performed);
            return;
        }
        drop(state);
        drop(performed);
    }

    fn body(&self, perform: u64) -> Option<Arc<ToolBody>> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .open
            .get(&perform)
            .map(|performed| performed.body.clone())
    }

    fn remove(&self, perform: u64) -> Option<PerformedCall> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .open
            .remove(&perform)
            .and_then(|mut performed| performed.performed.take())
    }

    fn close(&self) {
        let open = {
            let mut state = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            state.closed = true;
            std::mem::take(&mut state.open)
        };
        drop(open);
    }
}

/// The body a request names as its parent.
enum Body {
    Running(Arc<ToolBody>),
    /// A Perform that completed.
    Ended,
    /// A number that is no permitted Perform.
    Unknown,
}

/// A task panic must stop even noncooperative JavaScript, which may otherwise
/// keep running without discovering the host defect.
struct StopPanickingInvocation {
    stop: Arc<ExecutionStop>,
    link: Arc<StreamLink>,
    number: u64,
    answered: bool,
}

impl StopPanickingInvocation {
    fn new(stop: Arc<ExecutionStop>, link: Arc<StreamLink>, number: u64) -> Self {
        Self {
            stop,
            link,
            number,
            answered: false,
        }
    }

    const fn disarm(&mut self) {
        self.answered = true;
    }
}

impl Drop for StopPanickingInvocation {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.stop.request();
            if !self.answered {
                send_outcome(
                    &self.link,
                    self.number,
                    0,
                    invocation_result::Outcome::Fatal(Fatal {}),
                );
            }
        }
    }
}

struct Reader {
    /// The Run's execute span: each Tool Invocation's span is its child.
    span: tracing::Span,
    dispatch: Option<tracing::Dispatch>,
    /// The Run Trace identifier each Coral Failure names to the Program.
    trace_id: Option<String>,
    stop: Arc<ExecutionStop>,
    invoker: Arc<ToolInvoker>,
    output: ProgramOutputWriter,
    run_loop: LoopHandle,
    link: Arc<StreamLink>,
    /// Each linked Private or Shared Tool's complete Call Path to the
    /// definition the Run retained.
    linked_snapshots: HashMap<String, LinkedTool>,
    /// Each linked Tool's retained source document, by the Tool's id.
    documents: HashMap<String, SourceDocument>,
    performed: Arc<PerformedCalls>,
    /// The Performs a `Complete` ended, and on a reopened stream every
    /// Perform its rows record as ended: a later call their bodies make is
    /// refused, not a broken protocol.
    completed: HashSet<u64>,
    /// The last request number read.
    last: u64,
    /// The watermark a reopened stream started from: a resent request at
    /// or below it is committed already.
    covered: u64,
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.performed.close();
    }
}

impl Reader {
    async fn read(
        mut self,
        mut requests: Requests,
        value_limits: coral_value::ValueLimits,
    ) -> Read {
        let mut retired = self.link.retired.subscribe();
        loop {
            let next = tokio::select! {
                biased;
                _ = retired.wait_for(|retired| *retired) => None,
                request = requests.next() => request,
            };
            let request = match next.map(|next| next.message) {
                Some(Some(run_request::Message::Request(request))) => request,
                Some(Some(run_request::Message::OutputRejected(rejected))) => {
                    let (Ok(kind), 1..) = (rejected.kind().try_into(), rejected.count) else {
                        return self.violate();
                    };
                    coral_telemetry::metric::outputs_rejected(kind, rejected.count.into());
                    continue;
                }
                Some(_) => return self.violate(),
                None => {
                    // Before the open Performs drop: their bodies run on.
                    self.run_loop.detach();
                    return Read::Detached;
                }
            };
            // Number 0 is no request: the check below refuses it.
            if (1..=self.covered).contains(&request.number) {
                continue;
            }
            // The Run Executor holds no more than its held cap above the
            // watermark, which never runs ahead of this one.
            let held_cap = u64::try_from(coral_run_executor::HELD_CAP_REQUESTS).unwrap_or(u64::MAX);
            if request.number != self.last + 1
                || request.number > self.link.watermark.load(Ordering::SeqCst) + held_cap
            {
                return self.violate();
            }
            self.last = request.number;
            let number = request.number;
            if let Some(request::Kind::Finish(end)) = request.kind {
                let deadline = end.completion
                    == Some(finish::Completion::End(FinishEnd::DeadlineReached.into()));
                let Some(completion) = completion(end, value_limits) else {
                    return self.violate();
                };
                self.link.finished.store(true, Ordering::SeqCst);
                let message = if deadline {
                    Message::DeadlineReached
                } else {
                    Message::ProgramEnded(completion)
                };
                self.run_loop.send(Message::Request {
                    number,
                    message: Some(Box::new(message)),
                });
                return Read::Finished;
            }
            let ticket = RequestTicket::new(number, self.run_loop.clone());
            let read = match request.kind {
                Some(request::Kind::Finish(_)) | None => None,
                Some(request::Kind::Invoke(invoke)) => self.invoke(number, ticket, invoke),
                Some(request::Kind::Perform(perform)) => self.perform(number, ticket, perform),
                Some(request::Kind::Complete(done)) => self.complete(number, ticket, done),
                Some(request::Kind::Emit(emit)) => {
                    let location = self.location(emit.location);
                    output(self.output.emit(ticket, &emit.value_json, location).await)
                }
                Some(request::Kind::Log(log)) => {
                    let level = log_level(log.level());
                    let location = self.location(log.location);
                    match level {
                        Some(level) => {
                            output(self.output.log(ticket, level, &log.message, location).await)
                        }
                        None => None,
                    }
                }
            };
            if read.is_none() {
                return self.violate();
            }
        }
    }

    /// Resolves the parent body `parent` names, if any, and opens a child
    /// [`ToolCall`] on it synchronously before reading the next stream
    /// request. Returns `None` when `parent` names no permitted Perform.
    fn start_call(
        &self,
        parent: Option<u64>,
        ticket: RequestTicket,
    ) -> Option<Result<ToolCall, InvocationHostError>> {
        match parent.map(|parent| self.body(parent)) {
            None => Some(self.invoker.start(None, ticket)),
            Some(Body::Running(body)) => Some(self.invoker.start(Some(&body), ticket)),
            Some(Body::Ended) => {
                drop(ticket);
                Some(Err(InvocationHostError::Rejected(
                    CoralFailure::ParentInvocationEnded.into(),
                )))
            }
            Some(Body::Unknown) => None,
        }
    }

    /// Starts the Invoke the Program or a permitted Perform's body made.
    fn invoke(
        &self,
        number: u64,
        ticket: RequestTicket,
        invoke: coral_run_executor::wire::v1::Invoke,
    ) -> Option<()> {
        let call = self.start_call(invoke.parent, ticket)?;
        let source_location = self.location(invoke.location);
        self.spawn_answer(number, async move {
            let call = call?;
            let arguments = serde_json::from_str(&invoke.arguments_json).map_err(|_error| {
                InvocationHostError::Rejected(CoralFailure::InvalidInput.into())
            })?;
            call.invoke(&invoke.call_path, arguments, source_location)
                .await
        });
        Some(())
    }

    /// Starts the Perform the Program or a permitted Perform's body made.
    fn perform(
        &self,
        number: u64,
        ticket: RequestTicket,
        perform: coral_run_executor::wire::v1::Perform,
    ) -> Option<()> {
        let call = self.start_call(perform.parent, ticket)?;
        let source_location = self.location(perform.location);
        // Only the linker performs a call, and only to a Tool the Run linked.
        let linked = self
            .linked_snapshots
            .get(&perform.call_path)
            .and_then(|linked| {
                Some((
                    linked.kind.relative_path(&perform.call_path)?.to_owned(),
                    linked.clone(),
                ))
            });
        self.spawn_permit(number, async move {
            let call = call?;
            let Some((relative_path, linked)) = linked else {
                return Err(InvocationHostError::Rejected(Rejection::tool_not_found(
                    &perform.call_path,
                    Vec::new(),
                )));
            };
            let arguments = serde_json::from_str(&perform.arguments_json).map_err(|_error| {
                InvocationHostError::Rejected(CoralFailure::InvalidInput.into())
            })?;
            call.perform(&relative_path, linked, arguments, source_location)
                .await
        });
        Some(())
    }

    fn violate(&self) -> Read {
        self.link.violated.store(true, Ordering::SeqCst);
        Read::Violated
    }

    /// Names the Run's retained source for one call site. A Private or Shared
    /// Tool id without a retained snapshot gives no location rather than a
    /// guess.
    fn location(&self, location: Option<Location>) -> Option<SourceLocation> {
        let location = location?;
        let document = if location.tool_id.is_empty() {
            SourceDocument::Program
        } else {
            self.documents.get(&location.tool_id)?.clone()
        };
        Some(SourceLocation {
            document,
            line: location.line,
            column: location.column,
        })
    }

    /// The body of Perform `perform`, which a request names as its parent.
    fn body(&self, perform: u64) -> Body {
        match self.performed.body(perform) {
            Some(body) => Body::Running(body),
            // A completed Perform's body ended: its later calls are refused.
            None if self.completed.contains(&perform) => Body::Ended,
            None => Body::Unknown,
        }
    }

    /// Spawns `work` inside the Run's execute span and sends request `number`
    /// the answer it settles to.
    fn spawn_answer<F>(&self, number: u64, work: F)
    where
        F: Future<Output = Result<String, InvocationHostError>> + Send + 'static,
    {
        let link = self.link.clone();
        let stop = self.stop.clone();
        let trace_id = self.trace_id.clone();
        let span = self.span.clone();
        let dispatch = self.dispatch.clone();
        // Start independently of stream reads. Run termination owns
        // cancellation and durable child shutdown.
        tokio::spawn(with_subscriber(
            dispatch,
            async move {
                let mut panic_guard =
                    StopPanickingInvocation::new(stop.clone(), link.clone(), number);
                let result = work.await;
                panic_guard.disarm();
                let (bytes, outcome) = match result {
                    Ok(json) => (json.len(), invocation_result::Outcome::ResultJson(json)),
                    Err(error) => (0, host_failure(&stop, trace_id.as_deref(), error)),
                };
                send_outcome(&link, number, bytes, outcome);
            }
            .instrument(span),
        ));
    }

    /// Spawns `work` inside the Run's execute span and sends Perform `number`
    /// its permit once decided, keeping what completes it.
    fn spawn_permit<F>(&self, number: u64, work: F)
    where
        F: Future<Output = Result<PerformedCall, InvocationHostError>> + Send + 'static,
    {
        let link = self.link.clone();
        let performed = self.performed.clone();
        let stop = self.stop.clone();
        let trace_id = self.trace_id.clone();
        let span = self.span.clone();
        let dispatch = self.dispatch.clone();
        tokio::spawn(with_subscriber(
            dispatch,
            async move {
                let mut panic_guard =
                    StopPanickingInvocation::new(stop.clone(), link.clone(), number);
                let result = work.await;
                panic_guard.disarm();
                let outcome = match result {
                    Ok(call) => {
                        performed.insert(number, Performed::new(call));
                        invocation_result::Outcome::Permitted(Permitted {})
                    }
                    Err(error) => host_failure(&stop, trace_id.as_deref(), error),
                };
                send_outcome(&link, number, 0, outcome);
            }
            .instrument(span),
        ));
    }

    /// Completes the Perform `done` names; `None` when it names none still
    /// running.
    fn complete(
        &mut self,
        number: u64,
        ticket: RequestTicket,
        done: coral_run_executor::wire::v1::Complete,
    ) -> Option<()> {
        let outcome = match done.outcome? {
            complete::Outcome::ReturnedJson(json) => ToolBodyOutcome::Returned(json),
            complete::Outcome::NotData(not_data) => ToolBodyOutcome::NotData {
                field: not_data.field,
                reason: not_data.reason,
            },
            complete::Outcome::Threw(threw) => ToolBodyOutcome::Threw {
                message: threw.message,
                tool_error: threw.tool_error,
            },
        };
        let performed = self.performed.remove(done.perform)?;
        self.completed.insert(done.perform);
        drop(ticket);
        // Marks the body ended synchronously before reading the next stream
        // request, so any later call of its leftover work is refused.
        let completes = performed.complete(outcome);
        self.spawn_answer(number, completes);
        Some(())
    }
}

const fn log_level(level: LogLevel) -> Option<ProgramLogLevel> {
    match level {
        LogLevel::Debug => Some(ProgramLogLevel::Debug),
        LogLevel::Info => Some(ProgramLogLevel::Info),
        LogLevel::Warn => Some(ProgramLogLevel::Warn),
        LogLevel::Error => Some(ProgramLogLevel::Error),
        LogLevel::Unspecified => None,
    }
}

/// An Emission or a Log the Run Executor sent: one the loop refuses for
/// its value or the budget breaks the protocol, since the Run Executor
/// checks both first; one it no longer takes is not recorded.
const fn output(written: Result<(), ProgramOutputWriteError>) -> Option<()> {
    match written {
        Ok(()) | Err(ProgramOutputWriteError::Fatal) => Some(()),
        Err(ProgramOutputWriteError::InvalidValue | ProgramOutputWriteError::LimitExceeded) => None,
    }
}

/// Answers request `number` with `outcome`, which counts `bytes`.
fn send_outcome(link: &StreamLink, number: u64, bytes: usize, outcome: invocation_result::Outcome) {
    link.send(run_response::Message::InvocationResult(InvocationResult {
        number,
        bytes: u64::try_from(bytes).unwrap_or(u64::MAX),
        outcome: Some(outcome),
    }));
}

/// What the Program receives for an Invocation's failure. A host defect stops
/// the Program: V8 may still be running noncooperative JavaScript rather than
/// awaiting this Tool's completion.
fn host_failure(
    stop: &ExecutionStop,
    trace_id: Option<&str>,
    error: InvocationHostError,
) -> invocation_result::Outcome {
    match error {
        InvocationHostError::Rejected(failure) => {
            invocation_result::Outcome::CoralFailure(WireCoralFailure {
                code: failure.code().to_owned(),
                message: failure.message().into_owned(),
                trace_id: trace_id.unwrap_or_default().to_owned(),
                suggestions: failure.suggestions().to_vec(),
            })
        }
        InvocationHostError::Upstream {
            rejection,
            outcome_json,
        } => invocation_result::Outcome::UpstreamOutcome(UpstreamOutcome {
            code: rejection.code().to_owned(),
            message: rejection.message().to_owned(),
            outcome_json,
        }),
        InvocationHostError::Fatal(_private_error) => {
            stop.request();
            invocation_result::Outcome::Fatal(Fatal {})
        }
    }
}

/// How the Program ended, as `finish` says; `None` when it breaks the
/// protocol. The Run's deadline, when reached, is the loop's to record.
pub(super) fn completion(
    finish: Finish,
    limits: coral_value::ValueLimits,
) -> Option<ExecutionCompletion> {
    Some(match finish.completion? {
        finish::Completion::ValueJson(json) => engine::final_value(json, limits),
        finish::Completion::Failure(failure) => {
            let code = RunFailureCode::from_storage_str(&failure.code).ok()?;
            let mut run_failure = RunFailure::new(code, failure.message);
            if !failure.error_json.is_empty() {
                run_failure =
                    run_failure.with_error(serde_json::from_str(&failure.error_json).ok()?);
            }
            ExecutionCompletion::Failed(run_failure)
        }
        finish::Completion::End(end) => match FinishEnd::try_from(end).ok()? {
            FinishEnd::Unspecified => return None,
            FinishEnd::Absent => ExecutionCompletion::Succeeded(FinalValue::Absent),
            FinishEnd::HostTerminated | FinishEnd::DeadlineReached => {
                ExecutionCompletion::ProgramHostTerminated
            }
            FinishEnd::MemoryLimit => ExecutionCompletion::MemoryLimitExceeded,
            FinishEnd::CpuBudget => ExecutionCompletion::CpuLimitExceeded,
            FinishEnd::OutputBudget => engine::output_over_budget(),
        },
    })
}

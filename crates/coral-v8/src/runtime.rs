use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use coral_telemetry::metric::OutputKind;

use crate::source_map::{authored_location, decode_authored};
use crate::v8_support::{compile_script, evaluate_script, run_compiled, run_script};
use crate::{
    AuthoredLocation, CompiledProgram, ConsoleLevel, Error, ExecutionOutput, IsolateLimits,
    PermitFuture, ProgramExecutionControl, ProgramHost, ProgramOutputHostError, ToolBodyOutcome,
    ToolCalls, ToolCompletion, ToolFuture, ToolHostError,
};

const FORBIDDEN_AMBIENT_GLOBALS: &str = include_str!("js/forbidden_ambient_globals.js");
const RUNTIME_BOOTSTRAP: &str = include_str!("js/runtime/runtime_bootstrap.js");
const PROGRAM_HOST_BOOTSTRAP: &str = include_str!("js/runtime/program_host_bootstrap.js");
const FINAL_VALUE_SERIALIZER: &str = include_str!("js/runtime/final_value.js");
const INVALID_FINAL_VALUE_MESSAGE: &str = "Final Value could not be serialized as JSON";
const INVALID_EMISSION_MESSAGE: &str = "Program Emission is not a valid Program Value";
const OUTPUT_LIMIT_MESSAGE: &str = "Program output exceeds its limit";
const HOST_ERROR_PRIVATE_KEY: &str = "withcoral.ProgramHost#errorKind";
// A host binding sits a few private and native frames above its authored caller.
const HOST_STACK_MAX_FRAMES: usize = 16;

/// Stateless executor that gives each Program a fresh V8 isolate.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProgramExecutor {
    limits: IsolateLimits,
}

impl ProgramExecutor {
    /// Builds an executor with deployment-selected per-isolate heap budgets.
    #[must_use]
    pub const fn new(isolate_limits: IsolateLimits) -> Self {
        Self {
            limits: isolate_limits,
        }
    }

    /// Executes emitted JavaScript in a new capability-restricted isolate.
    ///
    /// No compiler state or previous Program state enters the isolate. V8 code
    /// generation from strings is disabled before Program JavaScript starts.
    /// JavaScript `undefined` becomes an absent Final Value. Every present Final
    /// Value uses the captured native `JSON.stringify` semantics.
    ///
    /// # Errors
    ///
    /// Returns an engine error, Program rejection, unresolved-Promise error, or
    /// invalid Program Value error.
    pub fn execute(&self, program: &CompiledProgram) -> Result<ExecutionOutput, Error> {
        self.execute_inner(program, None, None)
    }

    /// Executes with the Provider Tool and Program output host installed.
    ///
    /// Tool callbacks return pending Promises and progress independently;
    /// no Promise settles before its Invocation evidence is durable. Emission
    /// and Console callbacks block until their output is durable.
    ///
    /// # Errors
    ///
    /// Returns the same failures as [`Self::execute`], plus host-bootstrap
    /// initialization failures.
    pub fn execute_with_host(
        &self,
        program: &CompiledProgram,
        host: Arc<dyn ProgramHost>,
    ) -> Result<ExecutionOutput, Error> {
        self.execute_inner(program, Some(host), None)
    }

    /// Executes with a host and an opaque cross-thread termination control.
    ///
    /// A termination request is uncatchable by Program JavaScript. The control
    /// may be triggered before or during execution and remains safe after the
    /// fresh isolate has been destroyed.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ProgramHostTerminated`] when termination is requested,
    /// or the same compiler/runtime and host failures as [`Self::execute_with_host`].
    pub fn execute_with_host_control(
        &self,
        program: &CompiledProgram,
        host: Arc<dyn ProgramHost>,
        control: &ProgramExecutionControl,
    ) -> Result<ExecutionOutput, Error> {
        self.execute_inner(program, Some(host), Some(control))
    }

    fn execute_inner(
        &self,
        program: &CompiledProgram,
        host: Option<Arc<dyn ProgramHost>>,
        control: Option<&ProgramExecutionControl>,
    ) -> Result<ExecutionOutput, Error> {
        FreshIsolate::new(self.limits)?.execute(program, host, control)
    }

    fn execute_in_isolate(
        isolate: &mut v8::OwnedIsolate,
        program: &CompiledProgram,
        host: Option<Arc<dyn ProgramHost>>,
        control: Option<&ProgramExecutionControl>,
    ) -> Result<ExecutionOutput, Error> {
        let source_map = decode_authored(program.source_map())?;
        let isolate_handle = isolate.thread_safe_handle();
        isolate.set_capture_stack_trace_for_uncaught_exceptions(true, 32);
        isolate.set_microtasks_policy(v8::MicrotasksPolicy::Explicit);
        isolate.set_promise_reject_callback(track_host_promise_rejection);
        if let Some(host) = host {
            isolate.set_slot(ProgramHostSlot {
                host,
                source_map: source_map.clone(),
                terminated: Cell::new(false),
                unhandled_invalid_outputs: Cell::new(0),
                unhandled_output_limits: Cell::new(0),
                unhandled_tool_errors: Cell::new(0),
                unhandled_tool_reasons: RefCell::new(HashMap::new()),
                pending_tools: Vec::new(),
                permitted: HashMap::new(),
                body_calls: HashMap::new(),
                next_permitted: 0,
                tool_error_factory: None,
            });
        }
        v8::scope!(let scope, isolate);
        let context = v8::Context::new(scope, v8::ContextOptions::default());
        let scope = &mut v8::ContextScope::new(scope, context);
        run_script(
            scope,
            FORBIDDEN_AMBIENT_GLOBALS,
            "coral_forbidden_ambient_globals.js",
        )?;
        run_script(scope, RUNTIME_BOOTSTRAP, "coral_runtime_bootstrap.js")?;
        if scope.get_slot::<ProgramHostSlot>().is_some() {
            install_program_host(scope, context)?;
        }
        crate::program_error::initialize(scope)?;
        let final_value_serializer = final_value_serializer(scope)?;
        context.set_allow_generation_from_strings(false);
        if let Some(control) = control {
            control.install(&isolate_handle);
        }
        let script = compile_script(scope, program.javascript(), "program.js");
        if program_execution_terminated(scope, control) {
            return Err(Error::ProgramHostTerminated);
        }
        let script = script?;
        let host = scope
            .get_slot::<ProgramHostSlot>()
            .map(|slot| slot.host.clone());
        if host.as_ref().is_some_and(|host| !host.start()) {
            return Err(Error::ProgramHostTerminated);
        }
        let cpu_budget = host.and_then(|host| host.cpu_budget());
        crate::cpu::with_cpu_budget(&isolate_handle, cpu_budget, thread_cpu_time(), || {
            Self::run_program(scope, script, control, final_value_serializer, &source_map)
        })
    }

    /// Runs the loaded Program to its end.
    fn run_program<'s>(
        scope: &mut v8::PinScope<'s, '_>,
        script: v8::Local<'s, v8::Script>,
        control: Option<&ProgramExecutionControl>,
        final_value_serializer: v8::Local<'s, v8::Function>,
        source_map: &sourcemap::SourceMap,
    ) -> Result<ExecutionOutput, Error> {
        let entry = run_compiled(scope, script, "program.js");
        if program_execution_terminated(scope, control) {
            return Err(Error::ProgramHostTerminated);
        }
        let entry = entry?;
        let promise = v8::Local::<v8::Promise>::try_from(entry).map_err(|_error| {
            Error::Engine("Program entry did not evaluate to a Promise".to_string())
        })?;

        drain_program_work(scope, control)?;

        let result = match promise.state() {
            v8::PromiseState::Pending => Err(Error::PendingProgram),
            v8::PromiseState::Rejected => {
                let reason = promise.result(scope);
                if let Some(error) = classify_output_exception(scope, reason) {
                    Err(output_execution_error(error))
                } else {
                    Err(Error::ProgramRejected(Box::new(
                        crate::program_error::from_exception(scope, reason, source_map),
                    )))
                }
            }
            v8::PromiseState::Fulfilled => {
                let value = promise.result(scope);
                if value.is_undefined() {
                    Ok(ExecutionOutput::new(None))
                } else {
                    serialize_final_value(scope, final_value_serializer, value, source_map)
                        .map(|json| ExecutionOutput::new(Some(json)))
                }
            }
        };

        // Native Final Value serialization can execute Program-owned `toJSON`
        // code after the entry checkpoint. Drain any continuations it created
        // before deciding whether a host-marked output rejection was handled.
        drain_program_work(scope, control)?;
        if let Some(error) = unhandled_output_error(scope) {
            Err(output_execution_error(error))
        } else if result.is_ok()
            && scope
                .get_slot::<ProgramHostSlot>()
                .is_some_and(|slot| slot.unhandled_tool_errors.get() > 0)
        {
            let reason = scope.get_slot::<ProgramHostSlot>().and_then(|slot| {
                slot.unhandled_tool_reasons
                    .borrow()
                    .values()
                    .next()
                    .cloned()
            });
            let mut error = reason.map_or_else(
                || crate::ProgramError::unavailable("Unhandled ToolError"),
                |reason| {
                    let reason = v8::Local::new(scope, reason);
                    crate::program_error::from_exception(scope, reason, source_map)
                },
            );
            error.truncated |= scope
                .get_slot::<ProgramHostSlot>()
                .is_some_and(|slot| slot.unhandled_tool_errors.get() > 1);
            Err(Error::ProgramRejected(Box::new(error)))
        } else {
            result
        }
    }
}

/// A new execution isolate, made before its Program arrives so the Program
/// does not wait for one. It runs one Program: executing consumes it. It
/// stays on the thread that made it.
pub struct FreshIsolate {
    isolate: v8::OwnedIsolate,
    limits: IsolateLimits,
}

impl FreshIsolate {
    /// Makes an isolate with `limits`' execution heap limit.
    ///
    /// # Errors
    ///
    /// Returns an engine error when V8 cannot start.
    pub fn new(limits: IsolateLimits) -> Result<Self, Error> {
        crate::v8_support::initialize()?;
        let isolate = v8::Isolate::new(
            v8::CreateParams::default()
                .allow_atomics_wait(false)
                .heap_limits(0, limits.execution_heap_bytes()),
        );
        Ok(Self { isolate, limits })
    }

    /// Runs `program` here as [`ProgramExecutor::execute_with_host_control`]
    /// runs it in an isolate of its own.
    ///
    /// # Errors
    ///
    /// Returns the same failures as
    /// [`ProgramExecutor::execute_with_host_control`].
    pub fn execute_with_host_control(
        self,
        program: &CompiledProgram,
        host: Arc<dyn ProgramHost>,
        control: &ProgramExecutionControl,
    ) -> Result<ExecutionOutput, Error> {
        self.execute(program, Some(host), Some(control))
    }

    fn execute(
        mut self,
        program: &CompiledProgram,
        host: Option<Arc<dyn ProgramHost>>,
        control: Option<&ProgramExecutionControl>,
    ) -> Result<ExecutionOutput, Error> {
        let cpu_started = thread_cpu_time();
        HEAP_PEAK.set(0);
        let result = crate::memory::with_heap_limit(&mut self.isolate, |isolate| {
            ProgramExecutor::execute_in_isolate(isolate, program, host, control)
        });
        sample_heap(&mut self.isolate);
        let mut heap_peak = HEAP_PEAK.get();
        if matches!(result, Err(Error::MemoryLimitExceeded)) {
            heap_peak = heap_peak.max(self.limits.execution_heap_bytes());
        }
        let cpu = cpu_started
            .zip(thread_cpu_time())
            .map(|(started, ended)| ended.saturating_sub(started));
        coral_telemetry::metric::program_executed(cpu, heap_peak);
        result
    }
}

struct ProgramHostSlot {
    host: Arc<dyn ProgramHost>,
    source_map: sourcemap::SourceMap,
    terminated: Cell<bool>,
    unhandled_invalid_outputs: Cell<usize>,
    unhandled_output_limits: Cell<usize>,
    unhandled_tool_errors: Cell<usize>,
    unhandled_tool_reasons: RefCell<HashMap<v8::Global<v8::Object>, v8::Global<v8::Value>>>,
    pending_tools: Vec<PendingTool>,
    /// The permitted calls whose bodies run, by the handle each body
    /// completes through.
    permitted: HashMap<u32, Permitted>,
    /// The calls each permitted call's body makes, by its handle. A body
    /// can start work that calls a Tool after the body ended, so these stay
    /// for the execution, and the ended call refuses what reaches it.
    body_calls: HashMap<u32, Arc<dyn ToolCalls>>,
    next_permitted: u32,
    tool_error_factory: Option<v8::Global<v8::Function>>,
}

/// One Tool Promise the host has yet to settle, and the call site its Tool
/// Error names.
struct PendingTool {
    resolver: v8::Global<v8::PromiseResolver>,
    settles: Settles,
    call_stack: String,
}

/// What settles a pending Tool Promise.
enum Settles {
    /// A Tool call's result.
    Result(ToolFuture),
    /// A permit for a call that the Program performs: it resolves with the
    /// handle the body completes through.
    Permit(PermitFuture),
    /// A performed call's completion. A body that threw a Tool Error
    /// rejects its caller with that error.
    Completion {
        completes: ToolFuture,
        thrown_tool_error: Option<v8::Global<v8::Value>>,
    },
}

/// A permitted call whose body runs, and the call site of the call.
struct Permitted {
    completion: Box<dyn ToolCompletion>,
    call_stack: String,
}

#[derive(Clone, Copy)]
enum HostErrorKind {
    InvalidOutput = 1,
    OutputLimit = 2,
    Tool = 3,
}

struct ExecutionWake(std::thread::Thread);

impl Wake for ExecutionWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn drain_program_work(
    scope: &mut v8::PinScope<'_, '_>,
    control: Option<&ProgramExecutionControl>,
) -> Result<(), Error> {
    let waker = Waker::from(Arc::new(ExecutionWake(std::thread::current())));
    let mut context = Context::from_waker(&waker);
    loop {
        scope.perform_microtask_checkpoint();
        if program_execution_terminated(scope, control) {
            return Err(Error::ProgramHostTerminated);
        }
        let Some(slot) = scope.get_slot_mut::<ProgramHostSlot>() else {
            return Ok(());
        };
        if slot.pending_tools.is_empty() {
            return Ok(());
        }
        // ponytail: scan outstanding futures on wake; use FuturesUnordered if
        // measured large-fanout workloads make this scan material.
        let pending = std::mem::take(&mut slot.pending_tools);
        let mut completed = false;
        for mut tool in pending {
            let Some(settled) = tool.settles.poll(&mut context) else {
                scope
                    .get_slot_mut::<ProgramHostSlot>()
                    .expect("host installed")
                    .pending_tools
                    .push(tool);
                continue;
            };
            completed = true;
            let resolver = v8::Local::new(scope, &tool.resolver);
            match settled {
                Settled::Result(Ok(json)) => resolve_tool_promise(scope, resolver, &json),
                Settled::Permitted(Ok(completion)) => {
                    let slot = scope
                        .get_slot_mut::<ProgramHostSlot>()
                        .expect("host installed");
                    let handle = slot.next_permitted;
                    slot.next_permitted = handle.wrapping_add(1);
                    slot.body_calls.insert(handle, completion.body_calls());
                    slot.permitted.insert(
                        handle,
                        Permitted {
                            completion,
                            call_stack: tool.call_stack,
                        },
                    );
                    let handle = v8::Integer::new_from_unsigned(scope, handle);
                    let _settled = resolver.resolve(scope, handle.into());
                }
                Settled::Result(Err(ToolHostError::Fatal))
                | Settled::Permitted(Err(ToolHostError::Fatal)) => terminate_program_host(scope),
                Settled::Rethrow(thrown) => {
                    let thrown = v8::Local::new(scope, thrown);
                    let _settled = resolver.reject(scope, thrown);
                }
                Settled::Result(Err(error)) | Settled::Permitted(Err(error)) => {
                    reject_host_error(scope, resolver, error, &tool.call_stack);
                }
            }
            if program_execution_terminated(scope, control) {
                return Err(Error::ProgramHostTerminated);
            }
        }
        if !completed && !program_execution_terminated(scope, control) {
            sample_heap(scope);
            // Both Future wakeups and cross-thread termination unpark this thread.
            std::thread::park();
        }
    }
}

/// How a pending Tool Promise settles.
enum Settled {
    Result(Result<String, ToolHostError>),
    Permitted(Result<Box<dyn ToolCompletion>, ToolHostError>),
    /// Reject the caller with the Tool Error its call's body threw.
    Rethrow(v8::Global<v8::Value>),
}

impl Settles {
    /// How the Promise settles, once the host has settled it.
    fn poll(&mut self, context: &mut Context<'_>) -> Option<Settled> {
        match self {
            Self::Result(tool) => match tool.as_mut().poll(context) {
                Poll::Pending => None,
                Poll::Ready(result) => Some(Settled::Result(result)),
            },
            Self::Permit(permit) => match permit.as_mut().poll(context) {
                Poll::Pending => None,
                Poll::Ready(result) => Some(Settled::Permitted(result)),
            },
            Self::Completion {
                completes,
                thrown_tool_error,
            } => match completes.as_mut().poll(context) {
                Poll::Pending => None,
                Poll::Ready(Err(error)) if error != ToolHostError::Fatal => Some(
                    thrown_tool_error
                        .take()
                        .map_or(Settled::Result(Err(error)), Settled::Rethrow),
                ),
                Poll::Ready(result) => Some(Settled::Result(result)),
            },
        }
    }
}

/// Rejects a Tool Promise with the Tool Error a catchable host rejection
/// names.
fn reject_host_error(
    scope: &mut v8::PinScope<'_, '_>,
    resolver: v8::Local<'_, v8::PromiseResolver>,
    error: ToolHostError,
    call_stack: &str,
) {
    match error {
        ToolHostError::Rejected {
            code,
            message,
            trace_id,
            suggestions,
        } => reject_tool_error(
            scope,
            resolver,
            &code,
            &message,
            trace_id.as_deref(),
            None,
            &suggestions,
            call_stack,
        ),
        ToolHostError::Upstream {
            code,
            message,
            outcome_json,
        } => reject_tool_error(
            scope,
            resolver,
            &code,
            &message,
            None,
            Some(&outcome_json),
            &[],
            call_stack,
        ),
        ToolHostError::Fatal => terminate_program_host(scope),
    }
}

fn program_execution_terminated(
    scope: &v8::PinScope<'_, '_>,
    control: Option<&ProgramExecutionControl>,
) -> bool {
    control.is_some_and(ProgramExecutionControl::is_requested)
        || crate::cpu::budget_exceeded()
        || scope.is_execution_terminating()
        || scope
            .get_slot::<ProgramHostSlot>()
            .is_some_and(|slot| slot.terminated.get())
}

fn unhandled_output_error(scope: &v8::PinScope<'_, '_>) -> Option<ProgramOutputHostError> {
    let slot = scope.get_slot::<ProgramHostSlot>()?;
    if slot.unhandled_invalid_outputs.get() > 0 {
        Some(ProgramOutputHostError::InvalidValue)
    } else if slot.unhandled_output_limits.get() > 0 {
        Some(ProgramOutputHostError::LimitExceeded)
    } else {
        None
    }
}

fn output_execution_error(error: ProgramOutputHostError) -> Error {
    match error {
        ProgramOutputHostError::InvalidValue => {
            Error::InvalidProgramValue(INVALID_EMISSION_MESSAGE.to_string())
        }
        ProgramOutputHostError::LimitExceeded => Error::ResourceLimitExceeded,
        ProgramOutputHostError::Fatal => Error::ProgramHostTerminated,
    }
}

// Track only privately marked host failures. Ordinary Program-created Promise
// rejections retain their existing entry-Promise semantics.
extern "C" fn track_host_promise_rejection(message: v8::PromiseRejectMessage) {
    v8::callback_scope!(unsafe scope, &message);
    let promise: v8::Local<v8::Object> = message.get_promise().into();
    let (kind, added) = match message.get_event() {
        v8::PromiseRejectEvent::PromiseRejectWithNoHandler => {
            let Some(kind) = message
                .get_value()
                .and_then(|value| v8::Local::<v8::Object>::try_from(value).ok())
                .and_then(|object| host_error_kind(scope, object))
            else {
                return;
            };
            if !mark_host_error(scope, promise, kind) {
                return;
            }
            (kind, true)
        }
        v8::PromiseRejectEvent::PromiseHandlerAddedAfterReject => {
            let Some(kind) = host_error_kind(scope, promise) else {
                return;
            };
            (kind, false)
        }
        _ => return,
    };
    if matches!(kind, HostErrorKind::Tool) {
        if added {
            if let Some(reason) = message.get_value() {
                let promise = v8::Global::new(scope, promise);
                let reason = v8::Global::new(scope, reason);
                if let Some(slot) = scope.get_slot::<ProgramHostSlot>() {
                    slot.unhandled_tool_reasons
                        .borrow_mut()
                        .insert(promise, reason);
                }
            }
        } else {
            let promise = v8::Global::new(scope, promise);
            if let Some(slot) = scope.get_slot::<ProgramHostSlot>() {
                slot.unhandled_tool_reasons.borrow_mut().remove(&promise);
            }
        }
    }
    if let Some(counter) = scope.get_slot::<ProgramHostSlot>().map(|slot| match kind {
        HostErrorKind::InvalidOutput => &slot.unhandled_invalid_outputs,
        HostErrorKind::OutputLimit => &slot.unhandled_output_limits,
        HostErrorKind::Tool => &slot.unhandled_tool_errors,
    }) {
        counter.set(if added {
            counter.get() + 1
        } else {
            counter.get().saturating_sub(1)
        });
    }
}

fn install_program_host(
    scope: &mut v8::PinScope<'_, '_>,
    context: v8::Local<'_, v8::Context>,
) -> Result<(), Error> {
    for (name, function) in [
        ("__coralToolInvoke", v8::Function::new(scope, tool_callback)),
        (
            "__coralToolPerform",
            v8::Function::new(scope, perform_callback),
        ),
        (
            "__coralToolComplete",
            v8::Function::new(scope, complete_callback),
        ),
        (
            "__coralToolRunBody",
            v8::Function::new(scope, run_body_callback),
        ),
        (
            "__coralProgramEmit",
            v8::Function::new(scope, program_emission_callback),
        ),
        (
            "__coralProgramLog",
            v8::Function::new(scope, program_log_callback),
        ),
    ] {
        let function = function
            .ok_or_else(|| Error::Engine("failed to allocate Program host function".to_string()))?;
        let key = v8::String::new(scope, name)
            .ok_or_else(|| Error::Engine("failed to allocate Program host key".to_string()))?;
        if context
            .global(scope)
            .set(scope, key.into(), function.into())
            != Some(true)
        {
            return Err(Error::Engine(
                "failed to install Program host function".to_string(),
            ));
        }
    }
    let factory = evaluate_script(
        scope,
        PROGRAM_HOST_BOOTSTRAP,
        "coral_program_host_bootstrap.js",
    )?;
    let factory = v8::Local::<v8::Function>::try_from(factory)
        .map_err(|_error| Error::Engine("ToolError factory is invalid".to_string()))?;
    let factory = v8::Global::new(scope, factory);
    scope
        .get_slot_mut::<ProgramHostSlot>()
        .expect("host installed")
        .tool_error_factory = Some(factory);
    Ok(())
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "V8's native Function callback Interface requires arguments by value"
)]
fn tool_callback(
    scope: &mut v8::PinScope<'_, '_>,
    arguments: v8::FunctionCallbackArguments<'_>,
    return_value: v8::ReturnValue,
) {
    start_tool_call(
        scope,
        &arguments,
        return_value,
        |caller, path, arguments, location| {
            Settles::Result(caller.invoke(path, arguments, location))
        },
    );
}

/// `__coralToolPerform(path, arguments)`: one call to a Tool the Program
/// performs, whose Promise resolves with the handle its body completes
/// through once the host permits it.
#[expect(
    clippy::needless_pass_by_value,
    reason = "V8's native Function callback Interface requires arguments by value"
)]
fn perform_callback(
    scope: &mut v8::PinScope<'_, '_>,
    arguments: v8::FunctionCallbackArguments<'_>,
    return_value: v8::ReturnValue,
) {
    start_tool_call(
        scope,
        &arguments,
        return_value,
        |caller, path, arguments, location| {
            Settles::Permit(caller.perform(path, arguments, location))
        },
    );
}

/// `__coralToolComplete(handle, returned, threw, thrown, field, reason)`:
/// how the body of the permitted call `handle` ended: `returned` is its
/// native-JSON value, unless `threw` holds the message of what it threw,
/// `thrown`. Without either, it returned something that is not data, at
/// `field` for `reason`. The Promise settles as the call's caller does.
#[expect(
    clippy::needless_pass_by_value,
    reason = "V8's native Function callback Interface requires arguments by value"
)]
fn complete_callback(
    scope: &mut v8::PinScope<'_, '_>,
    arguments: v8::FunctionCallbackArguments<'_>,
    mut return_value: v8::ReturnValue,
) {
    let handle = arguments.get(0).uint32_value(scope);
    let Some(Permitted {
        completion,
        call_stack,
    }) = handle.and_then(|handle| {
        scope
            .get_slot_mut::<ProgramHostSlot>()
            .and_then(|slot| slot.permitted.remove(&handle))
    })
    else {
        // Only the bootstrap holds handles, and it completes each once.
        terminate_program_host(scope);
        return;
    };
    let threw = arguments.get(2);
    let (outcome, thrown_tool_error) = if threw.is_string() {
        let thrown = arguments.get(3);
        let tool_error = v8::Local::<v8::Object>::try_from(thrown)
            .ok()
            .and_then(|object| tool_error_fields(scope, object));
        let outcome = ToolBodyOutcome::Threw {
            message: crate::bounded_diagnostic_message(&threw.to_rust_string_lossy(scope)),
            tool_error: tool_error.as_ref().map(|fields| fields.code.clone()),
        };
        (
            outcome,
            tool_error.map(|_fields| v8::Global::new(scope, thrown)),
        )
    } else if let Ok(returned) = v8::Local::<v8::String>::try_from(arguments.get(1)) {
        (
            ToolBodyOutcome::Returned(returned.to_rust_string_lossy(scope)),
            None,
        )
    } else {
        let field = arguments.get(4);
        let reason = arguments.get(5);
        let text = |scope: &mut v8::PinScope<'_, '_>, value: v8::Local<'_, v8::Value>| {
            value
                .is_string()
                .then(|| crate::bounded_diagnostic_message(&value.to_rust_string_lossy(scope)))
        };
        let outcome = ToolBodyOutcome::NotData {
            field: text(scope, field).unwrap_or_else(|| "result".to_owned()),
            reason: text(scope, reason).unwrap_or_default(),
        };
        (outcome, None)
    };
    let Some(resolver) = v8::PromiseResolver::new(scope) else {
        terminate_program_host(scope);
        return;
    };
    return_value.set(resolver.get_promise(scope).into());
    let resolver = v8::Global::new(scope, resolver);
    let completes = completion.complete(outcome);
    scope
        .get_slot_mut::<ProgramHostSlot>()
        .expect("host installed")
        .pending_tools
        .push(PendingTool {
            resolver,
            settles: Settles::Completion {
                completes,
                thrown_tool_error,
            },
            call_stack,
        });
}

/// `__coralToolRunBody(handle, body)`: calls `body` as the body of the
/// permitted call `handle`. V8 carries the handle with every continuation
/// that `body` schedules, so each Tool call that runs from it reaches that
/// call's [`ToolCalls`]. No Program can read or set the handle.
#[expect(
    clippy::needless_pass_by_value,
    reason = "V8's native Function callback Interface requires arguments by value"
)]
fn run_body_callback(
    scope: &mut v8::PinScope<'_, '_>,
    arguments: v8::FunctionCallbackArguments<'_>,
    mut return_value: v8::ReturnValue,
) {
    let handle = arguments.get(0);
    let Ok(body) = v8::Local::<v8::Function>::try_from(arguments.get(1)) else {
        // Only the bootstrap runs a body, with a handle it was given.
        terminate_program_host(scope);
        return;
    };
    if !handle.is_uint32() {
        terminate_program_host(scope);
        return;
    }
    let caller = scope.get_continuation_preserved_embedder_data();
    scope.set_continuation_preserved_embedder_data(handle);
    let receiver = v8::undefined(scope).into();
    let returned = body.call(scope, receiver, &[]);
    scope.set_continuation_preserved_embedder_data(caller);
    // A throw stays pending, so it reaches the bootstrap.
    if let Some(returned) = returned {
        return_value.set(returned);
    }
}

/// Whose Tool call starts: the Program's own, or the body's of the
/// permitted call whose continuation makes it.
enum Caller {
    Program(Arc<dyn ProgramHost>),
    Body(Arc<dyn ToolCalls>),
}

impl Caller {
    /// The caller of the call that runs now: the body whose handle V8
    /// carries to it, if any. `None` for a handle no permitted call was
    /// given, which only a host defect sets.
    fn current(scope: &v8::PinScope<'_, '_>, host: Arc<dyn ProgramHost>) -> Option<Self> {
        let handle = scope.get_continuation_preserved_embedder_data();
        if !handle.is_uint32() {
            return Some(Self::Program(host));
        }
        handle
            .uint32_value(scope)
            .and_then(|handle| {
                scope
                    .get_slot::<ProgramHostSlot>()?
                    .body_calls
                    .get(&handle)
                    .cloned()
            })
            .map(Self::Body)
    }

    fn invoke(
        self,
        call_path: String,
        arguments_json: String,
        location: Option<AuthoredLocation>,
    ) -> ToolFuture {
        match self {
            Self::Program(host) => host.invoke(call_path, arguments_json, location),
            Self::Body(calls) => calls.invoke(call_path, arguments_json, location),
        }
    }

    fn perform(
        self,
        call_path: String,
        arguments_json: String,
        location: Option<AuthoredLocation>,
    ) -> PermitFuture {
        match self {
            Self::Program(host) => host.perform(call_path, arguments_json, location),
            Self::Body(calls) => calls.perform(call_path, arguments_json, location),
        }
    }
}

/// Why a Tool call's arguments cannot cross it, from the bootstrap: `field`,
/// a path from the arguments object that is empty for the object itself, and
/// `reason`, which the bootstrap words. Without a reason the message says
/// only that they are invalid.
fn invalid_arguments_message(
    scope: &mut v8::PinScope<'_, '_>,
    field: v8::Local<'_, v8::Value>,
    reason: v8::Local<'_, v8::Value>,
) -> String {
    const INVALID: &str = "Tool arguments are invalid";
    if !reason.is_string() {
        return INVALID.to_owned();
    }
    let reason = reason.to_rust_string_lossy(scope);
    let field = if field.is_string() {
        field.to_rust_string_lossy(scope)
    } else {
        String::new()
    };
    crate::bounded_diagnostic_message(&if field.is_empty() {
        format!("{INVALID}: {reason}")
    } else {
        format!("{INVALID} at `{field}`: {reason}")
    })
}

/// Starts one Tool call by Call Path and encoded arguments, which `start`
/// hands to the host, and returns its pending Promise.
fn start_tool_call(
    scope: &mut v8::PinScope<'_, '_>,
    arguments: &v8::FunctionCallbackArguments<'_>,
    mut return_value: v8::ReturnValue,
    start: impl FnOnce(Caller, String, String, Option<AuthoredLocation>) -> Settles,
) {
    let Some(path) = arguments.get(0).to_string(scope) else {
        reject_tool_promise(
            scope,
            &mut return_value,
            "tool_not_found",
            "Tool Call Path was not found",
        );
        return;
    };
    let path = path.to_rust_string_lossy(scope);
    let Ok(arguments_json) = v8::Local::<v8::String>::try_from(arguments.get(1)) else {
        let message = invalid_arguments_message(scope, arguments.get(2), arguments.get(3));
        reject_tool_promise(scope, &mut return_value, "invalid_input", &message);
        return;
    };
    let arguments_json = arguments_json.to_rust_string_lossy(scope);
    let Some((host, caller)) = scope
        .get_slot::<ProgramHostSlot>()
        .map(|slot| slot.host.clone())
        .and_then(|host| Some((host.clone(), Caller::current(scope, host)?)))
    else {
        terminate_program_host(scope);
        return;
    };
    let Some(resolver) = v8::PromiseResolver::new(scope) else {
        terminate_program_host(scope);
        return;
    };
    return_value.set(resolver.get_promise(scope).into());
    let resolver = v8::Global::new(scope, resolver);
    let frames = capture_program_frames(scope);
    let call_stack = tool_call_stack(&frames);
    let location = authored_location_of(scope, &frames);
    if let Err(error) = host.value_limits().validate_json(&arguments_json) {
        let resolver = v8::Local::new(scope, resolver);
        let (code, message) = match error {
            coral_value::ValueError::Invalid => ("invalid_input", "Tool arguments are invalid"),
            coral_value::ValueError::TooLarge => {
                ("tool_input_too_large", "Tool input exceeds its limit")
            }
        };
        let trace_id = host.trace_id();
        reject_tool_error(
            scope,
            resolver,
            code,
            message,
            trace_id.as_deref(),
            None,
            &[],
            &call_stack,
        );
        return;
    }
    let settles = start(caller, path, arguments_json, location);
    scope
        .get_slot_mut::<ProgramHostSlot>()
        .expect("host installed")
        .pending_tools
        .push(PendingTool {
            resolver,
            settles,
            call_stack,
        });
}

/// Captures the private emitted script's frames, innermost first, while the
/// binding's caller is still on the stack and before any asynchronous host work.
///
/// Reads V8's native stack, so Program-controlled `Error.stackTraceLimit` and
/// `prepareStackTrace` cannot change it. Bootstrap and builtin frames are not
/// part of the emitted script and are skipped.
fn capture_program_frames(scope: &v8::PinScope<'_, '_>) -> Vec<(usize, usize)> {
    let Some(stack) = v8::StackTrace::current_stack_trace(scope, HOST_STACK_MAX_FRAMES) else {
        return Vec::new();
    };
    (0..stack.get_frame_count())
        .filter_map(|index| {
            let frame = stack.get_frame(scope, index)?;
            let name = frame.get_script_name(scope)?;
            (name.to_rust_string_lossy(scope) == "program.js")
                .then(|| (frame.get_line_number(), frame.get_column()))
        })
        .collect()
}

/// Maps the innermost emitted frame to its authored location. A private
/// wrapper position there, or no emitted frame at all, means no location
/// rather than a guess at an outer caller.
fn authored_location_of(
    scope: &v8::PinScope<'_, '_>,
    frames: &[(usize, usize)],
) -> Option<AuthoredLocation> {
    let &(line, column) = frames.first()?;
    let slot = scope.get_slot::<ProgramHostSlot>()?;
    authored_location(
        &slot.source_map,
        u32::try_from(line).ok()?,
        u32::try_from(column).ok()?,
    )
}

fn capture_authored_location(scope: &v8::PinScope<'_, '_>) -> Option<AuthoredLocation> {
    authored_location_of(scope, &capture_program_frames(scope))
}

// Bounded emitted locations; existing source-map projection handles them.
fn tool_call_stack(frames: &[(usize, usize)]) -> String {
    use std::fmt::Write as _;
    frames
        .iter()
        .fold(String::new(), |mut stack, (line, column)| {
            let _infallible = writeln!(stack, "at program.js:{line}:{column}");
            stack
        })
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "V8's native Function callback Interface requires arguments by value"
)]
fn program_emission_callback(
    scope: &mut v8::PinScope<'_, '_>,
    arguments: v8::FunctionCallbackArguments<'_>,
    mut return_value: v8::ReturnValue,
) {
    let encoded = if arguments.length() == 1 {
        v8::Local::<v8::String>::try_from(arguments.get(0)).ok()
    } else {
        None
    };
    let Some(encoded) = encoded else {
        reject_emission(
            scope,
            &mut return_value,
            ProgramOutputHostError::InvalidValue,
        );
        return;
    };
    let encoded = encoded.to_rust_string_lossy(scope);
    let location = capture_authored_location(scope);
    let Some(host) = scope
        .get_slot::<ProgramHostSlot>()
        .map(|slot| slot.host.clone())
    else {
        terminate_program_host(scope);
        return;
    };
    if let Err(error) = host.value_limits().validate_json(&encoded) {
        let error = match error {
            coral_value::ValueError::Invalid => ProgramOutputHostError::InvalidValue,
            coral_value::ValueError::TooLarge => ProgramOutputHostError::LimitExceeded,
        };
        reject_emission(scope, &mut return_value, error);
        return;
    }
    // The host counts what it keeps and what it refuses.
    match host.emit(&encoded, location) {
        Ok(()) => resolve_void_promise(scope, &mut return_value),
        Err(
            error @ (ProgramOutputHostError::InvalidValue | ProgramOutputHostError::LimitExceeded),
        ) => reject_output_promise(scope, &mut return_value, error),
        Err(ProgramOutputHostError::Fatal) => terminate_program_host(scope),
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "V8's native Function callback Interface requires arguments by value"
)]
fn program_log_callback(
    scope: &mut v8::PinScope<'_, '_>,
    arguments: v8::FunctionCallbackArguments<'_>,
    _return_value: v8::ReturnValue,
) {
    let Some(level) = arguments.get(0).to_string(scope) else {
        throw_output_error(scope, ProgramOutputHostError::InvalidValue);
        return;
    };
    let Some(message) = arguments.get(1).to_string(scope) else {
        throw_output_error(scope, ProgramOutputHostError::InvalidValue);
        return;
    };
    let level = match level.to_rust_string_lossy(scope).as_str() {
        "debug" => ConsoleLevel::Debug,
        "info" => ConsoleLevel::Info,
        "warn" => ConsoleLevel::Warn,
        "error" => ConsoleLevel::Error,
        _ => {
            throw_output_error(scope, ProgramOutputHostError::InvalidValue);
            return;
        }
    };
    let message = message.to_rust_string_lossy(scope);
    let location = capture_authored_location(scope);
    let Some(host) = scope
        .get_slot::<ProgramHostSlot>()
        .map(|slot| slot.host.clone())
    else {
        terminate_program_host(scope);
        return;
    };
    match host.log(level, &message, location) {
        Ok(()) => {}
        Err(
            error @ (ProgramOutputHostError::InvalidValue | ProgramOutputHostError::LimitExceeded),
        ) => throw_output_error(scope, error),
        Err(ProgramOutputHostError::Fatal) => terminate_program_host(scope),
    }
}

/// Rejects an Emission before it reaches the host, and counts it.
fn reject_emission(
    scope: &mut v8::PinScope<'_, '_>,
    return_value: &mut v8::ReturnValue,
    error: ProgramOutputHostError,
) {
    output_rejected(scope, OutputKind::Emission);
    reject_output_promise(scope, return_value, error);
}

fn resolve_void_promise(scope: &mut v8::PinScope<'_, '_>, return_value: &mut v8::ReturnValue) {
    let Some(resolver) = v8::PromiseResolver::new(scope) else {
        return;
    };
    let undefined = v8::undefined(scope).into();
    let _settled = resolver.resolve(scope, undefined);
    return_value.set(resolver.get_promise(scope).into());
}

fn reject_output_promise(
    scope: &mut v8::PinScope<'_, '_>,
    return_value: &mut v8::ReturnValue,
    error: ProgramOutputHostError,
) {
    let Some(resolver) = v8::PromiseResolver::new(scope) else {
        return;
    };
    reject_output_resolver(scope, resolver, error);
    return_value.set(resolver.get_promise(scope).into());
}

fn reject_output_resolver(
    scope: &mut v8::PinScope<'_, '_>,
    resolver: v8::Local<'_, v8::PromiseResolver>,
    error: ProgramOutputHostError,
) {
    let Some(exception) = output_exception(scope, error) else {
        return;
    };
    let _settled = resolver.reject(scope, exception);
}

fn throw_output_error(scope: &mut v8::PinScope<'_, '_>, error: ProgramOutputHostError) {
    if let Some(exception) = output_exception(scope, error) {
        let _thrown = scope.throw_exception(exception);
    }
}

fn output_exception<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    error: ProgramOutputHostError,
) -> Option<v8::Local<'s, v8::Value>> {
    let message = match error {
        ProgramOutputHostError::InvalidValue => INVALID_EMISSION_MESSAGE,
        ProgramOutputHostError::LimitExceeded => OUTPUT_LIMIT_MESSAGE,
        ProgramOutputHostError::Fatal => return None,
    };
    let message = v8::String::new(scope, message)?;
    let exception = match error {
        ProgramOutputHostError::InvalidValue => v8::Exception::type_error(scope, message),
        ProgramOutputHostError::LimitExceeded => v8::Exception::range_error(scope, message),
        ProgramOutputHostError::Fatal => return None,
    };
    let object = v8::Local::<v8::Object>::try_from(exception).ok()?;
    mark_output_object(scope, object, error).then_some(exception)
}

fn mark_output_object(
    scope: &mut v8::PinScope<'_, '_>,
    object: v8::Local<'_, v8::Object>,
    error: ProgramOutputHostError,
) -> bool {
    let kind = match error {
        ProgramOutputHostError::InvalidValue => HostErrorKind::InvalidOutput,
        ProgramOutputHostError::LimitExceeded => HostErrorKind::OutputLimit,
        ProgramOutputHostError::Fatal => return false,
    };
    mark_host_error(scope, object, kind)
}

fn classify_output_exception(
    scope: &mut v8::PinScope<'_, '_>,
    exception: v8::Local<'_, v8::Value>,
) -> Option<ProgramOutputHostError> {
    let object = v8::Local::<v8::Object>::try_from(exception).ok()?;
    classify_output_object(scope, object)
}

fn classify_output_object(
    scope: &mut v8::PinScope<'_, '_>,
    object: v8::Local<'_, v8::Object>,
) -> Option<ProgramOutputHostError> {
    match host_error_kind(scope, object)? {
        HostErrorKind::InvalidOutput => Some(ProgramOutputHostError::InvalidValue),
        HostErrorKind::OutputLimit => Some(ProgramOutputHostError::LimitExceeded),
        HostErrorKind::Tool => None,
    }
}

fn mark_host_error(
    scope: &mut v8::PinScope<'_, '_>,
    object: v8::Local<'_, v8::Object>,
    kind: HostErrorKind,
) -> bool {
    let Some(key) = host_error_private_key(scope) else {
        return false;
    };
    let marker = v8::Integer::new(scope, kind as i32);
    object.set_private(scope, key, marker.into()) == Some(true)
}

fn host_error_kind(
    scope: &mut v8::PinScope<'_, '_>,
    object: v8::Local<'_, v8::Object>,
) -> Option<HostErrorKind> {
    let key = host_error_private_key(scope)?;
    match object.get_private(scope, key)?.int32_value(scope)? {
        1 => Some(HostErrorKind::InvalidOutput),
        2 => Some(HostErrorKind::OutputLimit),
        3 => Some(HostErrorKind::Tool),
        _ => None,
    }
}

pub(crate) fn tool_error_fields(
    scope: &mut v8::PinScope<'_, '_>,
    object: v8::Local<'_, v8::Object>,
) -> Option<crate::ProgramToolError> {
    if !matches!(host_error_kind(scope, object), Some(HostErrorKind::Tool)) {
        return None;
    }
    let key = tool_fields_key(scope)?;
    let fields = object.get_private(scope, key)?;
    let fields = v8::Local::<v8::Array>::try_from(fields).ok()?;
    let code = fields.get_index(scope, 0)?;
    let trace = fields.get_index(scope, 1)?;
    let status = fields.get_index(scope, 2)?;
    let body = fields.get_index(scope, 3)?;
    let body_truncated = fields.get_index(scope, 4)?;
    Some(crate::ProgramToolError {
        code: code.to_rust_string_lossy(scope),
        trace_id: (!trace.is_undefined()).then(|| trace.to_rust_string_lossy(scope)),
        status: status
            .uint32_value(scope)
            .filter(|_status| !status.is_undefined())
            .and_then(|status| u16::try_from(status).ok()),
        body: (!body.is_undefined()).then(|| body.to_rust_string_lossy(scope)),
        body_truncated: body_truncated.is_true(),
    })
}

fn tool_fields_key<'s>(scope: &v8::PinScope<'s, '_>) -> Option<v8::Local<'s, v8::Private>> {
    let name = v8::String::new(scope, "withcoral.ProgramHost#toolFields")?;
    Some(v8::Private::for_api(scope, Some(name)))
}

fn host_error_private_key<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Option<v8::Local<'s, v8::Private>> {
    let name = v8::String::new(scope, HOST_ERROR_PRIVATE_KEY)?;
    Some(v8::Private::for_api(scope, Some(name)))
}

fn terminate_program_host(scope: &mut v8::PinScope<'_, '_>) {
    if let Some(slot) = scope.get_slot::<ProgramHostSlot>() {
        slot.terminated.set(true);
    }
    let _terminated = scope.terminate_execution();
}

fn resolve_tool_promise(
    scope: &mut v8::PinScope<'_, '_>,
    resolver: v8::Local<'_, v8::PromiseResolver>,
    result_json: &str,
) {
    let Some(value) = parse_tool_result(scope, result_json) else {
        terminate_program_host(scope);
        return;
    };
    let _settled = resolver.resolve(scope, value);
}

/// Validates an encoded Tool Result within the Run's value limits and parses
/// it into a V8 value.
fn parse_tool_result<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    result_json: &str,
) -> Option<v8::Local<'s, v8::Value>> {
    validate_tool_result(scope, result_json)?;
    parse_validated_tool_result(scope, result_json)
}

fn validate_tool_result(
    scope: &v8::PinScope<'_, '_>,
    result_json: &str,
) -> Option<serde_json::Value> {
    let limits = scope
        .get_slot::<ProgramHostSlot>()
        .map_or_else(coral_value::ValueLimits::default, |slot| {
            slot.host.value_limits()
        });
    limits.validate_json(result_json).ok()
}

fn parse_validated_tool_result<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    result_json: &str,
) -> Option<v8::Local<'s, v8::Value>> {
    let encoded = v8::String::new(scope, result_json)?;
    v8::json::parse(scope, encoded)
}

#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one field of the ToolError the Program receives"
)]
fn reject_tool_error(
    scope: &mut v8::PinScope<'_, '_>,
    resolver: v8::Local<'_, v8::PromiseResolver>,
    code: &str,
    message: &str,
    trace_id: Option<&str>,
    outcome_json: Option<&str>,
    suggestions: &[String],
    call_stack: &str,
) {
    let exception = (|| {
        let factory = scope
            .get_slot::<ProgramHostSlot>()?
            .tool_error_factory
            .clone()?;
        let factory = v8::Local::new(scope, factory);
        let (summary, outcome): (_, v8::Local<v8::Value>) = match outcome_json {
            Some(outcome_json) => {
                let validated = validate_tool_result(scope, outcome_json)?;
                let summary =
                    crate::program_error::upstream_tool_summary(code, message, &validated);
                drop(validated);
                (summary, parse_validated_tool_result(scope, outcome_json)?)
            }
            None => (
                crate::program_error::UpstreamToolSummary::from_base(message),
                v8::undefined(scope).into(),
            ),
        };
        let code = v8::String::new(scope, code)?;
        let message_value = v8::String::new(scope, &summary.message)?;
        let trace: v8::Local<v8::Value> = match trace_id {
            Some(trace_id) => v8::String::new(scope, trace_id)?.into(),
            None => v8::undefined(scope).into(),
        };
        let stack = v8::String::new(
            scope,
            &format!("ToolError: {}\n{call_stack}", summary.message),
        )?;
        let suggested: v8::Local<v8::Value> = if suggestions.is_empty() {
            v8::undefined(scope).into()
        } else {
            let paths = suggestions
                .iter()
                .map(|path| v8::String::new(scope, path).map(Into::into))
                .collect::<Option<Vec<v8::Local<v8::Value>>>>()?;
            v8::Array::new_with_elements(scope, &paths).into()
        };
        let receiver = v8::undefined(scope).into();
        let exception = factory.call(
            scope,
            receiver,
            &[
                code.into(),
                message_value.into(),
                trace,
                stack.into(),
                outcome,
                suggested,
            ],
        )?;
        let object = v8::Local::<v8::Object>::try_from(exception).ok()?;
        let key = tool_fields_key(scope)?;
        let status: v8::Local<v8::Value> = match summary.status {
            Some(status) => v8::Integer::new_from_unsigned(scope, u32::from(status)).into(),
            None => v8::undefined(scope).into(),
        };
        let body: v8::Local<v8::Value> = match summary.body {
            Some(body) => v8::String::new(scope, &body)?.into(),
            None => v8::undefined(scope).into(),
        };
        let body_truncated = v8::Boolean::new(scope, summary.body_truncated).into();
        let fields = v8::Array::new_with_elements(
            scope,
            &[code.into(), trace, status, body, body_truncated],
        );
        if object.set_private(scope, key, fields.into()) != Some(true) {
            return None;
        }
        mark_host_error(scope, object, HostErrorKind::Tool).then_some(exception)
    })();
    if let Some(exception) = exception {
        let _settled = resolver.reject(scope, exception);
    } else {
        terminate_program_host(scope);
    }
}

fn reject_tool_promise(
    scope: &mut v8::PinScope<'_, '_>,
    return_value: &mut v8::ReturnValue,
    code: &str,
    message: &str,
) {
    let Some(resolver) = v8::PromiseResolver::new(scope) else {
        terminate_program_host(scope);
        return;
    };
    let call_stack = tool_call_stack(&capture_program_frames(scope));
    let trace_id = scope
        .get_slot::<ProgramHostSlot>()
        .and_then(|slot| slot.host.trace_id());
    reject_tool_error(
        scope,
        resolver,
        code,
        message,
        trace_id.as_deref(),
        None,
        &[],
        &call_stack,
    );
    return_value.set(resolver.get_promise(scope).into());
}

fn final_value_serializer<'s>(
    scope: &mut v8::PinScope<'s, '_>,
) -> Result<v8::Local<'s, v8::Function>, Error> {
    let serializer = evaluate_script(
        scope,
        FINAL_VALUE_SERIALIZER,
        "coral_final_value_serializer.js",
    )?;
    v8::Local::<v8::Function>::try_from(serializer)
        .map_err(|_error| Error::Engine("Final Value serializer is invalid".to_string()))
}

fn serialize_final_value(
    scope: &mut v8::PinScope<'_, '_>,
    serializer: v8::Local<'_, v8::Function>,
    value: v8::Local<'_, v8::Value>,
    source_map: &sourcemap::SourceMap,
) -> Result<String, Error> {
    let try_catch = std::pin::pin!(v8::TryCatch::new(scope));
    let mut try_catch = try_catch.init();
    let receiver = v8::undefined(&try_catch).into();
    let Some(encoded) = serializer.call(&try_catch, receiver, &[value]) else {
        let Some(exception) = try_catch.exception() else {
            return Err(rejected_final_value(&try_catch));
        };
        // An Emission or Log refused while serializing was counted where it
        // was refused.
        if let Some(error) = classify_output_exception(&mut try_catch, exception) {
            return Err(output_execution_error(error));
        }
        output_rejected(&try_catch, OutputKind::FinalValue);
        return Err(Error::ProgramOutputRejected(Box::new(
            crate::program_error::from_exception(&mut try_catch, exception, source_map),
        )));
    };
    if !encoded.is_string() {
        return Err(rejected_final_value(&try_catch));
    }
    let encoded = v8::Local::<v8::String>::try_from(encoded)
        .map_err(|_error| rejected_final_value(&try_catch))?;
    let encoded = encoded.to_rust_string_lossy(&try_catch);
    let limits = try_catch
        .get_slot::<ProgramHostSlot>()
        .map_or_else(coral_value::ValueLimits::default, |slot| {
            slot.host.value_limits()
        });
    limits
        .validate_json(&encoded)
        .map_err(|error| match error {
            coral_value::ValueError::Invalid => rejected_final_value(&try_catch),
            coral_value::ValueError::TooLarge => {
                output_rejected(&try_catch, OutputKind::FinalValue);
                Error::ResourceLimitExceeded
            }
        })?;
    Ok(encoded)
}

/// Rejects a Final Value that is not a Program Value, and counts it.
fn rejected_final_value(isolate: &v8::Isolate) -> Error {
    output_rejected(isolate, OutputKind::FinalValue);
    Error::InvalidProgramValue(INVALID_FINAL_VALUE_MESSAGE.to_string())
}

/// Counts an output of `kind` that the isolate rejected, through the host.
/// With no host slot, no host can receive the count.
fn output_rejected(isolate: &v8::Isolate, kind: OutputKind) {
    if let Some(slot) = isolate.get_slot::<ProgramHostSlot>() {
        slot.host.output_rejected(kind);
    }
}

thread_local! {
    /// The most heap the isolate executing on this thread held when sampled.
    static HEAP_PEAK: Cell<usize> = const { Cell::new(0) };
}

/// Samples the heap the isolate holds: whenever the Program waits, and when
/// it ends. A Program that reaches its heap limit held at least the limit.
fn sample_heap(isolate: &mut v8::Isolate) {
    let held = isolate.get_heap_statistics().total_heap_size();
    HEAP_PEAK.set(HEAP_PEAK.get().max(held));
}

/// The CPU time the current thread has used. The Program's thread parks
/// while it waits for its Tools, so this is the time it spent running.
#[cfg(unix)]
pub(crate) fn thread_cpu_time() -> Option<std::time::Duration> {
    let time = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    Some(std::time::Duration::new(
        u64::try_from(time.tv_sec).ok()?,
        u32::try_from(time.tv_nsec).ok()?,
    ))
}

/// No thread CPU clock is read on this platform.
#[cfg(not(unix))]
pub(crate) const fn thread_cpu_time() -> Option<std::time::Duration> {
    None
}

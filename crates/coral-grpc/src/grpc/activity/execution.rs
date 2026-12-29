use super::{
    GrpcServices, PrivateAudience, Request, ResourcePath, Response, Status, WorkspaceId, error,
    limit, wire,
};
use crate::grpc::status;
use coral_run::InvocationStatus;

/// The status of one coral-run failure, for every service.
pub(super) fn run_error(error: coral_run::Error) -> Status {
    match error {
        coral_run::Error::RunNotFound | coral_run::Error::ApprovalNotFound => status::not_found(),
        coral_run::Error::InvalidInput(_) => status::invalid(),
        coral_run::Error::PermissionDenied(_) => status::permission_denied(),
        // An error that wraps another module's reports what that error
        // reports alone.
        coral_run::Error::Workspace(error) => crate::grpc::workspaces::error(error),
        coral_run::Error::Provider(error) => crate::grpc::providers::error(error),
        coral_run::Error::Policy(error) => crate::grpc::policies::error(error),
        coral_run::Error::Tools(error) => crate::grpc::authored_tools::error(error),
        // The Run stream's loop stopped before it answered the request: the outcome
        // may be recorded already, and the record read again says.
        coral_run::Error::OwnerLost => {
            status::safe_status(tonic::Code::Aborted, "RUN_OUTCOME_UNKNOWN")
        }
        // Other writers moved the Run under every attempt, or an older
        // release's Run Owner holds it. Retryable: a retry reads what was
        // recorded meanwhile; for an older release's Run, retries stay
        // refused until that Coral Instance stops.
        coral_run::Error::RunRequestNotYetRecorded => {
            status::safe_status(tonic::Code::Unavailable, "RUN_REQUEST_NOT_YET_RECORDED")
        }
        // The process is shutting down and accepts no new Run; another
        // process takes the request.
        coral_run::Error::ShuttingDown => {
            status::safe_status(tonic::Code::Unavailable, "SHUTTING_DOWN")
        }
        coral_run::Error::ExecutionsPaused {
            reason,
            billing_url,
        } => status::safe_status_with(
            tonic::Code::FailedPrecondition,
            "EXECUTIONS_PAUSED",
            [
                ("reason", reason.as_str().to_owned()),
                ("billing_url", billing_url),
            ],
        ),
        // Name every remaining variant so a new domain error needs an explicit wire decision.
        coral_run::Error::ProgramAdmission(_)
        | coral_run::Error::CompilationTimedOut
        | coral_run::Error::CompilerBusy
        | coral_run::Error::CompilerUnavailable
        | coral_run::Error::PackageTooLarge { .. }
        | coral_run::Error::ProgramRuntimeUnavailable(_)
        | coral_run::Error::ProgramWorkerStopped
        | coral_run::Error::IdentifierIssuance(_)
        | coral_run::Error::ProgramValueTooLarge
        | coral_run::Error::InvalidProgramValue
        | coral_run::Error::ProgramValueJson(_)
        | coral_run::Error::InvocationRejected(_)
        | coral_run::Error::InvocationPersistence(_)
        | coral_run::Error::RunEventPersistence(_)
        | coral_run::Error::ClaimMismatch
        | coral_run::Error::HeadMismatch
        | coral_run::Error::RunEnded
        | coral_run::Error::ProgramHostTerminated
        | coral_run::Error::Upstream(_)
        | coral_run::Error::CorruptData(_)
        | coral_run::Error::Database(_) => status::unavailable(),
    }
}
pub(super) fn state(value: coral_run::RunState) -> i32 {
    use coral_run::RunState as S;
    use wire::ActivityRunState as W;
    match value {
        S::Running => W::Running,
        S::Succeeded => W::Succeeded,
        S::Failed => W::Failed,
        S::Canceled => W::Canceled,
        S::TimedOut => W::TimedOut,
        S::Interrupted => W::Interrupted,
    }
    .into()
}
fn outcome(value: coral_run::InvocationResultKind) -> i32 {
    use coral_run::InvocationResultKind as K;
    use wire::ActivityInvocationOutcome as W;
    match value {
        K::UpstreamOutcome => W::UpstreamOutcome,
        K::CoralFailure => W::CoralFailure,
        K::RunTerminated => W::RunTerminated,
        K::Indeterminate => W::Indeterminate,
    }
    .into()
}
pub(super) fn agent(workspace: &WorkspaceId, principal: &coral_workspace::Principal) -> String {
    if principal.kind() == coral_workspace::PrincipalKind::Agent {
        format!("workspaces/{workspace}/agents/{}", principal.id())
    } else {
        String::new()
    }
}
pub(super) fn task_reference(submission: Option<&coral_task::TaskSubmission>) -> String {
    submission.map_or_default(|value| {
        format!(
            "workspaces/{}/tasks/{}",
            value.task.workspace, value.task.task
        )
    })
}
pub(super) fn sub_agent_fields(sub_agent: Option<&coral_task::SubAgentOrigin>) -> (String, u32) {
    match sub_agent {
        Some(origin) => (origin.sub_agent_id().to_owned(), origin.turn().get()),
        None => (String::new(), 0),
    }
}
pub(super) fn run_in_task(
    value: &coral_run::RunSummary,
    task: String,
    sub_agent: Option<&coral_task::SubAgentOrigin>,
) -> wire::ActivityRun {
    let (sub_agent_id, sub_agent_turn) = sub_agent_fields(sub_agent);
    let mut projected = run(value);
    projected.task = task;
    projected.sub_agent_id = sub_agent_id;
    projected.sub_agent_turn = sub_agent_turn;
    projected
}
/// Projects a Run with its visible Task link and Sub-agent Turn provenance.
/// Leaves `intent` empty; callers that expose `intent` set it separately.
pub(super) fn run_with_task_attribution(
    value: &coral_run::RunSummary,
    submission: Option<&coral_task::TaskSubmission>,
) -> wire::ActivityRun {
    run_in_task(
        value,
        task_reference(submission),
        submission.and_then(|value| value.interaction.sub_agent.as_ref()),
    )
}
pub(super) fn submission(value: &coral_task::TaskSubmission) -> wire::ActivityInteraction {
    super::interaction(&task_reference(Some(value)), &value.interaction)
}
pub(super) fn run(value: &coral_run::RunSummary) -> wire::ActivityRun {
    wire::ActivityRun {
        intent: String::new(),
        action_page: value
            .action_page
            .as_ref()
            .map(|page| wire::ActivityActionPage {
                actions: page
                    .actions
                    .iter()
                    .map(|action| action_summary(&value.workspace, action))
                    .collect(),
                total: page.total,
                next_action: page
                    .next_action
                    .as_ref()
                    .map_or_default(ToString::to_string),
            }),
        actor_label: actor_label(&value.principal, value.agent_label.as_deref()),
        workspace_label: value.workspace_label.clone(),

        context_impact_bytes: value.context_impact_bytes,
        name: format!("workspaces/{}/runs/{}", value.workspace, value.id),
        workspace: format!("workspaces/{}", value.workspace),
        state: state(value.state),
        started_at_unix_nanos: value.started_at,
        execution_started_at_unix_nanos: value.execution_started_at.map(coral_db::UnixNanos::get),
        ended_at_unix_nanos: value.ended_at,
        duration_nanos: value.duration,
        requires_action: value.requires_action,
        task: String::new(),
        actor: value.principal.id().to_string(),
        agent: agent(&value.workspace, &value.principal),
        trace_id: value
            .trace_id
            .as_ref()
            .map_or_else(String::new, |trace| trace.as_str().to_owned()),
        sub_agent_id: String::new(),
        sub_agent_turn: 0,
    }
}
// Labels for removed or concealed attribution. Domain Modules return `None`;
// only this adapter chooses the fallback text.
const UNAVAILABLE_AGENT: &str = "Unavailable agent";
pub(super) const UNAVAILABLE_PROVIDER: &str = "Unavailable provider";
pub(super) const UNAVAILABLE_USER: &str = "Unavailable user";

pub(super) fn actor_label(
    principal: &coral_workspace::Principal,
    agent_label: Option<&str>,
) -> String {
    match principal.kind() {
        coral_workspace::PrincipalKind::User => "You".into(),
        coral_workspace::PrincipalKind::Agent => agent_label.unwrap_or(UNAVAILABLE_AGENT).into(),
    }
}
fn caller_calls(
    workspace: &WorkspaceId,
    caller: &coral_run::CallerCalls,
) -> wire::ActivityCallerCalls {
    wire::ActivityCallerCalls {
        key: caller.principal.id().to_string(),
        label: actor_label(&caller.principal, caller.agent_label.as_deref()),
        agent: agent(workspace, &caller.principal),
        calls: caller.calls,
    }
}
/// The catalog's resource name for a summarized Tool.
fn summary_tool(workspace: &WorkspaceId, tool: &coral_run::ToolAddress) -> String {
    let provider = format!("workspaces/{workspace}/providers/{}", tool.provider_id);
    super::super::providers::tool_name(&provider, &tool.tool_key)
}

pub(super) fn summary(
    workspace: &WorkspaceId,
    value: coral_run::ActivitySummary,
) -> wire::SummarizeActivityResponse {
    let calls = value.calls;
    wire::SummarizeActivityResponse {
        calls: Some(wire::ActivityCallOutcomes {
            answered: calls.answered,
            blocked: calls.blocked,
            not_allowed: calls.not_allowed,
            needs_setup: calls.needs_setup,
            failed: calls.failed,
            canceled: calls.canceled,
        }),
        stopped: value
            .stopped
            .into_iter()
            .map(|op| wire::ActivityStoppedTool {
                tool: summary_tool(workspace, &op.tool),
                call_path: op.call_path,
                blocked: op.blocked,
                not_allowed: op.not_allowed,
                needs_setup: op.needs_setup,
            })
            .collect(),
        tools: value
            .tools
            .into_iter()
            .map(|op| wire::ActivityToolCalls {
                tool: summary_tool(workspace, &op.tool),
                callers: op
                    .callers
                    .iter()
                    .map(|caller| caller_calls(workspace, caller))
                    .collect(),
                call_path: op.call_path,
                calls: op.calls,
                daily: op.daily,
            })
            .collect(),
        approvals: Some(wire::ActivityApprovalDecisions {
            approved: value.approvals.approved,
            declined: value.approvals.declined,
            median_wait_nanos: value.approvals.median_wait_nanos,
        }),
        context_impact_bytes: value.context_impact_bytes,
        context_impact_partial: value.context_impact_partial,
        actors: value
            .actors
            .iter()
            .map(|actor| wire::ActivityContextShare {
                key: actor.principal.id().to_string(),
                label: actor_label(&actor.principal, actor.agent_label.as_deref()),
                bytes: actor.bytes,
            })
            .collect(),
        callers: value
            .callers
            .iter()
            .map(|caller| caller_calls(workspace, caller))
            .collect(),
    }
}
pub(super) fn action_summary(
    workspace: &WorkspaceId,
    action: &coral_run::ActionSummary,
) -> wire::ActivityActionSummary {
    wire::ActivityActionSummary {
        request: Some(request_reference(workspace, action.request.clone())),
        call_path: action.call_path.clone(),
        provider_label: action
            .provider_label
            .clone()
            .unwrap_or_else(|| UNAVAILABLE_PROVIDER.into()),
        deadline_at_unix_nanos: action.deadline_at_unix_nanos,
    }
}
pub(super) fn invocation(value: &coral_run::InvocationSummary) -> wire::ActivityInvocation {
    wire::ActivityInvocation {
        context_impact_bytes: value.context_impact_bytes,
        name: format!("workspaces/{}/invocations/{}", value.workspace, value.id),
        workspace: format!("workspaces/{}", value.workspace),
        run: format!("workspaces/{}/runs/{}", value.workspace, value.run),
        provider: format!(
            "workspaces/{}/providers/{}",
            value.workspace, value.provider
        ),
        tool: value.tool.clone(),
        call_path: value.call_path.clone(),
        actor: value.principal.id().to_string(),
        agent: agent(&value.workspace, &value.principal),
        dispatched_at_unix_nanos: value.dispatched_at,
        state: match value.state {
            InvocationStatus::Pending => wire::ActivityInvocationState::Pending,
            InvocationStatus::Dispatching => wire::ActivityInvocationState::Dispatching,
            InvocationStatus::Ended => wire::ActivityInvocationState::Ended,
        }
        .into(),
        outcome: value.outcome.map_or_default(outcome),
        started_at_unix_nanos: value.started_at,
        ended_at_unix_nanos: value.ended_at,
        duration_nanos: value.duration,
        requires_action: value.requires_action,
        task: String::new(),
        source_location: value
            .source_location
            .as_ref()
            .map(|location| source_location(&value.workspace, location)),
        tool_kind: tool_kind(value.tool_kind).into(),
        shared_tool_revision: shared_tool_revision(value.tool_kind),
        parent: value
            .parent
            .as_ref()
            .map(|parent| wire::ActivityInvocationParent {
                invocation: format!("workspaces/{}/invocations/{}", value.workspace, parent.id),
                call_path: parent.call_path.clone(),
                tool_kind: tool_kind(parent.tool_kind).into(),
                shared_tool_revision: shared_tool_revision(parent.tool_kind),
            }),
    }
}
const fn tool_kind(value: coral_run::ToolKind) -> wire::ActivityToolKind {
    match value {
        coral_run::ToolKind::Provider => wire::ActivityToolKind::Provider,
        coral_run::ToolKind::Private => wire::ActivityToolKind::Private,
        coral_run::ToolKind::Shared { .. } => wire::ActivityToolKind::Shared,
    }
}
/// The Shared Tool Revision a call ran; zero for every other kind.
const fn shared_tool_revision(value: coral_run::ToolKind) -> u64 {
    match value {
        coral_run::ToolKind::Shared { revision } => revision,
        coral_run::ToolKind::Provider | coral_run::ToolKind::Private => 0,
    }
}
fn private_tool_snapshot(
    workspace: &WorkspaceId,
    snapshot: coral_run::SourceSnapshot,
) -> wire::ActivitySourceSnapshot {
    wire::ActivitySourceSnapshot {
        private_tool: private_tool_name(workspace, &snapshot.private_tool_id),
        path: snapshot.path,
        source: snapshot.source,
    }
}
/// Names a snapshot exactly as `InspectRunResponse.linked_shared_tools` does.
fn shared_tool_name(workspace: &WorkspaceId, shared_tool_id: &str) -> String {
    format!("workspaces/{workspace}/sharedTools/{shared_tool_id}")
}
fn shared_tool_snapshot(
    workspace: &WorkspaceId,
    snapshot: coral_run::SharedSourceSnapshot,
) -> wire::ActivitySharedToolSnapshot {
    wire::ActivitySharedToolSnapshot {
        shared_tool: shared_tool_name(workspace, &snapshot.shared_tool_id),
        path: snapshot.path,
        revision: snapshot.revision,
        source: snapshot.source,
    }
}
/// Names a snapshot exactly as `InspectRunResponse.linked_private_tools` does.
fn private_tool_name(workspace: &WorkspaceId, private_tool_id: &str) -> String {
    format!("workspaces/{workspace}/privateTools/{private_tool_id}")
}
pub(super) fn source_location(
    workspace: &WorkspaceId,
    value: &coral_run::SourceLocation,
) -> wire::ActivitySourceLocation {
    use wire::activity_source_location::Document;
    wire::ActivitySourceLocation {
        document: Some(match &value.document {
            coral_run::SourceDocument::Program => Document::Program(wire::ActivityEmpty {}),
            coral_run::SourceDocument::PrivateTool { private_tool_id } => {
                Document::PrivateTool(private_tool_name(workspace, private_tool_id))
            }
            coral_run::SourceDocument::SharedTool { shared_tool_id } => {
                Document::SharedTool(shared_tool_name(workspace, shared_tool_id))
            }
        }),
        line: value.line,
        column: value.column,
    }
}
fn program_error(value: &coral_run::ProgramError) -> wire::ActivityProgramError {
    wire::ActivityProgramError {
        name: value.name.clone(),
        message: value.message.clone(),
        frames: value
            .frames
            .iter()
            .map(|f| wire::ActivityErrorFrame {
                source: f.source.clone(),
                line: f.line,
                column: f.column,
            })
            .collect(),
        tool_code: value.tool.as_ref().map_or_default(|o| o.code.clone()),
        tool_trace_id: value
            .tool
            .as_ref()
            .and_then(|o| o.trace_id.clone())
            .unwrap_or_default(),
        tool_status: value
            .tool
            .as_ref()
            .and_then(|o| o.status)
            .map_or_default(u32::from),
        tool_body: value
            .tool
            .as_ref()
            .and_then(|o| o.body.clone())
            .unwrap_or_default(),
        tool_body_truncated: value.tool.as_ref().is_some_and(|o| o.body_truncated),
        cause: value.cause.as_ref().map(|c| Box::new(program_error(c))),
        errors: value.errors.iter().map(program_error).collect(),
        truncated: value.truncated,
        cause_omitted: value.cause_omitted,
        omitted_errors: u32::try_from(value.omitted_errors).unwrap_or(u32::MAX),
        circular: value.circular,
    }
}
pub(super) fn event(
    workspace: &WorkspaceId,
    value: &coral_run::RunEvent,
) -> wire::ActivityRunEvent {
    use coral_run::RunEventKind as K;
    use wire::activity_run_event::Payload as P;
    let payload = match value.kind() {
        K::Started => Some(P::Started(wire::ActivityEmpty {})),
        K::Ended { state: s } => Some(P::Ended(wire::ActivityRunEnded { state: state(*s) })),
        K::InvocationStarted { invocation_id } => {
            Some(P::InvocationStarted(wire::ActivityInvocationStarted {
                invocation: format!("workspaces/{workspace}/invocations/{invocation_id}"),
            }))
        }
        K::InvocationEnded {
            invocation_id,
            result_kind,
        } => Some(P::InvocationEnded(wire::ActivityInvocationEnded {
            invocation: format!("workspaces/{workspace}/invocations/{invocation_id}"),
            outcome: outcome(*result_kind),
        })),
        K::ProgramEmitted { value } => Some(P::ProgramEmitted(wire::ActivityProgramEmitted {
            value_json: value.as_json().to_string(),
        })),
        K::ProgramLogged { level, message } => {
            Some(P::ProgramLogged(wire::ActivityProgramLogged {
                level: match level {
                    coral_run::ProgramLogLevel::Debug => wire::ActivityLogLevel::Debug,
                    coral_run::ProgramLogLevel::Info => wire::ActivityLogLevel::Info,
                    coral_run::ProgramLogLevel::Warn => wire::ActivityLogLevel::Warn,
                    coral_run::ProgramLogLevel::Error => wire::ActivityLogLevel::Error,
                }
                .into(),
                message: message.clone(),
            }))
        }
        K::CancellationRequested { principal } => Some(P::CancellationRequested(
            wire::ActivityCancellationRequested {
                actor: principal.id().to_string(),
                actor_kind: match principal.kind() {
                    coral_workspace::PrincipalKind::User => wire::ActivityPrincipalKind::User,
                    coral_workspace::PrincipalKind::Agent => wire::ActivityPrincipalKind::Agent,
                }
                .into(),
            },
        )),
        _ => None,
    };
    wire::ActivityRunEvent {
        sequence: value.sequence(),
        occurred_at_unix_nanos: value.occurred_at_unix_nanos(),
        payload,
        source_location: value
            .source_location()
            .map(|location| source_location(workspace, location)),
    }
}
fn failure_code(code: coral_run::RunFailureCode) -> i32 {
    use coral_run::RunFailureCode as C;
    use wire::ActivityRunFailureCode as W;
    match code {
        C::ProgramRejected => W::ProgramRejected,
        C::InvalidProgramValue => W::InvalidProgramValue,
        C::ResourceLimitExceeded => W::ResourceLimitExceeded,
        C::MemoryLimitExceeded => W::MemoryLimitExceeded,
        C::CpuLimitExceeded => W::CpuLimitExceeded,
        C::ProgramExecutionFailed => W::ProgramExecutionFailed,
        C::RunAuthorityLost => W::RunAuthorityLost,
    }
    .into()
}
fn run_context_impact(value: coral_run::RunContextImpact) -> wire::ActivityRunContextImpact {
    wire::ActivityRunContextImpact {
        final_value_bytes: value.final_value_bytes,
        output_bytes: value.output_bytes,
        tool_result_bytes: value.tool_result_bytes,
    }
}
pub(super) async fn inspect_run(
    services: &GrpcServices,
    request: Request<wire::InspectRunRequest>,
) -> Result<Response<wire::InspectRunResponse>, Status> {
    let actor = services
        .principal(&request, None, PrivateAudience::Reef)
        .await?;
    let input = request.into_inner();
    let (workspace, id) = ResourcePath::new(&input.name).in_workspace("runs")?;
    let action_after = if input.action_after.is_empty() {
        None
    } else {
        Some(coral_run::ActionCursor::parse(&input.action_after).map_err(run_error)?)
    };
    let account_connection = if input.account_connection.is_empty() {
        None
    } else {
        let (selected_workspace, id) =
            ResourcePath::new(&input.account_connection).in_workspace("accountConnections")?;
        let id = coral_provider::account::ConnectionRequestId::parse(id)
            .map_err(|_invalid| status::invalid())?;
        (selected_workspace == workspace).then_some(id)
    };
    let history = services
        .tasks
        .inspect_run(
            &services.runs,
            &actor,
            &workspace,
            &coral_run::RunId::parse(id).map_err(run_error)?,
            &coral_run::RunInspection {
                event_after: input.event_after,
                event_limit: limit(input.page_size)?,
                action_after,
                account_connection,
            },
        )
        .await
        .map_err(error)?;
    let detail = history.execution;
    let mut summary = run_with_task_attribution(&detail.summary, history.submission.as_ref());
    summary.intent = history
        .submission
        .as_ref()
        .map_or_default(|submission| submission.interaction.intent.as_str().to_owned());
    Ok(Response::new(wire::InspectRunResponse {
        account_connection: detail
            .account_connection
            .map_or_default(|id| format!("workspaces/{workspace}/accountConnections/{id}")),
        submission: history.submission.as_ref().map(submission),
        run: Some(summary),
        submitted_source: detail.submitted_source,
        linked_private_tools: detail
            .linked_private_tools
            .into_iter()
            .map(|snapshot| private_tool_snapshot(&workspace, snapshot))
            .collect(),
        linked_shared_tools: detail
            .linked_shared_tools
            .into_iter()
            .map(|snapshot| shared_tool_snapshot(&workspace, snapshot))
            .collect(),
        next_event_after: detail
            .events
            .last()
            .map_or(input.event_after, coral_run::RunEvent::sequence),
        has_more_events: detail.has_more_events,
        context_impact: detail.context_impact.map(run_context_impact),
        trace_id: detail
            .trace_id
            .as_ref()
            .map_or_else(String::new, |trace| trace.as_str().to_string()),
        events: detail.events.iter().map(|e| event(&workspace, e)).collect(),
        terminal: detail.terminal.map(run_terminal),
    }))
}
/// How a Run ended, as `InspectRunResponse.terminal` says it.
fn run_terminal(terminal: coral_run::RunTerminalOutcome) -> wire::inspect_run_response::Terminal {
    use wire::inspect_run_response::Terminal as T;
    match terminal {
        coral_run::RunTerminalOutcome::Succeeded { final_value } => {
            T::Succeeded(wire::ActivityRunSucceeded {
                final_value_json: match final_value {
                    coral_run::FinalValue::Present(value) => Some(value.as_json().to_string()),
                    coral_run::FinalValue::Absent => None,
                },
            })
        }
        coral_run::RunTerminalOutcome::Failed(failure) => T::Failed(wire::ActivityRunFailed {
            code: failure_code(failure.code()),
            message: failure.message().into(),
            error: failure.error().map(program_error),
        }),
        coral_run::RunTerminalOutcome::Canceled => T::Canceled(wire::ActivityEmpty {}),
        coral_run::RunTerminalOutcome::TimedOut => T::TimedOut(wire::ActivityEmpty {}),
        coral_run::RunTerminalOutcome::Interrupted => T::Interrupted(wire::ActivityEmpty {}),
    }
}
fn request_reference(
    workspace: &WorkspaceId,
    request: coral_run::RequiredActionRequest,
) -> wire::ActivityRequestReference {
    wire::ActivityRequestReference {
        request: Some(match request {
            coral_run::RequiredActionRequest::AccountConnection(id) => {
                wire::activity_request_reference::Request::AccountConnection(format!(
                    "workspaces/{workspace}/accountConnections/{id}"
                ))
            }
            coral_run::RequiredActionRequest::InvocationApproval(id) => {
                wire::activity_request_reference::Request::Approval(format!(
                    "workspaces/{workspace}/approvals/{id}"
                ))
            }
        }),
    }
}
pub(super) async fn inspect_invocation(
    services: &GrpcServices,
    request: Request<wire::InspectInvocationRequest>,
) -> Result<Response<wire::InspectInvocationResponse>, Status> {
    let actor = services
        .principal(&request, None, PrivateAudience::Reef)
        .await?;
    let input = request.into_inner();
    let (workspace, id) = ResourcePath::new(&input.name).in_workspace("invocations")?;
    let history = services
        .tasks
        .inspect_invocation(
            &services.runs,
            &actor,
            &workspace,
            &coral_run::InvocationId::parse(id).map_err(run_error)?,
        )
        .await
        .map_err(error)?;
    let detail = history.execution;
    let mut summary = invocation(&detail.summary);
    summary.task = task_reference(history.submission.as_ref());
    let outcome = detail.outcome.map(|outcome| {
        use wire::inspect_invocation_response::Outcome as W;
        match outcome {
            coral_run::InvocationOutcome::UpstreamOutcome(value) => {
                W::UpstreamOutcomeJson(value.to_string())
            }
            coral_run::InvocationOutcome::CoralFailure { code, message } => {
                W::CoralFailure(wire::ActivityCoralFailure { code, message })
            }
            coral_run::InvocationOutcome::RunTerminated => W::RunTerminated(wire::ActivityEmpty {}),
            coral_run::InvocationOutcome::Indeterminate => W::Indeterminate(wire::ActivityEmpty {}),
        }
    });
    Ok(Response::new(wire::InspectInvocationResponse {
        invocation: Some(summary),
        arguments_json: detail.arguments.to_string(),
        outcome,
        requests: detail
            .requests
            .into_iter()
            .map(|request| request_reference(&workspace, request))
            .collect(),
    }))
}

#[cfg(test)]
mod tests {
    use super::{failure_code, wire};
    use coral_run::RunFailureCode as C;

    /// Catches: a failure code sent as another code's number, or as a number
    /// a client cannot decode.
    #[test]
    fn every_failure_code_reaches_the_wire_under_its_own_name() {
        for code in [
            C::ProgramRejected,
            C::InvalidProgramValue,
            C::ResourceLimitExceeded,
            C::MemoryLimitExceeded,
            C::CpuLimitExceeded,
            C::ProgramExecutionFailed,
            C::RunAuthorityLost,
        ] {
            let decoded = wire::ActivityRunFailureCode::try_from(failure_code(code)).unwrap();
            assert_eq!(
                decoded.as_str_name(),
                format!(
                    "ACTIVITY_RUN_FAILURE_CODE_{}",
                    code.code().to_ascii_uppercase()
                )
            );
        }
    }
}

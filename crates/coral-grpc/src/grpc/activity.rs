mod execution;
mod tree;
use super::status;
use super::{GrpcServices, ResourcePath, management as wire};
use coral_administration::SubscriptionChange;
use coral_auth::PrivateAudience;
use coral_run::approval::ApprovalState as S;
use coral_task::{
    AttemptEvidence, AttemptKind, AttemptOutcome, InteractionId, TaskIdentity, TaskOutcome,
};
use coral_workspace::{HistoryScope, PrincipalId, WorkspaceId};
use tonic::{Request, Response, Status};
use wire::inspect_task_interaction_response::Evidence;

fn approval_state(state: S) -> &'static str {
    match state {
        S::Pending => "pending",
        S::Approved => "approved",
        S::Declined => "declined",
        S::Expired => "expired",
        S::Closed => "closed",
    }
}
/// The status of one coral-task failure, for every service. An error that
/// wraps another module's reports what that error reports alone.
pub(super) fn error(error: coral_task::Error) -> Status {
    match error {
        coral_task::Error::TaskNotFound | coral_task::Error::InteractionNotFound => {
            status::not_found()
        }
        coral_task::Error::PermissionDenied(_) => status::permission_denied(),
        coral_task::Error::InvalidInput(_) => status::invalid(),
        coral_task::Error::Workspace(error) => super::workspaces::error(error),
        coral_task::Error::Run(error) => execution::run_error(error),
        coral_task::Error::Search(error) => super::providers::search_error(error),
        coral_task::Error::Tools(error) => super::authored_tools::error(error),
        coral_task::Error::TaskClosed => {
            status::safe_status(tonic::Code::FailedPrecondition, "TASK_CLOSED")
        }
        // Name every remaining variant so a new domain error needs an explicit wire decision.
        coral_task::Error::SnapshotTooLarge
        | coral_task::Error::IdentifierIssuance(_)
        | coral_task::Error::CorruptData(_)
        | coral_task::Error::Database(_) => status::unavailable(),
    }
}
fn task_identity(name: &str) -> Result<TaskIdentity, Status> {
    let (workspace, id) = ResourcePath::new(name).in_workspace("tasks")?;
    let task = coral_task::TaskId::parse(id).map_err(|_invalid| status::invalid())?;
    Ok(TaskIdentity { workspace, task })
}
fn interaction_identity(name: &str) -> Result<(TaskIdentity, InteractionId), Status> {
    let (workspace, task, id) =
        ResourcePath::new(name).child_in_workspace("tasks", "interactions")?;
    Ok((
        TaskIdentity {
            workspace,
            task: coral_task::TaskId::parse(task).map_err(|_invalid| status::invalid())?,
        },
        InteractionId::parse(id).map_err(|_invalid| status::invalid())?,
    ))
}
/// Parses an optional `workspaces/{id}` filter; empty means every authorized Workspace.
fn workspace_filter(name: &str) -> Result<Option<WorkspaceId>, Status> {
    if name.is_empty() {
        return Ok(None);
    }
    ResourcePath::new(name).workspace().map(Some)
}

fn required_action_kind(kind: i32) -> Result<Option<coral_run::RequiredActionKind>, Status> {
    match wire::ActivityRequiredActionKind::try_from(kind) {
        Ok(wire::ActivityRequiredActionKind::Unspecified) => Ok(None),
        Ok(wire::ActivityRequiredActionKind::Approval) => {
            Ok(Some(coral_run::RequiredActionKind::Approval))
        }
        Ok(wire::ActivityRequiredActionKind::AccountConnection) => {
            Ok(Some(coral_run::RequiredActionKind::AccountConnection))
        }
        Err(_unknown) => Err(status::invalid()),
    }
}

/// The Run a request belongs to, with its Task and exec intent when visible.
fn action_run(context: &coral_task::ActionRun) -> wire::ActivityRun {
    let mut run = execution::run(&context.run);
    run.intent = context
        .intent
        .as_ref()
        .map_or_default(|intent| intent.as_str().to_owned());
    run.task = context
        .task
        .as_ref()
        .map_or_default(|task| format!("workspaces/{}/tasks/{}", task.workspace, task.task));
    run
}

/// "You", the approver's name, or the unavailable label; empty when nobody decided.
fn approver_label(
    actor: &coral_workspace::AuthenticatedPrincipal,
    approver: Option<&coral_workspace::Principal>,
    name: Option<String>,
) -> String {
    match approver {
        Some(approver) if approver == actor.principal() => "You".into(),
        Some(_) => name.unwrap_or_else(|| execution::UNAVAILABLE_USER.into()),
        None => String::new(),
    }
}

fn settled_approval(
    actor: &coral_workspace::AuthenticatedPrincipal,
    settled: coral_task::SettledApproval,
) -> wire::ActivitySettledApproval {
    use coral_run::SettledOutcome as O;
    use wire::ActivityApprovalOutcome as W;
    let (approver, name) = settled
        .approver
        .map_or_default(|approver| (Some(approver.principal), approver.name));
    wire::ActivitySettledApproval {
        name: format!(
            "workspaces/{}/approvals/{}",
            settled.run.run.workspace, settled.approval
        ),
        outcome: match settled.outcome {
            O::Approved => W::Approved,
            O::Declined => W::Declined,
            O::Expired => W::Expired,
        }
        .into(),
        settled_at_unix_nanos: settled.settled_at_unix_nanos,
        approver_label: approver_label(actor, approver.as_ref(), name),
        approver: approver.map_or_default(|approver| approver.id().to_string()),
        call_path: settled.call_path,
        provider_label: settled
            .provider_label
            .unwrap_or_else(|| execution::UNAVAILABLE_PROVIDER.into()),
        run: Some(action_run(&settled.run)),
    }
}

fn scope(scope: &wire::ActivityScope) -> Result<HistoryScope, Status> {
    let workspace = workspace_filter(&scope.workspace)?;
    if scope.agent.is_empty() {
        return Ok(HistoryScope::Personal(workspace));
    }
    let (agent_workspace, agent) = ResourcePath::new(&scope.agent).in_workspace("agents")?;
    if workspace.as_ref() != Some(&agent_workspace) {
        return Err(status::invalid());
    }
    Ok(HistoryScope::Agent {
        workspace: agent_workspace,
        agent: PrincipalId::parse(agent).map_err(|_invalid| status::invalid())?,
    })
}
fn limit(value: u32) -> Result<u16, Status> {
    match value {
        0 => Ok(50),
        1..=100 => u16::try_from(value).map_err(|_overflow| status::invalid()),
        _ => Err(status::invalid()),
    }
}
/// An empty query lists all activity.
fn intent_query(value: &str) -> Result<Option<coral_task::IntentQuery>, Status> {
    if value.is_empty() {
        return Ok(None);
    }
    coral_task::IntentQuery::parse(value)
        .map(Some)
        .map_err(error)
}
fn task(task: &coral_task::Task) -> wire::ActivityTask {
    let matching = task.matching_runs();
    wire::ActivityTask {
        intent_matches: task.intent_matches(),
        matching_run_count: matching.map_or(0, |matching| matching.count),
        matching_run_intent: matching
            .map_or_default(|matching| matching.intent.as_str().to_owned()),
        context_impact_bytes: task.context_impact_bytes(),
        context_impact_partial: task.context_impact_partial(),
        name: format!("workspaces/{}/tasks/{}", task.workspace_id(), task.id()),
        workspace: format!("workspaces/{}", task.workspace_id()),
        intent: task.intent().as_str().to_owned(),
        outcome: match task.outcome() {
            None => "open",
            Some(TaskOutcome::Success) => "success",
            Some(TaskOutcome::Failure) => "failure",
        }
        .into(),
        started_at_unix_nanos: task.started_at().get(),
        ended_at_unix_nanos: task.ended_at().map(coral_db::UnixNanos::get),
        last_activity_at_unix_nanos: task.last_activity_at().map(coral_db::UnixNanos::get),
        actor: task.principal().id().to_string(),
        agent: execution::agent(task.workspace_id(), task.principal()),
    }
}
fn interaction(parent: &str, value: &coral_task::InteractionSummary) -> wire::ActivityInteraction {
    let (sub_agent_id, sub_agent_turn) = execution::sub_agent_fields(value.sub_agent.as_ref());
    wire::ActivityInteraction {
        position: None,
        context_impact_bytes: value.context_impact_bytes,
        name: format!("{parent}/interactions/{}", value.id),
        agent: execution::agent(&value.workspace, &value.principal),
        kind: match value.kind {
            AttemptKind::Search => "search",
            AttemptKind::Describe => "describe",
            AttemptKind::Save => "save",
            AttemptKind::Delete => "delete",
            AttemptKind::Submit => "submit",
        }
        .into(),
        intent: value.intent.as_str().into(),
        outcome: match value.outcome {
            AttemptOutcome::Unknown => "unknown",
            AttemptOutcome::Succeeded => "succeeded",
            AttemptOutcome::Rejected => "rejected",
        }
        .into(),
        started_at_unix_nanos: value.started_at.get(),
        completed_at_unix_nanos: value.completed_at.map(coral_db::UnixNanos::get),
        run: None,
        accepted_run: value
            .run
            .as_ref()
            .map_or_default(|id| format!("workspaces/{}/runs/{id}", value.workspace)),
        sub_agent_id,
        sub_agent_turn,
    }
}

fn interaction_window(
    input: &wire::InspectTaskRequest,
    identity: &TaskIdentity,
) -> Result<coral_task::InteractionWindow, Status> {
    use coral_task::InteractionWindow as W;
    if [
        !input.after.is_empty(),
        !input.anchor.is_empty(),
        input.viewport.is_some(),
    ]
    .into_iter()
    .filter(|set| *set)
    .count()
        > 1
    {
        return Err(status::invalid());
    }
    let child = |name: &str| -> Result<InteractionId, Status> {
        let (parent, id) = interaction_identity(name)?;
        if parent.workspace != identity.workspace || parent.task != identity.task {
            return Err(status::invalid());
        }
        Ok(id)
    };
    if let Some(viewport) = &input.viewport {
        return Ok(W::Viewport {
            offset: viewport.offset,
            anchor: if viewport.anchor.is_empty() {
                None
            } else {
                Some(child(&viewport.anchor)?)
            },
            preceding: u16::try_from(viewport.preceding).map_err(|_overflow| status::invalid())?,
        });
    }
    if !input.after.is_empty() {
        return Ok(W::After(child(&input.after)?));
    }
    if input.anchor.is_empty() {
        return Ok(W::Start);
    }
    if input.anchor.contains("/interactions/") {
        return Ok(W::At(child(&input.anchor)?));
    }
    let (workspace, id) = ResourcePath::new(&input.anchor).in_workspace("runs")?;
    if workspace != identity.workspace {
        return Err(status::invalid());
    }
    Ok(W::Run(
        coral_run::RunId::parse(id).map_err(execution::run_error)?,
    ))
}

fn notification(
    item: coral_run::RequiredActionNotification,
) -> wire::ActivityRequiredActionNotification {
    wire::ActivityRequiredActionNotification {
        id: item.id,
        title: item.title,
        body: item.body,
        action_path: item.action_path,
        deadline_at_unix_nanos: item.deadline.get(),
        delay_seconds: item.delay.as_secs(),
    }
}

impl GrpcServices {
    async fn update_web_push(
        &self,
        user: &super::workspaces::ManagementUser,
        subscription: Option<wire::WebPushSubscription>,
        change: SubscriptionChange<'_>,
    ) -> Result<(), Status> {
        let wire::WebPushSubscription {
            endpoint,
            p256dh,
            auth,
        } = subscription.ok_or_else(status::invalid)?;
        coral_administration::update_web_push(
            &self.web_push,
            user,
            change,
            &endpoint,
            &p256dh,
            &auth,
            user.now(),
        )
        .await
        .map_err(|error| web_push_error(&error))
    }
}

fn web_push_error(error: &coral_notifications::Error) -> Status {
    use coral_notifications::Error;
    use tonic::Code;
    match error {
        Error::Disabled => status::safe_status(Code::FailedPrecondition, "WEB_PUSH_DISABLED"),
        Error::PermissionDenied => status::permission_denied(),
        Error::Endpoint => status::safe_status(Code::InvalidArgument, "INVALID_WEB_PUSH_ENDPOINT"),
        Error::HostNotAllowed => {
            status::safe_status(Code::InvalidArgument, "WEB_PUSH_HOST_NOT_ALLOWED")
        }
        Error::BrowserKeys => status::safe_status(Code::InvalidArgument, "INVALID_WEB_PUSH_KEYS"),
        Error::Gone => status::safe_status(Code::FailedPrecondition, "WEB_PUSH_GONE"),
        Error::NotRegistered => {
            status::safe_status(Code::FailedPrecondition, "WEB_PUSH_NOT_REGISTERED")
        }
        Error::Refused => status::safe_status(Code::Unavailable, "WEB_PUSH_REFUSED"),
        Error::Unconfirmed => status::safe_status(Code::Unavailable, "WEB_PUSH_UNCONFIRMED"),
        Error::Unavailable | Error::Database(_) => status::unavailable(),
    }
}

#[tonic::async_trait]
impl wire::activity_service_server::ActivityService for GrpcServices {
    async fn get_web_push_key(
        &self,
        request: Request<wire::GetWebPushKeyRequest>,
    ) -> Result<Response<wire::GetWebPushKeyResponse>, Status> {
        let user = self.management_user(&request).await?;
        let public_key = self
            .web_push
            .public_key(&user)
            .await
            .map_err(|error| web_push_error(&error))?;
        Ok(Response::new(wire::GetWebPushKeyResponse { public_key }))
    }

    async fn register_web_push(
        &self,
        request: Request<wire::RegisterWebPushRequest>,
    ) -> Result<Response<wire::RegisterWebPushResponse>, Status> {
        let user = self.management_user(&request).await?;
        let request = request.into_inner();
        let change = SubscriptionChange::Register(&request.web_session_digest);
        self.update_web_push(&user, request.subscription, change)
            .await?;
        Ok(Response::new(wire::RegisterWebPushResponse {}))
    }

    async fn renew_web_push(
        &self,
        request: Request<wire::RenewWebPushRequest>,
    ) -> Result<Response<wire::RenewWebPushResponse>, Status> {
        let user = self.management_user(&request).await?;
        let request = request.into_inner();
        let change = SubscriptionChange::Renew(&request.web_session_digest);
        self.update_web_push(&user, request.subscription, change)
            .await?;
        Ok(Response::new(wire::RenewWebPushResponse {}))
    }

    async fn remove_web_push(
        &self,
        request: Request<wire::RemoveWebPushRequest>,
    ) -> Result<Response<wire::RemoveWebPushResponse>, Status> {
        let user = self.management_user(&request).await?;
        self.web_push
            .remove(&user, &request.into_inner().endpoint)
            .await
            .map_err(|error| web_push_error(&error))?;
        Ok(Response::new(wire::RemoveWebPushResponse {}))
    }

    async fn send_web_push_test(
        &self,
        request: Request<wire::SendWebPushTestRequest>,
    ) -> Result<Response<wire::SendWebPushTestResponse>, Status> {
        let user = self.management_user(&request).await?;
        self.web_push
            .send_test(&user, &request.into_inner().endpoint, user.now())
            .await
            .map_err(|error| web_push_error(&error))?;
        Ok(Response::new(wire::SendWebPushTestResponse {}))
    }

    type WatchActivityStream =
        tokio_stream::wrappers::ReceiverStream<Result<wire::WatchActivityResponse, Status>>;

    async fn watch_activity(
        &self,
        request: Request<wire::WatchActivityRequest>,
    ) -> Result<Response<Self::WatchActivityStream>, Status> {
        let actor = self
            .principal(&request, None, PrivateAudience::Reef)
            .await?;
        let mut observer = self
            .runs
            .observe_activity(&actor)
            .await
            .map_err(execution::run_error)?;
        let services = self.clone();
        let mut stopping = self.context.stopping.clone();
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        // The subscription predates the caller's first read, so that read is current.
        sender
            .try_send(Ok(wire::WatchActivityResponse { changed: true }))
            .map_err(|_full| status::internal())?;
        // Built here, in the request, so that it names the request's trace.
        // The task below runs outside the request's span.
        let stopped = status::unavailable();
        tokio::spawn(async move {
            loop {
                let result = tokio::select! {
                    () = sender.closed() => break,
                    // A stopping listener waits for its open streams, so this
                    // one ends now. UNAVAILABLE has the client connect again.
                    () = async { drop(stopping.wait_for(|stopping| *stopping).await) } => {
                        Err(stopped.clone())
                    }
                    result = async {
                        let wake = observer.next().await.map_err(execution::run_error)?;
                        services.principal(&request, None, PrivateAudience::Reef).await?;
                        Ok(wire::WatchActivityResponse {
                            changed: wake == coral_run::ActivityWake::Changed,
                        })
                    } => result,
                };
                let failed = result.is_err();
                if sender.send(result).await.is_err() || failed {
                    break;
                }
            }
        });
        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            receiver,
        )))
    }
    async fn browse_activity_roots(
        &self,
        request: Request<wire::BrowseActivityRootsRequest>,
    ) -> Result<Response<wire::BrowseActivityRootsResponse>, Status> {
        tree::roots(self, request).await
    }
    async fn browse_run_entries(
        &self,
        request: Request<wire::BrowseRunEntriesRequest>,
    ) -> Result<Response<wire::BrowseRunEntriesResponse>, Status> {
        tree::entries(self, request).await
    }
    async fn inspect_run_event(
        &self,
        request: Request<wire::InspectRunEventRequest>,
    ) -> Result<Response<wire::InspectRunEventResponse>, Status> {
        tree::event(self, request).await
    }
    async fn inspect_agent_history(
        &self,
        request: Request<wire::InspectAgentHistoryRequest>,
    ) -> Result<Response<wire::InspectAgentHistoryResponse>, Status> {
        let user = self.management_user(&request).await?;
        let input = request.into_inner();
        let (workspace, id) = ResourcePath::new(&input.name).in_workspace("agents")?;
        let id = PrincipalId::parse(id).map_err(super::workspaces::error)?;
        let history = self
            .workspaces
            .inspect_agent_history(&user, &workspace, &id)
            .await
            .map_err(super::workspaces::error)?;
        Ok(Response::new(wire::InspectAgentHistoryResponse {
            name: format!("workspaces/{}/agents/{}", history.workspace, history.id),
            display_name: history.display_name.as_str().into(),
            deleted: history.deleted,
        }))
    }

    async fn count_required_actions(
        &self,
        request: Request<wire::CountRequiredActionsRequest>,
    ) -> Result<Response<wire::CountRequiredActionsResponse>, Status> {
        let actor = self
            .principal(&request, None, PrivateAudience::Reef)
            .await?;
        let workspace = workspace_filter(&request.into_inner().workspace)?;
        let counts = self
            .runs
            .required_action_counts(&actor, workspace.as_ref())
            .await
            .map_err(execution::run_error)?;
        Ok(Response::new(wire::CountRequiredActionsResponse {
            action_count: counts.total(),
            approval_count: counts.approvals,
            connection_count: counts.connections,
            approval_revision: counts.approval_revision.to_string(),
            connection_revision: counts.connection_revision.to_string(),
        }))
    }

    async fn summarize_activity(
        &self,
        request: Request<wire::SummarizeActivityRequest>,
    ) -> Result<Response<wire::SummarizeActivityResponse>, Status> {
        let actor = self
            .principal(&request, None, PrivateAudience::Reef)
            .await?;
        let input = request.into_inner();
        let workspace = workspace_filter(&input.workspace)?.ok_or_else(status::invalid)?;
        let summary = self
            .tasks
            .activity_summary(&self.runs, &actor, &workspace, input.days)
            .await
            .map_err(error)?;
        Ok(Response::new(execution::summary(&workspace, summary)))
    }

    async fn browse_required_actions(
        &self,
        request: Request<wire::BrowseRequiredActionsRequest>,
    ) -> Result<Response<wire::BrowseRequiredActionsResponse>, Status> {
        let actor = self
            .principal(&request, None, PrivateAudience::Reef)
            .await?;
        let input = request.into_inner();
        let workspace = workspace_filter(&input.workspace)?;
        let kind = required_action_kind(input.kind)?;
        let after = if input.after.is_empty() {
            None
        } else {
            Some(coral_run::QueueCursor::parse(&input.after).map_err(execution::run_error)?)
        };
        let page = self
            .tasks
            .required_actions(
                &self.runs,
                &actor,
                workspace.as_ref(),
                kind,
                after.as_ref(),
                limit(input.page_size)?,
            )
            .await
            .map_err(error)?;
        Ok(Response::new(wire::BrowseRequiredActionsResponse {
            action_count: page.action_count,
            actions: page
                .actions
                .into_iter()
                .map(|queued| wire::ActivityRequiredAction {
                    action: Some(execution::action_summary(
                        &queued.run.run.workspace,
                        &queued.action,
                    )),
                    run: Some(action_run(&queued.run)),
                    notification: Some(notification(queued.notification)),
                })
                .collect(),
            next_after: page.next.map_or_default(|cursor| cursor.to_string()),
        }))
    }

    type ReadRequiredActionNotificationsStream = std::pin::Pin<
        Box<
            dyn tokio_stream::Stream<
                    Item = Result<wire::ActivityRequiredActionNotification, Status>,
                > + Send,
        >,
    >;

    async fn read_required_action_notifications(
        &self,
        request: Request<wire::ReadRequiredActionNotificationsRequest>,
    ) -> Result<Response<Self::ReadRequiredActionNotificationsStream>, Status> {
        let actor = self
            .principal(&request, None, PrivateAudience::Reef)
            .await?;
        let snapshot = self
            .runs
            .required_action_notifications(&actor)
            .await
            .map_err(execution::run_error)?;
        // No database transaction survives a slow or disconnected reader.
        let messages = snapshot.into_iter().map(|item| Ok(notification(item)));
        Ok(Response::new(Box::pin(tokio_stream::iter(messages))))
    }

    async fn browse_settled_approvals(
        &self,
        request: Request<wire::BrowseSettledApprovalsRequest>,
    ) -> Result<Response<wire::BrowseSettledApprovalsResponse>, Status> {
        let actor = self
            .principal(&request, None, PrivateAudience::Reef)
            .await?;
        let input = request.into_inner();
        let workspace = workspace_filter(&input.workspace)?.ok_or_else(status::invalid)?;
        let after = if input.after.is_empty() {
            None
        } else {
            Some(coral_run::SettledCursor::parse(&input.after).map_err(execution::run_error)?)
        };
        let page = self
            .tasks
            .settled_approvals(
                &self.runs,
                &actor,
                &workspace,
                after.as_ref(),
                limit(input.page_size)?,
            )
            .await
            .map_err(error)?;
        Ok(Response::new(wire::BrowseSettledApprovalsResponse {
            next_after: page.next.map_or_default(|cursor| cursor.to_string()),
            approvals: page
                .approvals
                .into_iter()
                .map(|settled| settled_approval(&actor, settled))
                .collect(),
        }))
    }
    async fn decide_approval(
        &self,
        request: Request<wire::DecideApprovalRequest>,
    ) -> Result<Response<wire::DecideApprovalResponse>, Status> {
        let actor = self
            .principal(&request, None, PrivateAudience::Reef)
            .await?;
        let input = request.into_inner();
        let (workspace, id) = ResourcePath::new(&input.name).in_workspace("approvals")?;
        let id = coral_run::approval::ApprovalId::parse(id).map_err(execution::run_error)?;
        let decision = match input.decision.as_str() {
            "approve" => coral_run::approval::ApprovalDecision::Approve,
            "decline" => coral_run::approval::ApprovalDecision::Decline,
            _ => return Err(status::invalid()),
        };
        let result = self
            .runs
            .decide_approval(
                &actor,
                &workspace,
                &id,
                decision,
                input.comment.as_deref(),
                &coral_workspace::TraceId::current_or_new(),
            )
            .await
            .map_err(execution::run_error)?;
        Ok(Response::new(wire::DecideApprovalResponse {
            state: approval_state(result.state).into(),
        }))
    }
    async fn cancel_activity_run(
        &self,
        request: Request<wire::CancelActivityRunRequest>,
    ) -> Result<Response<wire::CancelActivityRunResponse>, Status> {
        let actor = self
            .principal(&request, None, PrivateAudience::Reef)
            .await?;
        if actor.authenticated_user().is_none() {
            return Err(status::not_found());
        }
        let input = request.into_inner();
        let (workspace, id) = ResourcePath::new(&input.name).in_workspace("runs")?;
        let id = coral_run::RunId::parse(id).map_err(execution::run_error)?;
        let result = self
            .runs
            .cancel(
                &actor,
                &workspace,
                &id,
                &coral_run::RunObservation::immediate(None, 1).map_err(execution::run_error)?,
            )
            .await
            .map_err(execution::run_error)?;
        Ok(Response::new(wire::CancelActivityRunResponse {
            state: execution::state(result.state()),
        }))
    }
    async fn inspect_approval(
        &self,
        request: Request<wire::InspectApprovalRequest>,
    ) -> Result<Response<wire::InspectApprovalResponse>, Status> {
        let actor = self
            .principal(&request, None, PrivateAudience::Reef)
            .await?;
        let input = request.into_inner();
        let (workspace, id) = ResourcePath::new(&input.name).in_workspace("approvals")?;
        let id = coral_run::approval::ApprovalId::parse(id).map_err(execution::run_error)?;
        let value = self
            .runs
            .inspect_approval(&actor, &workspace, &id)
            .await
            .map_err(execution::run_error)?;
        let approver_label =
            approver_label(&actor, value.approver.as_ref(), value.approver_name.clone());
        Ok(Response::new(wire::InspectApprovalResponse {
            provider_label: value
                .provider_label
                .unwrap_or_else(|| execution::UNAVAILABLE_PROVIDER.into()),
            actor_label: execution::actor_label(
                &value.invoking_principal,
                value.agent_label.as_deref(),
            ),
            approver_label,
            name: input.name,
            run: format!("workspaces/{workspace}/runs/{}", value.run_id),
            invocation: format!("workspaces/{workspace}/invocations/{}", value.invocation_id),
            provider: format!("workspaces/{workspace}/providers/{}", value.provider_id),
            call_path: value.call_path,
            arguments_json: value.arguments.to_string(),
            state: approval_state(value.state).into(),
            actionable: value.actionable,
            deadline_at_unix_nanos: value.deadline_at_unix_nanos,
            approver: value.approver.map_or_default(|p| p.id().to_string()),
            decided_at_unix_nanos: value.decided_at_unix_nanos,
            comment: value.comment,
        }))
    }
    async fn inspect_run(
        &self,
        request: Request<wire::InspectRunRequest>,
    ) -> Result<Response<wire::InspectRunResponse>, Status> {
        execution::inspect_run(self, request).await
    }
    async fn inspect_invocation(
        &self,
        request: Request<wire::InspectInvocationRequest>,
    ) -> Result<Response<wire::InspectInvocationResponse>, Status> {
        execution::inspect_invocation(self, request).await
    }
    async fn inspect_task(
        &self,
        request: Request<wire::InspectTaskRequest>,
    ) -> Result<Response<wire::InspectTaskResponse>, Status> {
        let actor = self
            .principal(&request, None, PrivateAudience::Reef)
            .await?;
        let input = request.into_inner();
        let identity = task_identity(&input.name)?;
        let window = interaction_window(&input, &identity)?;
        let size = limit(input.page_size)?;
        let selection = input.scope.as_ref().map(scope).transpose()?;
        let page = self
            .tasks
            .activity_interactions(
                &self.runs,
                &actor,
                &identity,
                &window,
                size,
                selection.as_ref(),
            )
            .await
            .map_err(error)?;
        let next_after = page
            .next_after
            .map_or_default(|id| format!("{}/interactions/{id}", input.name));
        Ok(Response::new(wire::InspectTaskResponse {
            feedback: page.task.feedback().map(str::to_owned),
            offset: page.offset,
            anchor_unavailable: page.anchor_unavailable,
            total: page.total,
            task: Some(task(&page.task)),
            interactions: page
                .rows
                .into_iter()
                .enumerate()
                .map(|(index, row)| {
                    let mut summary = interaction(&input.name, &row.interaction);
                    summary.position = Some(page.offset + index as u64);
                    summary.run = row.run.as_ref().map(|run| {
                        execution::run_in_task(
                            run,
                            input.name.clone(),
                            row.interaction.sub_agent.as_ref(),
                        )
                    });
                    summary
                })
                .collect(),
            next_after,
        }))
    }
    async fn inspect_task_interaction(
        &self,
        request: Request<wire::InspectTaskInteractionRequest>,
    ) -> Result<Response<wire::InspectTaskInteractionResponse>, Status> {
        let actor = self
            .principal(&request, None, PrivateAudience::Reef)
            .await?;
        let input = request.into_inner();
        let (identity, id) = interaction_identity(&input.name)?;
        let detail = self
            .tasks
            .interaction(&actor, &identity.workspace, &identity.task, &id)
            .await
            .map_err(error)?;
        let evidence = detail.evidence.map(|value| match value {
            AttemptEvidence::Discovery { context, response } => {
                Evidence::Discovery(wire::ActivityDiscovery {
                    context: Some(match context {
                        coral_task::DiscoveryContext::Search {
                            query,
                            provider,
                            limit,
                            offset,
                        } => {
                            wire::activity_discovery::Context::Search(wire::ActivitySearchContext {
                                query,
                                provider,
                                limit: u32::from(limit),
                                offset,
                            })
                        }
                        coral_task::DiscoveryContext::Describe { call_path, types } => {
                            wire::activity_discovery::Context::Describe(
                                wire::ActivityDescribeContext { call_path, types },
                            )
                        }
                    }),
                    response_json: response.to_string(),
                })
            }
            AttemptEvidence::Run(id) => {
                Evidence::Run(format!("workspaces/{}/runs/{id}", identity.workspace))
            }
            AttemptEvidence::PrivateTool(id) => Evidence::PrivateTool(format!(
                "workspaces/{}/privateTools/{id}",
                identity.workspace
            )),
            AttemptEvidence::Rejected(failure) => Evidence::Rejection(wire::ActivityRejection {
                code: failure.code,
                message: failure.message,
            }),
        });
        Ok(Response::new(wire::InspectTaskInteractionResponse {
            interaction: Some(interaction(
                &format!("workspaces/{}/tasks/{}", identity.workspace, identity.task),
                &detail.summary,
            )),
            evidence,
        }))
    }
}

#[cfg(test)]
mod tests {
    use tonic::Code;

    /// Catches: a refusal that reads as a retryable failure, or as another
    /// code, because a Task or Run error wraps the error that refuses.
    #[test]
    fn a_wrapped_error_reports_what_it_reports_alone() {
        use coral_policy::Error as Policy;
        use coral_provider::Error as Provider;
        use coral_run::Error as Run;
        use coral_task::Error as Task;
        use coral_tools::Error as Tools;
        use coral_workspace::Error as Workspace;
        let reported = |status: tonic::Status| (status.code(), status.message().to_owned());
        let cases = [
            (
                Task::Workspace(Workspace::WorkspaceArchived),
                crate::grpc::workspaces::error(Workspace::WorkspaceArchived),
                Code::FailedPrecondition,
            ),
            (
                Task::Workspace(Workspace::InvalidAgentCredential),
                crate::grpc::workspaces::error(Workspace::InvalidAgentCredential),
                Code::Unauthenticated,
            ),
            (
                Task::Run(Run::Workspace(Workspace::WorkspaceNotFound)),
                crate::grpc::workspaces::error(Workspace::WorkspaceNotFound),
                Code::NotFound,
            ),
            (
                Task::Run(Run::Workspace(Workspace::AgentDisabled)),
                crate::grpc::workspaces::error(Workspace::AgentDisabled),
                Code::FailedPrecondition,
            ),
            (
                Task::Run(Run::Provider(Provider::Workspace(
                    Workspace::PermissionDenied(coral_workspace::Denial::WorkspaceOwnerRequired),
                ))),
                crate::grpc::workspaces::error(Workspace::PermissionDenied(
                    coral_workspace::Denial::WorkspaceOwnerRequired,
                )),
                Code::PermissionDenied,
            ),
            (
                Task::Run(Run::Provider(Provider::ProviderNotFound)),
                crate::grpc::providers::error(Provider::ProviderNotFound),
                Code::NotFound,
            ),
            (
                Task::Run(Run::Policy(Policy::ToolNotFound)),
                crate::grpc::policies::error(Policy::ToolNotFound),
                Code::NotFound,
            ),
            (
                Task::Run(Run::Tools(Tools::PermissionDenied("private detail"))),
                crate::grpc::authored_tools::error(Tools::PermissionDenied("private detail")),
                Code::PermissionDenied,
            ),
            (
                Task::Tools(Tools::Workspace(Workspace::WorkspaceNotFound)),
                crate::grpc::workspaces::error(Workspace::WorkspaceNotFound),
                Code::NotFound,
            ),
            (
                Task::Search(coral_search::Error::Workspace(Workspace::AgentNotFound)),
                crate::grpc::workspaces::error(Workspace::AgentNotFound),
                Code::NotFound,
            ),
        ];
        for (wrapped, alone, code) in cases {
            let label = format!("{wrapped:?}");
            let status = super::error(wrapped);
            assert_eq!(status.code(), code, "{label}");
            assert_eq!(reported(status), reported(alone), "{label}");
        }
    }

    /// History reads conceal absence and refusal alike and never report a
    /// denial, bad query, or closed Task as a retryable failure.
    #[test]
    fn history_errors_are_retryable_only_for_dependencies() {
        let cases = [
            (coral_task::Error::TaskNotFound, Code::NotFound),
            (coral_task::Error::InteractionNotFound, Code::NotFound),
            (
                coral_task::Error::Workspace(coral_workspace::Error::WorkspaceNotFound),
                Code::NotFound,
            ),
            (
                coral_task::Error::Workspace(coral_workspace::Error::AgentNotFound),
                Code::NotFound,
            ),
            (
                coral_task::Error::PermissionDenied("private detail"),
                Code::PermissionDenied,
            ),
            (
                coral_task::Error::Workspace(coral_workspace::Error::PermissionDenied(
                    coral_workspace::Denial::WorkspaceOwnerRequired,
                )),
                Code::PermissionDenied,
            ),
            (
                coral_task::Error::InvalidInput("private detail".into()),
                Code::InvalidArgument,
            ),
            (coral_task::Error::TaskClosed, Code::FailedPrecondition),
            (
                coral_task::Error::Run(coral_run::Error::RunNotFound),
                Code::NotFound,
            ),
            (
                coral_task::Error::Run(coral_run::Error::ApprovalNotFound),
                Code::NotFound,
            ),
            (
                coral_task::Error::Run(coral_run::Error::PermissionDenied("private detail")),
                Code::PermissionDenied,
            ),
            (
                coral_task::Error::Run(coral_run::Error::InvalidInput("private detail".into())),
                Code::InvalidArgument,
            ),
            (
                coral_task::Error::Run(coral_run::Error::ProgramWorkerStopped),
                Code::Unavailable,
            ),
            // The Run's loop stopped before answering: the outcome is unknown
            // until the Run is read again.
            (
                coral_task::Error::Run(coral_run::Error::OwnerLost),
                Code::Aborted,
            ),
            (
                coral_task::Error::CorruptData("private detail".into()),
                Code::Unavailable,
            ),
        ];
        for (failure, code) in cases {
            let label = format!("{failure:?}");
            let status = super::error(failure);
            assert_eq!(status.code(), code, "{label}");
            assert!(!status.message().contains("private"), "{label}");
        }
        // A request not recorded yet is retryable, with its reason.
        let waiting = super::error(coral_task::Error::Run(
            coral_run::Error::RunRequestNotYetRecorded,
        ));
        assert_eq!(
            (waiting.code(), waiting.message()),
            (Code::Unavailable, "RUN_REQUEST_NOT_YET_RECORDED")
        );
        assert!(
            !waiting.details().is_empty(),
            "an ErrorInfo names the reason"
        );
    }
}

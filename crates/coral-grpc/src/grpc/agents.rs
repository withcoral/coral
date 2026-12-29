use super::status::invalid;
use super::workspaces::{RollingPageToken, change, error, mask, timestamp, workspace_id};
use super::{GrpcServices, ResourcePath, management as wire};
use coral_workspace::{
    Agent, AgentCursor, AgentDisplayName, AgentOrder, AgentQuery, AgentRegistration, AgentState,
    AgentStatusFilter, IfMatch, IssuedAgentCredential, ListQuery, PrincipalId, RequestId,
    ResourceMetadata, WorkspaceId, parse_list_query,
};
use tonic::{Request, Response, Status};

fn agent_id(name: &str) -> Result<(WorkspaceId, PrincipalId), Status> {
    let (w, id) = ResourcePath::new(name).in_workspace("agents")?;
    Ok((w, PrincipalId::parse(id).map_err(error)?))
}
fn registration_id(name: &str) -> Result<(WorkspaceId, PrincipalId), Status> {
    let (w, id) = ResourcePath::new(name).singleton_in_workspace("agents", "registration")?;
    Ok((w, PrincipalId::parse(id).map_err(error)?))
}
#[expect(
    clippy::needless_pass_by_value,
    reason = "consumes the coherent domain snapshot together with its metadata"
)]
fn agent(a: Agent, meta: ResourceMetadata) -> wire::Agent {
    wire::Agent {
        name: format!(
            "workspaces/{}/agents/{}",
            a.workspace_id(),
            a.principal().id()
        ),
        display_name: a.display_name().as_str().into(),
        created_by: format!("users/{}", a.created_by()),
        state: match a.state() {
            AgentState::Enabled => wire::AgentState::Enabled,
            AgentState::Disabled => wire::AgentState::Disabled,
        }
        .into(),
        etag: meta.version.to_string(),
        create_time: meta.created_at.map(timestamp),
        update_time: meta.updated_at.map(timestamp),
        creator_profile: None,
        access_blockers: Vec::new(),
    }
}
fn registration(r: &AgentRegistration, meta: &ResourceMetadata) -> wire::AgentRegistration {
    wire::AgentRegistration {
        name: format!(
            "workspaces/{}/agents/{}/registration",
            r.workspace_id(),
            r.agent_id()
        ),
        uid: r.id().to_string(),
        enabled: r.is_enabled(),
        expire_time: r.expires_at().map(timestamp),
        etag: meta.version.to_string(),
        create_time: meta.created_at.map(timestamp),
        update_time: meta.updated_at.map(timestamp),
    }
}
fn issued(view: IssuedAgentCredential, now: coral_db::UnixNanos) -> wire::IssuedAgentCredential {
    let registration = registration(
        &view.inspection.registration,
        &view.inspection.registration_metadata,
    );
    let agent = agent_view(view.inspection, now);
    wire::IssuedAgentCredential {
        agent: Some(agent),
        registration: Some(registration),
        credential: view.credential.expose().into(),
    }
}
fn expiration(
    value: Option<prost_types::Timestamp>,
) -> Result<Option<coral_db::UnixNanos>, Status> {
    value
        .map(|t| {
            if !(0..1_000_000_000).contains(&t.nanos) {
                return Err(invalid());
            }
            t.seconds
                .checked_mul(1_000_000_000)
                .and_then(|v| v.checked_add(i64::from(t.nanos)))
                .map(coral_db::UnixNanos::new)
                .ok_or_else(invalid)
        })
        .transpose()
}

/// An Agent as the page shows it, with what blocks its access at `now`.
fn agent_view(view: coral_workspace::AgentInspection, now: coral_db::UnixNanos) -> wire::Agent {
    let blockers = view.access_blockers(now);
    let profile = view.creator_profile;
    let mut result = agent(view.agent, view.agent_metadata);
    result.creator_profile = Some(super::workspaces::profile(profile));
    result.access_blockers = blockers
        .into_iter()
        .map(|b| match b {
            coral_workspace::AgentAccessBlocker::WorkspaceArchived => {
                wire::AgentAccessBlocker::WorkspaceArchived
            }
            coral_workspace::AgentAccessBlocker::AgentDisabled => {
                wire::AgentAccessBlocker::AgentDisabled
            }
            coral_workspace::AgentAccessBlocker::ApiSuspended => {
                wire::AgentAccessBlocker::ApiSuspended
            }
            coral_workspace::AgentAccessBlocker::Expired => wire::AgentAccessBlocker::Expired,
        } as i32)
        .collect();
    result
}

fn parse_order(value: i32) -> Result<(AgentOrder, wire::AgentOrder), Status> {
    match wire::AgentOrder::try_from(value) {
        Ok(wire::AgentOrder::Unspecified) => {
            Ok((AgentOrder::AgentId, wire::AgentOrder::Unspecified))
        }
        Ok(wire::AgentOrder::NameAsc) => Ok((AgentOrder::NameAsc, wire::AgentOrder::NameAsc)),
        Ok(wire::AgentOrder::NameDesc) => Ok((AgentOrder::NameDesc, wire::AgentOrder::NameDesc)),
        Ok(wire::AgentOrder::StatusAsc) => Ok((AgentOrder::StatusAsc, wire::AgentOrder::StatusAsc)),
        Ok(wire::AgentOrder::StatusDesc) => {
            Ok((AgentOrder::StatusDesc, wire::AgentOrder::StatusDesc))
        }
        Ok(wire::AgentOrder::CreatorAsc) => {
            Ok((AgentOrder::CreatorAsc, wire::AgentOrder::CreatorAsc))
        }
        Ok(wire::AgentOrder::CreatorDesc) => {
            Ok((AgentOrder::CreatorDesc, wire::AgentOrder::CreatorDesc))
        }
        Err(_) => Err(invalid()),
    }
}

fn parse_status_filter(value: i32) -> Result<Option<AgentStatusFilter>, Status> {
    match wire::AgentStatusFilter::try_from(value) {
        Ok(wire::AgentStatusFilter::Unspecified) => Ok(None),
        Ok(wire::AgentStatusFilter::Ready) => Ok(Some(AgentStatusFilter::Ready)),
        Ok(wire::AgentStatusFilter::Blocked) => Ok(Some(AgentStatusFilter::Blocked)),
        Err(_) => Err(invalid()),
    }
}

#[tonic::async_trait]
impl wire::agent_service_server::AgentService for GrpcServices {
    async fn create_agent(
        &self,
        request: Request<wire::CreateAgentRequest>,
    ) -> Result<Response<wire::IssuedAgentCredential>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let w = workspace_id(&input.parent)?;
        let created = self
            .workspaces
            .create_agent(
                &change(actor.clone()),
                &RequestId::parse(&input.request_id).map_err(error)?,
                &w,
                AgentDisplayName::parse(&input.display_name).map_err(error)?,
                expiration(input.expire_time)?,
            )
            .await
            .map_err(error)?;
        Ok(Response::new(issued(created, actor.now())))
    }
    async fn list_agents(
        &self,
        request: Request<wire::ListAgentsRequest>,
    ) -> Result<Response<wire::ListAgentsResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let w = workspace_id(&input.parent)?;
        let (order, wire_order) = parse_order(input.order_by)?;
        let status_filter = parse_status_filter(input.status)?;
        let text_query = parse_list_query(&input.query).map_err(error)?;
        let scope = format!("{}:{w}:agents", actor.user_id());
        let legacy_prefix = format!("workspaces/{w}/agents/");
        let token = RollingPageToken::new(&scope, &legacy_prefix);
        let is_legacy = order == AgentOrder::AgentId;
        let (size, after) = token.sorted_page_request::<PrincipalId, AgentCursor>(
            is_legacy,
            input.page_size,
            &input.page_token,
            AgentCursor::AgentId,
            |t| AgentCursor::from_cursor(order, t),
        )?;
        // The request's time decides every Agent's blockers.
        let now = actor.now();
        let query = AgentQuery {
            page: ListQuery {
                order,
                after,
                size,
                query: text_query,
            },
            status: status_filter,
        };
        let page = self
            .workspaces
            .inspect_agents_query(&actor, &w, now, &query)
            .await
            .map_err(error)?;
        let agents = page
            .items
            .into_iter()
            .map(|view| agent_view(view, now))
            .collect();
        let next_page_token = token.sorted_next_page_token(
            is_legacy,
            page.next_after.as_ref(),
            |cursor| match cursor {
                AgentCursor::AgentId(id) => Some(id),
                _ => None,
            },
            AgentCursor::to_cursor,
        )?;
        Ok(Response::new(wire::ListAgentsResponse {
            agents,
            next_page_token,
            applied_order: wire_order.into(),
        }))
    }
    async fn get_agent(
        &self,
        request: Request<wire::GetAgentRequest>,
    ) -> Result<Response<wire::Agent>, Status> {
        let actor = self.management_user(&request).await?;
        let (w, id) = agent_id(&request.get_ref().name)?;
        let view = self
            .workspaces
            .inspect_agent(&actor, &w, &id)
            .await
            .map_err(error)?;
        Ok(Response::new(agent_view(view, actor.now())))
    }
    async fn update_agent(
        &self,
        request: Request<wire::UpdateAgentRequest>,
    ) -> Result<Response<wire::Agent>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        mask(input.update_mask, &["state"])?;
        let a = input.agent.ok_or_else(invalid)?;
        let (w, id) = agent_id(&a.name)?;
        let state = match wire::AgentState::try_from(a.state) {
            Ok(wire::AgentState::Enabled) => AgentState::Enabled,
            Ok(wire::AgentState::Disabled) => AgentState::Disabled,
            _ => return Err(invalid()),
        };
        self.workspaces
            .set_agent_state(
                &change(actor.clone()),
                &w,
                &id,
                &IfMatch::parse(&a.etag).map_err(error)?,
                state,
            )
            .await
            .map_err(error)?;
        let view = self
            .workspaces
            .inspect_agent(&actor, &w, &id)
            .await
            .map_err(error)?;
        Ok(Response::new(agent_view(view, actor.now())))
    }
    async fn delete_agent(
        &self,
        request: Request<wire::DeleteAgentRequest>,
    ) -> Result<Response<()>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let (w, id) = agent_id(&input.name)?;
        self.access_lifecycle
            .delete_agent(
                &change(actor),
                &w,
                &id,
                &IfMatch::parse(&input.etag).map_err(error)?,
            )
            .await
            .map_err(super::workspaces::administration_error)?;
        Ok(Response::new(()))
    }
}

#[tonic::async_trait]
impl wire::agent_registration_service_server::AgentRegistrationService for GrpcServices {
    async fn get_agent_registration(
        &self,
        request: Request<wire::GetAgentRegistrationRequest>,
    ) -> Result<Response<wire::AgentRegistration>, Status> {
        let actor = self.management_user(&request).await?;
        let (w, id) = registration_id(&request.get_ref().name)?;
        let view = self
            .workspaces
            .inspect_agent(&actor, &w, &id)
            .await
            .map_err(error)?;
        Ok(Response::new(registration(
            &view.registration,
            &view.registration_metadata,
        )))
    }
    async fn update_agent_registration(
        &self,
        request: Request<wire::UpdateAgentRegistrationRequest>,
    ) -> Result<Response<wire::AgentRegistration>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let fields = mask(input.update_mask, &["enabled", "expire_time"])?;
        let r = input.registration.ok_or_else(invalid)?;
        let (w, id) = registration_id(&r.name)?;
        let view = self
            .workspaces
            .inspect_agent(&actor, &w, &id)
            .await
            .map_err(error)?;
        let enabled = if fields.iter().any(|p| p == "enabled") {
            r.enabled
        } else {
            view.registration.is_enabled()
        };
        let expires = if fields.iter().any(|p| p == "expire_time") {
            expiration(r.expire_time)?
        } else {
            view.registration.expires_at()
        };
        self.workspaces
            .update_agent_registration(
                &change(actor.clone()),
                &w,
                view.registration.id(),
                &IfMatch::parse(&r.etag).map_err(error)?,
                enabled,
                expires,
            )
            .await
            .map_err(error)?;
        let view = self
            .workspaces
            .inspect_agent(&actor, &w, &id)
            .await
            .map_err(error)?;
        Ok(Response::new(registration(
            &view.registration,
            &view.registration_metadata,
        )))
    }
    async fn rotate_agent_credential(
        &self,
        request: Request<wire::RotateAgentCredentialRequest>,
    ) -> Result<Response<wire::IssuedAgentCredential>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let (w, id) = registration_id(&input.name)?;
        let view = self
            .workspaces
            .inspect_agent(&actor, &w, &id)
            .await
            .map_err(error)?;
        // The etag is read before the request id, as it always was.
        let if_match = IfMatch::parse(&input.etag).map_err(error)?;
        let rotation = RequestId::parse(&input.request_id).map_err(error)?;
        let rotated = self
            .workspaces
            .rotate_agent_credential(
                &change(actor.clone()),
                &rotation,
                &w,
                view.registration.id(),
                &if_match,
            )
            .await
            .map_err(error)?;
        Ok(Response::new(issued(rotated, actor.now())))
    }
}

use super::organization_memberships::member_id;
use super::status::invalid;
use super::workspaces::{RollingPageToken, change, error, owner, state, workspace_id};
use super::{GrpcServices, management as wire};
use coral_workspace::{
    AuthenticatedUser, IfMatch, ListQuery, OrganizationWorkspace, OrganizationWorkspaceCursor,
    OrganizationWorkspaceOrder, OrganizationWorkspaceQuery, RequestId, WorkspaceId, WorkspaceState,
    parse_list_query,
};
use tonic::{Request, Response, Status};

fn view(workspace: OrganizationWorkspace) -> wire::OrganizationWorkspace {
    wire::OrganizationWorkspace {
        name: format!("workspaces/{}", workspace.workspace.id()),
        display_name: workspace.workspace.display_name().as_str().into(),
        state: state(workspace.workspace.state()).into(),
        etag: workspace.metadata.version.to_string(),
        owners: workspace.owners.into_iter().map(owner).collect(),
    }
}

impl GrpcServices {
    async fn organization_workspace_view(
        &self,
        actor: &AuthenticatedUser,
        id: &WorkspaceId,
    ) -> Result<Response<wire::OrganizationWorkspace>, Status> {
        Ok(Response::new(view(
            self.workspaces
                .inspect_organization_workspace(actor, id)
                .await
                .map_err(error)?,
        )))
    }
}

fn parse_order(
    value: i32,
) -> Result<(OrganizationWorkspaceOrder, wire::OrganizationWorkspaceOrder), Status> {
    match wire::OrganizationWorkspaceOrder::try_from(value) {
        Ok(wire::OrganizationWorkspaceOrder::Unspecified) => Ok((
            OrganizationWorkspaceOrder::WorkspaceId,
            wire::OrganizationWorkspaceOrder::Unspecified,
        )),
        Ok(wire::OrganizationWorkspaceOrder::NameAsc) => Ok((
            OrganizationWorkspaceOrder::NameAsc,
            wire::OrganizationWorkspaceOrder::NameAsc,
        )),
        Ok(wire::OrganizationWorkspaceOrder::NameDesc) => Ok((
            OrganizationWorkspaceOrder::NameDesc,
            wire::OrganizationWorkspaceOrder::NameDesc,
        )),
        Ok(wire::OrganizationWorkspaceOrder::StateAsc) => Ok((
            OrganizationWorkspaceOrder::StateAsc,
            wire::OrganizationWorkspaceOrder::StateAsc,
        )),
        Ok(wire::OrganizationWorkspaceOrder::StateDesc) => Ok((
            OrganizationWorkspaceOrder::StateDesc,
            wire::OrganizationWorkspaceOrder::StateDesc,
        )),
        Err(_) => Err(invalid()),
    }
}

fn parse_state_filter(value: i32) -> Result<Option<WorkspaceState>, Status> {
    match wire::WorkspaceState::try_from(value) {
        Ok(wire::WorkspaceState::Unspecified) => Ok(None),
        Ok(wire::WorkspaceState::Active) => Ok(Some(WorkspaceState::Active)),
        Ok(wire::WorkspaceState::Archived) => Ok(Some(WorkspaceState::Archived)),
        Err(_) => Err(invalid()),
    }
}

#[tonic::async_trait]
impl wire::organization_workspace_service_server::OrganizationWorkspaceService for GrpcServices {
    async fn list_organization_workspaces(
        &self,
        request: Request<wire::ListOrganizationWorkspacesRequest>,
    ) -> Result<Response<wire::ListOrganizationWorkspacesResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let (order, wire_order) = parse_order(input.order_by)?;
        let state_filter = parse_state_filter(input.state)?;
        let text_query = parse_list_query(&input.query).map_err(error)?;
        let scope = format!("{}:organizationWorkspaces", actor.user_id());
        let token = RollingPageToken::new(&scope, "workspaces/");
        let is_legacy = order == OrganizationWorkspaceOrder::WorkspaceId;
        let (size, after) = token.sorted_page_request::<WorkspaceId, OrganizationWorkspaceCursor>(
            is_legacy,
            input.page_size,
            &input.page_token,
            OrganizationWorkspaceCursor::WorkspaceId,
            |t| OrganizationWorkspaceCursor::from_cursor(order, t),
        )?;
        let query = OrganizationWorkspaceQuery {
            page: ListQuery {
                order,
                after,
                size,
                query: text_query,
            },
            state: state_filter,
        };
        let page = self
            .workspaces
            .list_organization_workspaces_query(&actor, &query)
            .await
            .map_err(error)?;
        let workspaces = page.items.into_iter().map(view).collect();
        let next_page_token = token.sorted_next_page_token(
            is_legacy,
            page.next_after.as_ref(),
            |cursor| match cursor {
                OrganizationWorkspaceCursor::WorkspaceId(id) => Some(id),
                _ => None,
            },
            OrganizationWorkspaceCursor::to_cursor,
        )?;
        Ok(Response::new(wire::ListOrganizationWorkspacesResponse {
            workspaces,
            next_page_token,
            applied_order: wire_order.into(),
        }))
    }

    async fn assign_workspace_owner(
        &self,
        request: Request<wire::AssignWorkspaceOwnerRequest>,
    ) -> Result<Response<wire::OrganizationWorkspace>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let id = workspace_id(&input.name)?;
        let assignment = RequestId::parse(&input.request_id).map_err(error)?;
        self.workspaces
            .assign_owner(
                &change(actor.clone()),
                &assignment,
                &id,
                &member_id(&input.owner)?,
            )
            .await
            .map_err(error)?;
        self.organization_workspace_view(&actor, &id).await
    }

    async fn archive_organization_workspace(
        &self,
        request: Request<wire::ArchiveOrganizationWorkspaceRequest>,
    ) -> Result<Response<wire::OrganizationWorkspace>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let id = workspace_id(&input.name)?;
        let if_match = IfMatch::parse(&input.etag).map_err(error)?;
        self.workspaces
            .archive_as_organization_owner(&change(actor.clone()), &id, &if_match)
            .await
            .map_err(error)?;
        self.organization_workspace_view(&actor, &id).await
    }

    async fn restore_organization_workspace(
        &self,
        request: Request<wire::RestoreOrganizationWorkspaceRequest>,
    ) -> Result<Response<wire::OrganizationWorkspace>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let id = workspace_id(&input.name)?;
        let if_match = IfMatch::parse(&input.etag).map_err(error)?;
        self.workspaces
            .restore_as_organization_owner(&change(actor.clone()), &id, &if_match)
            .await
            .map_err(error)?;
        self.organization_workspace_view(&actor, &id).await
    }
}

use super::status::invalid;
use super::workspaces::{RollingPageToken, change, error, mask, role, timestamp, workspace_id};
use super::{GrpcServices, ResourcePath, management as wire};
use coral_workspace::{
    AuthenticatedUser, IfMatch, ListQuery, MemberCursor, MemberOrder, RequestId, ResourceMetadata,
    UserId, WorkspaceMembership, WorkspaceMembershipQuery, WorkspaceOwnerQuery, WorkspaceRole,
    parse_list_query,
};
use tonic::{Request, Response, Status};

fn member(name: &str) -> Result<(coral_workspace::WorkspaceId, UserId), Status> {
    let (workspace, user) = ResourcePath::new(name).in_workspace("memberships")?;
    Ok((workspace, UserId::parse(user).map_err(error)?))
}
fn membership(
    (m, meta, enabled): (WorkspaceMembership, ResourceMetadata, bool),
) -> wire::WorkspaceMembership {
    wire::WorkspaceMembership {
        name: format!(
            "workspaces/{}/memberships/{}",
            m.workspace_id(),
            m.user_id()
        ),
        user: format!("users/{}", m.user_id()),
        role: role(m.role()).into(),
        etag: meta.version.to_string(),
        create_time: meta.created_at.map(timestamp),
        update_time: meta.updated_at.map(timestamp),
        profile: None,
        enabled,
    }
}
fn parse_role(value: i32) -> Result<WorkspaceRole, Status> {
    match wire::WorkspaceRole::try_from(value) {
        Ok(wire::WorkspaceRole::Owner) => Ok(WorkspaceRole::Owner),
        Ok(wire::WorkspaceRole::Member) => Ok(WorkspaceRole::Member),
        _ => Err(invalid()),
    }
}

fn parse_role_filter(value: i32) -> Result<Option<WorkspaceRole>, Status> {
    match wire::WorkspaceRole::try_from(value) {
        Ok(wire::WorkspaceRole::Unspecified) => Ok(None),
        Ok(wire::WorkspaceRole::Owner) => Ok(Some(WorkspaceRole::Owner)),
        Ok(wire::WorkspaceRole::Member) => Ok(Some(WorkspaceRole::Member)),
        Err(_) => Err(invalid()),
    }
}

fn parse_order(value: i32) -> Result<(MemberOrder, wire::WorkspaceMembershipOrder), Status> {
    match wire::WorkspaceMembershipOrder::try_from(value) {
        Ok(wire::WorkspaceMembershipOrder::Unspecified) => Ok((
            MemberOrder::UserId,
            wire::WorkspaceMembershipOrder::Unspecified,
        )),
        Ok(wire::WorkspaceMembershipOrder::NameAsc) => Ok((
            MemberOrder::NameAsc,
            wire::WorkspaceMembershipOrder::NameAsc,
        )),
        Ok(wire::WorkspaceMembershipOrder::NameDesc) => Ok((
            MemberOrder::NameDesc,
            wire::WorkspaceMembershipOrder::NameDesc,
        )),
        Ok(wire::WorkspaceMembershipOrder::EmailAsc) => Ok((
            MemberOrder::EmailAsc,
            wire::WorkspaceMembershipOrder::EmailAsc,
        )),
        Ok(wire::WorkspaceMembershipOrder::EmailDesc) => Ok((
            MemberOrder::EmailDesc,
            wire::WorkspaceMembershipOrder::EmailDesc,
        )),
        Ok(wire::WorkspaceMembershipOrder::RoleAsc) => Ok((
            MemberOrder::RoleAsc,
            wire::WorkspaceMembershipOrder::RoleAsc,
        )),
        Ok(wire::WorkspaceMembershipOrder::RoleDesc) => Ok((
            MemberOrder::RoleDesc,
            wire::WorkspaceMembershipOrder::RoleDesc,
        )),
        Ok(wire::WorkspaceMembershipOrder::StateAsc) => Ok((
            MemberOrder::StateAsc,
            wire::WorkspaceMembershipOrder::StateAsc,
        )),
        Ok(wire::WorkspaceMembershipOrder::StateDesc) => Ok((
            MemberOrder::StateDesc,
            wire::WorkspaceMembershipOrder::StateDesc,
        )),
        Err(_) => Err(invalid()),
    }
}

impl GrpcServices {
    async fn membership_view(
        &self,
        actor: &AuthenticatedUser,
        workspace: &coral_workspace::WorkspaceId,
        user: &UserId,
    ) -> Result<wire::WorkspaceMembership, Status> {
        let mut view = membership(
            self.workspaces
                .inspect_membership(actor, workspace, user)
                .await
                .map_err(error)?,
        );
        view.profile = Some(super::workspaces::profile(
            self.workspaces
                .inspect_user_profile(actor, workspace, user)
                .await
                .map_err(error)?,
        ));
        Ok(view)
    }
}

#[tonic::async_trait]
impl wire::workspace_membership_service_server::WorkspaceMembershipService for GrpcServices {
    async fn list_workspace_memberships(
        &self,
        request: Request<wire::ListWorkspaceMembershipsRequest>,
    ) -> Result<Response<wire::ListWorkspaceMembershipsResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let w = workspace_id(&input.parent)?;
        let (order, wire_order) = parse_order(input.order_by)?;
        let role_filter = parse_role_filter(input.role)?;
        let text_query = parse_list_query(&input.query).map_err(error)?;
        let scope = format!("{}:{w}:memberships", actor.user_id());
        let legacy_prefix = format!("workspaces/{w}/memberships/");
        let token = RollingPageToken::new(&scope, &legacy_prefix);
        let is_legacy = order == MemberOrder::UserId;
        let (size, after) = token.sorted_page_request::<UserId, MemberCursor>(
            is_legacy,
            input.page_size,
            &input.page_token,
            MemberCursor::UserId,
            |t| MemberCursor::from_workspace_cursor(order, t),
        )?;
        let query = WorkspaceMembershipQuery {
            page: ListQuery {
                order,
                after,
                size,
                query: text_query,
            },
            role: role_filter,
        };
        let page = self
            .workspaces
            .inspect_memberships_query(&actor, &w, &query)
            .await
            .map_err(error)?;
        let memberships = page
            .items
            .into_iter()
            .map(|(member, meta, profile, enabled)| {
                let mut view = membership((member, meta, enabled));
                view.profile = Some(super::workspaces::profile(profile));
                view
            })
            .collect();
        let next_page_token = token.sorted_next_page_token(
            is_legacy,
            page.next_after.as_ref(),
            |cursor| match cursor {
                MemberCursor::UserId(uid) => Some(uid),
                _ => None,
            },
            MemberCursor::to_cursor,
        )?;
        Ok(Response::new(wire::ListWorkspaceMembershipsResponse {
            memberships,
            next_page_token,
            applied_order: wire_order.into(),
        }))
    }
    async fn get_workspace_membership(
        &self,
        request: Request<wire::GetWorkspaceMembershipRequest>,
    ) -> Result<Response<wire::WorkspaceMembership>, Status> {
        let actor = self.management_user(&request).await?;
        let (w, user) = member(&request.get_ref().name)?;
        Ok(Response::new(
            self.membership_view(&actor, &w, &user).await?,
        ))
    }
    async fn create_workspace_membership(
        &self,
        request: Request<wire::CreateWorkspaceMembershipRequest>,
    ) -> Result<Response<wire::WorkspaceMembership>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let w = workspace_id(&input.parent)?;
        let grant = RequestId::parse(&input.request_id).map_err(error)?;
        let granted = self
            .workspaces
            .grant_membership_by_email(
                &change(actor.clone()),
                &grant,
                &w,
                &input.email,
                parse_role(input.role)?,
            )
            .await
            .map_err(error)?;
        Ok(Response::new(
            self.membership_view(&actor, &w, granted.user_id()).await?,
        ))
    }
    async fn update_workspace_membership(
        &self,
        request: Request<wire::UpdateWorkspaceMembershipRequest>,
    ) -> Result<Response<wire::WorkspaceMembership>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        mask(input.update_mask, &["role"])?;
        let m = input.membership.ok_or_else(invalid)?;
        let (w, user) = member(&m.name)?;
        let if_match = IfMatch::parse(&m.etag).map_err(error)?;
        self.workspaces
            .manage_membership(
                &change(actor.clone()),
                &w,
                &AuthenticatedUser::without_organization_membership(user.clone()),
                coral_workspace::MembershipChange::UpdateRole {
                    role: parse_role(m.role)?,
                    if_match,
                },
            )
            .await
            .map_err(error)?;
        Ok(Response::new(
            self.membership_view(&actor, &w, &user).await?,
        ))
    }
    async fn delete_workspace_membership(
        &self,
        request: Request<wire::DeleteWorkspaceMembershipRequest>,
    ) -> Result<Response<()>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let (w, user) = member(&input.name)?;
        self.access_lifecycle
            .remove_workspace_member(
                &change(actor),
                &w,
                &user,
                &IfMatch::parse(&input.etag).map_err(error)?,
            )
            .await
            .map_err(super::workspaces::administration_error)?;
        Ok(Response::new(()))
    }
    async fn list_workspace_owners(
        &self,
        request: Request<wire::ListWorkspaceOwnersRequest>,
    ) -> Result<Response<wire::ListWorkspaceOwnersResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let w = workspace_id(&input.parent)?;
        let (order, wire_order) = parse_order(input.order_by)?;
        let text_query = parse_list_query(&input.query).map_err(error)?;
        let scope = format!("{}:{w}:owners", actor.user_id());
        let token = RollingPageToken::new(&scope, "users/");
        let is_legacy = order == MemberOrder::UserId;
        let (size, after) = token.sorted_page_request::<UserId, MemberCursor>(
            is_legacy,
            input.page_size,
            &input.page_token,
            MemberCursor::UserId,
            |t| MemberCursor::from_workspace_cursor(order, t),
        )?;
        let query = WorkspaceOwnerQuery {
            order,
            after,
            size,
            query: text_query,
        };
        let page = self
            .workspaces
            .list_owners_query(&actor, &w, &query)
            .await
            .map_err(error)?;
        let owners = page
            .items
            .into_iter()
            .map(super::workspaces::owner)
            .collect();
        let next_page_token = token.sorted_next_page_token(
            is_legacy,
            page.next_after.as_ref(),
            |cursor| match cursor {
                MemberCursor::UserId(uid) => Some(uid),
                _ => None,
            },
            MemberCursor::to_cursor,
        )?;
        Ok(Response::new(wire::ListWorkspaceOwnersResponse {
            owners,
            next_page_token,
            applied_order: wire_order.into(),
        }))
    }
}

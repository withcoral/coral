use super::status::{self, invalid, safe_status};
use super::workspaces::{RollingPageToken, auth_error, change, error, invite_mode, profile};
use super::{GrpcServices, ResourcePath, management as wire};
use coral_auth::credential_links::{
    CredentialLinkIssuance, IssuedCredentialLink, credential_link_url,
};
use coral_auth::{ListedOrganizationMember, OrganizationMemberCapabilityContext};
use coral_telemetry::safe;
use coral_workspace::{
    EmailChanges, IfMatch, InviteMode, ListQuery, MemberCursor, MemberOrder,
    OrganizationMemberState, OrganizationMembershipQuery, OrganizationRole, ProfileNameChanges,
    RequestId, UserId, parse_list_query,
};
use tonic::{Request, Response, Status};
use url::Url;

pub(super) fn member_name(user: &UserId) -> String {
    format!("organizationMemberships/{user}")
}

pub(super) fn member_id(name: &str) -> Result<UserId, Status> {
    let user = ResourcePath::new(name).root("organizationMemberships")?;
    UserId::parse(user).map_err(error)
}

fn credential_link_error(err: coral_auth::credential_links::CredentialLinkError) -> Status {
    use coral_auth::credential_links::CredentialLinkError as E;
    match err {
        E::Organization(inner) => error(inner),
        E::NotAllowedBySignIn => {
            safe_status(tonic::Code::FailedPrecondition, "NOT_ALLOWED_BY_SIGN_IN")
        }
        E::InvalidLink => safe_status(tonic::Code::FailedPrecondition, "FAILED_PRECONDITION"),
        E::Database(_) | E::Hashing | E::ClockOutOfRange | E::Generation | E::CorruptData => {
            status::unavailable()
        }
    }
}

fn people_error(error: coral_administration::PeopleError) -> Status {
    use coral_administration::PeopleError as E;
    match error {
        E::Administration(error) => super::workspaces::administration_error(error),
        E::CredentialLink(error) => credential_link_error(error),
        E::ResendInvitationOff => {
            safe_status(tonic::Code::FailedPrecondition, "NOT_ALLOWED_BY_SIGN_IN")
        }
        E::NotPendingInvitation | E::DirectoryConflict => {
            safe_status(tonic::Code::FailedPrecondition, "FAILED_PRECONDITION")
        }
        E::DirectoryInvalidInput => invalid(),
        E::DirectoryRateLimited => {
            safe_status(tonic::Code::ResourceExhausted, "DIRECTORY_RATE_LIMITED")
        }
        E::DirectoryUnavailable => status::unavailable(),
    }
}

impl GrpcServices {
    fn built_in_sign_in_active(&self) -> bool {
        self.context.authentication.signs_in() && self.context.built_in_sign_in
    }

    fn project_membership(
        &self,
        listed: ListedOrganizationMember,
        include_directory_flags: bool,
    ) -> wire::OrganizationMembership {
        let capabilities = listed.capabilities(OrganizationMemberCapabilityContext {
            signs_in: self.context.authentication.signs_in(),
            built_in_sign_in: self.context.built_in_sign_in,
        });
        let ListedOrganizationMember {
            membership,
            profile: user_profile,
            has_sign_in_credential,
            has_user_identifier,
            ..
        } = listed;
        wire::OrganizationMembership {
            name: member_name(membership.user_id()),
            profile: Some(profile(user_profile)),
            role: match membership.role() {
                OrganizationRole::Owner => wire::OrganizationRole::Owner,
                OrganizationRole::Member => wire::OrganizationRole::Member,
            }
            .into(),
            enabled: membership.enabled(),
            etag: membership.version().to_string(),
            upstream_disabled: Some(membership.upstream_disabled()),
            has_sign_in_credential: include_directory_flags.then_some(has_sign_in_credential),
            has_user_identifier: include_directory_flags.then_some(has_user_identifier),
            active_in_directory: None,
            invite_mode: invite_mode(self.context.invite_mode).into(),
            can_change_password: Some(capabilities.can_change_password),
            can_change_profile_name: Some(capabilities.can_change_profile_name),
            can_make_credential_link: Some(capabilities.can_make_credential_link),
            can_change_email: Some(capabilities.can_change_email),
            can_remove: Some(capabilities.can_remove),
        }
    }

    fn own_membership(&self, listed: ListedOrganizationMember) -> wire::OrganizationMembership {
        self.project_membership(listed, false)
    }

    fn listed_membership(&self, listed: ListedOrganizationMember) -> wire::OrganizationMembership {
        self.project_membership(listed, true)
    }

    fn credential_link_base_url(&self, needed: bool) -> Result<Option<Url>, Status> {
        if !needed {
            return Ok(None);
        }
        let issuer = self
            .context
            .authentication
            .issuer()
            .ok_or_else(status::internal)?;
        let url = Url::parse(issuer).map_err(|_error| status::internal())?;
        if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
            return Err(status::internal());
        }
        Ok(Some(url))
    }
}

fn format_credential_link(
    auth_public_url: Option<&Url>,
    issued: &IssuedCredentialLink,
) -> Result<String, Status> {
    let auth_public_url = auth_public_url.ok_or_else(status::internal)?;
    Ok(credential_link_url(auth_public_url, issued.value.expose())
        .expose()
        .to_owned())
}

fn parse_role(value: i32) -> Result<OrganizationRole, Status> {
    match wire::OrganizationRole::try_from(value) {
        Ok(wire::OrganizationRole::Owner) => Ok(OrganizationRole::Owner),
        Ok(wire::OrganizationRole::Member) => Ok(OrganizationRole::Member),
        _ => Err(invalid()),
    }
}

fn parse_order(value: i32) -> Result<(MemberOrder, wire::OrganizationMembershipOrder), Status> {
    match wire::OrganizationMembershipOrder::try_from(value) {
        Ok(wire::OrganizationMembershipOrder::Unspecified) => Ok((
            MemberOrder::UserId,
            wire::OrganizationMembershipOrder::Unspecified,
        )),
        Ok(wire::OrganizationMembershipOrder::NameAsc) => Ok((
            MemberOrder::NameAsc,
            wire::OrganizationMembershipOrder::NameAsc,
        )),
        Ok(wire::OrganizationMembershipOrder::NameDesc) => Ok((
            MemberOrder::NameDesc,
            wire::OrganizationMembershipOrder::NameDesc,
        )),
        Ok(wire::OrganizationMembershipOrder::EmailAsc) => Ok((
            MemberOrder::EmailAsc,
            wire::OrganizationMembershipOrder::EmailAsc,
        )),
        Ok(wire::OrganizationMembershipOrder::EmailDesc) => Ok((
            MemberOrder::EmailDesc,
            wire::OrganizationMembershipOrder::EmailDesc,
        )),
        Ok(wire::OrganizationMembershipOrder::RoleAsc) => Ok((
            MemberOrder::RoleAsc,
            wire::OrganizationMembershipOrder::RoleAsc,
        )),
        Ok(wire::OrganizationMembershipOrder::RoleDesc) => Ok((
            MemberOrder::RoleDesc,
            wire::OrganizationMembershipOrder::RoleDesc,
        )),
        Ok(wire::OrganizationMembershipOrder::StateAsc) => Ok((
            MemberOrder::StateAsc,
            wire::OrganizationMembershipOrder::StateAsc,
        )),
        Ok(wire::OrganizationMembershipOrder::StateDesc) => Ok((
            MemberOrder::StateDesc,
            wire::OrganizationMembershipOrder::StateDesc,
        )),
        Err(_) => Err(invalid()),
    }
}

fn parse_role_filter(value: i32) -> Result<Option<OrganizationRole>, Status> {
    match wire::OrganizationRole::try_from(value) {
        Ok(wire::OrganizationRole::Unspecified) => Ok(None),
        Ok(wire::OrganizationRole::Owner) => Ok(Some(OrganizationRole::Owner)),
        Ok(wire::OrganizationRole::Member) => Ok(Some(OrganizationRole::Member)),
        Err(_) => Err(invalid()),
    }
}

fn parse_state_filter(value: i32) -> Result<Option<OrganizationMemberState>, Status> {
    match wire::OrganizationMemberState::try_from(value) {
        Ok(wire::OrganizationMemberState::Unspecified) => Ok(None),
        Ok(wire::OrganizationMemberState::Enabled) => Ok(Some(OrganizationMemberState::Enabled)),
        Ok(wire::OrganizationMemberState::Invited) => Ok(Some(OrganizationMemberState::Invited)),
        Ok(wire::OrganizationMemberState::NotJoined) => {
            Ok(Some(OrganizationMemberState::NotJoined))
        }
        Ok(wire::OrganizationMemberState::Disabled) => Ok(Some(OrganizationMemberState::Disabled)),
        Err(_) => Err(invalid()),
    }
}

#[tonic::async_trait]
impl wire::organization_membership_service_server::OrganizationMembershipService for GrpcServices {
    async fn get_current_organization_membership(
        &self,
        request: Request<wire::GetCurrentOrganizationMembershipRequest>,
    ) -> Result<Response<wire::OrganizationMembership>, Status> {
        let actor = self.management_user(&request).await?;
        let current = self
            .user_directory
            .inspect_current_organization_membership(&actor)
            .await
            .map_err(auth_error)?;
        Ok(Response::new(self.own_membership(current)))
    }

    async fn list_organization_memberships(
        &self,
        request: Request<wire::ListOrganizationMembershipsRequest>,
    ) -> Result<Response<wire::ListOrganizationMembershipsResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let (order, wire_order) = parse_order(input.order_by)?;
        let role_filter = parse_role_filter(input.role)?;
        let state_filter = parse_state_filter(input.state)?;
        let text_query = parse_list_query(&input.query).map_err(error)?;
        let scope = format!("{}:organizationMemberships", actor.user_id());
        let token = RollingPageToken::new(&scope, "organizationMemberships/");
        let is_legacy = order == MemberOrder::UserId;
        let (size, after) = token.sorted_page_request::<UserId, MemberCursor>(
            is_legacy,
            input.page_size,
            &input.page_token,
            MemberCursor::UserId,
            |t| MemberCursor::from_organization_cursor(order, t),
        )?;
        // Only the Members page asks for directory state. Other lists (for
        // example, the workspace owner picker) need no Control Plane call.
        // An older or unavailable Control Plane leaves the local state intact.
        let active_directory_emails = match &self.cloud {
            Some(cloud)
                if input.include_directory_status
                    && self.context.invite_mode == InviteMode::IdentityProvider =>
            {
                cloud
                    .active_member_emails(&actor)
                    .await
                    .inspect_err(|error| {
                        tracing::warn!(
                            error.type = safe::kind(error.code()),
                            "Could not read directory memberships. Using local sign-in state."
                        );
                    })
                    .ok()
            }
            _ => None,
        };
        let directory_available = active_directory_emails.is_some();
        let can_resend_invitation = self.organization_people.can_resend_invitation();
        let query = OrganizationMembershipQuery {
            page: ListQuery {
                order,
                after,
                size,
                query: text_query,
            },
            active_directory_emails: active_directory_emails.unwrap_or_default(),
            can_resend_invitation,
            role: role_filter,
            state: state_filter,
        };
        let built_in_sign_in = self.built_in_sign_in_active();
        let page = self
            .user_directory
            .list_organization_memberships_query(
                &actor,
                self.context.invite_mode,
                built_in_sign_in,
                &query,
            )
            .await
            .map_err(auth_error)?;
        let memberships = page
            .items
            .into_iter()
            .map(|listed| {
                let active =
                    directory_available.then(|| query.active_in_directory(&listed.profile));
                let mut member = self.listed_membership(listed);
                member.active_in_directory = active;
                member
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
        Ok(Response::new(wire::ListOrganizationMembershipsResponse {
            memberships,
            next_page_token,
            invite_mode: invite_mode(self.context.invite_mode).into(),
            can_change_email: built_in_sign_in,
            can_resend_invitation,
            applied_order: wire_order.into(),
        }))
    }

    async fn invite_organization_member(
        &self,
        request: Request<wire::InviteOrganizationMemberRequest>,
    ) -> Result<Response<wire::InviteOrganizationMemberResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let request_id = RequestId::parse(&input.request_id).map_err(error)?;
        let auth_public_url =
            self.credential_link_base_url(self.context.invite_mode == InviteMode::CredentialLink)?;
        let invited = self
            .organization_people
            .invite(
                &change(actor),
                &request_id,
                &input.email,
                self.context.invite_mode,
            )
            .await
            .map_err(people_error)?;
        let credential_link = invited
            .credential_link
            .as_ref()
            .map(|issued| format_credential_link(auth_public_url.as_ref(), issued))
            .transpose()?;
        Ok(Response::new(wire::InviteOrganizationMemberResponse {
            membership: Some(self.listed_membership(invited.member)),
            credential_link,
        }))
    }

    async fn resend_organization_member_invitation(
        &self,
        request: Request<wire::ResendOrganizationMemberInvitationRequest>,
    ) -> Result<Response<()>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let user = member_id(&input.name)?;
        let request_id = RequestId::parse(&input.request_id).map_err(error)?;
        self.organization_people
            .resend_invitation(&actor, &user, &request_id)
            .await
            .map_err(people_error)?;
        Ok(Response::new(()))
    }

    async fn make_credential_link(
        &self,
        request: Request<wire::MakeCredentialLinkRequest>,
    ) -> Result<Response<wire::MakeCredentialLinkResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let user = member_id(&input.name)?;
        let request_id = RequestId::parse(&input.request_id).map_err(error)?;
        let issuance = CredentialLinkIssuance::for_sign_in(
            self.context.authentication.signs_in(),
            self.context.built_in_sign_in,
        );
        let auth_public_url =
            self.credential_link_base_url(issuance != CredentialLinkIssuance::Off)?;
        let issued = self
            .organization_people
            .make_credential_link(&actor, &user, &request_id, issuance, actor.now())
            .await
            .map_err(people_error)?;
        Ok(Response::new(wire::MakeCredentialLinkResponse {
            credential_link: format_credential_link(auth_public_url.as_ref(), &issued)?,
        }))
    }

    async fn change_email(
        &self,
        request: Request<wire::ChangeEmailRequest>,
    ) -> Result<Response<wire::OrganizationMembership>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let user = member_id(&input.name)?;
        let if_match = IfMatch::parse(&input.etag).map_err(error)?;
        let updated = self
            .user_directory
            .change_email(
                &change(actor),
                &user,
                &if_match,
                &input.email,
                EmailChanges::for_built_in_sign_in(self.built_in_sign_in_active()),
            )
            .await
            .map_err(auth_error)?;
        Ok(Response::new(self.listed_membership(updated)))
    }

    async fn set_current_user_profile_name(
        &self,
        request: Request<wire::SetCurrentUserProfileNameRequest>,
    ) -> Result<Response<wire::OrganizationMembership>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let updated = self
            .user_directory
            .set_own_profile_name(
                &actor,
                &input.display_name,
                ProfileNameChanges::for_built_in_sign_in(self.built_in_sign_in_active()),
            )
            .await
            .map_err(auth_error)?;
        Ok(Response::new(self.own_membership(updated)))
    }

    async fn set_organization_membership_role(
        &self,
        request: Request<wire::SetOrganizationMembershipRoleRequest>,
    ) -> Result<Response<wire::OrganizationMembership>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let user = member_id(&input.name)?;
        let if_match = IfMatch::parse(&input.etag).map_err(error)?;
        let role = parse_role(input.role)?;
        let updated = self
            .user_directory
            .set_organization_membership_role(&change(actor), &user, &if_match, role)
            .await
            .map_err(auth_error)?;
        Ok(Response::new(self.listed_membership(updated)))
    }

    async fn delete_organization_membership(
        &self,
        request: Request<wire::DeleteOrganizationMembershipRequest>,
    ) -> Result<Response<()>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let user = member_id(&input.name)?;
        let transfer_to = if input.transfer_to.is_empty() {
            None
        } else {
            Some(member_id(&input.transfer_to)?)
        };
        let if_match = IfMatch::parse(&input.etag).map_err(error)?;
        self.organization_people
            .remove(&change(actor), &user, &if_match, transfer_to.as_ref())
            .await
            .map_err(people_error)?;
        Ok(Response::new(()))
    }
}

use super::status::{self, invalid, safe_status};
use super::workspaces::{auth_error, change, error, invite_mode, page, profile};
use super::{GrpcServices, management as wire};
use coral_auth::credential_links::CredentialLinkIssuance;
use coral_workspace::{
    EmailChanges, IfMatch, OrganizationRole, ProfileNameChanges, RequestId, UserId,
};
use tonic::{Request, Response, Status};

pub(super) fn member_name(user: &UserId) -> String {
    format!("organizationMemberships/{user}")
}

pub(super) fn member_id(name: &str) -> Result<UserId, Status> {
    let user = name
        .strip_prefix("organizationMemberships/")
        .filter(|id| !id.contains('/'))
        .ok_or_else(invalid)?;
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

fn membership(
    (membership, user): (
        coral_workspace::OrganizationMembership,
        coral_workspace::UserProfile,
    ),
) -> wire::OrganizationMembership {
    wire::OrganizationMembership {
        name: member_name(membership.user_id()),
        profile: Some(profile(user)),
        role: match membership.role() {
            OrganizationRole::Owner => wire::OrganizationRole::Owner,
            OrganizationRole::Member => wire::OrganizationRole::Member,
        }
        .into(),
        enabled: membership.enabled(),
        etag: membership.version().to_string(),
        upstream_disabled: Some(membership.upstream_disabled()),
        manually_disabled: Some(membership.manually_disabled()),
        has_sign_in_credential: None,
        has_user_identifier: None,
    }
}

fn listed_membership(listed: coral_auth::ListedOrganizationMember) -> wire::OrganizationMembership {
    let mut view = membership((listed.membership, listed.profile));
    view.has_sign_in_credential = Some(listed.has_sign_in_credential);
    view.has_user_identifier = Some(listed.has_user_identifier);
    view
}

fn parse_role(value: i32) -> Result<OrganizationRole, Status> {
    match wire::OrganizationRole::try_from(value) {
        Ok(wire::OrganizationRole::Owner) => Ok(OrganizationRole::Owner),
        Ok(wire::OrganizationRole::Member) => Ok(OrganizationRole::Member),
        _ => Err(invalid()),
    }
}

fn parse_enabled(value: i32) -> Result<bool, Status> {
    match wire::OrganizationMembershipState::try_from(value) {
        Ok(wire::OrganizationMembershipState::Enabled) => Ok(true),
        Ok(wire::OrganizationMembershipState::Disabled) => Ok(false),
        _ => Err(invalid()),
    }
}

#[tonic::async_trait]
impl wire::organization_membership_service_server::OrganizationMembershipService for GrpcServices {
    #[tracing::instrument(skip_all, name = "coral.private.get_current_organization_membership")]
    async fn get_current_organization_membership(
        &self,
        request: Request<wire::GetCurrentOrganizationMembershipRequest>,
    ) -> Result<Response<wire::OrganizationMembership>, Status> {
        let actor = self.management_user(&request).await?;
        Ok(Response::new(membership(
            self.organization
                .inspect_current_membership(&actor)
                .await
                .map_err(error)?,
        )))
    }

    #[tracing::instrument(skip_all, name = "coral.private.list_organization_memberships")]
    async fn list_organization_memberships(
        &self,
        request: Request<wire::ListOrganizationMembershipsRequest>,
    ) -> Result<Response<wire::ListOrganizationMembershipsResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let values = self
            .user_directory
            .list_organization_memberships(&actor)
            .await
            .map_err(auth_error)?
            .into_iter()
            .map(listed_membership)
            .collect();
        let (memberships, next_page_token) = page(
            values,
            input.page_size,
            &input.page_token,
            &format!("{}:organizationMemberships", actor.user_id()),
            |m| m.name.clone(),
        )?;
        Ok(Response::new(wire::ListOrganizationMembershipsResponse {
            memberships,
            next_page_token,
            invite_mode: invite_mode(self.invite_mode).into(),
            can_change_email: self.invite_mode.can_change_email(),
            can_resend_invitation: self.organization_people.can_resend_invitation(),
        }))
    }

    #[tracing::instrument(skip_all, name = "coral.private.invite_organization_member")]
    async fn invite_organization_member(
        &self,
        request: Request<wire::InviteOrganizationMemberRequest>,
    ) -> Result<Response<wire::InviteOrganizationMemberResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let request_id = RequestId::parse(&input.request_id).map_err(error)?;
        let invited = self
            .organization_people
            .invite(&change(actor), &request_id, &input.email, self.invite_mode)
            .await
            .map_err(people_error)?;
        Ok(Response::new(wire::InviteOrganizationMemberResponse {
            membership: Some(listed_membership(invited.member)),
            credential_link: invited
                .credential_link
                .map(|issued| issued.value.expose().to_owned()),
        }))
    }

    #[tracing::instrument(skip_all, name = "coral.private.resend_organization_member_invitation")]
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

    #[tracing::instrument(skip_all, name = "coral.private.make_credential_link")]
    async fn make_credential_link(
        &self,
        request: Request<wire::MakeCredentialLinkRequest>,
    ) -> Result<Response<wire::MakeCredentialLinkResponse>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let user = member_id(&input.name)?;
        let request_id = RequestId::parse(&input.request_id).map_err(error)?;
        let issuance =
            CredentialLinkIssuance::for_sign_in(self.authentication.signs_in(), self.invite_mode);
        let issued = self
            .organization_people
            .make_credential_link(&actor, &user, &request_id, issuance, actor.now())
            .await
            .map_err(people_error)?;
        Ok(Response::new(wire::MakeCredentialLinkResponse {
            credential_link: issued.value.expose().to_owned(),
        }))
    }

    #[tracing::instrument(skip_all, name = "coral.private.change_email")]
    async fn change_email(
        &self,
        request: Request<wire::ChangeEmailRequest>,
    ) -> Result<Response<wire::OrganizationMembership>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let user = member_id(&input.name)?;
        let if_match = IfMatch::parse(&input.etag).map_err(error)?;
        let changes = if self.invite_mode.can_change_email() {
            EmailChanges::On
        } else {
            EmailChanges::Off
        };
        let updated = self
            .organization
            .change_email(&change(actor), &user, &if_match, &input.email, changes)
            .await
            .map_err(error)?;
        Ok(Response::new(membership(updated)))
    }

    #[tracing::instrument(skip_all, name = "coral.private.set_current_user_profile_name")]
    async fn set_current_user_profile_name(
        &self,
        request: Request<wire::SetCurrentUserProfileNameRequest>,
    ) -> Result<Response<wire::OrganizationMembership>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let changes = if self.invite_mode.can_change_own_profile_name() {
            ProfileNameChanges::On
        } else {
            ProfileNameChanges::Off
        };
        let updated = self
            .organization
            .set_own_profile_name(&actor, &input.display_name, changes)
            .await
            .map_err(error)?;
        Ok(Response::new(membership(updated)))
    }

    #[tracing::instrument(skip_all, name = "coral.private.set_organization_membership_role")]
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
            .organization
            .set_role(&change(actor), &user, &if_match, role)
            .await
            .map_err(error)?;
        Ok(Response::new(membership(updated)))
    }

    #[tracing::instrument(skip_all, name = "coral.private.set_organization_membership_enabled")]
    async fn set_organization_membership_enabled(
        &self,
        request: Request<wire::SetOrganizationMembershipEnabledRequest>,
    ) -> Result<Response<wire::OrganizationMembership>, Status> {
        let actor = self.management_user(&request).await?;
        let input = request.into_inner();
        let user = member_id(&input.name)?;
        let if_match = IfMatch::parse(&input.etag).map_err(error)?;
        let enabled = parse_enabled(input.state)?;
        let updated = self
            .access_lifecycle
            .set_organization_member_enabled(&change(actor), &user, &if_match, enabled)
            .await
            .map_err(super::workspaces::administration_error)?;
        Ok(Response::new(membership(updated)))
    }

    #[tracing::instrument(skip_all, name = "coral.private.delete_organization_membership")]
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

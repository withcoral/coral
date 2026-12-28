//! Outbound people-directory synchronization for Organization Member
//! invitations, invitation resends, and removals.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use coral_auth::credential_links::{
    CredentialLinkError, CredentialLinkIssuance, IssuedCredentialLink,
};
use coral_auth::{ListedOrganizationMember, UserDirectory};
use coral_db::{Database, UnixNanos};
use coral_outbound::{Configured, DestinationPolicy, EndpointUrl, read_bounded_body};
use coral_workspace::{
    AuthenticatedUser, ChangeContext, DirectoryProvisioning, EmailAdmission, IfMatch, InviteMode,
    OrganizationModule, RequestId, UserId, WorkspaceModule,
};
use serde::Serialize;
use zeroize::Zeroizing;

use crate::{AccessLifecycleModule, Error};

/// Timeout applied to each outbound directory request.
pub const DIRECTORY_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum response body read on a `2xx` directory response.
const DIRECTORY_RESPONSE_MAX_BYTES: usize = 16 * 1024;

/// Shared bearer token for `[auth.directory]`, kept in
/// [`coral_credentials::Secret`] and redacted in [`fmt::Debug`].
#[derive(Clone)]
pub struct DirectoryToken(Arc<coral_credentials::Secret>);

impl DirectoryToken {
    /// Validates and wraps non-empty visible-ASCII bearer-token material
    /// (`1 B..=16 KiB`) for shared outbound use.
    ///
    /// # Errors
    ///
    /// Rejects empty, non-graphic-ASCII, or oversized tokens.
    pub fn new(mut token: Zeroizing<String>) -> Result<Self, coral_credentials::BearerTokenError> {
        coral_credentials::Secret::new_graphic_ascii(std::mem::take::<String>(&mut token))
            .map(|secret| Self(Arc::new(secret)))
            .map_err(|_invalid| coral_credentials::BearerTokenError::InvalidFormat)
    }

    /// Exposes the bearer token for outbound `Authorization` header assembly.
    #[must_use]
    pub fn expose(&self) -> &str {
        self.0.expose()
    }
}

impl fmt::Debug for DirectoryToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Outbound HTTP hook configured under `[auth.directory]`.
#[derive(Clone)]
pub struct DirectoryHook {
    client: coral_outbound::Client,
    url: EndpointUrl<Configured>,
    token: DirectoryToken,
}

impl fmt::Debug for DirectoryHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DirectoryHook")
            .field("url", &self.url)
            .field("token", &self.token)
            .finish_non_exhaustive()
    }
}

impl DirectoryHook {
    /// Builds a guarded outbound directory client that opens a fresh connection
    /// per request and authenticates with `token`.
    ///
    /// # Errors
    ///
    /// Returns a client initialization failure when the HTTP transport cannot
    /// be constructed.
    pub fn new(
        policy: DestinationPolicy,
        url: EndpointUrl<Configured>,
        token: DirectoryToken,
    ) -> Result<Self, reqwest::Error> {
        let client =
            coral_outbound::Client::with_connection_per_request(policy, DIRECTORY_REQUEST_TIMEOUT)?;
        Ok(Self { client, url, token })
    }

    async fn send(
        &self,
        idempotency_key: &str,
        payload: &DirectoryPayload<'_>,
    ) -> Result<(), PeopleError> {
        let bearer = Zeroizing::new(format!("Bearer {}", self.token.expose()));
        let mut authorization = reqwest::header::HeaderValue::from_str(&bearer)
            .map_err(|_error| PeopleError::DirectoryUnavailable)?;
        authorization.set_sensitive(true);

        let response = self
            .client
            .post(self.url.as_url())
            .map_err(|_rejected| PeopleError::DirectoryUnavailable)?
            .header(reqwest::header::AUTHORIZATION, authorization)
            .header("Idempotency-Key", idempotency_key)
            .json(payload)
            .send()
            .await
            .map_err(|_error| PeopleError::DirectoryUnavailable)?;

        let status = response.status();
        match status.as_u16() {
            200..=299 => {
                read_bounded_body(response, DIRECTORY_RESPONSE_MAX_BYTES)
                    .await
                    .map_err(|_error| PeopleError::DirectoryUnavailable)?;
                Ok(())
            }
            400 => Err(PeopleError::DirectoryInvalidInput),
            409 => Err(PeopleError::DirectoryConflict),
            429 => Err(PeopleError::DirectoryRateLimited),
            _ => Err(PeopleError::DirectoryUnavailable),
        }
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum DirectoryAction {
    Invite,
    Resend,
    Remove,
}

#[derive(Serialize)]
struct DirectoryPayload<'a> {
    action: DirectoryAction,
    #[serde(skip_serializing_if = "Option::is_none")]
    email: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    idp_iss: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    idp_sub: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name_id: Option<&'a str>,
}

impl<'a> DirectoryPayload<'a> {
    const fn invite(email: &'a str) -> Self {
        Self {
            action: DirectoryAction::Invite,
            email: Some(email),
            idp_iss: None,
            idp_sub: None,
            name_id: None,
        }
    }

    const fn resend(email: &'a str) -> Self {
        Self {
            action: DirectoryAction::Resend,
            email: Some(email),
            idp_iss: None,
            idp_sub: None,
            name_id: None,
        }
    }
}

/// Created Organization Member and any one-time Credential Link issued with the invite.
#[derive(Debug)]
pub struct InvitedOrganizationMember {
    /// Created Organization Membership, safe profile, and directory flags.
    pub member: ListedOrganizationMember,
    /// One-time Credential Link when invited in [`InviteMode::CredentialLink`].
    pub credential_link: Option<IssuedCredentialLink>,
}

/// Failure of an Organization Member invitation, resend, or removal workflow.
#[derive(Debug, thiserror::Error)]
pub enum PeopleError {
    /// Underlying administration, authority, directory, or persistence error.
    #[error(transparent)]
    Administration(#[from] Error),
    /// Credential Link creation or persistence failure.
    #[error(transparent)]
    CredentialLink(#[from] CredentialLinkError),
    /// External directory synchronization is not configured.
    #[error("invitation resend requires an outbound directory")]
    ResendInvitationOff,
    /// Target Member has already joined or holds no pending email invitation.
    #[error("member has no pending email invitation")]
    NotPendingInvitation,
    /// External directory rejected the input (`HTTP 400`).
    #[error("external directory rejected the request input")]
    DirectoryInvalidInput,
    /// External directory reported a state conflict (`HTTP 409`).
    #[error("external directory reported a conflict")]
    DirectoryConflict,
    /// External directory rate-limited the request (`HTTP 429`).
    #[error("external directory rate limit exceeded")]
    DirectoryRateLimited,
    /// External directory was unreachable, unauthorized, or returned an unexpected failure.
    #[error("external directory is unavailable")]
    DirectoryUnavailable,
}

impl PeopleError {
    /// The database error behind this failure, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Administration(error) => error.database_error(),
            Self::CredentialLink(error) => error.database_error(),
            Self::ResendInvitationOff
            | Self::NotPendingInvitation
            | Self::DirectoryInvalidInput
            | Self::DirectoryConflict
            | Self::DirectoryRateLimited
            | Self::DirectoryUnavailable => None,
        }
    }

    /// The database error behind this failure, by value, or this error back
    /// when it holds none. [`Self::database_error`] says which it is.
    ///
    /// # Errors
    ///
    /// Returns the error itself when no database error is behind it.
    pub fn into_database_error(self) -> Result<coral_db::Error, Self> {
        match self {
            Self::Administration(error) => {
                error.into_database_error().map_err(Self::Administration)
            }
            Self::CredentialLink(error) => {
                error.into_database_error().map_err(Self::CredentialLink)
            }
            Self::ResendInvitationOff
            | Self::NotPendingInvitation
            | Self::DirectoryInvalidInput
            | Self::DirectoryConflict
            | Self::DirectoryRateLimited
            | Self::DirectoryUnavailable => Err(self),
        }
    }

    /// The Workspace refusal this error wraps, if any.
    #[must_use]
    pub const fn workspace_refusal(&self) -> Option<coral_workspace::AuthorityRefusal> {
        match self {
            Self::Administration(error) => error.workspace_refusal(),
            Self::CredentialLink(error) => error.workspace_refusal(),
            Self::ResendInvitationOff
            | Self::NotPendingInvitation
            | Self::DirectoryInvalidInput
            | Self::DirectoryConflict
            | Self::DirectoryRateLimited
            | Self::DirectoryUnavailable => None,
        }
    }
}

impl From<coral_db::Error> for PeopleError {
    fn from(error: coral_db::Error) -> Self {
        Self::Administration(Error::Database(error))
    }
}

impl From<coral_workspace::Error> for PeopleError {
    fn from(error: coral_workspace::Error) -> Self {
        Self::Administration(Error::Workspace(error))
    }
}

impl From<coral_auth::Error> for PeopleError {
    fn from(error: coral_auth::Error) -> Self {
        Self::Administration(Error::Auth(error))
    }
}

/// Coordinates Organization Member invitations, invitation resends, and
/// removals with the optional `[auth.directory]` outbound hook while holding no
/// database write lock across HTTP.
#[derive(Clone)]
pub struct OrganizationPeopleWorkflow {
    database: Arc<Database>,
    organization: OrganizationModule,
    workspaces: WorkspaceModule,
    user_directory: UserDirectory,
    access_lifecycle: AccessLifecycleModule,
    directory_hook: Option<DirectoryHook>,
}

impl OrganizationPeopleWorkflow {
    /// Composes the people-directory workflow over initialized domain modules.
    #[must_use]
    pub const fn new(
        database: Arc<Database>,
        organization: OrganizationModule,
        workspaces: WorkspaceModule,
        user_directory: UserDirectory,
        access_lifecycle: AccessLifecycleModule,
        directory_hook: Option<DirectoryHook>,
    ) -> Self {
        Self {
            database,
            organization,
            workspaces,
            user_directory,
            access_lifecycle,
            directory_hook,
        }
    }

    /// Configures whether a Directory provisioning mode is active for
    /// Organization Membership removal and profile checks performed through
    /// this workflow.
    #[must_use]
    pub fn with_directory_provisioning(
        mut self,
        directory_provisioning: DirectoryProvisioning,
    ) -> Self {
        self.organization = self
            .organization
            .with_directory_provisioning(directory_provisioning);
        self.user_directory = self
            .user_directory
            .with_directory_provisioning(directory_provisioning);
        self.access_lifecycle = self
            .access_lifecycle
            .with_directory_provisioning(directory_provisioning);
        self
    }

    /// Whether `[auth.directory]` is configured so Reef can resend invitations.
    #[must_use]
    pub const fn can_resend_invitation(&self) -> bool {
        self.directory_hook.is_some()
    }

    /// Invites `email` as an Organization Member under `mode`, synchronizing
    /// with `[auth.directory]` before committing a local User when configured,
    /// and issuing a one-time Credential Link in [`InviteMode::CredentialLink`].
    ///
    /// # Errors
    ///
    /// Returns authority, input, duplicate-email, replay, outbound-directory,
    /// Credential Link, or persistence failures without committing a local User
    /// when any step refuses or fails.
    pub async fn invite(
        &self,
        context: &ChangeContext,
        request: &RequestId,
        email: &str,
        mode: InviteMode,
    ) -> Result<InvitedOrganizationMember, PeopleError> {
        let admission = match mode {
            InviteMode::None => EmailAdmission::Off,
            InviteMode::CredentialLink | InviteMode::IdentityProvider => EmailAdmission::On,
        };
        if let Some(hook) = &self.directory_hook {
            let trimmed_email = {
                let mut tx = self.database.begin_read_snapshot().await?;
                let checked = OrganizationModule::precheck_create_member_from_email_in_transaction(
                    &mut tx,
                    context.actor(),
                    request,
                    email,
                    admission,
                )
                .await?;
                tx.commit().await?;
                checked
            };
            hook.send(
                &request.to_string(),
                &DirectoryPayload::invite(&trimmed_email),
            )
            .await?;
        }
        match mode {
            InviteMode::CredentialLink => {
                let (member, issued) =
                    coral_auth::credential_links::invite(&self.database, context, request, email)
                        .await?;
                Ok(InvitedOrganizationMember {
                    member,
                    credential_link: Some(issued),
                })
            }
            InviteMode::None | InviteMode::IdentityProvider => {
                let member = self
                    .user_directory
                    .create_from_email(context, request, email, admission)
                    .await?;
                Ok(InvitedOrganizationMember {
                    member,
                    credential_link: None,
                })
            }
        }
    }

    /// Resends an external directory invitation to an unjoined Organization
    /// Member.
    ///
    /// # Errors
    ///
    /// Denies non-Owners, refuses when `[auth.directory]` is not configured,
    /// when `request` was already applied, when `target` is absent, disabled,
    /// or already holds an upstream identifier, or when the outbound hook fails.
    pub async fn resend_invitation(
        &self,
        actor: &AuthenticatedUser,
        target: &UserId,
        request: &RequestId,
    ) -> Result<(), PeopleError> {
        let Some(hook) = &self.directory_hook else {
            self.organization.check_owner(actor).await?;
            return Err(PeopleError::ResendInvitationOff);
        };
        let email = {
            let mut tx = self.database.begin_read_snapshot().await?;
            let email = OrganizationModule::precheck_invitation_resend_in_transaction(
                &mut tx, actor, request, target,
            )
            .await?;
            if UserDirectory::has_upstream_identity_in_transaction(&mut tx, target).await? {
                return Err(PeopleError::NotPendingInvitation);
            }
            let email = email.ok_or(PeopleError::NotPendingInvitation)?;
            tx.commit().await?;
            email
        };
        hook.send(&request.to_string(), &DirectoryPayload::resend(&email))
            .await?;
        self.organization
            .claim_owner_request(actor, request)
            .await?;
        Ok(())
    }

    /// Issues a new 7-day Credential Link for `target` under `actor`'s
    /// Organization Owner authority and `issuance`.
    ///
    /// # Errors
    ///
    /// Denies non-Owners, refuses when `issuance` or `target`'s identity state
    /// forbids Credential Links, refuses absent or removed targets and replayed
    /// `request` values, or returns generation/persistence failures.
    pub async fn make_credential_link(
        &self,
        actor: &AuthenticatedUser,
        target: &UserId,
        request: &RequestId,
        issuance: CredentialLinkIssuance,
        now: UnixNanos,
    ) -> Result<IssuedCredentialLink, PeopleError> {
        Ok(coral_auth::credential_links::issue(
            &self.database,
            actor,
            target,
            request,
            issuance,
            now,
        )
        .await?)
    }

    /// Removes `user`'s Organization Membership at `if_match`, prechecking
    /// local invariants in a read snapshot before calling `[auth.directory]`
    /// with `action: "remove"` when configured.
    ///
    /// # Errors
    ///
    /// Rejects absent authority, stale `if_match`, removing the last enabled
    /// Organization Owner, removing an active Directory-managed User while
    /// Directory provisioning is configured
    /// ([`coral_workspace::Error::DirectoryManagedUserActive`]), removing a
    /// sole Workspace Owner without an enabled `transfer_to`, outbound
    /// directory refusals, and persistence failures.
    pub async fn remove(
        &self,
        context: &ChangeContext,
        user: &UserId,
        if_match: &IfMatch,
        transfer_to: Option<&UserId>,
    ) -> Result<(), PeopleError> {
        if let Some(hook) = &self.directory_hook {
            let (idempotency_key, email, identifiers) = {
                let mut tx = self.database.begin_read_snapshot().await?;
                let (membership, email) = self
                    .workspaces
                    .precheck_organization_member_removal_in_transaction(
                        &mut tx,
                        context.actor(),
                        user,
                        if_match,
                        transfer_to,
                        self.access_lifecycle.directory_provisioning(),
                    )
                    .await?;
                let identifiers =
                    UserDirectory::upstream_identifiers_in_transaction(&mut tx, user).await?;
                tx.commit().await?;
                (
                    format!("remove:{user}:{}", membership.version()),
                    email,
                    identifiers,
                )
            };
            hook.send(
                &idempotency_key,
                &DirectoryPayload {
                    action: DirectoryAction::Remove,
                    email: email.as_deref(),
                    idp_iss: identifiers.idp_iss.as_deref(),
                    idp_sub: identifiers.idp_sub.as_deref(),
                    name_id: identifiers.name_id.as_deref(),
                },
            )
            .await?;
        }
        self.access_lifecycle
            .remove_organization_member(context, user, if_match, transfer_to)
            .await?;
        Ok(())
    }
}

//! Transport-neutral inbound identity-directory synchronization and
//! Organization Owner recovery.

use std::sync::Arc;

use coral_auth::{
    EmailMemberLookup, UnboundEmailMember, UpstreamIdentity, UpstreamLookup, UserDirectory,
};
use coral_db::{Database, Transaction, UnixNanos};
use coral_workspace::{
    AccessRemovalTarget, OrganizationModule, OwnerDesignationChange, TraceId, UserId,
    VerifiedUserProfile, WorkspaceModule,
};

use crate::{AccessLifecycleModule, Error};

/// How an inbound directory operation names its target person.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LifecycleTarget<'a> {
    /// Verified upstream identity-provider identifier, when known.
    pub identity: Option<UpstreamIdentity<'a>>,
    /// Normalized profile email, used to match unjoined invitations on
    /// [`UpstreamLifecycleWorkflow::sync_member`] or to find/create the target
    /// on [`UpstreamLifecycleWorkflow::designate_owner`].
    pub email: Option<&'a str>,
}

/// Inbound member suspension / reactivation / unjoined-invitation removal command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncMember<'a> {
    /// Person or unjoined invitation to synchronize.
    pub target: LifecycleTarget<'a>,
    /// Whether the upstream directory has suspended the person.
    pub upstream_disabled: bool,
    /// Whether the person or invitation was removed upstream rather than
    /// temporarily suspended. Joined Users and Users holding a Sign-in
    /// Credential are still suspended without removing Membership (ADR 0015);
    /// unjoined email invitations holding neither an upstream identifier nor a
    /// Sign-in Credential are removed unless they are already the sole
    /// designated Owner of a Workspace.
    pub removed: bool,
}

/// Outcome of [`UpstreamLifecycleWorkflow::sync_member`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemberSyncOutcome {
    /// `upstream_disabled` changed to the requested value.
    Updated {
        /// Stable Coral User identity.
        user_id: UserId,
        /// Effective enabled state (`!upstream_disabled`).
        enabled: bool,
    },
    /// The User already held the requested `upstream_disabled` state.
    Unchanged {
        /// Stable Coral User identity.
        user_id: UserId,
        /// Effective enabled state (`!upstream_disabled`).
        enabled: bool,
    },
    /// An unjoined email invitation with no upstream identifier was removed.
    InvitationRemoved {
        /// Removed invitation's Coral User identity.
        user_id: UserId,
    },
    /// No current Organization Membership matched the supplied target.
    NotFound,
}

/// Inbound Organization Owner designation / recovery command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DesignateOwner<'a> {
    /// Existing or new person to designate as Organization Owner.
    pub target: LifecycleTarget<'a>,
    /// Optional display name for a newly provisioned User.
    pub name: Option<&'a str>,
}

/// Result of [`UpstreamLifecycleWorkflow::designate_owner`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesignatedOwner {
    /// Stable Coral User identity of the designated Owner.
    pub user_id: UserId,
    /// Whether the Membership was created, updated, or already held
    /// `role = Owner` with `upstream_disabled = false`.
    pub change: OwnerDesignationChange,
    /// Effective enabled state (`!upstream_disabled`).
    pub enabled: bool,
}

/// Failure of an inbound lifecycle synchronization or Owner recovery operation.
#[derive(Debug, thiserror::Error)]
pub enum LifecycleError {
    /// Caller-supplied identity, email, or flag combination was invalid.
    #[error("invalid lifecycle input: {0}")]
    InvalidInput(&'static str),
    /// The upstream subject is bound to a different OIDC issuer.
    #[error("upstream subject is already bound to another issuer")]
    IssuerMismatch,
    /// More than one eligible current Organization Member shares this email;
    /// supply the upstream identifier to disambiguate.
    #[error("more than one current Organization Member matches this email")]
    AmbiguousEmail,
    /// Persistence, corruption, or underlying domain workflow failure.
    #[error(transparent)]
    Administration(#[from] Error),
}

impl LifecycleError {
    /// The database error behind this failure, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Administration(error) => error.database_error(),
            Self::InvalidInput(_) | Self::IssuerMismatch | Self::AmbiguousEmail => None,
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
            Self::InvalidInput(_) | Self::IssuerMismatch | Self::AmbiguousEmail => Err(self),
        }
    }

    /// The Workspace refusal this error wraps, if any.
    #[must_use]
    pub const fn workspace_refusal(&self) -> Option<coral_workspace::AuthorityRefusal> {
        match self {
            Self::Administration(error) => error.workspace_refusal(),
            Self::InvalidInput(_) | Self::IssuerMismatch | Self::AmbiguousEmail => None,
        }
    }
}

impl From<coral_db::Error> for LifecycleError {
    fn from(error: coral_db::Error) -> Self {
        Self::Administration(Error::Database(error))
    }
}

impl From<coral_workspace::Error> for LifecycleError {
    fn from(error: coral_workspace::Error) -> Self {
        Self::Administration(Error::Workspace(error))
    }
}

impl From<coral_auth::Error> for LifecycleError {
    fn from(error: coral_auth::Error) -> Self {
        Self::Administration(Error::Auth(error))
    }
}

/// Atomic inbound directory-sync and Organization Owner recovery workflow.
#[derive(Clone)]
pub struct UpstreamLifecycleWorkflow {
    database: Arc<Database>,
    access_lifecycle: AccessLifecycleModule,
}

impl UpstreamLifecycleWorkflow {
    /// Composes the workflow over the initialized domain database.
    #[must_use]
    pub fn new(database: Arc<Database>, workspaces: WorkspaceModule) -> Self {
        let access_lifecycle = AccessLifecycleModule::new(database.clone(), workspaces);
        Self {
            database,
            access_lifecycle,
        }
    }

    /// Synchronizes a member's `upstream_disabled` state (or removes an
    /// unjoined email invitation when `removed` is set).
    ///
    /// # Errors
    ///
    /// Rejects invalid input, OIDC issuer mismatches, ambiguous unjoined
    /// emails, and persistence failures.
    pub async fn sync_member(
        &self,
        input: SyncMember<'_>,
        occurred_at: UnixNanos,
        trace_id: TraceId,
    ) -> Result<MemberSyncOutcome, LifecycleError> {
        if input.removed && !input.upstream_disabled {
            return Err(LifecycleError::InvalidInput(
                "removed requires upstream_disabled to be true",
            ));
        }
        let validated = validate_target(input.target)?;
        let mut tx = self.database.begin().await?;
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx).await?;

        let Some(resolved) = resolve_sync_target(&mut tx, validated, occurred_at).await? else {
            tx.rollback().await?;
            return Ok(MemberSyncOutcome::NotFound);
        };
        let user_id = resolved.user_id;

        if resolved.unjoined_invitation && input.removed {
            let context =
                OrganizationModule::upstream_lifecycle_context(occurred_at, trace_id.clone());
            match self
                .access_lifecycle
                .apply_in_transaction(
                    &mut tx,
                    &context,
                    AccessRemovalTarget::UnjoinedInvitation { user: &user_id },
                )
                .await
            {
                Ok(()) => {
                    tx.commit().await?;
                    return Ok(MemberSyncOutcome::InvitationRemoved { user_id });
                }
                Err(Error::Workspace(coral_workspace::Error::OrganizationMembershipNotFound)) => {
                    tx.rollback().await?;
                    return Ok(MemberSyncOutcome::NotFound);
                }
                // A sole designated Workspace Owner cannot be removed without
                // a transfer target, and the last Organization Owner cannot be
                // removed; suspend them instead so neither a Workspace nor the
                // Organization is left without an Owner.
                Err(Error::Workspace(
                    coral_workspace::Error::OwnerTransferRequired
                    | coral_workspace::Error::LastOrganizationOwner,
                )) => {}
                Err(error) => {
                    let _rollback = tx.rollback().await;
                    return Err(LifecycleError::Administration(error));
                }
            }
        }

        let updated = match OrganizationModule::set_upstream_disabled_in_transaction(
            &mut tx,
            &user_id,
            input.upstream_disabled,
            occurred_at,
            &trace_id,
        )
        .await
        {
            Ok(updated) => updated,
            Err(coral_workspace::Error::OrganizationMembershipNotFound) => {
                tx.rollback().await?;
                return Ok(MemberSyncOutcome::NotFound);
            }
            Err(error) => {
                let _rollback = tx.rollback().await;
                return Err(error.into());
            }
        };

        if input.upstream_disabled {
            retire_user_sessions_and_notifications_in_transaction(&mut tx, &user_id).await?;
        }
        tx.commit().await?;

        Ok(if updated.changed {
            MemberSyncOutcome::Updated {
                user_id,
                enabled: updated.enabled,
            }
        } else {
            MemberSyncOutcome::Unchanged {
                user_id,
                enabled: updated.enabled,
            }
        })
    }

    /// Ensures the target person holds an Organization Membership with
    /// `role = Owner` and `upstream_disabled = false`, creating a
    /// pre-provisioned User when designated by a new email.
    ///
    /// # Errors
    ///
    /// Rejects invalid input, OIDC issuer mismatches, ambiguous emails, and
    /// persistence failures.
    pub async fn designate_owner(
        &self,
        input: DesignateOwner<'_>,
        occurred_at: UnixNanos,
        trace_id: TraceId,
    ) -> Result<DesignatedOwner, LifecycleError> {
        let validated = validate_target(input.target)?;
        let display_name = validate_optional_name(input.name)?;

        let mut tx = self.database.begin().await?;
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx).await?;

        let user_id =
            match resolve_or_create_owner_target(&mut tx, validated, display_name, occurred_at)
                .await
            {
                Ok(user_id) => user_id,
                Err(error) => {
                    let _rollback = tx.rollback().await;
                    return Err(error);
                }
            };

        let (membership, change) = OrganizationModule::designate_owner_in_transaction(
            &mut tx,
            &user_id,
            occurred_at,
            &trace_id,
        )
        .await?;
        tx.commit().await?;

        Ok(DesignatedOwner {
            user_id,
            change,
            enabled: membership.enabled(),
        })
    }
}

#[derive(Clone, Copy)]
struct ValidatedTarget<'a> {
    identity: Option<UpstreamIdentity<'a>>,
    email: Option<&'a str>,
}

fn validate_target(target: LifecycleTarget<'_>) -> Result<ValidatedTarget<'_>, LifecycleError> {
    let identity = match target.identity {
        Some(UpstreamIdentity::Oidc { issuer, subject }) => {
            let issuer = validate_non_empty(issuer, "idp_iss must be non-empty")?;
            let subject = validate_non_empty(subject, "idp_sub must be non-empty")?;
            Some(UpstreamIdentity::Oidc { issuer, subject })
        }
        Some(UpstreamIdentity::NameId(value)) => {
            let value = validate_non_empty(value, "name_id must be non-empty")?;
            Some(UpstreamIdentity::NameId(value))
        }
        None => None,
    };
    let email = target.email.map(validate_email).transpose()?;
    if identity.is_none() && email.is_none() {
        return Err(LifecycleError::InvalidInput(
            "supply an upstream identifier or an email",
        ));
    }
    Ok(ValidatedTarget { identity, email })
}

fn validate_non_empty<'a>(
    value: &'a str,
    message: &'static str,
) -> Result<&'a str, LifecycleError> {
    if value.is_empty() || value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err(LifecycleError::InvalidInput(message));
    }
    Ok(value)
}

fn validate_email(email: &str) -> Result<&str, LifecycleError> {
    let trimmed = email.trim();
    if trimmed.is_empty()
        || trimmed.len() > 320
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(LifecycleError::InvalidInput(
            "email must be a valid address",
        ));
    }
    let Some((local, domain)) = trimmed.split_once('@') else {
        return Err(LifecycleError::InvalidInput(
            "email must be a valid address",
        ));
    };
    if local.is_empty() || domain.is_empty() || domain.contains('@') {
        return Err(LifecycleError::InvalidInput(
            "email must be a valid address",
        ));
    }
    Ok(trimmed)
}

fn validate_optional_name(name: Option<&str>) -> Result<Option<&str>, LifecycleError> {
    let Some(name) = name.map(str::trim).filter(|name| !name.is_empty()) else {
        return Ok(None);
    };
    if name.chars().count() > 256 || name.chars().any(char::is_control) {
        return Err(LifecycleError::InvalidInput(
            "name must be at most 256 characters without control characters",
        ));
    }
    Ok(Some(name))
}

struct ResolvedSyncTarget {
    user_id: UserId,
    unjoined_invitation: bool,
}

async fn resolve_sync_target(
    tx: &mut Transaction<'_>,
    target: ValidatedTarget<'_>,
    occurred_at: UnixNanos,
) -> Result<Option<ResolvedSyncTarget>, LifecycleError> {
    if let Some(identity) = target.identity {
        match UserDirectory::find_by_upstream_identity_in_transaction(tx, identity, occurred_at)
            .await?
        {
            UpstreamLookup::Found(user_id) => {
                return Ok(Some(ResolvedSyncTarget {
                    user_id,
                    unjoined_invitation: false,
                }));
            }
            UpstreamLookup::IssuerMismatch => return Err(LifecycleError::IssuerMismatch),
            UpstreamLookup::NotFound => {}
        }
    }
    let Some(email) = target.email else {
        return Ok(None);
    };
    match UserDirectory::find_member_without_upstream_identity_by_email_in_transaction(tx, email)
        .await?
    {
        UnboundEmailMember::UnjoinedInvitation(user_id) => Ok(Some(ResolvedSyncTarget {
            user_id,
            unjoined_invitation: true,
        })),
        UnboundEmailMember::SignInCredential(user_id) => Ok(Some(ResolvedSyncTarget {
            user_id,
            unjoined_invitation: false,
        })),
        UnboundEmailMember::NotFound => Ok(None),
        UnboundEmailMember::Ambiguous => Err(LifecycleError::AmbiguousEmail),
    }
}

async fn resolve_or_create_owner_target(
    tx: &mut Transaction<'_>,
    target: ValidatedTarget<'_>,
    display_name: Option<&str>,
    occurred_at: UnixNanos,
) -> Result<UserId, LifecycleError> {
    if let Some(identity) = target.identity {
        match UserDirectory::find_by_upstream_identity_in_transaction(tx, identity, occurred_at)
            .await?
        {
            UpstreamLookup::Found(user_id) => return Ok(user_id),
            UpstreamLookup::IssuerMismatch => return Err(LifecycleError::IssuerMismatch),
            UpstreamLookup::NotFound => {}
        }
        if let Some(email) = target.email {
            match UserDirectory::find_unjoined_member_by_email_in_transaction(tx, email).await? {
                EmailMemberLookup::Found(user_id) => {
                    UserDirectory::bind_upstream_identity_in_transaction(
                        tx,
                        &user_id,
                        identity,
                        display_name,
                        occurred_at,
                    )
                    .await?;
                    OrganizationModule::refresh_profile_in_transaction(
                        tx,
                        &user_id,
                        VerifiedUserProfile::new(display_name, Some(email), Some(true), None),
                        occurred_at,
                    )
                    .await?;
                    return Ok(user_id);
                }
                EmailMemberLookup::Ambiguous => return Err(LifecycleError::AmbiguousEmail),
                EmailMemberLookup::NotFound => {}
            }
        }
        let user_id = UserDirectory::create_upstream_user_in_transaction(
            tx,
            identity,
            display_name,
            occurred_at,
        )
        .await?;
        if target.email.is_some() || display_name.is_some() {
            OrganizationModule::refresh_profile_in_transaction(
                tx,
                &user_id,
                VerifiedUserProfile::new(
                    display_name,
                    target.email,
                    target.email.map(|_| true),
                    None,
                ),
                occurred_at,
            )
            .await?;
        }
        return Ok(user_id);
    }

    let email = target
        .email
        .ok_or(LifecycleError::InvalidInput("email is required"))?;
    match UserDirectory::find_owner_designation_member_by_email_in_transaction(tx, email).await? {
        EmailMemberLookup::Found(user_id) => return Ok(user_id),
        EmailMemberLookup::Ambiguous => return Err(LifecycleError::AmbiguousEmail),
        EmailMemberLookup::NotFound => {}
    }

    let user_id =
        UserDirectory::create_preprovisioned_user_in_transaction(tx, display_name, occurred_at)
            .await?;
    OrganizationModule::refresh_profile_in_transaction(
        tx,
        &user_id,
        VerifiedUserProfile::new(display_name, Some(email), Some(true), None),
        occurred_at,
    )
    .await?;
    Ok(user_id)
}

/// Retires all Refresh Grants / Web Sessions and Notification Subscriptions for
/// `user_id` inside the caller's open transaction.
pub(crate) async fn retire_user_sessions_and_notifications_in_transaction(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<(), coral_db::Error> {
    coral_auth::user_tokens::retire_user_grants_in_transaction(tx, user_id).await?;
    coral_notifications::remove_user_subscriptions_in_transaction(tx, user_id).await?;
    Ok(())
}

//! Coral-owned Organization Membership, role, and disablement.
//!
//! Login provisioning is host-only: the authentication Adapter
//! selects Member or the explicitly configured bootstrap Owner. Administration
//! requires current Owner authority and the version the caller read. Both use
//! the same record read by Workspace authorization and held by the Policy
//! Enforcement Point. Removal retains version continuity; login can rejoin
//! only removed Membership. No protocol work, remote synchronization, or destructive cleanup
//! lives here.

#[path = "member_email.rs"]
mod member_email;
#[path = "organization_repository.rs"]
mod repository;

pub use member_email::{
    EmailAdmission, EmailChanges, FirstOwnerClaim, FirstOwnerClaimInput, FirstOwnerProfile,
    InviteMode, PendingFirstOwnerPromotion, ProfileNameChanges,
};

pub use repository::{
    DirectoryMembershipFilter, current_memberships_query, directory_memberships_page_query,
    restrict_current_members,
};

pub(crate) use repository::{
    current_member_ids, enabled_member_total, removed_member_ids, user_enabled_expr,
};

use std::collections::HashSet;
use std::sync::Arc;

use coral_db::{Database, Transaction, UnixNanos, Version};

use crate::{AuthenticatedUser, ChangeContext, Error, IfMatch, OrganizationRole, TraceId, UserId};

pub(super) async fn hold_administration(tx: &mut Transaction<'_>) -> Result<(), Error> {
    repository::hold_administration(tx).await
}

/// Whether a User's Organization Membership is current and enabled. A removed
/// or unknown User is not enabled.
pub(super) async fn is_enabled(tx: &mut Transaction<'_>, user: &UserId) -> Result<bool, Error> {
    Ok(repository::find_membership(tx, user)
        .await?
        .is_some_and(|membership| membership.enabled()))
}

/// The Users among `users` for whom [`is_enabled`] holds, read in one statement.
pub(super) async fn enabled_among_users(
    tx: &mut Transaction<'_>,
    users: &[&UserId],
) -> Result<HashSet<UserId>, Error> {
    Ok(repository::find_memberships_for_users(tx, users)
        .await?
        .into_iter()
        .filter(OrganizationMembership::enabled)
        .map(|membership| membership.user_id)
        .collect())
}

/// Current Coral-owned role and state of one Organization Membership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationMembership {
    user_id: UserId,
    role: OrganizationRole,
    upstream_disabled: bool,
    version: Version,
}
impl OrganizationMembership {
    /// Stable User identity.
    #[must_use]
    pub const fn user_id(&self) -> &UserId {
        &self.user_id
    }
    /// Current role, retained even while disabled.
    #[must_use]
    pub const fn role(&self) -> OrganizationRole {
        self.role
    }
    /// Whether this User may authenticate and exercise authority
    /// (`!upstream_disabled()`).
    #[must_use]
    pub const fn enabled(&self) -> bool {
        !self.upstream_disabled
    }
    /// Whether the upstream identity directory suspended this Membership.
    #[must_use]
    pub const fn upstream_disabled(&self) -> bool {
        self.upstream_disabled
    }
    /// The version an administrative update must have read: the count of
    /// accepted changes to this Membership.
    #[must_use]
    pub const fn version(&self) -> Version {
        self.version
    }
    fn authenticated(&self) -> AuthenticatedUser {
        if self.enabled() {
            AuthenticatedUser::organization_member(self.user_id.clone(), self.role)
        } else {
            AuthenticatedUser::without_organization_membership(self.user_id.clone())
        }
    }
}

const MAX_DIRECTORY_CHANNEL_CHARS: usize = 64;
const MAX_DIRECTORY_REQUEST_METHOD_BYTES: usize = 32;
const MAX_CHANGED_FIELD_PATH_CHARS: usize = 128;

/// Validated non-secret metadata for an accepted Directory change to a User.
///
/// Carries the channel, optional request method, and exact changed field paths
/// without credentials or before-and-after values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryUserChange {
    channel: String,
    request_method: Option<String>,
    changed_field_paths: Vec<String>,
}

impl DirectoryUserChange {
    /// Validates `channel`, optional `request_method`, and non-empty
    /// `changed_field_paths`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] when `channel` is empty, overlong, or
    /// contains whitespace or control characters; when `request_method` is
    /// empty, overlong, or not uppercase ASCII letters; or when
    /// `changed_field_paths` is empty or contains an empty, overlong,
    /// whitespace-bearing, or control-character-bearing path.
    pub fn parse<I, S>(
        channel: &str,
        request_method: Option<&str>,
        changed_field_paths: I,
    ) -> Result<Self, Error>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let channel = crate::types::parse_opaque_id(channel, "directory channel")?;
        if channel.chars().count() > MAX_DIRECTORY_CHANNEL_CHARS {
            return Err(Error::InvalidInput(format!(
                "directory channel must be at most {MAX_DIRECTORY_CHANNEL_CHARS} characters"
            )));
        }
        let request_method = match request_method {
            Some(method) => {
                if method.is_empty()
                    || method.len() > MAX_DIRECTORY_REQUEST_METHOD_BYTES
                    || !method.bytes().all(|byte| byte.is_ascii_uppercase())
                {
                    return Err(Error::InvalidInput(
                        "directory request method must be non-empty uppercase ASCII letters".into(),
                    ));
                }
                Some(method.to_owned())
            }
            None => None,
        };
        let mut paths = Vec::new();
        for path in changed_field_paths {
            let parsed = crate::types::parse_opaque_id(path.as_ref(), "changed field path")?;
            if parsed.chars().count() > MAX_CHANGED_FIELD_PATH_CHARS {
                return Err(Error::InvalidInput(format!(
                    "changed field path must be at most {MAX_CHANGED_FIELD_PATH_CHARS} characters"
                )));
            }
            paths.push(parsed);
        }
        if paths.is_empty() {
            return Err(Error::InvalidInput(
                "directory user change must name at least one changed field path".into(),
            ));
        }
        Ok(Self {
            channel,
            request_method,
            changed_field_paths: paths,
        })
    }

    /// Channel through which the Directory change arrived.
    #[must_use]
    pub fn channel(&self) -> &str {
        &self.channel
    }

    /// Optional request method that carried the Directory change.
    #[must_use]
    pub fn request_method(&self) -> Option<&str> {
        self.request_method.as_deref()
    }

    /// Exact changed field paths, never their values.
    #[must_use]
    pub fn changed_field_paths(&self) -> &[String] {
        &self.changed_field_paths
    }
}

/// Accepted Organization change, without before/after values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrganizationLifecycleAction {
    /// First eligible login provisions Membership.
    Created,
    /// An Owner changes the Organization role.
    RoleUpdated,
    /// A change to whether a User is enabled.
    StateUpdated,
    /// Membership and its current private work were removed.
    Removed,
    /// An Owner changes the User's email.
    EmailUpdated,
    /// A Directory changed a User's identifiers, profile, or retained attributes.
    DirectoryUserChanged(DirectoryUserChange),
}
impl OrganizationLifecycleAction {
    /// Stable administrative action spelling.
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Created => "organization_membership.created",
            Self::RoleUpdated => "organization_membership.role_updated",
            Self::StateUpdated => "organization_membership.state_updated",
            Self::Removed => "organization_membership.removed",
            Self::EmailUpdated => "organization_membership.email_updated",
            Self::DirectoryUserChanged(_) => "directory.user_changed",
        }
    }
    /// Exact changed field paths, never their values.
    #[must_use]
    pub fn changed_field_paths(&self) -> Vec<&str> {
        match self {
            Self::Created | Self::Removed => vec!["role", "enabled"],
            Self::RoleUpdated => vec!["role"],
            Self::StateUpdated => vec!["enabled"],
            Self::EmailUpdated => vec!["email"],
            Self::DirectoryUserChanged(change) => change
                .changed_field_paths()
                .iter()
                .map(String::as_str)
                .collect(),
        }
    }
    /// Channel through which a Directory change arrived, when applicable.
    #[must_use]
    pub fn channel(&self) -> Option<&str> {
        match self {
            Self::DirectoryUserChanged(change) => Some(change.channel()),
            Self::Created
            | Self::RoleUpdated
            | Self::StateUpdated
            | Self::Removed
            | Self::EmailUpdated => None,
        }
    }
    /// Optional request method that carried a Directory change, when applicable.
    #[must_use]
    pub fn request_method(&self) -> Option<&str> {
        match self {
            Self::DirectoryUserChanged(change) => change.request_method(),
            Self::Created
            | Self::RoleUpdated
            | Self::StateUpdated
            | Self::Removed
            | Self::EmailUpdated => None,
        }
    }
}

/// What [`OrganizationModule::designate_owner_in_transaction`] changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerDesignationChange {
    /// Provisioned a new Membership or rejoined a removed one as Owner.
    Created,
    /// Promoted an existing Membership to Owner and/or cleared `upstream_disabled`.
    Updated,
    /// The Membership already held `role = Owner` with `upstream_disabled = false`.
    Unchanged,
}

/// Result of [`OrganizationModule::set_upstream_disabled_in_transaction`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpstreamSyncState {
    /// Resulting authority revision on the row.
    pub version: Version,
    /// Effective enabled state (`false` when removed or suspended upstream).
    pub enabled: bool,
    /// Whether `upstream_disabled` changed on the row.
    pub changed: bool,
}

/// Safe immutable evidence of one accepted Organization Membership or Directory
/// User change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationLifecycleEvent {
    /// Stable event identity.
    pub id: uuid::Uuid,
    /// Accountable User or internal Coral actor (`coral:lifecycle`), never credential material.
    pub actor_user_id: UserId,
    /// Changed Membership's or User's stable identity.
    pub target_user_id: UserId,
    /// Action and changed field paths; contains no changed field values.
    pub action: OrganizationLifecycleAction,
    /// Only accepted changes produce evidence.
    pub outcome: crate::LifecycleOutcome,
    /// Event time, not a concurrency control.
    pub occurred_at: UnixNanos,
    /// Safe trace correlation.
    pub trace_id: crate::TraceId,
}

/// State of a User's Organization Membership, read while holding its row
/// exclusively in the caller's transaction via
/// [`OrganizationModule::hold_membership_state_in_transaction`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrganizationMembershipState {
    /// The User holds a current (`removed = 0`) Organization Membership.
    Current(OrganizationMembership),
    /// The User's Organization Membership was removed (`removed = 1`).
    Removed {
        /// Whether the upstream directory suspended the User.
        upstream_disabled: bool,
    },
    /// No Organization Membership record exists for the User.
    Absent,
}

/// Whether a Directory provisioning mode is configured in this deployment.
///
/// While [`Self::Configured`], the Directory alone controls the profile of each
/// User holding a Directory identifier (`directory_user_name` or
/// `directory_external_id`) and prevents Organization Owners from removing such
/// Users until they are suspended (`upstream_disabled = true`). Only an
/// explicit switch-off ([`Self::Unconfigured`]) restores ordinary profile and
/// removal rules even when retained Directory identifiers remain (ADR 0049).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DirectoryProvisioning {
    /// No Directory provisioning mode is configured.
    #[default]
    Unconfigured,
    /// A Directory provisioning mode is configured.
    Configured,
}

/// Organization authority owner, independent of authentication protocols.
#[derive(Clone)]
pub struct OrganizationModule {
    pub(crate) database: Arc<Database>,
    directory_provisioning: DirectoryProvisioning,
}
impl OrganizationModule {
    /// Composes authority over the domain database, defaulting to
    /// [`DirectoryProvisioning::Unconfigured`].
    #[must_use]
    pub const fn new(database: Arc<Database>) -> Self {
        Self {
            database,
            directory_provisioning: DirectoryProvisioning::Unconfigured,
        }
    }

    /// Configures whether a Directory provisioning mode is active for profile
    /// and lifecycle checks performed through this Module.
    #[must_use]
    pub const fn with_directory_provisioning(
        mut self,
        directory_provisioning: DirectoryProvisioning,
    ) -> Self {
        self.directory_provisioning = directory_provisioning;
        self
    }

    /// Whether a Directory provisioning mode is configured on this Module.
    #[must_use]
    pub const fn directory_provisioning(&self) -> DirectoryProvisioning {
        self.directory_provisioning
    }

    /// Provisions initial or rejoined Membership without changing current Membership.
    ///
    /// This host-only seam is not a self-service role setter. The Adapter must
    /// select Member unless this exact verified identity is the configured
    /// bootstrap Owner. A repeated login cannot promote or re-enable a User,
    /// and a removed User who is also suspended (`removed = 1` and
    /// `upstream_disabled = 1`) cannot return by signing in (ADR 0049).
    /// # Errors
    /// Returns [`Error::PermissionDenied`] (`OrganizationMembershipRequired`)
    /// when a removed User is suspended or the actor carries no initial role,
    /// or an invalid input or persistence failure.
    pub async fn provision_login(
        &self,
        context: &ChangeContext,
    ) -> Result<OrganizationMembership, Error> {
        let mut tx = self.database.begin().await?;
        let membership = Self::provision_login_in_transaction(&mut tx, context).await?;
        tx.commit().await?;
        Ok(membership)
    }

    /// Joins login-directory provisioning so identity and Membership commit atomically.
    /// The caller supplies verified identity and the host-selected initial role.
    /// Refuses return with [`Error::PermissionDenied`]
    /// (`OrganizationMembershipRequired`) when the User's Membership is both
    /// removed and suspended, keeping `removed = 1` (ADR 0049).
    /// # Errors
    /// Returns refusal, invalid input, or persistence failure; never commits independently.
    pub async fn provision_login_in_transaction(
        tx: &mut Transaction<'_>,
        context: &ChangeContext,
    ) -> Result<OrganizationMembership, Error> {
        repository::hold_administration(tx).await?;
        let role = context
            .actor()
            .organization_role()
            .ok_or(Error::PermissionDenied(
                crate::Denial::OrganizationMembershipRequired,
            ))?;
        let user_id = context.actor().user_id();
        let mut created = repository::insert_membership_if_absent(tx, user_id, role).await?;
        if !created && let Some(removed) = repository::removed_authority(tx, user_id).await? {
            if removed.upstream_disabled {
                return Err(Error::PermissionDenied(
                    crate::Denial::OrganizationMembershipRequired,
                ));
            }
            repository::rejoin_membership(tx, user_id, role, next_version(removed.revision)?.get())
                .await?;
            created = true;
        }
        if created {
            repository::record_event(
                tx,
                context,
                context.actor().user_id(),
                &OrganizationLifecycleAction::Created,
            )
            .await?;
        }
        read_membership(tx, context.actor().user_id()).await
    }

    /// Resolves an already verified User identity to current enabled authority.
    /// This does not verify credentials; authentication must happen first.
    /// # Errors
    /// Missing or disabled Users fail closed.
    pub async fn resolve_user_authority(
        &self,
        user_id: &UserId,
    ) -> Result<AuthenticatedUser, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let user = enabled_user(&mut tx, user_id).await?;
        tx.commit().await?;
        Ok(user)
    }

    /// Checks whether the Organization has at least one current Owner (enabled
    /// or disabled, never removed).
    /// # Errors
    /// Returns persistence failures.
    pub async fn has_owner(&self) -> Result<bool, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let exists = repository::has_current_owner(&mut tx).await?;
        tx.commit().await?;
        Ok(exists)
    }

    /// Checks current Organization Owner authority without granting resource visibility.
    /// # Errors
    /// Denies missing, disabled, and non-Owner Membership.
    pub async fn check_owner(&self, actor: &AuthenticatedUser) -> Result<(), Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        require_owner(&mut tx, actor).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Checks Owner inspection authority in the caller's read snapshot.
    /// # Errors
    /// Denies missing, disabled, and non-Owner Membership; never writes or commits.
    pub async fn check_owner_inspection_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        actor: &AuthenticatedUser,
    ) -> Result<(), Error> {
        require_owner(tx, actor).await
    }

    /// Checks current enabled Organization Membership of any role in the
    /// caller's read snapshot and returns that role, so a domain Module can bound
    /// Member visibility without granting Owner authority.
    /// # Errors
    /// Denies missing and disabled Membership; never writes or commits.
    pub async fn check_inspection_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        actor: &AuthenticatedUser,
    ) -> Result<OrganizationRole, Error> {
        current_user(tx, actor.user_id())
            .await?
            .organization_role()
            .ok_or(Error::PermissionDenied(
                crate::Denial::OrganizationMembershipRequired,
            ))
    }

    /// Holds current enabled Organization Membership of any role through the
    /// caller's commit, so removal and disablement wait for the decision.
    /// # Errors
    /// Denies missing and disabled Membership; never commits independently.
    pub async fn hold_member_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        user_id: &UserId,
    ) -> Result<AuthenticatedUser, Error> {
        let current = hold_user(tx, user_id).await?;
        if current.organization_role().is_none() {
            return Err(Error::PermissionDenied(
                crate::Denial::OrganizationMembershipRequired,
            ));
        }
        Ok(current)
    }

    /// Holds the current Organization Membership of `user_id`, enabled or
    /// disabled, through the caller's commit, so a removal waits for the
    /// caller's write about that User.
    /// # Errors
    /// Denies a removed or missing Membership; never commits independently.
    pub async fn hold_current_membership_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
    ) -> Result<(), Error> {
        hold_user(tx, user_id).await.map(|_held| ())
    }

    /// Holds `user_id`'s Organization Membership record (current or removed)
    /// exclusively through the caller's commit and reports its state.
    ///
    /// The caller must hold [`Self::hold_profile_updates_in_transaction`]
    /// before taking User row holds when combining with Organization
    /// administration or sign-in provisioning; never commits independently.
    ///
    /// # Errors
    ///
    /// Returns persistence or corrupt-data failures.
    pub async fn hold_membership_state_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
    ) -> Result<OrganizationMembershipState, Error> {
        Ok(match repository::hold_authority(tx, user_id).await? {
            Some(repository::HeldAuthority::Current(membership)) => {
                OrganizationMembershipState::Current(membership)
            }
            Some(repository::HeldAuthority::Removed {
                upstream_disabled, ..
            }) => OrganizationMembershipState::Removed { upstream_disabled },
            None => OrganizationMembershipState::Absent,
        })
    }

    /// Creates a fresh `Member` Organization Membership for a new Directory
    /// User or re-adds an Owner-removed (`removed = 1`) User onto their
    /// preserved `user_id` as a fresh `Member` (`removed = 0`,
    /// `upstream_disabled = !active`), bumping `revision` on re-add and
    /// recording an `organization_membership.created` lifecycle event
    /// attributed to Coral's internal lifecycle actor (`coral:lifecycle`).
    ///
    /// The caller must hold [`Self::hold_profile_updates_in_transaction`]
    /// first; never commits independently.
    ///
    /// # Errors
    ///
    /// Returns [`Error::MembershipAlreadyExists`] when `user_id` already holds
    /// a current (`removed = 0`) Organization Membership,
    /// [`Error::OrganizationAuthorityConflict`] when the authority row changes
    /// concurrently, or a persistence or corrupt-data failure.
    pub async fn create_or_readd_directory_member_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
        active: bool,
        occurred_at: UnixNanos,
        trace_id: &TraceId,
    ) -> Result<OrganizationMembership, Error> {
        let upstream_disabled = !active;
        let context = upstream_lifecycle_context(occurred_at, trace_id.clone());
        match repository::hold_authority(tx, user_id).await? {
            None => {
                if !repository::insert_membership_with_state_if_absent(
                    tx,
                    user_id,
                    OrganizationRole::Member,
                    upstream_disabled,
                )
                .await?
                {
                    return Err(Error::OrganizationAuthorityConflict);
                }
            }
            Some(repository::HeldAuthority::Removed { revision, .. }) => {
                let next = next_version(revision)?;
                repository::readd_directory_member(tx, user_id, upstream_disabled, next.get())
                    .await?;
            }
            Some(repository::HeldAuthority::Current(_)) => {
                return Err(Error::MembershipAlreadyExists);
            }
        }
        repository::record_event(tx, &context, user_id, &OrganizationLifecycleAction::Created)
            .await?;
        read_membership(tx, user_id).await
    }

    /// Authorizes `actor` as a current enabled Organization Owner and holds
    /// `target`'s current Organization Membership (enabled or disabled)
    /// through the caller's commit.
    /// # Errors
    /// Denies a caller who is not a current enabled Owner with
    /// [`Error::PermissionDenied`] before inspecting `target`, and refuses an
    /// unknown or removed `target` with [`Error::OrganizationMembershipNotFound`].
    pub async fn hold_owner_target_in_transaction(
        tx: &mut Transaction<'_>,
        actor: &AuthenticatedUser,
        target: &UserId,
    ) -> Result<(), Error> {
        hold_owner_target(tx, actor, target).await?;
        Ok(())
    }

    /// Holds the Organization administration guard and the current Organization
    /// Membership of the sole current member whose normalized profile email
    /// matches `email`, when that member is an Organization Owner, returning
    /// that held Membership (enabled or disabled).
    ///
    /// Used by host-side Owner recovery (`coral recover-owner`) so the caller
    /// issues a Credential Link in the same transaction while the Owner's
    /// Membership is held. Refuses when an Owner shares `email` with any other
    /// current member, matching Built-in Sign-in's unique-email check.
    ///
    /// # Errors
    ///
    /// Returns [`Error::OrganizationMembershipNotFound`] when no current
    /// Organization Owner holds `email`, [`Error::AmbiguousEmail`] when an
    /// Organization Owner shares `email` with another current member, or a
    /// persistence or corrupt-data failure; never commits independently.
    pub async fn hold_owner_by_email_in_transaction(
        tx: &mut Transaction<'_>,
        email: &str,
    ) -> Result<OrganizationMembership, Error> {
        repository::hold_administration(tx).await?;
        let candidates = Self::current_members_by_email_in_transaction(tx, email).await?;
        let mut memberships = Vec::new();
        for (user_id, _email_verified) in candidates {
            if let Some(membership) = repository::hold_membership(tx, &user_id).await? {
                memberships.push(membership);
            }
        }
        let has_owner = memberships
            .iter()
            .any(|membership| membership.role() == OrganizationRole::Owner);
        if !has_owner {
            return Err(Error::OrganizationMembershipNotFound);
        }
        match memberships.len() {
            1 => Ok(memberships.remove(0)),
            _ => Err(Error::AmbiguousEmail),
        }
    }

    /// Holds current Owner authority through the caller's administrative commit.
    /// # Errors
    /// Denies missing, disabled, and non-Owner Membership; never commits independently.
    pub async fn check_owner_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        actor: &AuthenticatedUser,
    ) -> Result<(), Error> {
        let current = hold_user(tx, actor.user_id()).await?;
        require_owner_role(&current)
    }

    /// Changes the role of the Organization Membership that the caller read
    /// at `if_match`, under current Organization Owner authority, returning
    /// the updated Membership and safe profile from the same transaction.
    /// # Errors
    /// Denies a Membership that changed since with
    /// [`Error::OrganizationAuthorityConflict`], absent authority, and loss of
    /// the last enabled Owner.
    pub async fn set_role(
        &self,
        context: &ChangeContext,
        user_id: &UserId,
        if_match: &IfMatch,
        role: OrganizationRole,
    ) -> Result<(OrganizationMembership, crate::UserProfile), Error> {
        let mut tx = self.database.begin().await?;
        let updated =
            Self::set_role_in_transaction(&mut tx, context, user_id, if_match, role).await?;
        tx.commit().await?;
        Ok(updated)
    }

    /// Changes the role of the Organization Membership that the caller read
    /// at `if_match`, under current Organization Owner authority, inside the
    /// caller's transaction, returning the updated Membership and safe profile
    /// from the same transaction.
    /// # Errors
    /// Denies a Membership that changed since with
    /// [`Error::OrganizationAuthorityConflict`], absent authority, and loss of
    /// the last enabled Owner; never commits independently.
    pub async fn set_role_in_transaction(
        tx: &mut Transaction<'_>,
        context: &ChangeContext,
        user_id: &UserId,
        if_match: &IfMatch,
        role: OrganizationRole,
    ) -> Result<(OrganizationMembership, crate::UserProfile), Error> {
        let mut membership = hold_owner_target(tx, context.actor(), user_id).await?;
        if !if_match.admits(membership.version) {
            return Err(Error::OrganizationAuthorityConflict);
        }
        if membership.role == role {
            let profile = crate::profile::read_profile(tx, user_id).await?;
            return Ok((membership, profile));
        }
        if membership.enabled()
            && membership.role == OrganizationRole::Owner
            && role != OrganizationRole::Owner
        {
            let count = repository::enabled_owner_count(tx).await?;
            if count <= 1 {
                return Err(Error::LastOrganizationOwner);
            }
        }
        // The User is held, so the row is at the version just read.
        let next_version = next_version(membership.version)?;
        repository::update_membership(tx, user_id, role, next_version.get()).await?;
        repository::record_event(
            tx,
            context,
            user_id,
            &OrganizationLifecycleAction::RoleUpdated,
        )
        .await?;
        let profile = crate::profile::read_profile(tx, user_id).await?;
        membership.role = role;
        membership.version = next_version;
        Ok((membership, profile))
    }

    /// Change context attributing an inbound directory-lifecycle write to Coral's
    /// internal lifecycle actor (`coral:lifecycle`). It holds no Organization
    /// role, so it authorizes no human administration method.
    #[must_use]
    pub fn upstream_lifecycle_context(occurred_at: UnixNanos, trace_id: TraceId) -> ChangeContext {
        upstream_lifecycle_context(occurred_at, trace_id)
    }

    /// Records an immutable Administrative Lifecycle Event for an accepted
    /// Directory change to `target_user_id` inside the caller's transaction,
    /// attributed to Coral's internal lifecycle actor (`coral:lifecycle`).
    ///
    /// The caller must hold [`Self::hold_profile_updates_in_transaction`] and
    /// commit or roll back the transaction atomically with the underlying User
    /// change.
    ///
    /// # Errors
    ///
    /// Returns persistence or field-encoding failures; never commits independently.
    pub async fn record_directory_user_changed_in_transaction(
        tx: &mut Transaction<'_>,
        target_user_id: &UserId,
        change: &DirectoryUserChange,
        occurred_at: UnixNanos,
        trace_id: &TraceId,
    ) -> Result<(), Error> {
        let context = upstream_lifecycle_context(occurred_at, trace_id.clone());
        let action = OrganizationLifecycleAction::DirectoryUserChanged(change.clone());
        repository::record_event(tx, &context, target_user_id, &action).await
    }

    /// Records whether the upstream identity directory has suspended `user_id`,
    /// without altering Reef removal state.
    ///
    /// Updating a removed (`removed = 1`) row keeps `upstream_disabled` current
    /// so a later [`Self::provision_login`] rejoin neither inherits a stale
    /// upstream suspension nor bypasses an upstream suspension recorded after
    /// Reef removal.
    ///
    /// The caller must hold [`Self::hold_profile_updates_in_transaction`] before
    /// reading or holding User rows. Unlike [`Self::set_role`], upstream
    /// suspension may suspend the last enabled Organization Owner.
    ///
    /// # Errors
    ///
    /// Returns [`Error::OrganizationMembershipNotFound`] when `user_id` has no
    /// Organization authority row, or a persistence/corruption failure.
    pub async fn set_upstream_disabled_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
        upstream_disabled: bool,
        occurred_at: UnixNanos,
        trace_id: &TraceId,
    ) -> Result<UpstreamSyncState, Error> {
        let (revision, current_upstream_disabled, is_current) =
            match repository::hold_authority(tx, user_id).await? {
                Some(repository::HeldAuthority::Current(membership)) => {
                    (membership.version, membership.upstream_disabled, true)
                }
                Some(repository::HeldAuthority::Removed {
                    revision,
                    upstream_disabled: current,
                }) => (revision, current, false),
                None => return Err(Error::OrganizationMembershipNotFound),
            };
        let enabled = is_current && !upstream_disabled;
        if current_upstream_disabled == upstream_disabled {
            return Ok(UpstreamSyncState {
                version: revision,
                enabled,
                changed: false,
            });
        }
        let next = next_version(revision)?;
        repository::update_upstream_disabled(tx, user_id, upstream_disabled, next.get()).await?;
        let context = upstream_lifecycle_context(occurred_at, trace_id.clone());
        repository::record_event(
            tx,
            &context,
            user_id,
            &OrganizationLifecycleAction::StateUpdated,
        )
        .await?;
        Ok(UpstreamSyncState {
            version: next,
            enabled,
            changed: true,
        })
    }

    /// Ensures `user_id` holds an Organization Membership with `role = Owner`
    /// and `upstream_disabled = false`.
    ///
    /// A new Membership starts enabled (`upstream_disabled = false`). The
    /// caller must hold [`Self::hold_profile_updates_in_transaction`] before
    /// reading or holding User rows.
    ///
    /// # Errors
    ///
    /// Returns a persistence or corrupt-data failure.
    pub async fn designate_owner_in_transaction(
        tx: &mut Transaction<'_>,
        user_id: &UserId,
        occurred_at: UnixNanos,
        trace_id: &TraceId,
    ) -> Result<(OrganizationMembership, OwnerDesignationChange), Error> {
        let context = upstream_lifecycle_context(occurred_at, trace_id.clone());
        if repository::insert_membership_if_absent(tx, user_id, OrganizationRole::Owner).await? {
            repository::record_event(tx, &context, user_id, &OrganizationLifecycleAction::Created)
                .await?;
            let membership = read_membership(tx, user_id).await?;
            return Ok((membership, OwnerDesignationChange::Created));
        }
        match repository::hold_authority(tx, user_id).await? {
            Some(repository::HeldAuthority::Removed { revision, .. }) => {
                let next = next_version(revision)?;
                repository::rejoin_owner_membership(tx, user_id, next.get()).await?;
                repository::record_event(
                    tx,
                    &context,
                    user_id,
                    &OrganizationLifecycleAction::Created,
                )
                .await?;
                let membership = read_membership(tx, user_id).await?;
                Ok((membership, OwnerDesignationChange::Created))
            }
            Some(repository::HeldAuthority::Current(mut membership)) => {
                if membership.role == OrganizationRole::Owner && !membership.upstream_disabled {
                    return Ok((membership, OwnerDesignationChange::Unchanged));
                }
                let role_changed = membership.role != OrganizationRole::Owner;
                let state_changed = membership.upstream_disabled;
                let next = next_version(membership.version)?;
                repository::designate_owner_membership(tx, user_id, next.get()).await?;
                if role_changed {
                    repository::record_event(
                        tx,
                        &context,
                        user_id,
                        &OrganizationLifecycleAction::RoleUpdated,
                    )
                    .await?;
                }
                if state_changed {
                    repository::record_event(
                        tx,
                        &context,
                        user_id,
                        &OrganizationLifecycleAction::StateUpdated,
                    )
                    .await?;
                }
                membership.role = OrganizationRole::Owner;
                membership.upstream_disabled = false;
                membership.version = next;
                Ok((membership, OwnerDesignationChange::Updated))
            }
            None => Err(Error::CorruptData(
                "Organization Membership row vanished after conflict".into(),
            )),
        }
    }

    /// Inspects the requesting User's current Membership and own safe profile.
    /// This does not read the Organization directory or grant management authority.
    /// # Errors
    /// Denies absent or disabled Membership and persistence failures.
    pub async fn inspect_current_membership(
        &self,
        actor: &AuthenticatedUser,
    ) -> Result<(OrganizationMembership, crate::UserProfile), Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let current = Self::inspect_current_membership_in_transaction(&mut tx, actor).await?;
        tx.commit().await?;
        Ok(current)
    }

    /// Inspects the requesting User's current enabled Membership and own safe
    /// profile inside the caller's read snapshot without reading the
    /// Organization directory.
    /// # Errors
    /// Denies absent or disabled Membership and persistence failures; never
    /// writes or commits.
    pub async fn inspect_current_membership_in_transaction(
        tx: &mut Transaction<'_>,
        actor: &AuthenticatedUser,
    ) -> Result<(OrganizationMembership, crate::UserProfile), Error> {
        let membership = read_membership(tx, actor.user_id()).await?;
        if !membership.enabled() {
            return Err(Error::PermissionDenied(
                crate::Denial::OrganizationMembershipRequired,
            ));
        }
        let profile = crate::profile::read_profile(tx, actor.user_id()).await?;
        Ok((membership, profile))
    }

    /// Counts current enabled Organization Owners inside the caller's
    /// transaction.
    /// # Errors
    /// Returns persistence or corrupt-data failures; never writes or commits.
    pub async fn enabled_owner_count_in_transaction(
        tx: &mut Transaction<'_>,
    ) -> Result<i64, Error> {
        repository::enabled_owner_count(tx).await
    }

    /// Reads one forward page of current Membership and safe profile evidence
    /// inside the caller's read snapshot, ordered by User in byte order.
    /// Disabled Memberships remain visible; removed Memberships do not.
    /// # Errors
    /// Rejects oversized page requests, or denies absent, disabled, or
    /// non-Owner authority before reading the directory; never writes or commits.
    pub async fn list_memberships_page_in_transaction(
        tx: &mut Transaction<'_>,
        actor: &AuthenticatedUser,
        request: &coral_db::PageRequest<UserId>,
    ) -> Result<coral_db::Page<(OrganizationMembership, crate::UserProfile), UserId>, Error> {
        crate::management::require_page_size(request.size)?;
        require_owner(tx, actor).await?;
        let page = repository::current_memberships_page(tx, request).await?;
        let items = Self::hydrate_memberships_in_transaction(tx, page.items).await?;
        Ok(coral_db::Page {
            items,
            next_after: page.next_after,
        })
    }

    /// Authorizes an Organization Owner directory read inside the caller's read
    /// snapshot and validates the requested page size before any directory query runs.
    ///
    /// # Errors
    ///
    /// Rejects oversized page requests, or denies absent, disabled, or non-Owner authority.
    pub async fn require_owner_directory_page_in_transaction(
        tx: &mut Transaction<'_>,
        actor: &AuthenticatedUser,
        size: coral_db::PageSize,
    ) -> Result<(), Error> {
        crate::management::require_page_size(size)?;
        require_owner(tx, actor).await
    }

    /// Reads the safe profile evidence for a page of current Organization
    /// Memberships inside an already Owner-authorized read snapshot.
    ///
    /// # Errors
    ///
    /// Returns persistence or corrupt-data failures.
    pub async fn hydrate_memberships_in_transaction(
        tx: &mut Transaction<'_>,
        memberships: Vec<OrganizationMembership>,
    ) -> Result<Vec<(OrganizationMembership, crate::UserProfile)>, Error> {
        let users: Vec<&UserId> = memberships
            .iter()
            .map(OrganizationMembership::user_id)
            .collect();
        let profiles = crate::profile::read_profiles_for_users(tx, &users).await?;
        Ok(memberships
            .into_iter()
            .map(|membership| {
                let profile = profiles.of(membership.user_id());
                (membership, profile)
            })
            .collect())
    }

    /// Reads the latest `organization_lifecycle_events.occurred_at_unix_nanos`
    /// for each User among `users` that has at least one event, in one
    /// statement inside `tx`.
    ///
    /// # Errors
    ///
    /// Returns persistence or corrupt-data failures.
    pub async fn latest_lifecycle_event_times_in_transaction(
        tx: &mut Transaction<'_>,
        users: &[&UserId],
    ) -> Result<std::collections::HashMap<UserId, UnixNanos>, Error> {
        repository::latest_lifecycle_event_times(tx, users).await
    }

    /// Lists safe Organization administration evidence for a current Owner.
    /// # Errors
    /// Denies absent/disabled/non-Owner authority or persistence failures.
    pub async fn list_lifecycle_events(
        &self,
        actor: &AuthenticatedUser,
    ) -> Result<Vec<OrganizationLifecycleEvent>, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        require_owner(&mut tx, actor).await?;
        let events = repository::list_lifecycle_events(&mut tx).await?;
        tx.commit().await?;
        Ok(events)
    }
}

/// The version an accepted change leaves an Organization Membership at.
fn next_version(version: Version) -> Result<Version, Error> {
    version
        .next()
        .ok_or_else(|| Error::CorruptData("Organization authority revision overflowed".into()))
}

async fn require_owner(tx: &mut Transaction<'_>, actor: &AuthenticatedUser) -> Result<(), Error> {
    require_owner_role(&current_user(tx, actor.user_id()).await?)
}

fn require_owner_role(actor: &AuthenticatedUser) -> Result<(), Error> {
    if actor.organization_role() != Some(OrganizationRole::Owner) {
        return Err(Error::PermissionDenied(
            crate::Denial::OrganizationOwnerRequired,
        ));
    }
    Ok(())
}

/// Read-only current authority in the caller's snapshot; no retained-role fallback.
pub(crate) async fn current_user(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<AuthenticatedUser, Error> {
    Ok(read_membership(tx, user_id).await?.authenticated())
}

/// [`current_user`], denied when the User's Organization Membership is disabled.
pub(crate) async fn enabled_user(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<AuthenticatedUser, Error> {
    let user = current_user(tx, user_id).await?;
    if user.organization_role().is_none() {
        return Err(Error::PermissionDenied(
            crate::Denial::OrganizationMembershipRequired,
        ));
    }
    Ok(user)
}

async fn read_membership(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<OrganizationMembership, Error> {
    repository::find_membership(tx, user_id)
        .await?
        .ok_or(Error::PermissionDenied(
            crate::Denial::NoOrganizationMembership,
        ))
}

/// Reads the current User holding the row changed by role/disablement
/// administration shared until commit, so that administration waits for the
/// decisions reading it.
pub(crate) async fn share_user(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<AuthenticatedUser, Error> {
    user_locked(tx, user_id, coral_db::RowLock::Shared).await
}

/// Reads the current User, holding its row as `lock` says.
pub(crate) async fn user_locked(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    lock: coral_db::RowLock,
) -> Result<AuthenticatedUser, Error> {
    repository::find_membership_locked(tx, user_id, lock)
        .await?
        .ok_or(Error::PermissionDenied(
            crate::Denial::NoOrganizationMembership,
        ))
        .map(|membership| membership.authenticated())
}

/// Holds the same row changed by role/disablement administration until
/// commit, and reads the current User from the held row.
pub(crate) async fn hold_user(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<AuthenticatedUser, Error> {
    repository::hold_membership(tx, user_id)
        .await?
        .ok_or(Error::PermissionDenied(
            crate::Denial::NoOrganizationMembership,
        ))
        .map(|membership| membership.authenticated())
}

pub(crate) async fn hold_enabled_membership(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<OrganizationMembership, Error> {
    let membership =
        repository::hold_membership(tx, user_id)
            .await?
            .ok_or(Error::PermissionDenied(
                crate::Denial::NoOrganizationMembership,
            ))?;
    if !membership.enabled() {
        return Err(Error::PermissionDenied(
            crate::Denial::OrganizationMembershipRequired,
        ));
    }
    Ok(membership)
}

/// Serializes on the Organization administration guard, requires `actor` to be
/// a current enabled Owner, holds `target`, and returns `target`'s current
/// Organization Membership.
async fn hold_owner_target(
    tx: &mut Transaction<'_>,
    actor: &AuthenticatedUser,
    target: &UserId,
) -> Result<OrganizationMembership, Error> {
    // All Organization administrators take this hold before User row holds.
    repository::hold_administration(tx).await?;
    require_owner(tx, actor).await?;
    hold_target(tx, actor, target).await?;
    read_membership(tx, target).await.map_err(absent_target)
}

/// Holds a User that a request names, and says whether there was a row to
/// hold. The caller's own missing Membership is a denial, as in
/// [`hold_user`]. Another User with no row is not reported here: the caller
/// reports the absence after the held check of its own authority, so a
/// caller whose authority lapsed learns nothing about the User it named.
///
/// A target with no row is absent for the whole request. Nothing serializes
/// a later read of that User with a change to it, unless the caller holds
/// the Organization administration guard.
pub(crate) async fn hold_target(
    tx: &mut Transaction<'_>,
    actor: &AuthenticatedUser,
    user_id: &UserId,
) -> Result<bool, Error> {
    if actor.user_id() == user_id {
        hold_user(tx, user_id).await.map(|_held| true)
    } else {
        repository::hold_user_row(tx, user_id).await
    }
}

/// Holds the caller and the User it names, in one stable order so that two
/// requests that name each other cannot deadlock. Says whether the named
/// User had a row to hold, as [`hold_target`] does.
pub(crate) async fn hold_actor_and_target(
    tx: &mut Transaction<'_>,
    actor: &AuthenticatedUser,
    target: &UserId,
) -> Result<bool, Error> {
    let mut users = vec![actor.user_id(), target];
    users.sort();
    users.dedup();
    let mut target_held = true;
    for user in users {
        let held = hold_target(tx, actor, user).await?;
        if user == target {
            target_held = held;
        }
    }
    Ok(target_held)
}

/// Requires that the User a request names has an enabled Organization
/// Membership. `held` is what [`hold_actor_and_target`] returned: with no
/// row to hold, a User created since is not held either, so the target is
/// absent for this request.
pub(crate) async fn require_enabled_target(
    tx: &mut Transaction<'_>,
    held: bool,
    target: &UserId,
) -> Result<(), Error> {
    if !held {
        return Err(Error::OrganizationMembershipNotFound);
    }
    let user = current_user(tx, target).await.map_err(absent_target)?;
    if user.organization_role().is_none() {
        return Err(Error::MemberTargetNotEnabled);
    }
    Ok(())
}

/// A User that a request names and that has no Membership is absent. That
/// is no denial of the caller.
pub(crate) fn absent_target(error: Error) -> Error {
    match error {
        Error::PermissionDenied(crate::Denial::NoOrganizationMembership) => {
            Error::OrganizationMembershipNotFound
        }
        other => other,
    }
}

pub(crate) async fn precheck_removal(
    tx: &mut Transaction<'_>,
    actor: &AuthenticatedUser,
    user: &UserId,
    if_match: &IfMatch,
    directory_provisioning: DirectoryProvisioning,
) -> Result<OrganizationMembership, Error> {
    require_owner(tx, actor).await?;
    let membership = read_membership(tx, user).await.map_err(absent_target)?;
    if !if_match.admits(membership.version) {
        return Err(Error::OrganizationAuthorityConflict);
    }
    if membership.enabled()
        && membership.role == OrganizationRole::Owner
        && repository::enabled_owner_count(tx).await? <= 1
    {
        return Err(Error::LastOrganizationOwner);
    }
    if directory_provisioning == DirectoryProvisioning::Configured
        && !membership.upstream_disabled()
        && crate::profile_repository::has_directory_identifier(tx, user).await?
    {
        return Err(Error::DirectoryManagedUserActive);
    }
    Ok(membership)
}

pub(crate) async fn prepare_removal(
    tx: &mut Transaction<'_>,
    context: &ChangeContext,
    user: &UserId,
    if_match: &IfMatch,
    transfer_to: Option<&UserId>,
    directory_provisioning: DirectoryProvisioning,
) -> Result<(), Error> {
    // The caller already holds the Organization administration guard. Check
    // authority before exposing target-dependent absence or version errors.
    require_owner(tx, context.actor()).await?;
    // The transfer target joins the ordered holds, so it cannot be disabled
    // between this check and the Owner Membership write.
    let mut users = vec![context.actor().user_id(), user];
    users.extend(transfer_to);
    users.sort();
    users.dedup();
    for held in users {
        // An unknown transfer target is reported by the caller's eligibility check.
        if Some(held) == transfer_to {
            repository::hold_user(tx, held).await?;
        } else {
            hold_target(tx, context.actor(), held).await?;
        }
    }
    precheck_removal(tx, context.actor(), user, if_match, directory_provisioning)
        .await
        .map(drop)
}

pub(crate) async fn prepare_unjoined_invitation_removal(
    tx: &mut Transaction<'_>,
    context: &ChangeContext,
    user: &UserId,
) -> Result<(), Error> {
    if context.actor().user_id() != &UserId::upstream_lifecycle() {
        return Err(Error::PermissionDenied(
            crate::Denial::OrganizationOwnerRequired,
        ));
    }
    let membership = repository::hold_membership(tx, user)
        .await?
        .ok_or(Error::OrganizationMembershipNotFound)?;
    if membership.role() == OrganizationRole::Owner {
        let other_enabled_owners =
            repository::enabled_owner_count(tx).await? - i64::from(membership.enabled());
        if other_enabled_owners < 1 {
            return Err(Error::LastOrganizationOwner);
        }
    }
    Ok(())
}

fn upstream_lifecycle_context(occurred_at: UnixNanos, trace_id: TraceId) -> ChangeContext {
    ChangeContext::new(
        AuthenticatedUser::without_organization_membership(UserId::upstream_lifecycle()),
        occurred_at,
        trace_id,
    )
}

pub(crate) async fn apply_removal(
    tx: &mut Transaction<'_>,
    context: &ChangeContext,
    user: &UserId,
) -> Result<(), Error> {
    let membership = read_membership(tx, user).await.map_err(absent_target)?;
    repository::remove_membership(tx, user, next_version(membership.version)?.get()).await?;
    repository::record_event(tx, context, user, &OrganizationLifecycleAction::Removed).await
}

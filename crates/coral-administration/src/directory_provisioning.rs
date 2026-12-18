//! Transport-neutral inbound Directory User provisioning workflow (ADR 0049).
//!
//! Creates, adopts, reads, lists/filters, updates, suspends, and re-adds
//! Directory-managed Coral Users atomically inside single transactions while
//! leaving protocol parsing, authentication, and edition gating to transport
//! Adapters.

use std::sync::Arc;

use coral_auth::{DirectoryIdentifierError, UserDirectory, credential_links, sign_in_credentials};
pub use coral_auth::{
    DirectoryIdentifierKind, DirectoryUserFilter, DirectoryUserList, DirectoryUserRecord,
    MAX_DIRECTORY_LIST_COUNT, SignInIdentifierKind,
};
use coral_db::{Database, Transaction, UnixNanos};
use coral_workspace::{
    AuthorityRefusal, DirectoryUserChange, DirectoryUserProfile, HeldOrganizationAuthority,
    OrganizationModule, TraceId, UserId,
};

use crate::Error;

const MAX_DIRECTORY_IDENTIFIER_CHARS: usize = 512;

/// Configured cross-channel identifier mapping used when adopting an existing
/// Identity Provider User on Directory creation (ADR 0049).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DirectoryLinkMapping {
    /// Directory identifier attribute compared against the active sign-in
    /// identifier.
    pub directory_kind: DirectoryIdentifierKind,
    /// Active Identity Provider sign-in identifier kind (`Subject` or `NameId`).
    pub sign_in_kind: SignInIdentifierKind,
}

/// Non-secret metadata carried by an inbound Directory provisioning request for
/// Administrative Lifecycle Events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectoryRequestContext<'a> {
    /// Channel through which the Directory change arrived (never names an
    /// enterprise-only protocol inside core).
    pub channel: &'a str,
    /// Optional uppercase request method (e.g. `"POST"`, `"PUT"`, `"PATCH"`,
    /// `"DELETE"`).
    pub request_method: Option<&'a str>,
    /// Instant at which the operation occurred.
    pub occurred_at: UnixNanos,
    /// Safe trace correlation.
    pub trace_id: &'a TraceId,
}

/// Directory-supplied attributes for creating or replacing a User.
///
/// Intentionally not `Debug`: raw profile attributes must not enter logs.
#[derive(Clone, Copy)]
pub struct DirectoryUserInput<'a> {
    /// Required non-empty Directory `userName` (case-insensitively unique,
    /// stored with exact bytes).
    pub user_name: &'a str,
    /// Optional non-empty Directory `externalId` (byte-exact unique).
    pub external_id: Option<&'a str>,
    /// Optional display name; falls back to joining non-empty `given_name` and
    /// `family_name` with one space.
    pub display_name: Option<&'a str>,
    /// Optional structured given name.
    pub given_name: Option<&'a str>,
    /// Optional structured family name.
    pub family_name: Option<&'a str>,
    /// Required valid primary email address (unique across current Members).
    pub email: Option<&'a str>,
    /// Whether the User is active (`!upstream_disabled`).
    pub active: bool,
}

/// Owned target state produced inside [`DirectoryProvisioningWorkflow::update_user_with`].
///
/// Intentionally not `Debug`: raw profile attributes must not enter logs.
#[derive(Clone, PartialEq, Eq)]
pub struct DirectoryUserUpdate {
    /// Required non-empty Directory `userName`.
    pub user_name: String,
    /// Optional Directory `externalId` (`None` clears any stored value).
    pub external_id: Option<String>,
    /// Optional display name (`None` falls back to `given_name`/`family_name`).
    pub display_name: Option<String>,
    /// Optional structured given name (`None` clears any stored value).
    pub given_name: Option<String>,
    /// Optional structured family name (`None` clears any stored value).
    pub family_name: Option<String>,
    /// Required primary email address.
    pub email: Option<String>,
    /// Whether the User is active (`!upstream_disabled`).
    pub active: bool,
}

impl DirectoryUserUpdate {
    /// Clones a current [`DirectoryUserRecord`] into a mutable update target.
    #[must_use]
    pub fn from_record(record: &DirectoryUserRecord) -> Self {
        Self {
            user_name: record.user_name.clone(),
            external_id: record.external_id.clone(),
            display_name: record.display_name.clone(),
            given_name: record.given_name.clone(),
            family_name: record.family_name.clone(),
            email: record.email.clone(),
            active: record.active,
        }
    }

    /// Converts borrowed [`DirectoryUserInput`] into an owned update target.
    #[must_use]
    pub fn from_input(input: DirectoryUserInput<'_>) -> Self {
        Self {
            user_name: input.user_name.to_owned(),
            external_id: input.external_id.map(str::to_owned),
            display_name: input.display_name.map(str::to_owned),
            given_name: input.given_name.map(str::to_owned),
            family_name: input.family_name.map(str::to_owned),
            email: input.email.map(str::to_owned),
            active: input.active,
        }
    }
}

/// Tri-state patch for an optional Directory User attribute.
///
/// Intentionally not `Debug`: raw profile attributes must not enter logs.
#[derive(Clone, Default, PartialEq, Eq)]
pub enum OptionalFieldPatch {
    /// Leave the stored value unchanged.
    #[default]
    Unchanged,
    /// Set or replace the stored value.
    Set(String),
    /// Clear the stored value (`None`).
    Clear,
}

/// Partial update applied atomically by [`DirectoryProvisioningWorkflow::patch_user`].
///
/// Intentionally not `Debug`: raw profile attributes must not enter logs.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct DirectoryUserPatch {
    /// Replacement `userName`, when present.
    pub user_name: Option<String>,
    /// Change to optional `externalId`.
    pub external_id: OptionalFieldPatch,
    /// Change to optional `displayName`.
    pub display_name: OptionalFieldPatch,
    /// Change to optional structured `givenName`.
    pub given_name: OptionalFieldPatch,
    /// Change to optional structured `familyName`.
    pub family_name: OptionalFieldPatch,
    /// Replacement primary email, when present.
    pub email: Option<String>,
    /// Replacement active flag (`!upstream_disabled`), when present.
    pub active: Option<bool>,
}

impl DirectoryUserPatch {
    /// Applies this partial patch onto `current`, recomputing a derived display
    /// name when `given_name` or `family_name` changed without an explicit
    /// `display_name` override.
    #[must_use]
    pub fn apply(&self, current: &DirectoryUserRecord) -> DirectoryUserUpdate {
        let given_name = apply_optional_patch(current.given_name.as_deref(), &self.given_name);
        let family_name = apply_optional_patch(current.family_name.as_deref(), &self.family_name);
        let structured_changed =
            given_name != current.given_name || family_name != current.family_name;
        let display_name = match &self.display_name {
            OptionalFieldPatch::Set(value) => Some(value.clone()),
            OptionalFieldPatch::Clear => None,
            OptionalFieldPatch::Unchanged => {
                let derived_current = compose_structured_name(
                    current.given_name.as_deref(),
                    current.family_name.as_deref(),
                );
                if structured_changed && current.display_name == derived_current {
                    None
                } else {
                    current.display_name.clone()
                }
            }
        };
        DirectoryUserUpdate {
            user_name: self
                .user_name
                .clone()
                .unwrap_or_else(|| current.user_name.clone()),
            external_id: apply_optional_patch(current.external_id.as_deref(), &self.external_id),
            display_name,
            given_name,
            family_name,
            email: self.email.clone().or_else(|| current.email.clone()),
            active: self.active.unwrap_or(current.active),
        }
    }
}

/// Failure of an inbound Directory provisioning operation.
#[derive(Debug, thiserror::Error)]
pub enum DirectoryProvisioningError {
    /// Caller-supplied attribute failed domain validation.
    #[error("invalid Directory user input: {0}")]
    InvalidInput(String),
    /// Target User does not exist, holds no Directory identifier, or was
    /// removed by an Organization Owner (`removed = 1`).
    #[error("Directory user was not found")]
    NotFound,
    /// Identifier, primary-email, or cross-channel sign-in adoption conflict.
    #[error("Directory user conflict: {0}")]
    Conflict(&'static str),
    /// Underlying administration, Workspace, Auth, or persistence failure.
    #[error(transparent)]
    Administration(#[from] Error),
}

impl DirectoryProvisioningError {
    /// The database error behind this failure, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Administration(error) => error.database_error(),
            Self::InvalidInput(_) | Self::NotFound | Self::Conflict(_) => None,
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
            Self::InvalidInput(_) | Self::NotFound | Self::Conflict(_) => Err(self),
        }
    }

    /// The Workspace refusal this error wraps, if any.
    #[must_use]
    pub const fn workspace_refusal(&self) -> Option<AuthorityRefusal> {
        match self {
            Self::Administration(error) => error.workspace_refusal(),
            Self::InvalidInput(_) | Self::NotFound | Self::Conflict(_) => None,
        }
    }
}

impl From<coral_db::Error> for DirectoryProvisioningError {
    fn from(error: coral_db::Error) -> Self {
        Self::Administration(Error::Database(error))
    }
}

impl From<coral_workspace::Error> for DirectoryProvisioningError {
    fn from(error: coral_workspace::Error) -> Self {
        Self::Administration(Error::Workspace(error))
    }
}

impl From<coral_auth::Error> for DirectoryProvisioningError {
    fn from(error: coral_auth::Error) -> Self {
        Self::Administration(Error::Auth(error))
    }
}

/// Atomic inbound Directory User provisioning workflow.
#[derive(Clone)]
pub struct DirectoryProvisioningWorkflow {
    database: Arc<Database>,
    link_mapping: Option<DirectoryLinkMapping>,
}

impl DirectoryProvisioningWorkflow {
    /// Composes the workflow over `database`, defaulting to no cross-channel
    /// sign-in adoption (Built-in Sign-in mode).
    #[must_use]
    pub const fn new(database: Arc<Database>) -> Self {
        Self {
            database,
            link_mapping: None,
        }
    }

    /// Configures cross-channel sign-in adoption for Identity Provider
    /// deployments (`None` disables adoption, as under Built-in Sign-in).
    #[must_use]
    pub const fn with_link_mapping(mut self, link_mapping: Option<DirectoryLinkMapping>) -> Self {
        self.link_mapping = link_mapping;
        self
    }

    /// Creates a new Directory-managed Member, adopts an unambiguous existing
    /// Identity Provider User when configured, or re-adds an Owner-removed
    /// User onto their preserved `UserId` as a fresh `Member`.
    ///
    /// # Errors
    ///
    /// Rejects invalid input with [`DirectoryProvisioningError::InvalidInput`],
    /// identifier/email/adoption collisions with
    /// [`DirectoryProvisioningError::Conflict`], or persistence failures.
    pub async fn create_user(
        &self,
        input: DirectoryUserInput<'_>,
        context: DirectoryRequestContext<'_>,
    ) -> Result<DirectoryUserRecord, DirectoryProvisioningError> {
        validate_context(context)?;
        let validated = ValidatedDirectoryUser::parse(
            input.user_name,
            input.external_id,
            input.display_name,
            input.given_name,
            input.family_name,
            input.email,
            input.active,
        )?;

        let mut tx = self.database.begin().await?;
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx).await?;

        let plan = resolve_create_plan(&mut tx, &validated, self.link_mapping).await?;
        let user_id = match plan {
            CreatePlan::CreateFresh => create_fresh_user(&mut tx, &validated, context).await?,
            CreatePlan::ReaddRemoved(user_id) => {
                readd_removed_user(&mut tx, user_id, &validated, context).await?
            }
            CreatePlan::AdoptExisting {
                user_id,
                previous_active,
            } => {
                adopt_existing_user(&mut tx, user_id, previous_active, &validated, context).await?
            }
        };

        let record = UserDirectory::find_visible_directory_user_in_transaction(&mut tx, &user_id)
            .await?
            .ok_or_else(|| {
                DirectoryProvisioningError::Administration(Error::Auth(
                    coral_auth::Error::CorruptData(
                        "created Directory User was not visible in its own transaction".to_string(),
                    ),
                ))
            })?;
        tx.commit().await?;
        Ok(record)
    }

    /// Reads one visible Directory-managed User (`removed = 0` and holding a
    /// Directory identifier). Never adopts.
    ///
    /// # Errors
    ///
    /// Returns [`DirectoryProvisioningError::NotFound`] for unknown,
    /// non-Directory, or Owner-removed Users, or persistence failures.
    pub async fn get_user(
        &self,
        user_id: &UserId,
    ) -> Result<DirectoryUserRecord, DirectoryProvisioningError> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let user = UserDirectory::find_visible_directory_user_in_transaction(&mut tx, user_id)
            .await?
            .ok_or(DirectoryProvisioningError::NotFound)?;
        tx.commit().await?;
        Ok(user)
    }

    /// Lists visible Directory-managed Users matching `filter` with 1-based
    /// pagination (`count` capped at [`MAX_DIRECTORY_LIST_COUNT`]). Never adopts.
    ///
    /// # Errors
    ///
    /// Returns persistence or corrupt-data failures.
    pub async fn list_users(
        &self,
        filter: &DirectoryUserFilter,
        start_index: usize,
        count: usize,
    ) -> Result<DirectoryUserList, DirectoryProvisioningError> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let list = UserDirectory::list_visible_directory_users_in_transaction(
            &mut tx,
            filter,
            start_index,
            count,
        )
        .await?;
        tx.commit().await?;
        Ok(list)
    }

    /// Replaces all Directory-controlled attributes of a visible Directory User.
    ///
    /// # Errors
    ///
    /// Returns [`DirectoryProvisioningError::NotFound`] for unknown,
    /// non-Directory, or Owner-removed Users,
    /// [`DirectoryProvisioningError::InvalidInput`] for invalid attributes,
    /// [`DirectoryProvisioningError::Conflict`] for collisions, or persistence
    /// failures.
    pub async fn replace_user(
        &self,
        user_id: &UserId,
        input: DirectoryUserInput<'_>,
        context: DirectoryRequestContext<'_>,
    ) -> Result<DirectoryUserRecord, DirectoryProvisioningError> {
        self.update_user_with(user_id, context, |_| {
            Ok(DirectoryUserUpdate::from_input(input))
        })
        .await
    }

    /// Applies a partial [`DirectoryUserPatch`] atomically to a visible
    /// Directory User.
    ///
    /// # Errors
    ///
    /// Returns [`DirectoryProvisioningError::NotFound`],
    /// [`DirectoryProvisioningError::InvalidInput`],
    /// [`DirectoryProvisioningError::Conflict`], or persistence failures.
    pub async fn patch_user(
        &self,
        user_id: &UserId,
        patch: &DirectoryUserPatch,
        context: DirectoryRequestContext<'_>,
    ) -> Result<DirectoryUserRecord, DirectoryProvisioningError> {
        self.update_user_with(user_id, context, |current| Ok(patch.apply(current)))
            .await
    }

    /// Atomically reads a visible Directory User under the Organization
    /// administration hold, applies `mutate` to compute the target attributes,
    /// validates and writes the update, and records a Directory lifecycle
    /// event when any field changed.
    ///
    /// # Errors
    ///
    /// Returns [`DirectoryProvisioningError::NotFound`],
    /// [`DirectoryProvisioningError::InvalidInput`],
    /// [`DirectoryProvisioningError::Conflict`], or persistence failures.
    pub async fn update_user_with<F>(
        &self,
        user_id: &UserId,
        context: DirectoryRequestContext<'_>,
        mutate: F,
    ) -> Result<DirectoryUserRecord, DirectoryProvisioningError>
    where
        F: FnOnce(&DirectoryUserRecord) -> Result<DirectoryUserUpdate, DirectoryProvisioningError>,
    {
        validate_context(context)?;
        let mut tx = self.database.begin().await?;
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx).await?;

        let current = UserDirectory::find_visible_directory_user_in_transaction(&mut tx, user_id)
            .await?
            .ok_or(DirectoryProvisioningError::NotFound)?;
        if !matches!(
            OrganizationModule::hold_authority_in_transaction(&mut tx, user_id).await?,
            HeldOrganizationAuthority::Current(_)
        ) {
            return Err(DirectoryProvisioningError::NotFound);
        }

        let target = mutate(&current)?;
        let validated = ValidatedDirectoryUser::parse(
            &target.user_name,
            target.external_id.as_deref(),
            target.display_name.as_deref(),
            target.given_name.as_deref(),
            target.family_name.as_deref(),
            target.email.as_deref(),
            target.active,
        )?;

        if validated.user_name != current.user_name {
            set_directory_id(
                &mut tx,
                user_id,
                DirectoryIdentifierKind::UserName,
                &validated.user_name,
                context.occurred_at,
                "user_name is already held by another User",
            )
            .await?;
        }
        sync_optional_external_id(
            &mut tx,
            user_id,
            current.external_id.as_deref(),
            validated.external_id.as_deref(),
            context.occurred_at,
        )
        .await?;

        let profile_changed = validated.profile.name() != current.display_name.as_deref()
            || validated.profile.given_name() != current.given_name.as_deref()
            || validated.profile.family_name() != current.family_name.as_deref()
            || validated.profile.email() != current.email.as_deref();
        if profile_changed {
            write_profile(&mut tx, user_id, &validated.profile).await?;
        }

        if validated.active != current.active {
            OrganizationModule::set_upstream_disabled_in_transaction(
                &mut tx,
                user_id,
                !validated.active,
                context.occurred_at,
                context.trace_id,
            )
            .await?;
        }
        if !validated.active {
            retire_sessions_and_notifications(&mut tx, user_id).await?;
        }

        let changed_fields = diff_record_fields(&current, &validated);
        if !changed_fields.is_empty() {
            record_directory_change(&mut tx, user_id, context, &changed_fields).await?;
        }

        let updated = UserDirectory::find_visible_directory_user_in_transaction(&mut tx, user_id)
            .await?
            .ok_or_else(|| {
                DirectoryProvisioningError::Administration(Error::Auth(
                    coral_auth::Error::CorruptData(
                        "updated Directory User was not visible in its own transaction".to_string(),
                    ),
                ))
            })?;
        tx.commit().await?;
        Ok(updated)
    }

    /// Suspends a visible Directory User (`upstream_disabled = true`), retiring
    /// their Refresh Grants, Web Sessions, and Notification Subscriptions while
    /// keeping `removed = 0`, identifiers, profile, and work intact so the User
    /// remains readable as `active = false`.
    ///
    /// # Errors
    ///
    /// Returns [`DirectoryProvisioningError::NotFound`] for unknown,
    /// non-Directory, or Owner-removed Users,
    /// [`DirectoryProvisioningError::InvalidInput`] for invalid metadata, or
    /// persistence failures.
    pub async fn suspend_user(
        &self,
        user_id: &UserId,
        context: DirectoryRequestContext<'_>,
    ) -> Result<DirectoryUserRecord, DirectoryProvisioningError> {
        validate_context(context)?;
        let mut tx = self.database.begin().await?;
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx).await?;

        if UserDirectory::find_visible_directory_user_in_transaction(&mut tx, user_id)
            .await?
            .is_none()
        {
            return Err(DirectoryProvisioningError::NotFound);
        }

        let state = OrganizationModule::set_upstream_disabled_in_transaction(
            &mut tx,
            user_id,
            true,
            context.occurred_at,
            context.trace_id,
        )
        .await?;
        retire_sessions_and_notifications(&mut tx, user_id).await?;

        if state.changed {
            record_directory_change(&mut tx, user_id, context, &["active"]).await?;
        }

        let suspended = UserDirectory::find_visible_directory_user_in_transaction(&mut tx, user_id)
            .await?
            .ok_or_else(|| {
                DirectoryProvisioningError::Administration(Error::Auth(
                    coral_auth::Error::CorruptData(
                        "suspended Directory User was not visible in its own transaction"
                            .to_string(),
                    ),
                ))
            })?;
        tx.commit().await?;
        Ok(suspended)
    }
}

struct ValidatedDirectoryUser {
    user_name: String,
    external_id: Option<String>,
    profile: DirectoryUserProfile,
    active: bool,
}

impl ValidatedDirectoryUser {
    fn parse(
        user_name: &str,
        external_id: Option<&str>,
        display_name: Option<&str>,
        given_name: Option<&str>,
        family_name: Option<&str>,
        email: Option<&str>,
        active: bool,
    ) -> Result<Self, DirectoryProvisioningError> {
        let user_name = validate_identifier(user_name, "user_name")?;
        let external_id = external_id
            .map(|value| validate_identifier(value, "external_id"))
            .transpose()?;
        let profile = DirectoryUserProfile::parse(display_name, given_name, family_name, email)
            .map_err(|error| match error {
                coral_workspace::Error::InvalidInput(message) => {
                    DirectoryProvisioningError::InvalidInput(message)
                }
                other => DirectoryProvisioningError::from(other),
            })?;
        if profile.email().is_none() {
            return Err(DirectoryProvisioningError::InvalidInput(
                "primary email is required".to_string(),
            ));
        }
        Ok(Self {
            user_name,
            external_id,
            profile,
            active,
        })
    }
}

enum CreatePlan {
    CreateFresh,
    ReaddRemoved(UserId),
    AdoptExisting {
        user_id: UserId,
        previous_active: bool,
    },
}

async fn resolve_create_plan(
    tx: &mut Transaction<'_>,
    validated: &ValidatedDirectoryUser,
    link_mapping: Option<DirectoryLinkMapping>,
) -> Result<CreatePlan, DirectoryProvisioningError> {
    let name_holder =
        UserDirectory::find_by_directory_user_name_in_transaction(tx, &validated.user_name)
            .await?
            .map(|matched| matched.user_id);
    let ext_holder = match validated.external_id.as_deref() {
        Some(ext) => UserDirectory::find_by_directory_external_id_in_transaction(tx, ext).await?,
        None => None,
    };

    let mut holders: Vec<&UserId> = name_holder.iter().chain(ext_holder.iter()).collect();
    holders.sort();
    holders.dedup();
    for holder in holders {
        match OrganizationModule::hold_authority_in_transaction(tx, holder).await? {
            HeldOrganizationAuthority::Current(_) => {
                let message = if name_holder.as_ref() == Some(holder) {
                    "user_name is already held by a current User"
                } else {
                    "external_id is already held by a current User"
                };
                return Err(DirectoryProvisioningError::Conflict(message));
            }
            HeldOrganizationAuthority::Absent => {
                return Err(DirectoryProvisioningError::Conflict(
                    "directory identifier is already held",
                ));
            }
            HeldOrganizationAuthority::Removed { .. } => {}
        }
    }

    if let (Some(by_name), Some(by_ext)) = (&name_holder, &ext_holder)
        && by_name != by_ext
    {
        return Err(DirectoryProvisioningError::Conflict(
            "user_name and external_id match different Users",
        ));
    }
    let removed_dir_match = name_holder.or(ext_holder);

    let Some(mapping) = link_mapping else {
        return Ok(removed_dir_match.map_or(CreatePlan::CreateFresh, CreatePlan::ReaddRemoved));
    };
    let mapped_value = match mapping.directory_kind {
        DirectoryIdentifierKind::UserName => Some(validated.user_name.as_str()),
        DirectoryIdentifierKind::ExternalId => validated.external_id.as_deref(),
    };
    let Some(mapped) = mapped_value else {
        return Ok(removed_dir_match.map_or(CreatePlan::CreateFresh, CreatePlan::ReaddRemoved));
    };

    let candidates = UserDirectory::find_sign_in_identifier_candidates_in_transaction(
        tx,
        mapping.sign_in_kind,
        mapped,
    )
    .await?;
    match candidates.as_slice() {
        [] => Ok(removed_dir_match.map_or(CreatePlan::CreateFresh, CreatePlan::ReaddRemoved)),
        [matched] => {
            if removed_dir_match.as_ref() == Some(&matched.user_id) {
                return Ok(CreatePlan::ReaddRemoved(matched.user_id.clone()));
            }
            if matched.value != mapped {
                return Err(DirectoryProvisioningError::Conflict(
                    "mapped sign-in identifier differs in case",
                ));
            }
            if removed_dir_match.is_some() {
                return Err(DirectoryProvisioningError::Conflict(
                    "directory and sign-in identifiers match different Users",
                ));
            }
            match OrganizationModule::hold_authority_in_transaction(tx, &matched.user_id).await? {
                HeldOrganizationAuthority::Current(membership) => {
                    if UserDirectory::has_directory_identifier_in_transaction(tx, &matched.user_id)
                        .await?
                    {
                        return Err(DirectoryProvisioningError::Conflict(
                            "matched sign-in User is already managed by a Directory",
                        ));
                    }
                    Ok(CreatePlan::AdoptExisting {
                        user_id: matched.user_id.clone(),
                        previous_active: membership.enabled(),
                    })
                }
                HeldOrganizationAuthority::Removed { .. } => {
                    Ok(CreatePlan::ReaddRemoved(matched.user_id.clone()))
                }
                HeldOrganizationAuthority::Absent => Err(DirectoryProvisioningError::Conflict(
                    "matched sign-in User has no Organization authority record",
                )),
            }
        }
        [_, _, ..] => Err(DirectoryProvisioningError::Conflict(
            "multiple Users match the mapped sign-in identifier",
        )),
    }
}

async fn create_fresh_user(
    tx: &mut Transaction<'_>,
    validated: &ValidatedDirectoryUser,
    context: DirectoryRequestContext<'_>,
) -> Result<UserId, DirectoryProvisioningError> {
    let user_id = UserDirectory::create_preprovisioned_user_in_transaction(
        tx,
        validated.profile.name(),
        context.occurred_at,
    )
    .await?;
    OrganizationModule::create_or_readd_directory_member_in_transaction(
        tx,
        &user_id,
        validated.active,
        context.occurred_at,
        context.trace_id,
    )
    .await?;
    write_profile(tx, &user_id, &validated.profile).await?;
    set_directory_id(
        tx,
        &user_id,
        DirectoryIdentifierKind::UserName,
        &validated.user_name,
        context.occurred_at,
        "user_name is already held by another User",
    )
    .await?;
    if let Some(ext) = validated.external_id.as_deref() {
        set_directory_id(
            tx,
            &user_id,
            DirectoryIdentifierKind::ExternalId,
            ext,
            context.occurred_at,
            "external_id is already held by another User",
        )
        .await?;
    }
    let fields = populated_create_fields(validated, false);
    record_directory_change(tx, &user_id, context, &fields).await?;
    Ok(user_id)
}

async fn readd_removed_user(
    tx: &mut Transaction<'_>,
    user_id: UserId,
    validated: &ValidatedDirectoryUser,
    context: DirectoryRequestContext<'_>,
) -> Result<UserId, DirectoryProvisioningError> {
    let previous_ids = UserDirectory::directory_identifiers_in_transaction(tx, &user_id).await?;
    OrganizationModule::create_or_readd_directory_member_in_transaction(
        tx,
        &user_id,
        validated.active,
        context.occurred_at,
        context.trace_id,
    )
    .await?;
    write_profile(tx, &user_id, &validated.profile).await?;
    set_directory_id(
        tx,
        &user_id,
        DirectoryIdentifierKind::UserName,
        &validated.user_name,
        context.occurred_at,
        "user_name is already held by another User",
    )
    .await?;
    sync_optional_external_id(
        tx,
        &user_id,
        previous_ids.external_id.as_deref(),
        validated.external_id.as_deref(),
        context.occurred_at,
    )
    .await?;
    delete_local_credentials(tx, &user_id).await?;
    if !validated.active {
        retire_sessions_and_notifications(tx, &user_id).await?;
    }
    let cleared_external_id = previous_ids.external_id.is_some() && validated.external_id.is_none();
    let fields = populated_create_fields(validated, cleared_external_id);
    record_directory_change(tx, &user_id, context, &fields).await?;
    Ok(user_id)
}

async fn adopt_existing_user(
    tx: &mut Transaction<'_>,
    user_id: UserId,
    previous_active: bool,
    validated: &ValidatedDirectoryUser,
    context: DirectoryRequestContext<'_>,
) -> Result<UserId, DirectoryProvisioningError> {
    let previous_profile =
        OrganizationModule::read_current_member_profile_in_transaction(tx, &user_id).await?;
    write_profile(tx, &user_id, &validated.profile).await?;
    set_directory_id(
        tx,
        &user_id,
        DirectoryIdentifierKind::UserName,
        &validated.user_name,
        context.occurred_at,
        "user_name is already held by another User",
    )
    .await?;
    if let Some(ext) = validated.external_id.as_deref() {
        set_directory_id(
            tx,
            &user_id,
            DirectoryIdentifierKind::ExternalId,
            ext,
            context.occurred_at,
            "external_id is already held by another User",
        )
        .await?;
    }
    delete_local_credentials(tx, &user_id).await?;
    OrganizationModule::set_upstream_disabled_in_transaction(
        tx,
        &user_id,
        !validated.active,
        context.occurred_at,
        context.trace_id,
    )
    .await?;
    if !validated.active {
        retire_sessions_and_notifications(tx, &user_id).await?;
    }

    let mut fields = Vec::new();
    if validated.active != previous_active {
        fields.push("active");
    }
    if validated.profile.name() != previous_profile.name.as_deref() {
        fields.push("display_name");
    }
    if validated.profile.email() != previous_profile.email.as_deref() {
        fields.push("email");
    }
    if validated.external_id.is_some() {
        fields.push("external_id");
    }
    if validated.profile.family_name() != previous_profile.family_name.as_deref() {
        fields.push("family_name");
    }
    if validated.profile.given_name() != previous_profile.given_name.as_deref() {
        fields.push("given_name");
    }
    fields.push("user_name");
    record_directory_change(tx, &user_id, context, &fields).await?;
    Ok(user_id)
}

fn populated_create_fields(
    validated: &ValidatedDirectoryUser,
    cleared_external_id: bool,
) -> Vec<&'static str> {
    let mut fields = vec!["active"];
    if validated.profile.name().is_some() {
        fields.push("display_name");
    }
    fields.push("email");
    if validated.external_id.is_some() || cleared_external_id {
        fields.push("external_id");
    }
    if validated.profile.family_name().is_some() {
        fields.push("family_name");
    }
    if validated.profile.given_name().is_some() {
        fields.push("given_name");
    }
    fields.push("user_name");
    fields
}

fn diff_record_fields(
    current: &DirectoryUserRecord,
    validated: &ValidatedDirectoryUser,
) -> Vec<&'static str> {
    let mut fields = Vec::new();
    if validated.active != current.active {
        fields.push("active");
    }
    if validated.profile.name() != current.display_name.as_deref() {
        fields.push("display_name");
    }
    if validated.profile.email() != current.email.as_deref() {
        fields.push("email");
    }
    if validated.external_id != current.external_id {
        fields.push("external_id");
    }
    if validated.profile.family_name() != current.family_name.as_deref() {
        fields.push("family_name");
    }
    if validated.profile.given_name() != current.given_name.as_deref() {
        fields.push("given_name");
    }
    if validated.user_name != current.user_name {
        fields.push("user_name");
    }
    fields
}

fn validate_context(
    context: DirectoryRequestContext<'_>,
) -> Result<(), DirectoryProvisioningError> {
    DirectoryUserChange::parse(context.channel, context.request_method, ["user_name"])
        .map(drop)
        .map_err(|error| match error {
            coral_workspace::Error::InvalidInput(message) => {
                DirectoryProvisioningError::InvalidInput(message)
            }
            other => DirectoryProvisioningError::from(other),
        })
}

fn validate_identifier(value: &str, field: &str) -> Result<String, DirectoryProvisioningError> {
    if value.is_empty()
        || value.trim().is_empty()
        || value.chars().any(char::is_control)
        || value.chars().count() > MAX_DIRECTORY_IDENTIFIER_CHARS
    {
        return Err(DirectoryProvisioningError::InvalidInput(format!(
            "{field} must be non-empty, have no control characters, and be at most \
             {MAX_DIRECTORY_IDENTIFIER_CHARS} characters"
        )));
    }
    Ok(value.to_owned())
}

fn apply_optional_patch(current: Option<&str>, patch: &OptionalFieldPatch) -> Option<String> {
    match patch {
        OptionalFieldPatch::Unchanged => current.map(str::to_owned),
        OptionalFieldPatch::Set(value) => Some(value.clone()),
        OptionalFieldPatch::Clear => None,
    }
}

fn compose_structured_name(given: Option<&str>, family: Option<&str>) -> Option<String> {
    match (given, family) {
        (Some(given), Some(family)) => Some(format!("{given} {family}")),
        (Some(given), None) => Some(given.to_owned()),
        (None, Some(family)) => Some(family.to_owned()),
        (None, None) => None,
    }
}

async fn write_profile(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    profile: &DirectoryUserProfile,
) -> Result<(), DirectoryProvisioningError> {
    match OrganizationModule::write_directory_profile_in_transaction(tx, user_id, profile).await {
        Ok(_written) => Ok(()),
        Err(coral_workspace::Error::EmailHeld(_)) => Err(DirectoryProvisioningError::Conflict(
            "primary email is already held by another current Member",
        )),
        Err(other) => Err(DirectoryProvisioningError::from(other)),
    }
}

async fn set_directory_id(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    kind: DirectoryIdentifierKind,
    value: &str,
    occurred_at: UnixNanos,
    conflict_message: &'static str,
) -> Result<(), DirectoryProvisioningError> {
    match UserDirectory::set_directory_identifier_in_transaction(
        tx,
        user_id,
        kind,
        value,
        occurred_at,
    )
    .await
    {
        Ok(_) => Ok(()),
        Err(DirectoryIdentifierError::Conflict) => {
            Err(DirectoryProvisioningError::Conflict(conflict_message))
        }
        Err(DirectoryIdentifierError::Database(error)) => {
            Err(DirectoryProvisioningError::from(error))
        }
        Err(DirectoryIdentifierError::CorruptData(message)) => {
            Err(DirectoryProvisioningError::Administration(Error::Auth(
                coral_auth::Error::CorruptData(message),
            )))
        }
    }
}

async fn sync_optional_external_id(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    current: Option<&str>,
    next: Option<&str>,
    occurred_at: UnixNanos,
) -> Result<(), DirectoryProvisioningError> {
    match (current, next) {
        (prev, Some(value)) if prev != Some(value) => {
            set_directory_id(
                tx,
                user_id,
                DirectoryIdentifierKind::ExternalId,
                value,
                occurred_at,
                "external_id is already held by another User",
            )
            .await
        }
        (Some(_), None) => {
            let _removed = UserDirectory::remove_directory_identifier_in_transaction(
                tx,
                user_id,
                DirectoryIdentifierKind::ExternalId,
            )
            .await?;
            Ok(())
        }
        _ => Ok(()),
    }
}

async fn delete_local_credentials(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<(), DirectoryProvisioningError> {
    sign_in_credentials::delete_in_transaction(tx, user_id)
        .await
        .map_err(|err| match err.into_database_error() {
            Ok(db_err) => DirectoryProvisioningError::from(db_err),
            Err(_) => unreachable!("delete_in_transaction produces only database errors"),
        })?;
    credential_links::delete_in_transaction(tx, user_id).await?;
    Ok(())
}

async fn retire_sessions_and_notifications(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<(), DirectoryProvisioningError> {
    coral_auth::user_tokens::retire_user_grants_in_transaction(tx, user_id).await?;
    coral_notifications::remove_user_subscriptions_in_transaction(tx, user_id).await?;
    Ok(())
}

async fn record_directory_change(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    context: DirectoryRequestContext<'_>,
    changed_fields: &[&str],
) -> Result<(), DirectoryProvisioningError> {
    let change =
        DirectoryUserChange::parse(context.channel, context.request_method, changed_fields)
            .map_err(|error| match error {
                coral_workspace::Error::InvalidInput(message) => {
                    DirectoryProvisioningError::InvalidInput(message)
                }
                other => DirectoryProvisioningError::from(other),
            })?;
    OrganizationModule::record_directory_user_changed_in_transaction(
        tx,
        user_id,
        &change,
        context.occurred_at,
        context.trace_id,
    )
    .await?;
    Ok(())
}

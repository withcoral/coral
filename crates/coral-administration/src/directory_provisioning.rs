//! Transport-neutral inbound Directory User provisioning workflow (ADR 0049).
//!
//! Creates, reads, and lists/filters Directory-managed Coral Users atomically
//! inside single transactions while leaving protocol parsing, authentication,
//! and edition gating to transport Adapters.

use std::sync::Arc;

use coral_auth::{DirectoryIdentifierError, UserDirectory};
pub use coral_auth::{DirectoryIdentifierKind, DirectoryUserFilter};
use coral_db::{Database, Transaction, UnixNanos};
use coral_workspace::{
    AuthorityRefusal, DirectoryUserChange, DirectoryUserProfile, OrganizationModule, TraceId,
    UserId,
};

use crate::Error;

const MAX_DIRECTORY_IDENTIFIER_CHARS: usize = 512;

/// Maximum page size returned when listing Directory-managed Users.
pub const MAX_DIRECTORY_LIST_COUNT: usize = 200;

/// Transport-neutral projection of a current (`removed = 0`) Directory-managed
/// Coral User.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryUserRecord {
    /// Stable Coral User ID (`users.user_id`).
    pub user_id: UserId,
    /// Exact Directory `userName` stored in `user_identifiers`.
    pub user_name: String,
    /// Optional exact Directory `externalId` stored in `user_identifiers`.
    pub external_id: Option<String>,
    /// Effective display name stored in `user_profiles.name`.
    pub display_name: Option<String>,
    /// Structured given name stored in `user_profiles.given_name`.
    pub given_name: Option<String>,
    /// Structured family name stored in `user_profiles.family_name`.
    pub family_name: Option<String>,
    /// Primary email stored in `user_profiles.email`.
    pub email: Option<String>,
    /// Whether the User is active (`!upstream_disabled`).
    pub active: bool,
    /// User creation timestamp (`users.created_at_unix_nanos`).
    pub created_at: UnixNanos,
    /// Latest recorded modification timestamp across User creation, Directory
    /// identifier updates, and Organization lifecycle events.
    pub updated_at: UnixNanos,
}

/// One 0-based page of visible Directory-managed Users.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryUserList {
    /// Total number of visible Directory-managed Users matching the filter.
    pub total_results: u64,
    /// Page of matching Directory Users in deterministic `UserId` byte order.
    pub users: Vec<DirectoryUserRecord>,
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

/// Directory-supplied attributes for creating a User.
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
    /// Identifier or primary-email conflict.
    #[error("Directory user conflict: {0}")]
    Conflict(&'static str),
    /// Underlying administration, Workspace, Auth, or persistence failure.
    #[error(transparent)]
    Administration(#[from] Error),
}

impl DirectoryProvisioningError {
    /// The database error behind this one, if any.
    #[must_use]
    pub fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Administration(error) => error.database_error(),
            Self::InvalidInput(_) | Self::NotFound | Self::Conflict(_) => None,
        }
    }

    /// The database error behind this one, by value, or this error back when
    /// it holds none. [`Self::database_error`] says which it is.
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
}

impl DirectoryProvisioningWorkflow {
    /// Composes the workflow over `database`.
    #[must_use]
    pub const fn new(database: Arc<Database>) -> Self {
        Self { database }
    }

    /// Creates a new Directory-managed Member with `role = Member`,
    /// `upstream_disabled = !input.active`, verified Directory profile, and
    /// Directory identifiers.
    ///
    /// # Errors
    ///
    /// Rejects invalid input with [`DirectoryProvisioningError::InvalidInput`],
    /// identifier/email collisions with
    /// [`DirectoryProvisioningError::Conflict`], or persistence failures.
    pub async fn create_user(
        &self,
        input: DirectoryUserInput<'_>,
        context: DirectoryRequestContext<'_>,
    ) -> Result<DirectoryUserRecord, DirectoryProvisioningError> {
        let validated = ValidatedDirectoryUser::parse(input)?;
        let fields = populated_create_fields(&validated);
        let change = parse_directory_change(context, &fields)?;

        let mut tx = self.database.begin().await?;
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx).await?;

        let user_id = create_fresh_user(&mut tx, &validated, &change, context).await?;
        let record = read_written_directory_user_in_transaction(
            &mut tx,
            &user_id,
            "created Directory User was not visible in its own transaction",
        )
        .await?;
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
        let user = find_visible_directory_user_in_transaction(&mut tx, user_id)
            .await?
            .ok_or(DirectoryProvisioningError::NotFound)?;
        tx.commit().await?;
        Ok(user)
    }

    /// Lists visible Directory-managed Users matching `filter` with 0-based
    /// pagination (`limit` capped at [`MAX_DIRECTORY_LIST_COUNT`]). Never adopts.
    ///
    /// # Errors
    ///
    /// Returns persistence or corrupt-data failures.
    pub async fn list_users(
        &self,
        filter: &DirectoryUserFilter,
        offset: u64,
        limit: usize,
    ) -> Result<DirectoryUserList, DirectoryProvisioningError> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let list =
            list_visible_directory_users_in_transaction(&mut tx, filter, offset, limit).await?;
        tx.commit().await?;
        Ok(list)
    }
}

async fn read_written_directory_user_in_transaction(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    missing_message: &str,
) -> Result<DirectoryUserRecord, DirectoryProvisioningError> {
    find_visible_directory_user_in_transaction(tx, user_id)
        .await?
        .ok_or_else(|| {
            DirectoryProvisioningError::Administration(Error::Auth(coral_auth::Error::CorruptData(
                missing_message.to_string(),
            )))
        })
}

async fn find_visible_directory_user_in_transaction(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<Option<DirectoryUserRecord>, DirectoryProvisioningError> {
    let filter = DirectoryUserFilter {
        user_id: Some(user_id.as_str().to_owned()),
        ..DirectoryUserFilter::default()
    };
    let mut page = list_visible_directory_users_in_transaction(tx, &filter, 0, 1).await?;
    Ok(page.users.pop())
}

async fn list_visible_directory_users_in_transaction(
    tx: &mut Transaction<'_>,
    filter: &DirectoryUserFilter,
    offset: u64,
    limit: usize,
) -> Result<DirectoryUserList, DirectoryProvisioningError> {
    let limit = u64::try_from(limit.min(MAX_DIRECTORY_LIST_COUNT)).unwrap_or(0);
    let (total_results, memberships) =
        UserDirectory::list_visible_directory_memberships_in_transaction(tx, filter, offset, limit)
            .await?;
    if memberships.is_empty() {
        return Ok(DirectoryUserList {
            total_results,
            users: Vec::new(),
        });
    }
    let rows = OrganizationModule::hydrate_memberships_in_transaction(tx, memberships).await?;
    let user_ids: Vec<&UserId> = rows
        .iter()
        .map(|(membership, _profile)| membership.user_id())
        .collect();
    let metadata =
        UserDirectory::directory_user_metadata_among_in_transaction(tx, &user_ids).await?;
    let latest_events =
        OrganizationModule::latest_lifecycle_event_times_in_transaction(tx, &user_ids).await?;
    let mut users = Vec::with_capacity(rows.len());
    for (membership, profile) in rows {
        let user_id = membership.user_id().clone();
        let Some(meta) = metadata.get(&user_id) else {
            return Err(DirectoryProvisioningError::Administration(Error::Auth(
                coral_auth::Error::CorruptData(
                    "an Organization Membership names a User that the authentication directory lacks"
                        .to_string(),
                ),
            )));
        };
        let user_name = meta.user_name.clone().ok_or_else(|| {
            DirectoryProvisioningError::Administration(Error::Auth(coral_auth::Error::CorruptData(
                "visible Directory User has no Directory userName".to_string(),
            )))
        })?;
        let mut updated_at = meta.created_at;
        if let Some(linked_at) = meta.max_directory_linked_at {
            updated_at = updated_at.max(linked_at);
        }
        if let Some(event_at) = latest_events.get(&user_id).copied() {
            updated_at = updated_at.max(event_at);
        }
        users.push(DirectoryUserRecord {
            user_id,
            user_name,
            external_id: meta.external_id.clone(),
            display_name: profile.name,
            given_name: profile.given_name,
            family_name: profile.family_name,
            email: profile.email,
            active: membership.enabled(),
            created_at: meta.created_at,
            updated_at,
        });
    }
    Ok(DirectoryUserList {
        total_results,
        users,
    })
}

struct ValidatedDirectoryUser {
    user_name: String,
    external_id: Option<String>,
    profile: DirectoryUserProfile,
    active: bool,
}

impl ValidatedDirectoryUser {
    fn parse(input: DirectoryUserInput<'_>) -> Result<Self, DirectoryProvisioningError> {
        let user_name = validate_identifier(input.user_name, "user_name")?;
        let external_id = input
            .external_id
            .map(|value| validate_identifier(value, "external_id"))
            .transpose()?;
        let profile = DirectoryUserProfile::parse(
            input.display_name,
            input.given_name,
            input.family_name,
            input.email,
        )
        .map_err(map_workspace_error)?;
        if profile.email().is_none() {
            return Err(DirectoryProvisioningError::InvalidInput(
                "primary email is required".to_string(),
            ));
        }
        Ok(Self {
            user_name,
            external_id,
            profile,
            active: input.active,
        })
    }
}

async fn create_fresh_user(
    tx: &mut Transaction<'_>,
    validated: &ValidatedDirectoryUser,
    change: &DirectoryUserChange,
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
    write_profile_and_directory_identifiers(tx, &user_id, validated, context.occurred_at).await?;
    OrganizationModule::record_directory_user_changed_in_transaction(
        tx,
        &user_id,
        change,
        context.occurred_at,
        context.trace_id,
    )
    .await?;
    Ok(user_id)
}

async fn write_profile_and_directory_identifiers(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    validated: &ValidatedDirectoryUser,
    occurred_at: UnixNanos,
) -> Result<(), DirectoryProvisioningError> {
    write_profile(tx, user_id, &validated.profile).await?;
    set_directory_id(
        tx,
        user_id,
        DirectoryIdentifierKind::UserName,
        &validated.user_name,
        occurred_at,
    )
    .await?;
    if let Some(ext) = validated.external_id.as_deref() {
        set_directory_id(
            tx,
            user_id,
            DirectoryIdentifierKind::ExternalId,
            ext,
            occurred_at,
        )
        .await?;
    }
    Ok(())
}

fn populated_create_fields(validated: &ValidatedDirectoryUser) -> Vec<&'static str> {
    let mut fields = vec!["active"];
    if validated.profile.name().is_some() {
        fields.push("display_name");
    }
    fields.push("email");
    if validated.external_id.is_some() {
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

fn map_workspace_error(error: coral_workspace::Error) -> DirectoryProvisioningError {
    match error {
        coral_workspace::Error::InvalidInput(message) => {
            DirectoryProvisioningError::InvalidInput(message)
        }
        other => DirectoryProvisioningError::from(other),
    }
}

fn parse_directory_change(
    context: DirectoryRequestContext<'_>,
    changed_fields: &[&str],
) -> Result<DirectoryUserChange, DirectoryProvisioningError> {
    DirectoryUserChange::parse(context.channel, context.request_method, changed_fields)
        .map_err(map_workspace_error)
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
            Err(DirectoryProvisioningError::Conflict(match kind {
                DirectoryIdentifierKind::UserName => "user_name is already held by another User",
                DirectoryIdentifierKind::ExternalId => {
                    "external_id is already held by another User"
                }
            }))
        }
        Err(other) => match other.into_database_error() {
            Ok(error) => Err(DirectoryProvisioningError::from(error)),
            Err(other) => Err(DirectoryProvisioningError::Administration(Error::Auth(
                coral_auth::Error::CorruptData(other.to_string()),
            ))),
        },
    }
}

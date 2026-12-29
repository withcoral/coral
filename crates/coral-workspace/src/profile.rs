//! Narrow Workspace-authorized profiles, never authentication records or a directory.
//! Verified login ingestion joins the authentication transaction. Profile refresh and
//! email grants share the Organization administration hold before any User holds,
//! so a new profile or eligibility change cannot introduce an unseen email collision.
use std::collections::HashSet;

use crate::list_repository::Users;
use crate::profile_repository as repository;
use coral_db::{Transaction, UnixNanos};

use crate::{
    AuthenticatedUser, DirectoryProvisioning, Error, OrganizationModule, UserId, WorkspaceAction,
    WorkspaceId, WorkspaceModule, WorkspaceRole,
};

/// Display name projected for the implicit local User (`coral:local`).
pub(crate) const LOCAL_USER_DISPLAY_NAME: &str = "Local user";

/// The longest name accepted by [`ProfileName::parse`], in Unicode scalar values.
pub const MAX_PROFILE_NAME_CHARS: usize = 256;

/// A User's display name for their profile, trimmed of surrounding whitespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileName(String);

impl ProfileName {
    /// Trims surrounding whitespace and checks that the name is non-empty,
    /// has no control characters, and has at most [`MAX_PROFILE_NAME_CHARS`]
    /// characters.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] if the name violates those rules.
    pub fn parse(written: &str) -> Result<Self, Error> {
        let trimmed = written.trim();
        if trimmed.is_empty()
            || trimmed.chars().any(char::is_control)
            || trimmed.chars().count() > MAX_PROFILE_NAME_CHARS
        {
            return Err(Error::InvalidInput(
                "name must be non-empty, have no control characters, and be at most 256 characters"
                    .into(),
            ));
        }
        Ok(Self(trimmed.to_owned()))
    }

    /// The validated, trimmed name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Mutable, non-authorizing presentation attributes. No authentication evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserProfile {
    /// Stable Coral identity, never derived from email.
    pub user_id: UserId,
    /// Trusted profile name, distinct from the legacy authentication display claim.
    pub name: Option<String>,
    /// Structured given name supplied by a Directory, when present.
    pub given_name: Option<String>,
    /// Structured family name supplied by a Directory, when present.
    pub family_name: Option<String>,
    /// Provider spelling, including unverified addresses when display is authorized.
    pub email: Option<String>,
    /// The implicit local User has no invented email.
    pub local: bool,
}

/// Validated structured profile supplied by a Directory.
///
/// Intentionally not `Debug`: raw profile fields must not enter telemetry logs.
pub struct DirectoryUserProfile {
    name: Option<String>,
    given_name: Option<String>,
    family_name: Option<String>,
    email: Option<String>,
    email_key: Option<String>,
}

impl DirectoryUserProfile {
    /// Derives the fallback display name from structured `given_name` and
    /// `family_name` by trimming each and joining non-empty parts with a single
    /// space.
    #[must_use]
    pub fn derived_display_name(
        given_name: Option<&str>,
        family_name: Option<&str>,
    ) -> Option<String> {
        let given = given_name.map(str::trim).filter(|value| !value.is_empty());
        let family = family_name.map(str::trim).filter(|value| !value.is_empty());
        match (given, family) {
            (Some(given), Some(family)) => Some(format!("{given} {family}")),
            (Some(given), None) => Some(given.to_owned()),
            (None, Some(family)) => Some(family.to_owned()),
            (None, None) => None,
        }
    }

    /// Trims and validates structured Directory profile fields.
    ///
    /// Display `name` uses `display_name` when non-empty after trimming,
    /// falling back to joining non-empty `given_name` and `family_name` with a
    /// single space (or `None` when all name fields are absent). A supplied
    /// `display_name` that matches the derived `"given_name family_name"`
    /// round-trips cleanly even when the combined form exceeds
    /// [`MAX_PROFILE_NAME_CHARS`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidInput`] if any name field contains control
    /// characters or exceeds [`MAX_PROFILE_NAME_CHARS`] Unicode scalar values
    /// (unless `display_name` equals the derived structured name), or if a
    /// supplied `email` is not a valid email address.
    pub fn parse(
        display_name: Option<&str>,
        given_name: Option<&str>,
        family_name: Option<&str>,
        email: Option<&str>,
    ) -> Result<Self, Error> {
        let given_name = parse_optional_name(given_name, "given name")?;
        let family_name = parse_optional_name(family_name, "family name")?;
        let derived = Self::derived_display_name(given_name.as_deref(), family_name.as_deref());
        let display_name = match display_name {
            Some(raw)
                if !raw.chars().any(char::is_control) && derived.as_deref() == Some(raw.trim()) =>
            {
                derived.clone()
            }
            other => parse_optional_name(other, "name")?,
        };
        let name = display_name.or(derived);
        let (email, email_key) = match email {
            Some(written) => {
                let (text, key) = parse_email(written)?;
                (Some(text.to_owned()), Some(key))
            }
            None => (None, None),
        };
        Ok(Self {
            name,
            given_name,
            family_name,
            email,
            email_key,
        })
    }

    /// Effective display name resolved from explicit display name or structured
    /// `given_name` and `family_name`.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Validated structured given name, when present.
    #[must_use]
    pub fn given_name(&self) -> Option<&str> {
        self.given_name.as_deref()
    }

    /// Validated structured family name, when present.
    #[must_use]
    pub fn family_name(&self) -> Option<&str> {
        self.family_name.as_deref()
    }

    /// Validated primary email, when present.
    #[must_use]
    pub fn email(&self) -> Option<&str> {
        self.email.as_deref()
    }

    pub(super) fn email_key(&self) -> Option<&str> {
        self.email_key.as_deref()
    }
}

fn parse_optional_name(written: Option<&str>, field: &str) -> Result<Option<String>, Error> {
    let Some(raw) = written else {
        return Ok(None);
    };
    if raw.chars().any(char::is_control) {
        return Err(Error::InvalidInput(format!(
            "{field} must have no control characters and be at most {MAX_PROFILE_NAME_CHARS} characters"
        )));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > MAX_PROFILE_NAME_CHARS {
        return Err(Error::InvalidInput(format!(
            "{field} must have no control characters and be at most {MAX_PROFILE_NAME_CHARS} characters"
        )));
    }
    Ok(Some(trimmed.to_owned()))
}

/// Separately verified upstream claims. The host supplies these only after token validation.
/// Intentionally not Debug: raw login evidence must not enter telemetry.
#[derive(Default)]
pub struct VerifiedUserProfile<'a> {
    pub(super) name: Option<&'a str>,
    pub(super) email: Option<&'a str>,
    pub(super) email_verified: Option<bool>,
    pub(super) hosted_domain: Option<&'a str>,
}
impl<'a> VerifiedUserProfile<'a> {
    /// Carries signed profile claims and their explicit verification evidence.
    #[must_use]
    pub const fn new(
        name: Option<&'a str>,
        email: Option<&'a str>,
        email_verified: Option<bool>,
        hosted_domain: Option<&'a str>,
    ) -> Self {
        Self {
            name,
            email,
            email_verified,
            hosted_domain,
        }
    }

    /// The upstream profile email claim, when present.
    #[must_use]
    pub const fn email(&self) -> Option<&'a str> {
        self.email
    }

    /// Whether the upstream identity provider verified [`Self::email`].
    #[must_use]
    pub const fn email_verified(&self) -> Option<bool> {
        self.email_verified
    }
}

impl OrganizationModule {
    /// Serializes trusted profile ingestion with Organization administration and email grants.
    /// Must precede authentication-directory and User row writes; never commits.
    /// # Errors
    /// Returns persistence failures.
    pub async fn hold_profile_updates_in_transaction(
        tx: &mut Transaction<'_>,
    ) -> Result<(), Error> {
        crate::organization::hold_administration(tx).await
    }

    /// Whether `user` is currently Directory-managed under this Module's
    /// [`DirectoryProvisioning`] setting inside `tx`.
    ///
    /// Returns `Ok(false)` without querying when provisioning is
    /// [`DirectoryProvisioning::Unconfigured`].
    ///
    /// # Errors
    ///
    /// Returns persistence failures.
    pub async fn is_directory_managed_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        user: &UserId,
    ) -> Result<bool, Error> {
        if self.directory_provisioning() == DirectoryProvisioning::Unconfigured {
            return Ok(false);
        }
        repository::has_directory_identifier(tx, user).await
    }

    /// Returns the subset of `users` that are Directory-managed under this
    /// Module's [`DirectoryProvisioning`] setting in one statement inside `tx`.
    ///
    /// Returns an empty set without querying when provisioning is
    /// [`DirectoryProvisioning::Unconfigured`] or `users` is empty.
    ///
    /// # Errors
    ///
    /// Returns persistence or corrupt-data failures.
    pub async fn directory_managed_users_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        users: &[&UserId],
    ) -> Result<HashSet<UserId>, Error> {
        if self.directory_provisioning() == DirectoryProvisioning::Unconfigured {
            return Ok(HashSet::new());
        }
        repository::directory_managed_users(tx, users).await
    }

    /// Refreshes safe profile attributes in the verified-login transaction, not authority.
    /// The caller must first hold profile updates. Older login completions are ignored.
    /// # Errors
    /// Returns persistence failures; never commits independently.
    pub async fn refresh_profile_in_transaction(
        tx: &mut Transaction<'_>,
        user: &UserId,
        profile: VerifiedUserProfile<'_>,
        observed_at: UnixNanos,
    ) -> Result<(), Error> {
        Self::refresh_profile_for_provisioning_in_transaction(
            tx,
            user,
            profile,
            observed_at,
            DirectoryProvisioning::Unconfigured,
        )
        .await
    }

    /// Refreshes safe profile attributes in the verified-login transaction,
    /// leaving the stored profile untouched when `provisioning` is
    /// [`DirectoryProvisioning::Configured`] and `user` holds a Directory
    /// identifier (ADR 0049).
    ///
    /// The caller must first hold profile updates. Older login completions are
    /// ignored for non-Directory-managed Users.
    ///
    /// # Errors
    ///
    /// Returns persistence failures; never commits independently.
    pub async fn refresh_profile_for_provisioning_in_transaction(
        tx: &mut Transaction<'_>,
        user: &UserId,
        profile: VerifiedUserProfile<'_>,
        observed_at: UnixNanos,
        provisioning: DirectoryProvisioning,
    ) -> Result<(), Error> {
        if provisioning == DirectoryProvisioning::Configured
            && repository::has_directory_identifier(tx, user).await?
        {
            return Ok(());
        }
        repository::upsert(
            tx,
            user,
            &profile,
            profile.email.map(email_key),
            observed_at,
        )
        .await
    }

    /// Writes a Directory-authoritative structured profile for `user` inside
    /// the caller's transaction, marking any supplied primary email verified
    /// (`email_verified = Some(true)`) and refusing an email already held by
    /// another current Organization Member (enabled or disabled) with
    /// [`Error::EmailHeld`].
    ///
    /// The caller must hold [`Self::hold_profile_updates_in_transaction`] first;
    /// never commits independently.
    ///
    /// # Errors
    ///
    /// Refuses with [`Error::EmailHeld`] when another current Organization
    /// Member already holds `profile.email()`, or returns persistence failures.
    pub async fn write_directory_profile_in_transaction(
        tx: &mut Transaction<'_>,
        user: &UserId,
        profile: &DirectoryUserProfile,
    ) -> Result<UserProfile, Error> {
        if let Some(key) = profile.email_key.as_deref() {
            let holders = current_holders(tx, key).await?;
            if let Some(holder) = holders.into_iter().find(|holder| holder != user) {
                return Err(Error::EmailHeld(holder));
            }
        }
        repository::write_directory_profile(tx, user, profile).await?;
        read_profile(tx, user).await
    }

    /// Writes the User's profile name without changing their email or
    /// verification state. The caller must hold the User's Organization
    /// Membership (or profile updates); never commits independently.
    /// # Errors
    /// Returns persistence failures.
    pub async fn set_profile_name_in_transaction(
        tx: &mut Transaction<'_>,
        user: &UserId,
        name: &ProfileName,
    ) -> Result<(), Error> {
        repository::write_name(tx, user, name.as_str()).await
    }

    /// Sets the requesting User's own profile name when `changes` allows it,
    /// returning their current Membership and updated profile.
    ///
    /// # Errors
    /// Denies absent or disabled Organization Membership with
    /// [`Error::PermissionDenied`], refuses with [`Error::ProfileNameChangesOff`]
    /// when `changes` is [`crate::ProfileNameChanges::Off`], refuses with
    /// [`Error::ProfileManagedByDirectory`] when Directory provisioning is
    /// configured and the caller holds a Directory identifier, and rejects
    /// invalid names with [`Error::InvalidInput`].
    pub async fn set_own_profile_name(
        &self,
        actor: &AuthenticatedUser,
        display_name: &str,
        changes: crate::ProfileNameChanges,
    ) -> Result<(crate::OrganizationMembership, UserProfile), Error> {
        let mut tx = if changes == crate::ProfileNameChanges::Off {
            self.database.begin_read_snapshot().await?
        } else {
            self.database.begin().await?
        };
        let updated = self
            .set_own_profile_name_in_transaction(&mut tx, actor, display_name, changes)
            .await?;
        tx.commit().await?;
        Ok(updated)
    }

    /// Sets the requesting User's own profile name inside the caller's
    /// transaction when `changes` allows it, returning their current
    /// Membership and updated profile from the same transaction.
    ///
    /// # Errors
    /// Denies absent or disabled Organization Membership with
    /// [`Error::PermissionDenied`], refuses with [`Error::ProfileNameChangesOff`]
    /// when `changes` is [`crate::ProfileNameChanges::Off`], refuses with
    /// [`Error::ProfileManagedByDirectory`] when Directory provisioning is
    /// configured and the caller holds a Directory identifier, and rejects
    /// invalid names with [`Error::InvalidInput`]; never commits independently.
    pub async fn set_own_profile_name_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        actor: &AuthenticatedUser,
        display_name: &str,
        changes: crate::ProfileNameChanges,
    ) -> Result<(crate::OrganizationMembership, UserProfile), Error> {
        if changes == crate::ProfileNameChanges::Off {
            let _ = Self::inspect_current_membership_in_transaction(tx, actor).await?;
            return Err(Error::ProfileNameChangesOff);
        }
        crate::organization::hold_administration(tx).await?;
        let membership = crate::organization::hold_enabled_membership(tx, actor.user_id()).await?;
        if self
            .is_directory_managed_in_transaction(tx, actor.user_id())
            .await?
        {
            return Err(Error::ProfileManagedByDirectory);
        }
        let name = ProfileName::parse(display_name)?;
        Self::set_profile_name_in_transaction(tx, actor.user_id(), &name).await?;
        let profile = read_profile(tx, actor.user_id()).await?;
        Ok((membership, profile))
    }

    /// Reads the profile of a current Organization Member (enabled or disabled,
    /// never removed) inside the caller's transaction.
    ///
    /// # Errors
    ///
    /// Denies a removed or unknown User with
    /// [`Error::PermissionDenied`] (`NoOrganizationMembership`), or returns
    /// persistence failures; never commits independently.
    pub async fn read_current_member_profile_in_transaction(
        tx: &mut Transaction<'_>,
        user: &UserId,
    ) -> Result<UserProfile, Error> {
        let _member = crate::organization::current_user(tx, user).await?;
        read_profile(tx, user).await
    }

    /// Current Organization Members (enabled or disabled, never removed) whose
    /// normalized profile email equals `email`, paired with the stored
    /// `email_verified` state.
    ///
    /// # Errors
    ///
    /// Returns persistence or corrupt-data failures; never commits independently.
    pub async fn current_members_by_email_in_transaction(
        tx: &mut Transaction<'_>,
        email: &str,
    ) -> Result<Vec<(UserId, Option<bool>)>, Error> {
        members_by_email_in_set(tx, email, Users::OrganizationMembers).await
    }

    /// Removed Organization Members (`removed = 1`) whose normalized profile
    /// email equals `email`, paired with the stored `email_verified` state.
    ///
    /// # Errors
    ///
    /// Returns persistence or corrupt-data failures; never commits independently.
    pub async fn removed_members_by_email_in_transaction(
        tx: &mut Transaction<'_>,
        email: &str,
    ) -> Result<Vec<(UserId, Option<bool>)>, Error> {
        members_by_email_in_set(tx, email, Users::RemovedOrganizationMembers).await
    }
}

/// The longest normalized email key Coral stores or looks up, in bytes.
pub(crate) const MAX_EMAIL_BYTES: usize = 320;

async fn members_by_email_in_set(
    tx: &mut Transaction<'_>,
    email: &str,
    users: Users,
) -> Result<Vec<(UserId, Option<bool>)>, Error> {
    let key = email_key(email);
    if key.is_empty() || key.len() > MAX_EMAIL_BYTES {
        return Ok(Vec::new());
    }
    repository::members_by_email(tx, &key, users).await
}

/// The form two emails compare in: spaces trimmed, ASCII case ignored.
pub(crate) fn email_key(email: &str) -> String {
    email.trim().to_ascii_lowercase()
}

/// Validates and trims an email address (one `@` between two non-empty parts,
/// no whitespace or control characters, normalized key at most
/// [`MAX_EMAIL_BYTES`]), returning `(trimmed, email_key)`.
pub(crate) fn parse_email(written: &str) -> Result<(&str, String), Error> {
    if written.chars().any(char::is_control) {
        return Err(Error::InvalidInput(
            "an email needs one @ between two parts, with no spaces".into(),
        ));
    }
    let text = written.trim();
    let key = email_key(text);
    let one_at = text.split_once('@').is_some_and(|(local, domain)| {
        !local.is_empty() && !domain.is_empty() && !domain.contains('@')
    });
    if !one_at || key.len() > MAX_EMAIL_BYTES || text.chars().any(char::is_whitespace) {
        return Err(Error::InvalidInput(
            "an email needs one @ between two parts, with no spaces".into(),
        ));
    }
    Ok((text, key))
}

/// Inserts the name and unverified email of the first Organization Owner.
pub(crate) async fn insert_owner_profile(
    tx: &mut Transaction<'_>,
    user: &UserId,
    profile: &crate::FirstOwnerProfile<'_>,
) -> Result<(), Error> {
    repository::insert_owner_profile(
        tx,
        user,
        profile.name(),
        profile.email(),
        profile.email_key(),
    )
    .await
}

/// Writes the email an Organization Owner gave, which no one verified, and
/// keeps the User's name.
pub(crate) async fn write_owner_email(
    tx: &mut Transaction<'_>,
    user: &UserId,
    email: &str,
    key: String,
) -> Result<(), Error> {
    repository::write_owner_email(tx, user, email, key).await
}

/// The email stored in a User's profile, as written.
pub(crate) async fn stored_email(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<Option<String>, Error> {
    Ok(repository::find(tx, user).await?.and_then(|row| row.email))
}

/// The Users with a current Organization Membership, enabled or disabled,
/// whose email has `key`, by User ID.
pub(crate) async fn current_holders(
    tx: &mut Transaction<'_>,
    key: &str,
) -> Result<Vec<UserId>, Error> {
    Ok(
        repository::members_by_email(tx, key, Users::OrganizationMembers)
            .await?
            .into_iter()
            .map(|(user, _)| user)
            .collect(),
    )
}

pub(super) async fn read_profile(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<UserProfile, Error> {
    let row = repository::find(tx, user).await?;
    Ok(profile(user, row.as_ref()))
}

/// The profile of one User from its stored row, if it has one.
fn profile(user: &UserId, stored: Option<&repository::ProfileRow>) -> UserProfile {
    let local = user == crate::local_organization_owner().user_id();
    let (name, given_name, family_name, email) = stored.map_or_default(|row| {
        (
            row.name.clone(),
            row.given_name.clone(),
            row.family_name.clone(),
            row.email.clone(),
        )
    });
    UserProfile {
        user_id: user.clone(),
        name: if local {
            Some(LOCAL_USER_DISPLAY_NAME.into())
        } else {
            name
        },
        given_name: if local { None } else { given_name },
        family_name: if local { None } else { family_name },
        email: if local { None } else { email },
        local,
    }
}

/// The profiles of the Users of one list.
pub(super) struct ListedProfiles(std::collections::HashMap<String, repository::ProfileRow>);

impl ListedProfiles {
    /// The profile of one User of the list, as [`read_profile`] reads it.
    pub(super) fn of(&self, user: &UserId) -> UserProfile {
        profile(user, self.0.get(user.as_str()))
    }
}

/// Reads the profile of each of `users` in one statement.
pub(super) async fn read_profiles_for_users(
    tx: &mut Transaction<'_>,
    users: &[&UserId],
) -> Result<ListedProfiles, Error> {
    repository::find_for_users(tx, users)
        .await
        .map(ListedProfiles)
}

async fn eligible_matches(tx: &mut Transaction<'_>, email: &str) -> Result<UserId, Error> {
    let mut matched = None;
    for candidate in repository::email_candidates(tx, email).await? {
        // An email counts for a Workspace grant when an identity provider
        // verified it, or when the User has never joined an identity provider
        // so an Organization Owner wrote it.
        if !candidate.email_verified && candidate.has_upstream_identity {
            continue;
        }
        match crate::organization::current_user(tx, &candidate.user_id).await {
            Ok(user) if user.organization_role().is_some() => {
                if matched.is_some() {
                    return Err(Error::AmbiguousEmail);
                }
                matched = Some(candidate.user_id);
            }
            Ok(_) | Err(Error::PermissionDenied(crate::Denial::NoOrganizationMembership)) => {}
            Err(error) => return Err(error),
        }
    }
    matched.ok_or(Error::MembershipNotFound)
}

pub(super) async fn resolve_email(tx: &mut Transaction<'_>, email: &str) -> Result<UserId, Error> {
    let email = email_key(email);
    if email.is_empty() || email.len() > MAX_EMAIL_BYTES {
        return Err(Error::MembershipNotFound);
    }
    eligible_matches(tx, &email).await
}

impl WorkspaceModule {
    /// Projects a profile only through this Workspace's People or retained Agent attribution.
    /// Members can see themselves and the designated Owners, never other Members.
    /// # Errors
    /// Conceals all other targets, even when their User ID is known.
    pub async fn inspect_user_profile(
        &self,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        user: &UserId,
    ) -> Result<UserProfile, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let profile = self
            .inspect_user_profile_in_transaction(&mut tx, actor, workspace, user)
            .await?;
        tx.commit().await?;
        Ok(profile)
    }

    /// Joins authorized retained evidence to a currently visible profile in one snapshot.
    /// The same People visibility rules apply; stable attribution alone grants no profile access.
    /// # Errors
    /// Conceals inaccessible targets and returns persistence failures.
    pub async fn inspect_user_profile_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        actor: &AuthenticatedUser,
        workspace: &WorkspaceId,
        user: &UserId,
    ) -> Result<UserProfile, Error> {
        let evidence = self
            .check_in_transaction(tx, actor, workspace, WorkspaceAction::Inspect)
            .await?;
        let designated = crate::repository::membership_in_transaction(tx, workspace, user)
            .await?
            .map(|(role, _metadata)| role);
        let designated_owner = designated == Some(WorkspaceRole::Owner);
        let owner = evidence.effective_role() == WorkspaceRole::Owner;
        let creator = if owner {
            crate::agent_repository::has_creator(tx, workspace, user).await?
        } else {
            false
        };
        if actor.user_id() != user
            && !designated_owner
            && !(owner && (designated.is_some() || creator))
        {
            return Err(Error::MembershipNotFound);
        }
        read_profile(tx, user).await
    }
}

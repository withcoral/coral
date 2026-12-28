//! Single-use Credential Links for Built-in Sign-in.
//!
//! A Credential Link lets one User set a Sign-in Credential and their profile
//! name, once, within [`CREDENTIAL_LINK_LIFETIME`] (7 days). Coral stores only
//! the SHA-256 verifier of the link's value, never the value itself.

mod repository;
#[cfg(test)]
mod tests;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use coral_db::{Database, Transaction, UnixNanos};
use coral_workspace::{
    AuthenticatedUser, AuthorityRefusal, ChangeContext, Denial, EmailAdmission, OrganizationModule,
    PreparedAccessRemoval, ProfileName, RequestId,
};
use ring::rand::{SecureRandom as _, SystemRandom};
use sha2::{Digest as _, Sha256};
use url::Url;
use zeroize::Zeroizing;

use crate::sign_in_credentials::{self, NewPassword, SignInCredentialError};
use crate::{ListedOrganizationMember, UserDirectory, UserId, user_tokens};

/// How long a Credential Link remains usable after creation: 7 days, fixed.
pub const CREDENTIAL_LINK_LIFETIME: Duration = Duration::from_hours(24 * 7);

/// Canonical path on the authorization server for the page behind a Credential Link.
pub const CREDENTIAL_LINK_PATH: &str = "/credential-link";

const CREDENTIAL_LINK_PREFIX: &str = "coral_cl_";

/// The full URL behind a Credential Link, carrying its secret value once.
pub struct CredentialLinkUrl(Zeroizing<String>);

impl CredentialLinkUrl {
    /// Exposes the complete URL string (`<auth_public_url>/credential-link?value=<value>`).
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Consumes this wrapper and returns the complete URL inside a [`Zeroizing`] string.
    #[must_use]
    pub fn into_zeroizing(self) -> Zeroizing<String> {
        self.0
    }
}

impl fmt::Debug for CredentialLinkUrl {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CredentialLinkUrl(<redacted>)")
    }
}

/// Builds the full URL behind a Credential Link for an authorization server at
/// `auth_public_url` (`<auth_public_url>/credential-link?value=<value>`).
#[must_use]
pub fn credential_link_url(auth_public_url: &Url, value: &str) -> CredentialLinkUrl {
    let mut url = auth_public_url.clone();
    url.set_path(CREDENTIAL_LINK_PATH);
    url.set_fragment(None);
    url.query_pairs_mut().clear().append_pair("value", value);
    CredentialLinkUrl(Zeroizing::new(url.into()))
}

/// The secret value of a newly created Credential Link, returned once.
pub struct CredentialLinkValue(Zeroizing<String>);

impl CredentialLinkValue {
    /// The secret link value, returned once to its caller and never stored.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for CredentialLinkValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CredentialLinkValue(<redacted>)")
    }
}

/// Base64url SHA-256 verifier stored in `credential_links`, never logged.
struct Verifier(String);

impl Verifier {
    fn of_non_empty(value: &str) -> Self {
        Self(URL_SAFE_NO_PAD.encode(Sha256::digest(value.as_bytes())))
    }

    fn parse_link(value: &str) -> Option<Self> {
        (!value.is_empty()).then(|| Self::of_non_empty(value))
    }

    fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Verifier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Verifier(<redacted>)")
    }
}

/// A newly created Credential Link, returned once.
#[derive(Debug)]
pub struct IssuedCredentialLink {
    /// The secret link value; Coral keeps only its verifier.
    pub value: CredentialLinkValue,
    /// Exclusive expiry instant (`now + 7 days`).
    pub expires_at: UnixNanos,
}

/// When an Organization Owner may issue a Credential Link in this deployment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialLinkIssuance {
    /// Built-in Sign-in: any current Organization Member without an upstream
    /// User Identifier may receive a Credential Link.
    BuiltIn,
    /// Identity-provider sign-in: only a current Organization Member who holds
    /// a Sign-in Credential and no upstream User Identifier may receive a
    /// Credential Link, so they can reset a forgotten password and join.
    UnjoinedCredentialHolders,
    /// Sign-in is off: Credential Links cannot be issued.
    Off,
}

impl CredentialLinkIssuance {
    /// Selects the Credential Link issuance policy for a deployment's sign-in
    /// mode.
    #[must_use]
    pub const fn for_sign_in(signs_in: bool, built_in_sign_in: bool) -> Self {
        if !signs_in {
            Self::Off
        } else if built_in_sign_in {
            Self::BuiltIn
        } else {
            Self::UnjoinedCredentialHolders
        }
    }
}

/// Which current Organization Members may use a Credential Link in the
/// deployment's sign-in mode (ADR 0045).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialLinkEligibility {
    /// Built-in Sign-in: any current Organization Member may use a live link.
    AnyMember,
    /// Identity-provider mode: only a current Organization Member who holds a
    /// Sign-in Credential and holds no User Identifier may use a live link, so
    /// they can set a new password and join their first sign-in.
    UnjoinedCredentialHolder,
}

/// Safe details of a live, eligible Credential Link, read without consuming it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InspectedCredentialLink {
    /// The User's profile email, when recorded.
    pub email: Option<String>,
    /// The User's current profile name, when recorded.
    pub name: Option<String>,
    /// Whether the User already holds a Sign-in Credential, so using the link
    /// replaces their password and ends their Refresh Grants.
    pub has_sign_in_credential: bool,
}

/// A failure of the Credential Link store. Never holds a link value, verifier,
/// password, or hash.
#[derive(Debug, thiserror::Error)]
pub enum CredentialLinkError {
    /// The link is unknown, expired, already used, replaced, or its User is no
    /// longer a current Organization Member.
    #[error("the Credential Link is invalid or has expired")]
    InvalidLink,
    /// The deployment's sign-in settings or the target User's identity state do
    /// not allow issuing a Credential Link.
    #[error("sign-in settings do not allow issuing a Credential Link")]
    NotAllowedBySignIn,
    /// The database failed.
    #[error(transparent)]
    Database(#[from] coral_db::Error),
    /// Organization authority, membership, or profile validation failed.
    #[error(transparent)]
    Organization(#[from] coral_workspace::Error),
    /// The Sign-in Credential could not be hashed.
    #[error("the Sign-in Credential could not be hashed")]
    Hashing,
    /// The expiry falls outside the range the database can record.
    #[error("host time is outside the range Credential Links can record")]
    ClockOutOfRange,
    /// The host could not obtain secure randomness.
    #[error("could not generate Credential Link")]
    Generation,
    /// A stored Credential Link row holds data Coral could not have written.
    #[error("a stored Credential Link is corrupt")]
    CorruptData,
}

/// Why host-side Owner recovery ([`recover_owner`]) did not issue a Credential
/// Link. Never holds a link value, verifier, password, or hash.
#[derive(Debug, thiserror::Error)]
pub enum OwnerRecoveryError {
    /// No current Organization Owner holds the given email.
    #[error("No Organization Owner holds that email.")]
    NoOwner,
    /// More than one current member holds the given email.
    #[error("More than one current member holds that email.")]
    AmbiguousEmail,
    /// The matching Organization Owner is disabled.
    #[error("That Organization Owner is disabled.")]
    OwnerDisabled,
    /// The expiry falls outside the range the database can record.
    #[error("host time is outside the range Credential Links can record")]
    ClockOutOfRange,
    /// The host could not obtain secure randomness.
    #[error("could not generate Credential Link")]
    Generation,
    /// Organization lookup or data check failed.
    #[error(transparent)]
    Organization(#[from] coral_workspace::Error),
    /// The database failed.
    #[error(transparent)]
    Database(#[from] coral_db::Error),
}

impl OwnerRecoveryError {
    /// The database error behind this one, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Database(error) => Some(error),
            Self::Organization(error) => error.database_error(),
            Self::NoOwner
            | Self::AmbiguousEmail
            | Self::OwnerDisabled
            | Self::ClockOutOfRange
            | Self::Generation => None,
        }
    }

    /// The database error behind this one, by value, or this error back when it
    /// holds none.
    ///
    /// # Errors
    ///
    /// Returns the error itself when no database error is behind it.
    pub fn into_database_error(self) -> Result<coral_db::Error, Self> {
        match self {
            Self::Database(error) => Ok(error),
            Self::Organization(error) => error.into_database_error().map_err(Self::Organization),
            Self::NoOwner
            | Self::AmbiguousEmail
            | Self::OwnerDisabled
            | Self::ClockOutOfRange
            | Self::Generation => Err(self),
        }
    }

    /// The Workspace refusal this error wraps, if any.
    #[must_use]
    pub const fn workspace_refusal(&self) -> Option<AuthorityRefusal> {
        match self {
            Self::Organization(error) => error.refusal(),
            Self::NoOwner
            | Self::AmbiguousEmail
            | Self::OwnerDisabled
            | Self::ClockOutOfRange
            | Self::Generation
            | Self::Database(_) => None,
        }
    }
}

impl CredentialLinkError {
    /// The database error behind this one, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Database(error) => Some(error),
            Self::Organization(error) => error.database_error(),
            Self::InvalidLink
            | Self::NotAllowedBySignIn
            | Self::Hashing
            | Self::ClockOutOfRange
            | Self::Generation
            | Self::CorruptData => None,
        }
    }

    /// The database error behind this one, by value, or this error back when it
    /// holds none.
    ///
    /// # Errors
    ///
    /// Returns the error itself when no database error is behind it.
    pub fn into_database_error(self) -> Result<coral_db::Error, Self> {
        match self {
            Self::Database(error) => Ok(error),
            Self::Organization(error) => error.into_database_error().map_err(Self::Organization),
            Self::InvalidLink
            | Self::NotAllowedBySignIn
            | Self::Hashing
            | Self::ClockOutOfRange
            | Self::Generation
            | Self::CorruptData => Err(self),
        }
    }

    /// The Workspace refusal this error wraps, if any.
    #[must_use]
    pub const fn workspace_refusal(&self) -> Option<AuthorityRefusal> {
        match self {
            Self::Organization(error) => error.refusal(),
            Self::InvalidLink
            | Self::NotAllowedBySignIn
            | Self::Database(_)
            | Self::Hashing
            | Self::ClockOutOfRange
            | Self::Generation
            | Self::CorruptData => None,
        }
    }
}

/// Creates a Credential Link for `target` under `actor`'s current Organization
/// Owner authority, replacing any older live link for `target`.
///
/// # Errors
///
/// Denies a non-Owner, disabled, or absent `actor` with
/// [`CredentialLinkError::Organization`] (`PermissionDenied`), refuses an
/// unknown or removed `target` with `OrganizationMembershipNotFound`, or
/// returns [`CredentialLinkError::ClockOutOfRange`],
/// [`CredentialLinkError::Generation`], or [`CredentialLinkError::Database`].
/// Every denial writes nothing.
pub async fn create(
    database: &Database,
    actor: &AuthenticatedUser,
    target: &UserId,
    now: UnixNanos,
) -> Result<IssuedCredentialLink, CredentialLinkError> {
    let (issued, verifier) = prepare(now)?;
    let mut tx = database.begin().await?;
    OrganizationModule::hold_owner_target_in_transaction(&mut tx, actor, target).await?;
    repository::upsert(&mut tx, target, &verifier, issued.expires_at).await?;
    tx.commit().await?;
    Ok(issued)
}

/// Issues a new 7-day Credential Link for `target` under `actor`'s Organization
/// Owner authority and `issuance`, claiming `request` once so a retry cannot
/// replace the link a second time.
///
/// # Errors
///
/// Denies non-Owner, disabled, or absent `actor` with `PermissionDenied`,
/// refuses when `issuance` or `target`'s identity state forbids Credential
/// Links with [`CredentialLinkError::NotAllowedBySignIn`], refuses an absent or
/// removed `target` with `OrganizationMembershipNotFound`, refuses a replayed
/// `request` with `RequestAlreadyApplied`, or returns generation, clock,
/// corrupt-data, or database errors. Every refusal writes nothing.
pub async fn issue(
    database: &Arc<Database>,
    actor: &AuthenticatedUser,
    target: &UserId,
    request: &RequestId,
    issuance: CredentialLinkIssuance,
    now: UnixNanos,
) -> Result<IssuedCredentialLink, CredentialLinkError> {
    if issuance == CredentialLinkIssuance::Off {
        OrganizationModule::new(database.clone())
            .check_owner(actor)
            .await?;
        return Err(CredentialLinkError::NotAllowedBySignIn);
    }
    let (issued, verifier) = prepare(now)?;
    let mut tx = database.begin().await?;
    OrganizationModule::hold_owner_target_in_transaction(&mut tx, actor, target).await?;
    OrganizationModule::claim_owner_request_in_transaction(&mut tx, actor, request).await?;
    if crate::UserDirectory::has_upstream_identity_in_transaction(&mut tx, target)
        .await
        .map_err(map_directory_error)?
    {
        return Err(CredentialLinkError::NotAllowedBySignIn);
    }
    if issuance == CredentialLinkIssuance::UnjoinedCredentialHolders
        && !sign_in_credentials::exists(&mut tx, target).await?
    {
        return Err(CredentialLinkError::NotAllowedBySignIn);
    }
    repository::upsert(&mut tx, target, &verifier, issued.expires_at).await?;
    tx.commit().await?;
    Ok(issued)
}

/// Creates an enabled Organization Member from `email` and issues their initial
/// 7-day Credential Link in one transaction.
///
/// # Errors
///
/// Denies non-Owners, invalid or already-held emails, and replayed `request`
/// values with [`CredentialLinkError::Organization`], or returns
/// [`CredentialLinkError::ClockOutOfRange`], [`CredentialLinkError::Generation`],
/// or [`CredentialLinkError::Database`]. Any failure rolls back the whole
/// transaction without creating a User or claiming `request`.
pub async fn invite(
    database: &Database,
    context: &ChangeContext,
    request: &RequestId,
    email: &str,
) -> Result<(ListedOrganizationMember, IssuedCredentialLink), CredentialLinkError> {
    let (issued, verifier) = prepare(context.occurred_at())?;
    let user = UserId::parse(&uuid::Uuid::new_v4().to_string())?;
    let mut tx = database.begin().await?;
    let (membership, profile) = OrganizationModule::create_member_from_email_in_transaction(
        &mut tx,
        context,
        request,
        &user,
        email,
        EmailAdmission::On,
    )
    .await?;
    crate::repository::insert_user_columns(&mut tx, &user, None, None, None, context.occurred_at())
        .await?;
    repository::upsert(&mut tx, &user, &verifier, issued.expires_at).await?;
    tx.commit().await?;
    Ok((
        ListedOrganizationMember {
            membership,
            profile,
            has_sign_in_credential: false,
            has_user_identifier: false,
            is_directory_managed: false,
            is_last_enabled_owner: false,
        },
        issued,
    ))
}

/// Issues a 7-day single-use Credential Link for the one enabled Organization
/// Owner whose normalized profile email matches `email`, replacing any older
/// live link for that Owner.
///
/// Used by host-side Owner recovery (`coral recover-owner <email>`): access to
/// the host and database is the authority, so no authenticated actor is
/// required. Every refusal writes nothing.
///
/// # Errors
///
/// Refuses with [`OwnerRecoveryError::NoOwner`] when no current Organization
/// Owner holds `email`, [`OwnerRecoveryError::AmbiguousEmail`] when more than
/// one current member holds `email`, [`OwnerRecoveryError::OwnerDisabled`] when
/// that Owner is disabled, or clock, randomness, organization, or database
/// errors.
pub async fn recover_owner(
    database: &Database,
    email: &str,
    now: UnixNanos,
) -> Result<IssuedCredentialLink, OwnerRecoveryError> {
    let expires_at = now
        .checked_add(CREDENTIAL_LINK_LIFETIME)
        .ok_or(OwnerRecoveryError::ClockOutOfRange)?;
    let (value, verifier) = generate_link().map_err(|_error| OwnerRecoveryError::Generation)?;
    let mut tx = database.begin().await?;
    let owner = match OrganizationModule::hold_owner_by_email_in_transaction(&mut tx, email).await {
        Ok(owner) => owner,
        Err(coral_workspace::Error::OrganizationMembershipNotFound) => {
            return Err(OwnerRecoveryError::NoOwner);
        }
        Err(coral_workspace::Error::AmbiguousEmail) => {
            return Err(OwnerRecoveryError::AmbiguousEmail);
        }
        Err(error) => return Err(OwnerRecoveryError::Organization(error)),
    };
    if !owner.enabled() {
        return Err(OwnerRecoveryError::OwnerDisabled);
    }
    repository::upsert(&mut tx, owner.user_id(), &verifier, expires_at).await?;
    tx.commit().await?;
    Ok(IssuedCredentialLink { value, expires_at })
}

/// Reads safe details of a live, eligible Credential Link at `now` without
/// consuming it.
///
/// # Errors
///
/// Refuses unknown, expired, used, replaced, removed-User, or ineligible links
/// with [`CredentialLinkError::InvalidLink`], or returns corrupt-data,
/// organization, or database errors.
pub async fn inspect(
    database: &Database,
    link: &str,
    eligibility: CredentialLinkEligibility,
    now: UnixNanos,
) -> Result<InspectedCredentialLink, CredentialLinkError> {
    let verifier = Verifier::parse_link(link).ok_or(CredentialLinkError::InvalidLink)?;
    let mut tx = database.begin_read_snapshot().await?;
    let Some(user_id) = repository::find_live_user(&mut tx, &verifier, now).await? else {
        return Err(CredentialLinkError::InvalidLink);
    };
    let profile =
        match OrganizationModule::read_current_member_profile_in_transaction(&mut tx, &user_id)
            .await
        {
            Ok(profile) => profile,
            Err(coral_workspace::Error::PermissionDenied(Denial::NoOrganizationMembership)) => {
                return Err(CredentialLinkError::InvalidLink);
            }
            Err(error) => return Err(CredentialLinkError::Organization(error)),
        };
    let has_sign_in_credential = sign_in_credentials::exists(&mut tx, &user_id).await?;
    if !is_eligible(&mut tx, &user_id, eligibility, has_sign_in_credential).await? {
        return Err(CredentialLinkError::InvalidLink);
    }
    tx.commit().await?;
    Ok(InspectedCredentialLink {
        email: profile.email,
        name: profile.name,
        has_sign_in_credential,
    })
}

/// Consumes a live Credential Link once, in one transaction: deletes the link,
/// sets the User's Sign-in Credential (clearing failed attempts), sets the
/// User's profile name unless the User holds a Directory identifier, and ends
/// all of the User's Refresh Grants.
///
/// # Errors
///
/// Refuses unknown, expired, used, replaced, or removed-User links with
/// [`CredentialLinkError::InvalidLink`], or returns hashing, corrupt-data,
/// organization, or database errors. Every denial writes nothing.
#[cfg(any(test, feature = "test-support"))]
pub async fn consume(
    database: &Database,
    link: &str,
    name: &ProfileName,
    password: &NewPassword,
    now: UnixNanos,
) -> Result<UserId, CredentialLinkError> {
    consume_with_eligibility(
        database,
        link,
        name,
        password,
        CredentialLinkEligibility::AnyMember,
        now,
    )
    .await
}

#[cfg(any(test, feature = "test-support"))]
async fn consume_with_eligibility(
    database: &Database,
    link: &str,
    name: &ProfileName,
    password: &NewPassword,
    eligibility: CredentialLinkEligibility,
    now: UnixNanos,
) -> Result<UserId, CredentialLinkError> {
    let change = begin_consumption(database, link, name, password, eligibility, now).await?;
    change.transaction.commit().await?;
    Ok(change.user_id)
}

/// Consume a live Credential Link, set the credential and (when the User holds
/// no Directory identifier) profile name, and end all Refresh Grants. The
/// caller owns the final commit.
///
/// # Errors
/// Refuses invalid or ineligible links and reports hashing or storage failures.
pub async fn begin_consumption<'db>(
    database: &'db Database,
    link: &str,
    name: &ProfileName,
    password: &NewPassword,
    eligibility: CredentialLinkEligibility,
    now: UnixNanos,
) -> Result<sign_in_credentials::CredentialChange<'db>, CredentialLinkError> {
    let verifier = Verifier::parse_link(link).ok_or(CredentialLinkError::InvalidLink)?;
    let mut read_tx = database.begin_read_snapshot().await?;
    let Some(user_id) = repository::find_live_user(&mut read_tx, &verifier, now).await? else {
        return Err(CredentialLinkError::InvalidLink);
    };
    require_eligible(&mut read_tx, &user_id, eligibility).await?;
    read_tx.commit().await?;
    let hash = password.hash().await.map_err(map_credential_error)?;
    let mut tx = database.begin().await?;
    // Under identity-provider mode, take the Organization administration guard
    // before holding the User's Membership, matching upstream login/join lock
    // order so a concurrent identity-provider join cannot commit between the
    // eligibility check and credential write.
    if eligibility.needs_profile_guard() {
        OrganizationModule::hold_profile_updates_in_transaction(&mut tx).await?;
    }
    // Hold the User's Organization Membership before touching `credential_links`,
    // matching access removal's lock order so concurrent removal, link creation,
    // and consumption serialize without deadlocking.
    match OrganizationModule::hold_current_membership_in_transaction(&mut tx, &user_id).await {
        Ok(()) => {}
        Err(coral_workspace::Error::PermissionDenied(Denial::NoOrganizationMembership)) => {
            return Err(CredentialLinkError::InvalidLink);
        }
        Err(error) => return Err(CredentialLinkError::Organization(error)),
    }
    require_eligible(&mut tx, &user_id, eligibility).await?;
    if !repository::consume(&mut tx, &user_id, &verifier, now).await? {
        return Err(CredentialLinkError::InvalidLink);
    }
    sign_in_credentials::set_in_transaction(&mut tx, &user_id, &hash, now)
        .await
        .map_err(map_credential_error)?;
    if !crate::user_identifiers::has_any_directory(&mut tx, &user_id)
        .await
        .map_err(map_directory_error)?
    {
        OrganizationModule::set_profile_name_in_transaction(&mut tx, &user_id, name).await?;
    }
    user_tokens::retire_user_grants_in_transaction(&mut tx, &user_id).await?;
    Ok(sign_in_credentials::CredentialChange {
        user_id,
        transaction: tx,
    })
}

impl CredentialLinkEligibility {
    const fn needs_profile_guard(self) -> bool {
        matches!(self, Self::UnjoinedCredentialHolder)
    }
}

async fn require_eligible(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    eligibility: CredentialLinkEligibility,
) -> Result<(), CredentialLinkError> {
    match eligibility {
        CredentialLinkEligibility::AnyMember => Ok(()),
        CredentialLinkEligibility::UnjoinedCredentialHolder => {
            let has_sign_in_credential = sign_in_credentials::exists(&mut *tx, user_id).await?;
            if !is_eligible(tx, user_id, eligibility, has_sign_in_credential).await? {
                return Err(CredentialLinkError::InvalidLink);
            }
            Ok(())
        }
    }
}

async fn is_eligible(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    eligibility: CredentialLinkEligibility,
    has_sign_in_credential: bool,
) -> Result<bool, CredentialLinkError> {
    match eligibility {
        CredentialLinkEligibility::AnyMember => Ok(true),
        CredentialLinkEligibility::UnjoinedCredentialHolder => {
            if !has_sign_in_credential {
                return Ok(false);
            }
            let has_identifier = UserDirectory::has_upstream_identity_in_transaction(tx, user_id)
                .await
                .map_err(map_directory_error)?;
            Ok(!has_identifier)
        }
    }
}

/// Deletes any unused Credential Link held by `user` inside `tx`.
///
/// # Errors
///
/// Returns a database failure.
pub async fn delete_in_transaction(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<(), coral_db::Error> {
    repository::delete(tx, user).await
}

/// Deletes the Credential Link of the User whose Organization Membership the
/// removal ends, in the removal's transaction. A removal of a Workspace
/// Membership or of an Agent deletes nothing.
///
/// # Errors
///
/// Rejects a removal prepared in another transaction, and returns a database
/// failure.
pub async fn delete_for_access_removal_in_transaction(
    tx: &mut Transaction<'_>,
    context: &ChangeContext,
    prepared: &PreparedAccessRemoval,
) -> Result<(), crate::Error> {
    prepared.verify_transaction(tx, context)?;
    if let Some(user) = prepared.departing_organization_member() {
        repository::delete(tx, user).await?;
    }
    Ok(())
}

fn map_credential_error(error: SignInCredentialError) -> CredentialLinkError {
    match error {
        SignInCredentialError::Database(error) => CredentialLinkError::Database(error),
        SignInCredentialError::Organization(error) => CredentialLinkError::Organization(error),
        SignInCredentialError::CorruptData => CredentialLinkError::CorruptData,
        SignInCredentialError::Hashing => CredentialLinkError::Hashing,
    }
}

fn map_directory_error(error: crate::Error) -> CredentialLinkError {
    match error {
        crate::Error::Database(error) => CredentialLinkError::Database(error),
        crate::Error::Organization(error) => CredentialLinkError::Organization(error),
        crate::Error::CorruptData(_) => CredentialLinkError::CorruptData,
    }
}

fn prepare(now: UnixNanos) -> Result<(IssuedCredentialLink, Verifier), CredentialLinkError> {
    let expires_at = now
        .checked_add(CREDENTIAL_LINK_LIFETIME)
        .ok_or(CredentialLinkError::ClockOutOfRange)?;
    let (value, verifier) = generate_link()?;
    Ok((IssuedCredentialLink { value, expires_at }, verifier))
}

fn generate_link() -> Result<(CredentialLinkValue, Verifier), CredentialLinkError> {
    let mut bytes = Zeroizing::new([0_u8; 32]);
    SystemRandom::new()
        .fill(bytes.as_mut())
        .map_err(|_error| CredentialLinkError::Generation)?;
    let value = Zeroizing::new(format!(
        "{CREDENTIAL_LINK_PREFIX}{}",
        URL_SAFE_NO_PAD.encode(bytes.as_ref())
    ));
    let verifier = Verifier::of_non_empty(&value);
    Ok((CredentialLinkValue(value), verifier))
}

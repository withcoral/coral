//! The store for Sign-in Credentials.
//!
//! A Sign-in Credential is a password that one User sets and that Coral
//! checks itself. A User holds none or one. The store keeps an Argon2id hash
//! of the password, never the password. The hash is a PHC string that carries
//! its own parameters, so a check reads them from the stored value and a
//! later release can raise them.
//!
//! # Interface
//!
//! - [`NewPassword::parse`] applies the rules for a password, and
//!   [`NewPassword::hash`] hashes it.
//! - [`set_in_transaction`] sets or replaces the Sign-in Credential of a
//!   current member of the Organization, enabled or disabled.
//! - [`check`] compares a presented password with the stored hash.
//! - [`check_sign_in`] checks an email and password at an instant, counts
//!   failed attempts in a row, and enforces the wait between them.
//! - [`delete_in_transaction`] deletes one, and
//!   [`delete_for_access_removal_in_transaction`] deletes the one of a User
//!   whose Organization Membership a removal ends.
//!
//! # Invariants
//!
//! A hash is computed on a blocking thread and never inside a database
//! transaction. A set holds the User's Organization Membership, so a removal
//! and a set commit one at a time and a removed User keeps no Sign-in
//! Credential. No password and no hash reaches a `Debug` output or an error.

pub(crate) mod repository;
#[cfg(test)]
mod tests;

use std::fmt;
use std::time::Duration;

use argon2::{Algorithm, Argon2, Params, PasswordHasher as _, PasswordVerifier as _, Version};
use coral_db::{Database, RowLock, Transaction, UnixNanos};
use coral_workspace::{ChangeContext, Denial, OrganizationModule, PreparedAccessRemoval};
use sha2::{Digest as _, Sha256};
use unicode_normalization::UnicodeNormalization as _;
use zeroize::Zeroizing;

use crate::UserId;

/// The fewest characters in a password, after NFC normalization.
pub const MIN_PASSWORD_CHARS: usize = 8;
/// The most characters in a password, after NFC normalization.
pub const MAX_PASSWORD_CHARS: usize = 256;

/// Argon2id with 19 MiB of memory, 2 passes and 1 lane: the parameters of a
/// new hash. A stored hash keeps the parameters it was made with.
const PARAMS: Params = match Params::new(19 * 1024, 2, 1, None) {
    Ok(params) => params,
    Err(_) => panic!("the Argon2 parameters are valid"),
};

/// A dummy Argon2id PHC string with [`PARAMS`], used when an email matches no
/// single eligible current member without an upstream identity, a member has no
/// Sign-in Credential, or a password is over [`MAX_PASSWORD_CHARS`], so those
/// refusals do the same work as a wrong password. Its verification result is
/// never accepted.
const DUMMY_HASH: &str = "$argon2id$v=19$m=19456,t=2,p=1$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

/// Failed attempts in a row before a wait begins.
const FREE_FAILED_ATTEMPTS: i64 = 5;
/// The longest wait between failed attempts.
const MAX_WAIT: Duration = Duration::from_secs(60);

/// A failure of the store. It never holds a password or a hash.
#[derive(Debug, thiserror::Error)]
pub enum SignInCredentialError {
    /// The database failed.
    #[error(transparent)]
    Database(#[from] coral_db::Error),
    /// The hold on the User's Organization Membership failed: the Membership
    /// is removed or missing, or the database failed.
    #[error(transparent)]
    Organization(#[from] coral_workspace::Error),
    /// A stored hash does not decode, or lacks its salt or its output.
    #[error("a stored Sign-in Credential is corrupt")]
    CorruptData,
    /// The hash could not be computed.
    #[error("the Sign-in Credential could not be hashed")]
    Hashing,
}

impl SignInCredentialError {
    /// The database error behind this one, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Database(error) => Some(error),
            Self::Organization(error) => error.database_error(),
            Self::CorruptData | Self::Hashing => None,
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
            Self::Database(error) => Ok(error),
            Self::Organization(error) => error.into_database_error().map_err(Self::Organization),
            Self::CorruptData | Self::Hashing => Err(self),
        }
    }

    /// The Workspace refusal this error wraps, if any.
    #[must_use]
    pub const fn workspace_refusal(&self) -> Option<coral_workspace::AuthorityRefusal> {
        match self {
            Self::Organization(error) => error.refusal(),
            Self::Database(_) | Self::CorruptData | Self::Hashing => None,
        }
    }
}

/// A password that breaks the rules for a password.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PasswordRefusal {
    /// It has fewer than [`MIN_PASSWORD_CHARS`] characters.
    #[error("a password has at least {MIN_PASSWORD_CHARS} characters")]
    TooShort,
    /// It has more than [`MAX_PASSWORD_CHARS`] characters.
    #[error("a password has at most {MAX_PASSWORD_CHARS} characters")]
    TooLong,
}

/// A password that keeps the rules: 8 to 256 characters of any Unicode,
/// normalized to NFC. There is no other rule.
pub struct NewPassword(Zeroizing<String>);

impl NewPassword {
    /// Normalizes `password` to NFC and checks its length.
    ///
    /// # Errors
    ///
    /// Refuses a password that is too short or too long.
    pub fn parse(password: &str) -> Result<Self, PasswordRefusal> {
        let normalized = normalize(password);
        match normalized.chars().count() {
            n if n < MIN_PASSWORD_CHARS => Err(PasswordRefusal::TooShort),
            n if n > MAX_PASSWORD_CHARS => Err(PasswordRefusal::TooLong),
            _ => Ok(Self(normalized)),
        }
    }

    /// Hashes the password with a new random salt, on a blocking thread.
    ///
    /// # Errors
    ///
    /// [`SignInCredentialError::Hashing`] when the salt or the hash cannot be made.
    pub async fn hash(&self) -> Result<PasswordHash, SignInCredentialError> {
        let password = self.0.clone();
        let phc = tokio::task::spawn_blocking(move || hash_blocking(password.as_bytes()))
            .await
            .map_err(|_join_error| SignInCredentialError::Hashing)??;
        Ok(PasswordHash(phc))
    }
}

impl fmt::Debug for NewPassword {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("NewPassword(<redacted>)")
    }
}

/// The hash of a password, as the store writes and reads it.
pub struct PasswordHash(String);

impl fmt::Debug for PasswordHash {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PasswordHash(<redacted>)")
    }
}

/// What a check of a presented password found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PasswordCheck {
    /// The password matches the User's Sign-in Credential.
    Matches,
    /// The User holds a Sign-in Credential, and the password does not match.
    DoesNotMatch,
    /// The User holds no Sign-in Credential.
    NoCredential,
}

/// What a sign-in check by email and password found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInCheck {
    /// The email and password match this current Organization Member's Sign-in
    /// Credential, and the Member holds no upstream identity.
    Matched(UserId),
    /// The email matched no single current Organization Member without an
    /// upstream identity, the Member holds no Sign-in Credential, or the
    /// password did not match.
    Invalid,
    /// Too many failed attempts in a row; wait the given span before trying
    /// again.
    Wait(Duration),
}

/// A successful credential replacement awaiting the caller's remaining writes.
/// Dropping the transaction rolls back the entire change.
#[must_use]
pub struct CredentialChange<'db> {
    /// The User whose credential was set.
    pub user_id: UserId,
    /// Holds the User's Organization Membership through commit.
    pub transaction: Transaction<'db>,
}

/// Sets or replaces the Sign-in Credential of `user`, and clears the count of
/// failed attempts. The User may be disabled, but must hold a current
/// Organization Membership, which this holds through the caller's commit.
///
/// # Errors
///
/// Denies a User with no current Organization Membership, and writes nothing
/// then.
pub async fn set_in_transaction(
    tx: &mut Transaction<'_>,
    user: &UserId,
    hash: &PasswordHash,
    set_at: UnixNanos,
) -> Result<(), SignInCredentialError> {
    OrganizationModule::hold_current_membership_in_transaction(tx, user).await?;
    repository::upsert(tx, user, hash, set_at).await?;
    Ok(())
}

/// Checks `presented` against the Sign-in Credential of `user`. The password
/// is normalized to NFC first, as when it was set.
///
/// # Errors
///
/// [`SignInCredentialError::CorruptData`] for a stored hash that cannot be
/// checked, [`SignInCredentialError::Database`] when the read fails, and
/// [`SignInCredentialError::Hashing`] when the check cannot run.
pub async fn check(
    database: &Database,
    user: &UserId,
    presented: &str,
) -> Result<PasswordCheck, SignInCredentialError> {
    let Some(stored) = repository::find_hash(database, user).await? else {
        return Ok(PasswordCheck::NoCredential);
    };
    let presented = normalize(presented);
    if presented.chars().count() > MAX_PASSWORD_CHARS {
        // No password that the rules admit is this long.
        return Ok(PasswordCheck::DoesNotMatch);
    }
    tokio::task::spawn_blocking(move || verify_blocking(presented.as_bytes(), &stored))
        .await
        .map_err(|_join_error| SignInCredentialError::Hashing)?
}

/// Checks `email` and `presented` at `now` against the one current
/// Organization Member without an upstream identity who holds that email,
/// trimming spaces and ignoring ASCII case.
///
/// Current Members who already hold a User Identifier or legacy `users.subject`
/// are excluded before matching. A wrong email, an ambiguous email among
/// remaining eligible Members, a Member with no Sign-in Credential, and a wrong
/// password each return [`SignInCheck::Invalid`] after the same Argon2id work,
/// computed off the Tokio runtime and never inside a database transaction.
/// Failed attempts in a row are counted per User: after 5, the next attempt
/// waits 1 second, doubling up to 1 minute. An attempt during the wait is
/// refused with [`SignInCheck::Wait`] carrying the time that is left, without
/// changing the count. A match resets the count.
///
/// # Errors
///
/// [`SignInCredentialError::CorruptData`] for a stored hash that cannot be
/// checked, [`SignInCredentialError::Database`] or
/// [`SignInCredentialError::Organization`] when persistence fails, and
/// [`SignInCredentialError::Hashing`] when verification cannot run.
pub async fn check_sign_in(
    database: &Database,
    email: &str,
    presented: &str,
    now: UnixNanos,
) -> Result<SignInCheck, SignInCredentialError> {
    let candidate = read_sign_in_candidate(database, email).await?;
    let Some((user_id, stored)) = candidate else {
        verify_dummy(normalize(presented)).await?;
        return Ok(SignInCheck::Invalid);
    };
    if let Some(remaining) = stored.active_wait(now) {
        return Ok(SignInCheck::Wait(remaining));
    }
    let verified = stored.verify(presented).await?;
    commit_sign_in_outcome(database, email, user_id, &stored, verified, now).await
}

impl crate::UserDirectory {
    /// Checks `email` and `presented` at `now` against this directory's
    /// Sign-in Credentials.
    ///
    /// See [`check_sign_in`] for timing, failure counting, and wait rules.
    ///
    /// # Errors
    ///
    /// Returns any failure from [`check_sign_in`].
    pub async fn check_sign_in(
        &self,
        email: &str,
        presented: &str,
        now: UnixNanos,
    ) -> Result<SignInCheck, SignInCredentialError> {
        check_sign_in(&self.database, email, presented, now).await
    }
}

async fn commit_sign_in_outcome(
    database: &Database,
    email: &str,
    user_id: UserId,
    checked: &repository::StoredCredential,
    verified: PasswordCheck,
    now: UnixNanos,
) -> Result<SignInCheck, SignInCredentialError> {
    let mut tx = database.begin().await?;
    if !hold_unique_email_member(&mut tx, email, &user_id).await? {
        tx.commit().await?;
        return Ok(SignInCheck::Invalid);
    }
    let Some(current) = hold_matching_credential_in_transaction(&mut tx, &user_id, checked).await?
    else {
        tx.commit().await?;
        return Ok(SignInCheck::Invalid);
    };
    if let Some(remaining) = current
        .clamp_or_active_wait_in_transaction(&mut tx, &user_id, now)
        .await?
    {
        tx.commit().await?;
        return Ok(SignInCheck::Wait(remaining));
    }
    let outcome = match verified {
        PasswordCheck::Matches => {
            if current.failed_attempts != 0 || current.last_failed_at.is_some() {
                repository::set_failures(&mut tx, &user_id, 0, None).await?;
            }
            SignInCheck::Matched(user_id)
        }
        PasswordCheck::DoesNotMatch => {
            current
                .record_failed_attempt_in_transaction(&mut tx, &user_id, now)
                .await?;
            SignInCheck::Invalid
        }
        PasswordCheck::NoCredential => unreachable!("checked against a stored hash"),
    };
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) type CredentialFingerprint = [u8; 32];
pub(crate) use repository::StoredCredential;

pub(crate) async fn read_stored_credential(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<Option<StoredCredential>, coral_db::Error> {
    repository::find_credential(tx, user, RowLock::None).await
}

pub(crate) async fn hold_matching_credential_in_transaction(
    tx: &mut Transaction<'_>,
    user: &UserId,
    checked: &StoredCredential,
) -> Result<Option<StoredCredential>, coral_db::Error> {
    Ok(repository::find_credential(tx, user, RowLock::Exclusive)
        .await?
        .filter(|current| same_credential(current, checked)))
}

impl StoredCredential {
    pub(crate) fn fingerprint(&self) -> CredentialFingerprint {
        Sha256::digest(self.password_hash.0.as_bytes()).into()
    }

    pub(crate) fn active_wait(&self, now: UnixNanos) -> Option<Duration> {
        wait_remaining(self, now)
    }

    pub(crate) async fn verify(
        &self,
        presented: &str,
    ) -> Result<PasswordCheck, SignInCredentialError> {
        let presented = normalize(presented);
        if presented.chars().count() > MAX_PASSWORD_CHARS {
            verify_dummy(presented).await?;
            return Ok(PasswordCheck::DoesNotMatch);
        }
        let stored = PasswordHash(self.password_hash.0.clone());
        tokio::task::spawn_blocking(move || verify_blocking(presented.as_bytes(), &stored))
            .await
            .map_err(|_join_error| SignInCredentialError::Hashing)?
    }

    pub(crate) async fn clamp_or_active_wait_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        user_id: &UserId,
        now: UnixNanos,
    ) -> Result<Option<Duration>, coral_db::Error> {
        let wait = wait_for_failures(self.failed_attempts);
        if !wait.is_zero() && self.last_failed_at.is_some_and(|last| now < last) {
            repository::set_failures(tx, user_id, self.failed_attempts, Some(now)).await?;
            return Ok(Some(wait));
        }
        Ok(wait_remaining(self, now))
    }

    pub(crate) async fn record_failed_attempt_in_transaction(
        &self,
        tx: &mut Transaction<'_>,
        user_id: &UserId,
        now: UnixNanos,
    ) -> Result<(), coral_db::Error> {
        let next_attempts = self.failed_attempts.max(0).saturating_add(1);
        repository::set_failures(tx, user_id, next_attempts, Some(now)).await
    }
}

async fn hold_unique_email_member(
    tx: &mut Transaction<'_>,
    email: &str,
    user_id: &UserId,
) -> Result<bool, SignInCredentialError> {
    match OrganizationModule::hold_current_membership_in_transaction(tx, user_id).await {
        Ok(()) => {}
        Err(coral_workspace::Error::PermissionDenied(Denial::NoOrganizationMembership)) => {
            return Ok(false);
        }
        Err(error) => return Err(SignInCredentialError::Organization(error)),
    }
    let members = eligible_email_members(tx, email).await?;
    Ok(matches!(members.as_slice(), [id] if id == user_id))
}

async fn eligible_email_members(
    tx: &mut Transaction<'_>,
    email: &str,
) -> Result<Vec<UserId>, SignInCredentialError> {
    let members: Vec<UserId> =
        OrganizationModule::current_members_by_email_in_transaction(tx, email)
            .await?
            .into_iter()
            .map(|(candidate, _)| candidate)
            .collect();
    if members.is_empty() {
        return Ok(members);
    }
    let with_upstream = crate::repository::current_member_identifier_holders_with_email(tx, email)
        .await
        .map_err(|error| match error.into_database_error() {
            Ok(database_error) => SignInCredentialError::Database(database_error),
            Err(_) => SignInCredentialError::CorruptData,
        })?;
    Ok(members
        .into_iter()
        .filter(|candidate| !with_upstream.contains(candidate))
        .collect())
}

fn same_credential(
    left: &repository::StoredCredential,
    right: &repository::StoredCredential,
) -> bool {
    left.password_hash.0 == right.password_hash.0 && left.set_at == right.set_at
}

fn wait_for_failures(failed_attempts: i64) -> Duration {
    if failed_attempts < FREE_FAILED_ATTEMPTS {
        return Duration::ZERO;
    }
    let shift = u32::try_from(failed_attempts - FREE_FAILED_ATTEMPTS).unwrap_or(u32::MAX);
    let seconds = 1_u64.checked_shl(shift).unwrap_or(u64::MAX);
    Duration::from_secs(seconds).min(MAX_WAIT)
}

fn wait_remaining(credential: &repository::StoredCredential, now: UnixNanos) -> Option<Duration> {
    let wait = wait_for_failures(credential.failed_attempts);
    if wait.is_zero() {
        return None;
    }
    let last = credential.last_failed_at?;
    if now < last {
        return None;
    }
    let remaining = last.saturating_add(wait).saturating_duration_since(now);
    (!remaining.is_zero()).then_some(remaining)
}

async fn read_sign_in_candidate(
    database: &Database,
    email: &str,
) -> Result<Option<(UserId, repository::StoredCredential)>, SignInCredentialError> {
    let mut tx = database.begin_read_snapshot().await?;
    let mut members = eligible_email_members(&mut tx, email).await?;
    let candidate = if members.len() == 1 {
        let user_id = members.remove(0);
        repository::find_credential(&mut tx, &user_id, RowLock::None)
            .await?
            .map(|credential| (user_id, credential))
    } else {
        None
    };
    tx.commit().await?;
    Ok(candidate)
}

async fn verify_dummy(presented: Zeroizing<String>) -> Result<(), SignInCredentialError> {
    tokio::task::spawn_blocking(move || verify_dummy_blocking(presented.as_bytes()))
        .await
        .map_err(|_join_error| SignInCredentialError::Hashing)?
}

fn verify_dummy_blocking(presented: &[u8]) -> Result<(), SignInCredentialError> {
    let dummy = argon2::PasswordHash::new(DUMMY_HASH)
        .map_err(|_undecodable| SignInCredentialError::Hashing)?;
    match Argon2::default().verify_password(presented, &dummy) {
        Ok(()) | Err(argon2::password_hash::Error::PasswordInvalid) => Ok(()),
        Err(_unusable) => Err(SignInCredentialError::Hashing),
    }
}

/// Deletes the Sign-in Credential of `user`, and says whether there was one.
///
/// # Errors
///
/// Returns a database failure.
pub async fn delete_in_transaction(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<bool, SignInCredentialError> {
    Ok(delete_raw_in_transaction(tx, user).await?)
}

pub(crate) async fn delete_raw_in_transaction(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<bool, coral_db::Error> {
    repository::delete(tx, user).await
}

pub(crate) async fn exists(
    executor: impl coral_db::QueryExecutor,
    user: &UserId,
) -> Result<bool, coral_db::Error> {
    repository::exists(executor, user).await
}

pub(crate) async fn holders_among(
    tx: &mut Transaction<'_>,
    users: &[&UserId],
) -> Result<std::collections::HashSet<UserId>, crate::Error> {
    repository::holders_among(tx, users).await
}

pub(crate) async fn has_unjoined_current_member(
    tx: &mut Transaction<'_>,
) -> Result<bool, coral_db::Error> {
    repository::has_unjoined_current_member(tx).await
}

/// Deletes the Sign-in Credential of the User whose Organization Membership
/// the removal ends, in the removal's transaction. A removal of a Workspace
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

/// Normalizes to NFC, and stops one character past the longest password, so
/// that a longer input is refused without normalizing all of it.
fn normalize(password: &str) -> Zeroizing<String> {
    Zeroizing::new(password.nfc().take(MAX_PASSWORD_CHARS + 1).collect())
}

fn hash_blocking(password: &[u8]) -> Result<String, SignInCredentialError> {
    let salt = argon2::password_hash::try_generate_salt()
        .map_err(|_rng| SignInCredentialError::Hashing)?;
    let hash = Argon2::new(Algorithm::Argon2id, Version::V0x13, PARAMS)
        .hash_password_with_salt(password, &salt)
        .map_err(|_failed| SignInCredentialError::Hashing)?;
    Ok(hash.to_string())
}

/// Hashes `presented` with the algorithm, version and parameters of `stored`,
/// and compares the outputs in constant time.
fn verify_blocking(
    presented: &[u8],
    stored: &PasswordHash,
) -> Result<PasswordCheck, SignInCredentialError> {
    let stored = argon2::PasswordHash::new(&stored.0)
        .map_err(|_undecodable| SignInCredentialError::CorruptData)?;
    // A value without a salt or an output would be checked as a wrong password.
    if stored.salt.is_none() || stored.hash.is_none() {
        return Err(SignInCredentialError::CorruptData);
    }
    match Argon2::default().verify_password(presented, &stored) {
        Ok(()) => Ok(PasswordCheck::Matches),
        Err(argon2::password_hash::Error::PasswordInvalid) => Ok(PasswordCheck::DoesNotMatch),
        Err(_unusable) => Err(SignInCredentialError::CorruptData),
    }
}

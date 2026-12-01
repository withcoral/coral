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

mod repository;
#[cfg(test)]
mod tests;

use std::fmt;

use argon2::{Algorithm, Argon2, Params, PasswordHasher as _, PasswordVerifier as _, Version};
use coral_db::{Database, Transaction, UnixNanos};
use coral_workspace::{ChangeContext, OrganizationModule, PreparedAccessRemoval};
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

/// Deletes the Sign-in Credential of `user`, and says whether there was one.
///
/// # Errors
///
/// Returns a database failure.
pub async fn delete_in_transaction(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<bool, SignInCredentialError> {
    Ok(repository::delete(tx, user).await?)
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

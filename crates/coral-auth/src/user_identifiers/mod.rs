//! The store for User Identifiers.
//!
//! A User Identifier is one name that an Identity Provider or a Directory uses
//! for a User. The Coral User ID is the key of a User, and each identifier is
//! a row that points at it. One identifier belongs to at most one User, and a
//! User holds at most one of each kind. An identifier finds its User and grants
//! no authority.

pub(crate) mod repository;
#[cfg(test)]
pub(crate) mod tests;

use std::collections::HashSet;

use coral_db::{QueryExecutor, Transaction, UnixNanos};

use crate::{Error, UserId};

/// The kind of a [`UserIdentifier`]: the channel in which an Identity Provider
/// or Directory uses that name for a person.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UserIdentifierKind {
    /// The `sub` of an OIDC sign-in.
    Subject,
    /// The value of a `NameID`: the name of a person at a sign-in that has no
    /// Subject.
    NameId,
    /// The `userName` supplied by a Directory (case-insensitively unique across
    /// the deployment, stored with its exact original bytes).
    DirectoryUserName,
    /// The optional `externalId` supplied by a Directory (byte-exact unique
    /// across the deployment).
    DirectoryExternalId,
}

impl UserIdentifierKind {
    /// The stored `user_identifiers.kind` string for this kind.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Subject => "subject",
            Self::NameId => "name_id",
            Self::DirectoryUserName => "directory_user_name",
            Self::DirectoryExternalId => "directory_external_id",
        }
    }

    /// Whether this kind identifies a person at sign-in through an Identity
    /// Provider (`Subject` or `NameId`).
    #[must_use]
    pub const fn is_sign_in_identifier(self) -> bool {
        matches!(self, Self::Subject | Self::NameId)
    }

    /// Whether this kind is supplied by a Directory (`DirectoryUserName` or
    /// `DirectoryExternalId`).
    #[must_use]
    pub const fn is_directory_identifier(self) -> bool {
        matches!(self, Self::DirectoryUserName | Self::DirectoryExternalId)
    }
}

/// The kind of a Directory-owned [`UserIdentifier`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DirectoryIdentifierKind {
    /// The Directory's `userName` (`directory_user_name`).
    UserName,
    /// The Directory's optional `externalId` (`directory_external_id`).
    ExternalId,
}

impl DirectoryIdentifierKind {
    /// Converts this Directory kind into its [`UserIdentifierKind`].
    #[must_use]
    pub const fn into_user_identifier_kind(self) -> UserIdentifierKind {
        match self {
            Self::UserName => UserIdentifierKind::DirectoryUserName,
            Self::ExternalId => UserIdentifierKind::DirectoryExternalId,
        }
    }
}

impl From<DirectoryIdentifierKind> for UserIdentifierKind {
    fn from(kind: DirectoryIdentifierKind) -> Self {
        kind.into_user_identifier_kind()
    }
}

/// Target Identity Provider sign-in channel matched when adopting an existing
/// User during Directory creation (ADR 0049).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DirectorySignInTarget {
    /// OIDC `sub` bound to a specific configured OIDC `issuer`. Adoption
    /// refuses any matched User whose stored `users.issuer` differs.
    OidcSubject {
        /// Configured OIDC issuer URL that owns the sign-in channel.
        issuer: String,
    },
    /// Non-Subject `NameID` sign-in identifier.
    NameId,
}

impl DirectorySignInTarget {
    /// Sign-in identifier kind queried in `user_identifiers`.
    #[must_use]
    pub const fn sign_in_kind(&self) -> UserIdentifierKind {
        match self {
            Self::OidcSubject { .. } => UserIdentifierKind::Subject,
            Self::NameId => UserIdentifierKind::NameId,
        }
    }

    /// Configured OIDC issuer URL, when targeting OIDC `Subject`.
    #[must_use]
    pub fn oidc_issuer(&self) -> Option<&str> {
        match self {
            Self::OidcSubject { issuer } => Some(issuer.as_str()),
            Self::NameId => None,
        }
    }
}

/// A case-insensitive identifier lookup hit, carrying the exact stored bytes
/// so callers can distinguish exact byte-for-byte matches from case mismatches
/// or ambiguous candidates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserIdentifierMatch {
    /// Stable Coral User ID holding the identifier.
    pub user_id: UserId,
    /// Exact identifier bytes stored in `user_identifiers` (or legacy
    /// `users.subject`).
    pub value: String,
}

/// A case-insensitive sign-in identifier lookup hit.
pub type SignInIdentifierMatch = UserIdentifierMatch;

/// A case-insensitive `directory_user_name` lookup hit.
pub type DirectoryUserNameMatch = UserIdentifierMatch;

/// Directory-owned identifiers stored for one Coral User.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoredDirectoryIdentifiers {
    /// Exact `directory_user_name` stored in `user_identifiers`, when present.
    pub user_name: Option<String>,
    /// Exact `directory_external_id` stored in `user_identifiers`, when present.
    pub external_id: Option<String>,
}

/// Failure updating a User's Directory identifier in `user_identifiers`.
#[derive(Debug, thiserror::Error)]
pub enum DirectoryIdentifierError {
    /// Another User already holds this Directory identifier (matched
    /// case-insensitively for `DirectoryUserName` and byte-for-byte for
    /// `DirectoryExternalId`).
    #[error("Directory identifier is already held by another User")]
    Conflict,
    /// Persistent identifier data violated the store's invariants.
    #[error("User Identifier store contains corrupt data: {0}")]
    CorruptData(String),
    /// The persistence Adapter failed.
    #[error(transparent)]
    Database(#[from] coral_db::Error),
}

impl DirectoryIdentifierError {
    /// The database error behind this one, if any.
    #[must_use]
    pub const fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Database(error) => Some(error),
            Self::Conflict | Self::CorruptData(_) => None,
        }
    }

    /// The database error behind this one, by value, or this error back when it
    /// holds none. [`Self::database_error`] says which it is.
    ///
    /// # Errors
    ///
    /// Returns the error itself when no database error is behind it.
    pub fn into_database_error(self) -> Result<coral_db::Error, Self> {
        match self {
            Self::Database(error) => Ok(error),
            Self::Conflict | Self::CorruptData(_) => Err(self),
        }
    }
}

/// One name that an Identity Provider or Directory uses for a User. The value
/// is stored and compared by its bytes unless a Directory lookup explicitly
/// folds case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UserIdentifier<'a> {
    kind: UserIdentifierKind,
    value: &'a str,
}

impl<'a> UserIdentifier<'a> {
    /// Names `value` as an identifier of `kind`.
    #[must_use]
    pub const fn new(kind: UserIdentifierKind, value: &'a str) -> Self {
        Self { kind, value }
    }

    /// The channel of the identifier.
    #[must_use]
    pub const fn kind(self) -> UserIdentifierKind {
        self.kind
    }

    /// The value, as the Identity Provider or Directory sent it.
    #[must_use]
    pub const fn value(self) -> &'a str {
        self.value
    }
}

/// What the store did with a request to link an identifier to a User.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LinkOutcome {
    /// The store now holds the identifier for the User.
    Linked,
    /// The User held this identifier already.
    AlreadyLinked,
    /// Another User holds the identifier. Nothing changed. This is the answer
    /// also when the User holds another identifier of this kind.
    HeldBy(UserId),
    /// Nobody holds the identifier, and the User holds another one of this
    /// kind. Nothing changed.
    UserHoldsAnother,
}

/// Whether any User in the deployment holds an Identity Provider sign-in
/// identifier (`subject` or `name_id`) in the store.
pub(crate) async fn any_sign_in_exists(
    executor: impl QueryExecutor,
) -> Result<bool, coral_db::Error> {
    repository::any_of_kinds_exists(executor, &repository::SIGN_IN_KIND_NAMES).await
}

/// Finds the User that holds `identifier`, by its exact value.
pub(crate) async fn find(
    executor: impl QueryExecutor,
    identifier: UserIdentifier<'_>,
) -> Result<Option<UserId>, Error> {
    repository::find(executor, identifier).await
}

/// Case-insensitively finds the User holding `directory_user_name`, returning
/// both `UserId` and the stored exact bytes.
pub(crate) async fn find_directory_user_name(
    executor: impl QueryExecutor,
    value: &str,
) -> Result<Option<UserIdentifierMatch>, Error> {
    repository::find_directory_user_name(executor, value).await
}

/// Case-insensitively finds every User holding a stored `directory_external_id`
/// matching `value` under Rust Unicode `str::to_lowercase()`, returning each
/// holder's `UserId` and stored exact bytes so callers can enforce exact
/// byte-for-byte uniqueness with no case mismatch or second case-equivalent
/// candidate.
pub(crate) async fn find_directory_external_id_candidates(
    tx: &mut Transaction<'_>,
    value: &str,
) -> Result<Vec<UserIdentifierMatch>, Error> {
    repository::find_directory_external_id_candidates(tx, value).await
}

/// Case-insensitively finds every User holding a stored sign-in identifier of
/// `kind` (`Subject` or `NameId`) matching `value` under Rust Unicode
/// `str::to_lowercase()`, returning each holder's `UserId` and stored exact
/// bytes. Non-sign-in kinds return an empty list.
pub(crate) async fn find_sign_in_candidates(
    tx: &mut Transaction<'_>,
    kind: UserIdentifierKind,
    value: &str,
) -> Result<Vec<UserIdentifierMatch>, Error> {
    repository::find_sign_in_candidates(tx, kind, value).await
}

/// Whether `user_id` holds any User Identifier in the store (sign-in or Directory).
pub(crate) async fn has_any(executor: impl QueryExecutor, user_id: &UserId) -> Result<bool, Error> {
    repository::has_any(executor, user_id).await
}

/// Whether `user_id` holds any Identity Provider sign-in identifier (`subject`
/// or `name_id`) in the store.
pub(crate) async fn has_any_sign_in(
    executor: impl QueryExecutor,
    user_id: &UserId,
) -> Result<bool, Error> {
    repository::has_any_of_kinds(executor, user_id, &repository::SIGN_IN_KIND_NAMES).await
}

/// Whether `user_id` holds any Directory identifier (`directory_user_name` or
/// `directory_external_id`) in the store.
pub(crate) async fn has_any_directory(
    executor: impl QueryExecutor,
    user_id: &UserId,
) -> Result<bool, Error> {
    repository::has_any_of_kinds(executor, user_id, &repository::DIRECTORY_KIND_NAMES).await
}

/// The Users among `users` holding any Directory identifier, read in one statement.
pub(crate) async fn directory_holders_among(
    tx: &mut Transaction<'_>,
    users: &[&UserId],
) -> Result<HashSet<UserId>, Error> {
    repository::holders_of_kinds_among(tx, users, &repository::DIRECTORY_KIND_NAMES).await
}

/// Whether `user_id` holds an identifier of `kind` in the store.
pub(crate) async fn has_kind(
    executor: impl QueryExecutor,
    user_id: &UserId,
    kind: UserIdentifierKind,
) -> Result<bool, Error> {
    repository::has_kind(executor, user_id, kind).await
}

/// Every `(kind, value)` stored for `user_id`.
pub(crate) async fn list_for_user(
    executor: impl QueryExecutor,
    user_id: &UserId,
) -> Result<Vec<(UserIdentifierKind, String)>, Error> {
    repository::list_for_user(executor, user_id).await
}

/// Directory identifiers stored for `user_id`.
pub(crate) async fn directory_identifiers(
    executor: impl QueryExecutor,
    user_id: &UserId,
) -> Result<StoredDirectoryIdentifiers, Error> {
    let mut stored = StoredDirectoryIdentifiers::default();
    for (kind, value) in repository::list_for_user(executor, user_id).await? {
        match kind {
            UserIdentifierKind::DirectoryUserName => stored.user_name = Some(value),
            UserIdentifierKind::DirectoryExternalId => stored.external_id = Some(value),
            UserIdentifierKind::Subject | UserIdentifierKind::NameId => {}
        }
    }
    Ok(stored)
}

/// Sets or replaces `user_id`'s Directory identifier of `kind` to `value`
/// inside `tx`, returning `true` if inserted or replaced and `false` if
/// `user_id` already held those exact bytes.
pub(crate) async fn set_directory_identifier(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    kind: DirectoryIdentifierKind,
    value: &str,
    linked_at: UnixNanos,
) -> Result<bool, DirectoryIdentifierError> {
    let id_kind = kind.into_user_identifier_kind();
    let identifier = UserIdentifier::new(id_kind, value);
    for _ in 0..2 {
        let existing = repository::find_value_for_user(&mut *tx, user_id, id_kind).await?;
        if existing.as_deref() == Some(value) {
            return Ok(false);
        }
        if conflicting_directory_holder(tx, user_id, kind, value).await? {
            return Err(DirectoryIdentifierError::Conflict);
        }
        if existing.is_some() {
            match repository::update_value(tx, user_id, id_kind, value, linked_at).await {
                Ok(true) => return Ok(true),
                Ok(false) => {}
                Err(error) if error.is_unique_violation() => {
                    return Err(DirectoryIdentifierError::Conflict);
                }
                Err(error) => return Err(DirectoryIdentifierError::Database(error)),
            }
        }
        if repository::insert(tx, identifier, user_id, linked_at)
            .await
            .map_err(map_directory_lookup_error)?
        {
            return Ok(true);
        }
        match repository::find_value_for_user(&mut *tx, user_id, id_kind).await? {
            Some(current) if current == value => return Ok(false),
            // Another transaction concurrently inserted a different value for
            // `(user_id, id_kind)`; retry once to replace it via `UPDATE`.
            Some(_) => {}
            None => return Err(DirectoryIdentifierError::Conflict),
        }
    }
    Err(DirectoryIdentifierError::Conflict)
}

async fn conflicting_directory_holder(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    kind: DirectoryIdentifierKind,
    value: &str,
) -> Result<bool, DirectoryIdentifierError> {
    let holder = match kind {
        DirectoryIdentifierKind::UserName => repository::find_directory_user_name(&mut *tx, value)
            .await
            .map_err(map_directory_lookup_error)?
            .map(|matched| matched.user_id),
        DirectoryIdentifierKind::ExternalId => {
            repository::find(&mut *tx, UserIdentifier::new(kind.into(), value))
                .await
                .map_err(map_directory_lookup_error)?
        }
    };
    Ok(holder.as_ref().is_some_and(|holder| holder != user_id))
}

/// Removes `user_id`'s Directory identifier of `kind`, reporting whether one
/// existed. Sign-in identifiers cannot be named by `DirectoryIdentifierKind`.
pub(crate) async fn remove_directory_identifier(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    kind: DirectoryIdentifierKind,
) -> Result<bool, coral_db::Error> {
    repository::delete_for_user(tx, user_id, kind.into_user_identifier_kind()).await
}

/// Links `identifier` to `user_id` unless any uniqueness rule refuses it,
/// and says which case it met.
pub(crate) async fn link(
    transaction: &mut Transaction<'_>,
    identifier: UserIdentifier<'_>,
    user_id: &UserId,
    linked_at: UnixNanos,
) -> Result<LinkOutcome, Error> {
    if repository::insert(transaction, identifier, user_id, linked_at).await? {
        return Ok(LinkOutcome::Linked);
    }
    // The insert met a row of a uniqueness rule. For `DirectoryUserName`, the
    // partial unique index folds case so another User may hold a case variant.
    if identifier.kind() == UserIdentifierKind::DirectoryUserName {
        return Ok(
            match repository::find_directory_user_name(&mut *transaction, identifier.value())
                .await?
            {
                Some(matched) if &matched.user_id == user_id => {
                    if matched.value == identifier.value() {
                        LinkOutcome::AlreadyLinked
                    } else {
                        LinkOutcome::UserHoldsAnother
                    }
                }
                Some(matched) => LinkOutcome::HeldBy(matched.user_id),
                None => LinkOutcome::UserHoldsAnother,
            },
        );
    }
    Ok(
        match repository::find(&mut *transaction, identifier).await? {
            Some(holder) if &holder == user_id => LinkOutcome::AlreadyLinked,
            Some(holder) => LinkOutcome::HeldBy(holder),
            None => LinkOutcome::UserHoldsAnother,
        },
    )
}

fn map_directory_lookup_error(error: Error) -> DirectoryIdentifierError {
    match error.into_database_error() {
        Ok(database_error) => DirectoryIdentifierError::Database(database_error),
        Err(Error::CorruptData(message)) => DirectoryIdentifierError::CorruptData(message),
        Err(other) => DirectoryIdentifierError::CorruptData(other.to_string()),
    }
}

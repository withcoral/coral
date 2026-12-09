//! The store for User Identifiers.
//!
//! A User Identifier is one name that the Identity Provider uses for a User.
//! The Coral User ID is the key of a User, and each identifier is a row that
//! points at it. One identifier belongs to at most one User, and a User holds
//! at most one of each kind. An identifier finds its User and grants no
//! authority. Every sign-in finds its User here.

pub(crate) mod repository;
#[cfg(test)]
pub(crate) mod tests;

use coral_db::{Database, QueryExecutor, Transaction, UnixNanos};

use crate::{Error, UserId};

/// The kind of a [`UserIdentifier`]: the channel in which the Identity
/// Provider uses that name for a person.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UserIdentifierKind {
    /// The `sub` of an OIDC sign-in.
    Subject,
    /// The value of a `NameID`: the name of a person at a sign-in that has no
    /// Subject.
    NameId,
}

/// One name that the Identity Provider uses for a User. The value is compared
/// by its bytes: no change of case, no trimming and no Unicode normalization.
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

    /// The value, as the Identity Provider sent it.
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

/// Whether any User in the deployment holds a User Identifier in the store.
///
/// Opens a read snapshot so `SQLite` does not take a write lock.
///
/// # Errors
///
/// Returns a database failure.
pub async fn any_exists(database: &Database) -> Result<bool, coral_db::Error> {
    let mut transaction = database.begin_read_snapshot().await?;
    let exists = repository::any_exists(&mut transaction).await?;
    transaction.commit().await?;
    Ok(exists)
}

/// Finds the User that holds `identifier`, by its exact value.
pub(crate) async fn find(
    executor: impl QueryExecutor,
    identifier: UserIdentifier<'_>,
) -> Result<Option<UserId>, Error> {
    repository::find(executor, identifier).await
}

/// Whether `user_id` holds any User Identifier in the store.
pub(crate) async fn has_any(executor: impl QueryExecutor, user_id: &UserId) -> Result<bool, Error> {
    repository::has_any(executor, user_id).await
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

/// Links `identifier` to `user_id` unless either uniqueness rule refuses it,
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
    // The insert met a row of one of the two rules, and no row is ever
    // removed. So a holder of the identifier is read here, and with no holder
    // the row that refused the insert is the User's other identifier.
    Ok(
        match repository::find(&mut *transaction, identifier).await? {
            Some(holder) if &holder == user_id => LinkOutcome::AlreadyLinked,
            Some(holder) => LinkOutcome::HeldBy(holder),
            None => LinkOutcome::UserHoldsAnother,
        },
    )
}

//! Sign-in Credential persistence. A row is for the whole deployment, as a
//! `users` row is: it is not Workspace data.
//!
//! Nothing observes these rows, so the writes use `execute`, not
//! `execute_change`: they must not wake activity observers or Run waits.

use std::collections::HashSet;

use coral_db::{QueryExecutor, RowLock, Transaction, UnixNanos};
use sea_query::{ColumnRef, Expr, ExprTrait as _, Iden, OnConflict, Query};

use super::PasswordHash;
use crate::UserId;

#[derive(Iden)]
enum SignInCredentials {
    Table,
    UserId,
    PasswordHash,
    SetAtUnixNanos,
    FailedAttempts,
    LastFailedAtUnixNanos,
}

#[derive(sqlx::FromRow)]
struct HashRow {
    password_hash: String,
}

#[derive(sqlx::FromRow)]
struct CredentialRow {
    password_hash: String,
    set_at_unix_nanos: UnixNanos,
    failed_attempts: i64,
    last_failed_at_unix_nanos: Option<UnixNanos>,
}

pub(crate) struct StoredCredential {
    pub(super) password_hash: PasswordHash,
    pub(super) set_at: UnixNanos,
    pub(super) failed_attempts: i64,
    pub(super) last_failed_at: Option<UnixNanos>,
}

/// Inserts the row of `user`, or replaces its hash and clears its count of
/// failed attempts.
pub(super) async fn upsert(
    tx: &mut Transaction<'_>,
    user: &UserId,
    password_hash: &PasswordHash,
    set_at: UnixNanos,
) -> Result<(), coral_db::Error> {
    tx.execute(
        Query::insert()
            .into_table(SignInCredentials::Table)
            .columns([
                SignInCredentials::UserId,
                SignInCredentials::PasswordHash,
                SignInCredentials::SetAtUnixNanos,
                SignInCredentials::FailedAttempts,
                SignInCredentials::LastFailedAtUnixNanos,
            ])
            .values_panic([
                user.as_str().into(),
                password_hash.0.as_str().into(),
                set_at.into(),
                0_i64.into(),
                Option::<UnixNanos>::None.into(),
            ])
            .on_conflict(
                OnConflict::column(SignInCredentials::UserId)
                    .update_columns([
                        SignInCredentials::PasswordHash,
                        SignInCredentials::SetAtUnixNanos,
                        SignInCredentials::FailedAttempts,
                        SignInCredentials::LastFailedAtUnixNanos,
                    ])
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// The stored hash of `user`, if the User holds a Sign-in Credential.
pub(super) async fn find_hash(
    executor: impl QueryExecutor,
    user: &UserId,
) -> Result<Option<PasswordHash>, coral_db::Error> {
    let row: Option<HashRow> = executor
        .fetch_optional(
            Query::select()
                .column(SignInCredentials::PasswordHash)
                .from(SignInCredentials::Table)
                .and_where(Expr::col(SignInCredentials::UserId).eq(user.as_str()))
                .to_owned(),
        )
        .await?;
    Ok(row.map(|row| PasswordHash(row.password_hash)))
}

/// The Sign-in Credential row of `user`, with the requested row lock.
pub(super) async fn find_credential(
    tx: &mut Transaction<'_>,
    user: &UserId,
    lock: RowLock,
) -> Result<Option<StoredCredential>, coral_db::Error> {
    let row: Option<CredentialRow> = tx
        .fetch_optional_locked(
            Query::select()
                .columns([
                    SignInCredentials::PasswordHash,
                    SignInCredentials::SetAtUnixNanos,
                    SignInCredentials::FailedAttempts,
                    SignInCredentials::LastFailedAtUnixNanos,
                ])
                .from(SignInCredentials::Table)
                .and_where(Expr::col(SignInCredentials::UserId).eq(user.as_str()))
                .to_owned(),
            lock,
        )
        .await?;
    Ok(row.map(|row| StoredCredential {
        password_hash: PasswordHash(row.password_hash),
        set_at: row.set_at_unix_nanos,
        failed_attempts: row.failed_attempts,
        last_failed_at: row.last_failed_at_unix_nanos,
    }))
}

/// SQL predicate: whether `member_user_id` holds a Sign-in Credential.
pub(crate) fn has_credential_expr(member_user_id: Expr) -> Expr {
    Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from(SignInCredentials::Table)
            .and_where(
                Expr::col((SignInCredentials::Table, SignInCredentials::UserId)).eq(member_user_id),
            )
            .to_owned(),
    )
}

/// The Users among `users` holding a Sign-in Credential, read in one statement.
pub(super) async fn holders_among(
    tx: &mut Transaction<'_>,
    users: &[&UserId],
) -> Result<HashSet<UserId>, crate::Error> {
    if users.is_empty() {
        return Ok(HashSet::new());
    }
    let query = Query::select()
        .column(SignInCredentials::UserId)
        .from(SignInCredentials::Table)
        .and_where(
            Expr::col(SignInCredentials::UserId).is_in(users.iter().map(|user| user.as_str())),
        )
        .to_owned();
    crate::repository::fetch_user_id_set(
        tx,
        query,
        "Sign-in Credential row has invalid Coral User identity",
    )
    .await
}

/// Whether some current Organization Member holds a Sign-in Credential and no
/// Identity Provider sign-in identifier (`subject`/`name_id` in
/// `user_identifiers`, or legacy `users.subject`).
pub(super) async fn has_unjoined_current_member(
    tx: &mut Transaction<'_>,
) -> Result<bool, coral_db::Error> {
    use sea_query::IntoColumnRef as _;

    let mut query = Query::select();
    query
        .expr(Expr::val(1_i64))
        .from(SignInCredentials::Table)
        .limit(1);
    crate::repository::restrict_without_upstream_identity(
        &mut query,
        (SignInCredentials::Table, SignInCredentials::UserId).into_column_ref(),
    );
    coral_workspace::organization_member_repository::restrict_current_members(
        &mut query,
        ColumnRef::Column(SignInCredentials::UserId.into()),
    );
    let row: Option<(i64,)> = tx.fetch_optional(query).await?;
    Ok(row.is_some())
}

/// Whether `user` holds a Sign-in Credential.
pub(super) async fn exists(
    executor: impl QueryExecutor,
    user: &UserId,
) -> Result<bool, coral_db::Error> {
    let row: Option<(i64,)> = executor
        .fetch_optional(
            Query::select()
                .expr(Expr::val(1_i64))
                .from(SignInCredentials::Table)
                .and_where(Expr::col(SignInCredentials::UserId).eq(user.as_str()))
                .limit(1)
                .to_owned(),
        )
        .await?;
    Ok(row.is_some())
}

/// Updates the failed sign-in attempt counter and timestamp for `user`.
pub(super) async fn set_failures(
    tx: &mut Transaction<'_>,
    user: &UserId,
    failed_attempts: i64,
    last_failed_at: Option<UnixNanos>,
) -> Result<(), coral_db::Error> {
    tx.execute(
        Query::update()
            .table(SignInCredentials::Table)
            .values([
                (SignInCredentials::FailedAttempts, failed_attempts.into()),
                (
                    SignInCredentials::LastFailedAtUnixNanos,
                    last_failed_at.into(),
                ),
            ])
            .and_where(Expr::col(SignInCredentials::UserId).eq(user.as_str()))
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Deletes the row of `user`, and says whether there was one.
pub(super) async fn delete(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<bool, coral_db::Error> {
    let rows = tx
        .execute(
            Query::delete()
                .from_table(SignInCredentials::Table)
                .and_where(Expr::col(SignInCredentials::UserId).eq(user.as_str()))
                .to_owned(),
        )
        .await?;
    Ok(rows == 1)
}

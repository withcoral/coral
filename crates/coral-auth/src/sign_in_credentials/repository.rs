//! Sign-in Credential persistence. A row is for the whole deployment, as a
//! `users` row is: it is not Workspace data.
//!
//! Nothing observes these rows, so the writes use `execute`, not
//! `execute_change`: they must not wake activity observers or Run waits.

use coral_db::{QueryExecutor, Transaction, UnixNanos};
use sea_query::{Expr, ExprTrait as _, Iden, OnConflict, Query};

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

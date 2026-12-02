//! Credential Link persistence. A row is deployment-level, like `users` and
//! `sign_in_credentials`: it is not Workspace data.
//!
//! Nothing observes these rows, so writes use `execute`, not `execute_change`:
//! they must not wake activity observers or Run waits.

use coral_db::{QueryExecutor, Transaction, UnixNanos};
use sea_query::{Expr, ExprTrait as _, Iden, OnConflict, Query};

use super::{CredentialLinkError, Verifier};
use crate::UserId;

#[derive(Iden)]
enum CredentialLinks {
    Table,
    UserId,
    Verifier,
    ExpiresAtUnixNanos,
}

#[derive(sqlx::FromRow)]
struct HolderRow {
    user_id: String,
}

/// Inserts the live Credential Link for `user`, or replaces any existing one.
pub(super) async fn upsert(
    tx: &mut Transaction<'_>,
    user: &UserId,
    verifier: &Verifier,
    expires_at: UnixNanos,
) -> Result<(), coral_db::Error> {
    tx.execute(
        Query::insert()
            .into_table(CredentialLinks::Table)
            .columns([
                CredentialLinks::UserId,
                CredentialLinks::Verifier,
                CredentialLinks::ExpiresAtUnixNanos,
            ])
            .values_panic([
                user.as_str().into(),
                verifier.as_str().into(),
                expires_at.into(),
            ])
            .on_conflict(
                OnConflict::column(CredentialLinks::UserId)
                    .update_columns([
                        CredentialLinks::Verifier,
                        CredentialLinks::ExpiresAtUnixNanos,
                    ])
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Finds the User holding a live (unexpired) Credential Link with `verifier` at `now`.
pub(super) async fn find_live_user(
    executor: impl QueryExecutor,
    verifier: &Verifier,
    now: UnixNanos,
) -> Result<Option<UserId>, CredentialLinkError> {
    let row: Option<HolderRow> = executor
        .fetch_optional(
            Query::select()
                .column(CredentialLinks::UserId)
                .from(CredentialLinks::Table)
                .and_where(Expr::col(CredentialLinks::Verifier).eq(verifier.as_str()))
                .and_where(Expr::col(CredentialLinks::ExpiresAtUnixNanos).gt(now))
                .to_owned(),
        )
        .await?;
    row.map(|row| UserId::parse(&row.user_id).map_err(|_error| CredentialLinkError::CorruptData))
        .transpose()
}

/// Deletes the live Credential Link matching `(user, verifier)` if unexpired at `now`.
pub(super) async fn consume(
    tx: &mut Transaction<'_>,
    user: &UserId,
    verifier: &Verifier,
    now: UnixNanos,
) -> Result<bool, coral_db::Error> {
    let rows = tx
        .execute(
            Query::delete()
                .from_table(CredentialLinks::Table)
                .and_where(Expr::col(CredentialLinks::UserId).eq(user.as_str()))
                .and_where(Expr::col(CredentialLinks::Verifier).eq(verifier.as_str()))
                .and_where(Expr::col(CredentialLinks::ExpiresAtUnixNanos).gt(now))
                .to_owned(),
        )
        .await?;
    Ok(rows == 1)
}

/// Deletes any Credential Link held by `user`.
pub(super) async fn delete(tx: &mut Transaction<'_>, user: &UserId) -> Result<(), coral_db::Error> {
    tx.execute(
        Query::delete()
            .from_table(CredentialLinks::Table)
            .and_where(Expr::col(CredentialLinks::UserId).eq(user.as_str()))
            .to_owned(),
    )
    .await?;
    Ok(())
}

//! User Identifier persistence. The rows are for the whole deployment, as
//! `users` is: they are not Workspace data.
//!
//! Nothing observes these rows, so the write uses `execute`, not
//! `execute_change`: a link must not wake activity observers or Run waits.

use std::collections::HashSet;

use coral_db::{DatabaseSystem, QueryExecutor, Transaction, UnixNanos};
use sea_query::{Expr, ExprTrait as _, Iden, OnConflict, Query};

use super::{
    DirectoryExternalIdMatch, DirectoryUserNameMatch, SignInIdentifierMatch, UserIdentifier,
    UserIdentifierKind,
};
use crate::{Error, UserId};

pub(crate) const SIGN_IN_KIND_NAMES: [&str; 2] = [
    UserIdentifierKind::Subject.as_str(),
    UserIdentifierKind::NameId.as_str(),
];

pub(crate) const DIRECTORY_KIND_NAMES: [&str; 2] = [
    UserIdentifierKind::DirectoryUserName.as_str(),
    UserIdentifierKind::DirectoryExternalId.as_str(),
];

#[derive(Iden)]
pub(crate) enum UserIdentifiers {
    Table,
    Kind,
    Value,
    LowercaseValue,
    UserId,
    LinkedAtUnixNanos,
}

fn lowercase_directory_user_name(value: &str) -> String {
    value.to_lowercase()
}

fn lowercase_value_for(kind: UserIdentifierKind, value: &str) -> Option<String> {
    (kind == UserIdentifierKind::DirectoryUserName).then(|| lowercase_directory_user_name(value))
}

#[derive(sqlx::FromRow)]
struct HolderRow {
    user_id: String,
}

#[derive(sqlx::FromRow)]
struct ValueRow {
    value: String,
}

#[derive(sqlx::FromRow)]
struct HolderValueRow {
    user_id: String,
    value: String,
}

#[derive(sqlx::FromRow)]
struct IdentifierRow {
    kind: String,
    value: String,
}

fn parse_kind(kind: &str) -> Result<UserIdentifierKind, Error> {
    match kind {
        "subject" => Ok(UserIdentifierKind::Subject),
        "name_id" => Ok(UserIdentifierKind::NameId),
        "directory_user_name" => Ok(UserIdentifierKind::DirectoryUserName),
        "directory_external_id" => Ok(UserIdentifierKind::DirectoryExternalId),
        _ => Err(Error::CorruptData(
            "User Identifier row has unknown kind".to_string(),
        )),
    }
}

fn parse_user_id(raw: &str) -> Result<UserId, Error> {
    UserId::parse(raw).map_err(|_error| {
        Error::CorruptData("User Identifier row has invalid Coral User identity".to_string())
    })
}

/// Every `(kind, value)` stored for `user_id`.
pub(super) async fn list_for_user(
    executor: impl QueryExecutor,
    user_id: &UserId,
) -> Result<Vec<(UserIdentifierKind, String)>, Error> {
    let rows: Vec<IdentifierRow> = executor
        .fetch_all(
            Query::select()
                .columns([UserIdentifiers::Kind, UserIdentifiers::Value])
                .from(UserIdentifiers::Table)
                .and_where(Expr::col(UserIdentifiers::UserId).eq(user_id.as_str()))
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|row| Ok((parse_kind(&row.kind)?, row.value)))
        .collect()
}

/// The exact stored value of `kind` for `user_id`, when present.
pub(super) async fn find_value_for_user(
    executor: impl QueryExecutor,
    user_id: &UserId,
    kind: UserIdentifierKind,
) -> Result<Option<String>, coral_db::Error> {
    let row: Option<ValueRow> = executor
        .fetch_optional(
            Query::select()
                .column(UserIdentifiers::Value)
                .from(UserIdentifiers::Table)
                .and_where(Expr::col(UserIdentifiers::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(UserIdentifiers::Kind).eq(kind.as_str()))
                .to_owned(),
        )
        .await?;
    Ok(row.map(|row| row.value))
}

/// The User that holds `identifier`. The match is on the exact value.
pub(super) async fn find(
    executor: impl QueryExecutor,
    identifier: UserIdentifier<'_>,
) -> Result<Option<UserId>, Error> {
    let row: Option<HolderRow> = executor
        .fetch_optional(
            Query::select()
                .column(UserIdentifiers::UserId)
                .from(UserIdentifiers::Table)
                .and_where(Expr::col(UserIdentifiers::Kind).eq(identifier.kind().as_str()))
                .and_where(Expr::col(UserIdentifiers::Value).eq(identifier.value()))
                .to_owned(),
        )
        .await?;
    row.map(|row| parse_user_id(&row.user_id)).transpose()
}

/// Case-insensitive lookup (`lowercase_value = value.to_lowercase()`) for a
/// Directory `userName`, returning both the holder's `UserId` and the stored
/// exact bytes.
pub(super) async fn find_directory_user_name(
    executor: impl QueryExecutor,
    value: &str,
) -> Result<Option<DirectoryUserNameMatch>, Error> {
    let lowercase = lowercase_directory_user_name(value);
    let rows: Vec<HolderValueRow> = executor
        .fetch_all(
            Query::select()
                .columns([UserIdentifiers::UserId, UserIdentifiers::Value])
                .from(UserIdentifiers::Table)
                .and_where(
                    Expr::col(UserIdentifiers::Kind)
                        .eq(UserIdentifierKind::DirectoryUserName.as_str()),
                )
                .and_where(Expr::col(UserIdentifiers::LowercaseValue).eq(lowercase))
                .limit(2)
                .to_owned(),
        )
        .await?;
    match rows.as_slice() {
        [] => Ok(None),
        [row] => Ok(Some(DirectoryUserNameMatch {
            user_id: parse_user_id(&row.user_id)?,
            value: row.value.clone(),
        })),
        _ => Err(Error::CorruptData(
            "multiple Users hold case-equivalent directory_user_name identifiers".to_string(),
        )),
    }
}

/// SQL predicate admitting every row whose UTF-8 `column` can match a target
/// with Unicode lowercase form `target_lower` under Rust `str::to_lowercase()`:
/// pure-ASCII rows match `ascii_lowercase_key(column) = target_lower` (so
/// non-ASCII inputs that lowercase to ASCII, such as Kelvin sign `K` -> `k`,
/// still match stored ASCII rows), and any non-ASCII row (`byte_len !=
/// char_len`) is returned for exact Rust `str::to_lowercase()` filtering so
/// `SQLite` and Postgres never diverge on Unicode case folding.
pub(crate) fn unicode_case_insensitive_candidate_expr(
    system: DatabaseSystem,
    column: Expr,
    target_lower: &str,
) -> Expr {
    let ascii_match = coral_db::ascii_lowercase_key(system, column.clone()).eq(target_lower);
    let non_ascii = match system {
        DatabaseSystem::Sqlite => Expr::cust_with_exprs(
            "LENGTH(CAST(? AS BLOB)) != LENGTH(?)",
            [column.clone(), column],
        ),
        DatabaseSystem::Postgres => Expr::cust_with_exprs(
            "octet_length($1) != char_length($2)",
            [column.clone(), column],
        ),
    };
    ascii_match.or(non_ascii)
}

/// Case-insensitively finds every stored `user_identifiers` row of `kind`
/// whose stored value has the same Unicode lowercase form as the requested
/// `value`.
async fn find_candidates_by_kind(
    tx: &mut Transaction<'_>,
    kind: UserIdentifierKind,
    value: &str,
) -> Result<Vec<(UserId, String)>, Error> {
    let target_lower = value.to_lowercase();
    let system = tx.system();
    let rows: Vec<HolderValueRow> = tx
        .fetch_all(
            Query::select()
                .columns([UserIdentifiers::UserId, UserIdentifiers::Value])
                .from(UserIdentifiers::Table)
                .and_where(Expr::col(UserIdentifiers::Kind).eq(kind.as_str()))
                .and_where(unicode_case_insensitive_candidate_expr(
                    system,
                    Expr::col(UserIdentifiers::Value),
                    &target_lower,
                ))
                .order_by_expr(
                    coral_db::text_key_order(system, UserIdentifiers::UserId),
                    sea_query::Order::Asc,
                )
                .to_owned(),
        )
        .await?;
    let mut matches = Vec::new();
    for row in rows {
        if row.value.to_lowercase() == target_lower {
            matches.push((parse_user_id(&row.user_id)?, row.value));
        }
    }
    Ok(matches)
}

/// Case-insensitively finds every stored `directory_external_id` row whose
/// value has the same Unicode lowercase form as `value`.
pub(super) async fn find_directory_external_id_candidates(
    tx: &mut Transaction<'_>,
    value: &str,
) -> Result<Vec<DirectoryExternalIdMatch>, Error> {
    Ok(
        find_candidates_by_kind(tx, UserIdentifierKind::DirectoryExternalId, value)
            .await?
            .into_iter()
            .map(|(user_id, value)| DirectoryExternalIdMatch { user_id, value })
            .collect(),
    )
}

/// Case-insensitively finds every stored `user_identifiers` row of sign-in
/// `kind` (`Subject` or `NameId`) whose stored value has the same Unicode
/// lowercase form as the requested `value`. Non-sign-in kinds return empty.
pub(super) async fn find_sign_in_candidates(
    tx: &mut Transaction<'_>,
    kind: UserIdentifierKind,
    value: &str,
) -> Result<Vec<SignInIdentifierMatch>, Error> {
    if !kind.is_sign_in_identifier() {
        return Ok(Vec::new());
    }
    Ok(find_candidates_by_kind(tx, kind, value)
        .await?
        .into_iter()
        .map(|(user_id, value)| SignInIdentifierMatch { user_id, value })
        .collect())
}

/// Whether any User holds an identifier whose `kind` is in `kinds`.
pub(super) async fn any_of_kinds_exists(
    executor: impl QueryExecutor,
    kinds: &[&str],
) -> Result<bool, coral_db::Error> {
    let row: Option<(i64,)> = executor
        .fetch_optional(
            Query::select()
                .expr(Expr::val(1_i64))
                .from(UserIdentifiers::Table)
                .and_where(Expr::col(UserIdentifiers::Kind).is_in(kinds.iter().copied()))
                .limit(1)
                .to_owned(),
        )
        .await?;
    Ok(row.is_some())
}

/// Whether `user_id` holds any identifier in the store.
pub(super) async fn has_any(executor: impl QueryExecutor, user_id: &UserId) -> Result<bool, Error> {
    let row: Option<(i64,)> = executor
        .fetch_optional(
            Query::select()
                .expr(Expr::val(1_i64))
                .from(UserIdentifiers::Table)
                .and_where(Expr::col(UserIdentifiers::UserId).eq(user_id.as_str()))
                .limit(1)
                .to_owned(),
        )
        .await?;
    Ok(row.is_some())
}

/// Whether `user_id` holds any identifier whose `kind` is in `kinds`.
pub(super) async fn has_any_of_kinds(
    executor: impl QueryExecutor,
    user_id: &UserId,
    kinds: &[&str],
) -> Result<bool, Error> {
    let row: Option<(i64,)> = executor
        .fetch_optional(
            Query::select()
                .expr(Expr::val(1_i64))
                .from(UserIdentifiers::Table)
                .and_where(Expr::col(UserIdentifiers::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(UserIdentifiers::Kind).is_in(kinds.iter().copied()))
                .limit(1)
                .to_owned(),
        )
        .await?;
    Ok(row.is_some())
}

/// The Users among `users` holding any identifier whose `kind` is in `kinds`,
/// read in one statement.
pub(super) async fn holders_of_kinds_among(
    tx: &mut Transaction<'_>,
    users: &[&UserId],
    kinds: &[&str],
) -> Result<HashSet<UserId>, Error> {
    if users.is_empty() {
        return Ok(HashSet::new());
    }
    let query = Query::select()
        .distinct()
        .column(UserIdentifiers::UserId)
        .from(UserIdentifiers::Table)
        .and_where(Expr::col(UserIdentifiers::Kind).is_in(kinds.iter().copied()))
        .and_where(Expr::col(UserIdentifiers::UserId).is_in(users.iter().map(|id| id.as_str())))
        .to_owned();
    crate::repository::fetch_user_id_set(
        tx,
        query,
        "User Identifier row has invalid Coral User identity",
    )
    .await
}

/// Whether `user_id` holds an identifier of `kind` in the store.
pub(super) async fn has_kind(
    executor: impl QueryExecutor,
    user_id: &UserId,
    kind: UserIdentifierKind,
) -> Result<bool, Error> {
    let row: Option<(i64,)> = executor
        .fetch_optional(
            Query::select()
                .expr(Expr::val(1_i64))
                .from(UserIdentifiers::Table)
                .and_where(Expr::col(UserIdentifiers::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(UserIdentifiers::Kind).eq(kind.as_str()))
                .limit(1)
                .to_owned(),
        )
        .await?;
    Ok(row.is_some())
}

/// Stores `identifier` for `user_id` unless a row of any uniqueness rule
/// exists, and reports whether it did. An insert that meets a row that another
/// transaction has not committed yet waits for that transaction.
pub(super) async fn insert(
    transaction: &mut Transaction<'_>,
    identifier: UserIdentifier<'_>,
    user_id: &UserId,
    linked_at: UnixNanos,
) -> Result<bool, Error> {
    let lowercase = lowercase_value_for(identifier.kind(), identifier.value());
    let rows = transaction
        .execute(
            Query::insert()
                .into_table(UserIdentifiers::Table)
                .columns([
                    UserIdentifiers::Kind,
                    UserIdentifiers::Value,
                    UserIdentifiers::LowercaseValue,
                    UserIdentifiers::UserId,
                    UserIdentifiers::LinkedAtUnixNanos,
                ])
                .values_panic([
                    identifier.kind().as_str().into(),
                    identifier.value().into(),
                    lowercase.into(),
                    user_id.as_str().into(),
                    linked_at.into(),
                ])
                .on_conflict(OnConflict::new().do_nothing().to_owned())
                .to_owned(),
        )
        .await?;
    Ok(rows == 1)
}

/// Replaces `user_id`'s stored value for `kind`, reporting whether a row was
/// updated.
pub(super) async fn update_value(
    transaction: &mut Transaction<'_>,
    user_id: &UserId,
    kind: UserIdentifierKind,
    value: &str,
    linked_at: UnixNanos,
) -> Result<bool, coral_db::Error> {
    let lowercase = lowercase_value_for(kind, value);
    let rows = transaction
        .execute(
            Query::update()
                .table(UserIdentifiers::Table)
                .values([
                    (UserIdentifiers::Value, value.into()),
                    (UserIdentifiers::LowercaseValue, lowercase.into()),
                    (UserIdentifiers::LinkedAtUnixNanos, linked_at.into()),
                ])
                .and_where(Expr::col(UserIdentifiers::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(UserIdentifiers::Kind).eq(kind.as_str()))
                .to_owned(),
        )
        .await?;
    Ok(rows == 1)
}

/// Removes `user_id`'s stored row for `kind`, reporting whether one existed.
pub(super) async fn delete_for_user(
    transaction: &mut Transaction<'_>,
    user_id: &UserId,
    kind: UserIdentifierKind,
) -> Result<bool, coral_db::Error> {
    let rows = transaction
        .execute(
            Query::delete()
                .from_table(UserIdentifiers::Table)
                .and_where(Expr::col(UserIdentifiers::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(UserIdentifiers::Kind).eq(kind.as_str()))
                .to_owned(),
        )
        .await?;
    Ok(rows == 1)
}

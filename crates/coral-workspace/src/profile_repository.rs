//! Profile persistence mechanics; callers own authorization, ordering, and commit.
use super::profile::VerifiedUserProfile;
use crate::list_repository::Users;
use crate::{Error, UserId};
use coral_db::{Transaction, UnixNanos};
use sea_query::{Alias, Expr, ExprTrait as _, Iden, OnConflict, Query};
use std::collections::HashMap;

#[derive(Iden)]
enum UserProfiles {
    Table,
    UserId,
    Name,
    Email,
    EmailKey,
    EmailVerified,
    HostedDomain,
    ObservedAt,
}

#[derive(sqlx::FromRow)]
pub(super) struct ProfileRow {
    pub name: Option<String>,
    pub email: Option<String>,
}

pub(super) async fn upsert(
    tx: &mut Transaction<'_>,
    user: &UserId,
    profile: &VerifiedUserProfile<'_>,
    email_key: Option<String>,
    observed_at: UnixNanos,
) -> Result<(), Error> {
    tx.execute(
        Query::insert()
            .into_table(UserProfiles::Table)
            .columns([
                UserProfiles::UserId,
                UserProfiles::Name,
                UserProfiles::Email,
                UserProfiles::EmailKey,
                UserProfiles::EmailVerified,
                UserProfiles::HostedDomain,
                UserProfiles::ObservedAt,
            ])
            .values_panic([
                user.as_str().into(),
                profile.name.into(),
                profile.email.into(),
                email_key.into(),
                profile.email_verified.map(i64::from).into(),
                profile.hosted_domain.into(),
                observed_at.into(),
            ])
            .on_conflict(
                OnConflict::column(UserProfiles::UserId)
                    .update_columns([
                        UserProfiles::Name,
                        UserProfiles::Email,
                        UserProfiles::EmailKey,
                        UserProfiles::EmailVerified,
                        UserProfiles::HostedDomain,
                        UserProfiles::ObservedAt,
                    ])
                    .action_and_where(
                        Expr::col((Alias::new("excluded"), UserProfiles::ObservedAt))
                            .gt(Expr::col((UserProfiles::Table, UserProfiles::ObservedAt))),
                    )
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}
pub(super) async fn find(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<Option<ProfileRow>, Error> {
    Ok(tx
        .fetch_optional(
            Query::select()
                .columns([UserProfiles::Name, UserProfiles::Email])
                .from(UserProfiles::Table)
                .and_where(Expr::col(UserProfiles::UserId).eq(user.as_str()))
                .to_owned(),
        )
        .await?)
}
/// Reads the stored profile of every User of one list in one statement, by
/// User id. A User without a stored profile has no entry.
pub(super) async fn find_listed(
    tx: &mut Transaction<'_>,
    users: Users<'_>,
) -> Result<HashMap<String, ProfileRow>, Error> {
    let rows: Vec<(String, Option<String>, Option<String>)> = tx
        .fetch_all(
            Query::select()
                .columns([
                    UserProfiles::UserId,
                    UserProfiles::Name,
                    UserProfiles::Email,
                ])
                .from(UserProfiles::Table)
                .and_where(Expr::col(UserProfiles::UserId).in_subquery(users.ids()))
                .to_owned(),
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|(user, name, email)| (user, ProfileRow { name, email }))
        .collect())
}
/// The tables of the User directory (`coral-auth`), which this module reads
/// and never writes.
#[derive(Iden)]
enum UserIdentifiers {
    Table,
    UserId,
}

#[derive(Iden)]
enum DirectoryUsers {
    #[iden = "users"]
    Table,
    UserId,
    Subject,
}

/// The Users whose email has `email` as its key and counts for a grant: an
/// identity provider verified it, or an Organization Owner wrote it. A User
/// who holds no User Identifier, and no Subject from before the identifier
/// store, never signed in through an identity provider, so an Owner wrote
/// their email.
pub(super) async fn verified_candidates(
    tx: &mut Transaction<'_>,
    email: &str,
) -> Result<Vec<UserId>, Error> {
    let identifier = Query::select()
        .expr(Expr::val(1_i64))
        .from(UserIdentifiers::Table)
        .and_where(
            Expr::col((UserIdentifiers::Table, UserIdentifiers::UserId))
                .equals((UserProfiles::Table, UserProfiles::UserId)),
        )
        .to_owned();
    let subject = Query::select()
        .expr(Expr::val(1_i64))
        .from(DirectoryUsers::Table)
        .and_where(
            Expr::col((DirectoryUsers::Table, DirectoryUsers::UserId))
                .equals((UserProfiles::Table, UserProfiles::UserId)),
        )
        .and_where(Expr::col((DirectoryUsers::Table, DirectoryUsers::Subject)).is_not_null())
        .to_owned();
    let rows: Vec<(String,)> = tx
        .fetch_all(
            Query::select()
                .column(UserProfiles::UserId)
                .from(UserProfiles::Table)
                .and_where(Expr::col(UserProfiles::EmailKey).eq(email))
                .and_where(
                    Expr::col(UserProfiles::EmailVerified)
                        .eq(1_i64)
                        .or(Expr::exists(identifier)
                            .not()
                            .and(Expr::exists(subject).not())),
                )
                .to_owned(),
        )
        .await?;
    rows.into_iter().map(|(id,)| UserId::parse(&id)).collect()
}

pub(super) async fn members_by_email(
    tx: &mut Transaction<'_>,
    email: &str,
    users: Users<'_>,
) -> Result<Vec<(UserId, Option<bool>)>, Error> {
    let rows: Vec<(String, Option<i64>)> = tx
        .fetch_all(
            Query::select()
                .columns([UserProfiles::UserId, UserProfiles::EmailVerified])
                .from(UserProfiles::Table)
                .and_where(Expr::col(UserProfiles::EmailKey).eq(email))
                .and_where(Expr::col(UserProfiles::UserId).in_subquery(users.ids()))
                .order_by(UserProfiles::UserId, sea_query::Order::Asc)
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(id, verified)| Ok((UserId::parse(&id)?, verified.map(|v| v == 1))))
        .collect()
}

/// Writes an email that no one verified, keeping the name. A sign-in's
/// later refresh replaces it only with a newer observation.
pub(super) async fn write_owner_email(
    tx: &mut Transaction<'_>,
    user: &UserId,
    email: &str,
    key: String,
    at: UnixNanos,
) -> Result<(), Error> {
    tx.execute(
        Query::insert()
            .into_table(UserProfiles::Table)
            .columns([
                UserProfiles::UserId,
                UserProfiles::Email,
                UserProfiles::EmailKey,
                UserProfiles::EmailVerified,
                UserProfiles::ObservedAt,
            ])
            .values_panic([
                user.as_str().into(),
                email.into(),
                key.into(),
                Option::<i64>::None.into(),
                at.into(),
            ])
            .on_conflict(
                OnConflict::column(UserProfiles::UserId)
                    .update_columns([
                        UserProfiles::Email,
                        UserProfiles::EmailKey,
                        UserProfiles::EmailVerified,
                        UserProfiles::ObservedAt,
                    ])
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}

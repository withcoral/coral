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
/// Reads the stored profile of each of `users` in one statement, by User id. A
/// User without a stored profile has no entry.
pub(super) async fn find_for_users(
    tx: &mut Transaction<'_>,
    users: &[&UserId],
) -> Result<HashMap<String, ProfileRow>, Error> {
    if users.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(String, Option<String>, Option<String>)> = tx
        .fetch_all(
            Query::select()
                .columns([
                    UserProfiles::UserId,
                    UserProfiles::Name,
                    UserProfiles::Email,
                ])
                .from(UserProfiles::Table)
                .and_where(
                    Expr::col(UserProfiles::UserId).is_in(users.iter().map(|user| user.as_str())),
                )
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

/// Stored email facts for one `user_profiles` row matching a lookup key.
pub(super) struct EmailCandidate {
    pub user_id: UserId,
    pub email_verified: bool,
    pub has_upstream_identity: bool,
}

/// Every `user_profiles` row whose normalized key equals `email`, paired with
/// whether `email_verified = 1` and whether the User holds a `user_identifiers`
/// row or legacy `users.subject`.
pub(super) async fn email_candidates(
    tx: &mut Transaction<'_>,
    email: &str,
) -> Result<Vec<EmailCandidate>, Error> {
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
    let rows: Vec<(String, Option<i64>, i64)> = tx
        .fetch_all(
            Query::select()
                .columns([UserProfiles::UserId, UserProfiles::EmailVerified])
                .expr(
                    Expr::case(Expr::exists(identifier).or(Expr::exists(subject)), 1_i64)
                        .finally(0_i64),
                )
                .from(UserProfiles::Table)
                .and_where(Expr::col(UserProfiles::EmailKey).eq(email))
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(id, verified, has_upstream_identity)| {
            Ok(EmailCandidate {
                user_id: UserId::parse(&id)?,
                email_verified: verified == Some(1),
                has_upstream_identity: has_upstream_identity == 1,
            })
        })
        .collect()
}

pub(super) async fn members_by_email(
    tx: &mut Transaction<'_>,
    email: &str,
    users: Users,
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

/// Restricts an owning repository's selection to current Organization Members
/// (`removed = 0`) whose normalized profile email equals `email`.
pub fn restrict_current_members_with_email(
    query: &mut sea_query::SelectStatement,
    user: sea_query::ColumnRef,
    email: &str,
) {
    let key = crate::profile::email_key(email);
    if key.is_empty() || key.len() > crate::profile::MAX_EMAIL_BYTES {
        query.and_where(Expr::val(0_i64).eq(1_i64));
        return;
    }
    let subquery = Query::select()
        .column(UserProfiles::UserId)
        .from(UserProfiles::Table)
        .and_where(Expr::col(UserProfiles::EmailKey).eq(key))
        .and_where(
            Expr::col(UserProfiles::UserId).in_subquery(crate::organization::current_member_ids()),
        )
        .to_owned();
    query.and_where(Expr::col(user).in_subquery(subquery));
}

/// Inserts the initial profile of the first Organization Owner, whose email no
/// one verified. `observed_at` is zero so a later upstream sign-in refreshes it.
pub(super) async fn insert_owner_profile(
    tx: &mut Transaction<'_>,
    user: &UserId,
    name: &str,
    email: &str,
    key: &str,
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
                UserProfiles::ObservedAt,
            ])
            .values_panic([
                user.as_str().into(),
                name.into(),
                email.into(),
                key.into(),
                Option::<i64>::None.into(),
                UnixNanos::new(0).into(),
            ])
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Writes an email that no one verified, keeping the name. `observed_at` is
/// zero because no upstream identity-provider token observation has occurred:
/// the first upstream sign-in (`iat > 0`, even in the same second or under
/// clock skew) always refreshes the row, while Owner writes serialize on the
/// administration guard and overwrite unconditionally.
pub(super) async fn write_owner_email(
    tx: &mut Transaction<'_>,
    user: &UserId,
    email: &str,
    key: String,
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
                UnixNanos::new(0).into(),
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

/// Writes the User's name, keeping any stored email, verification state, and
/// `observed_at`. Inserts with `observed_at = 0` when no profile row exists yet.
pub(super) async fn write_name(
    tx: &mut Transaction<'_>,
    user: &UserId,
    name: &str,
) -> Result<(), Error> {
    tx.execute(
        Query::insert()
            .into_table(UserProfiles::Table)
            .columns([
                UserProfiles::UserId,
                UserProfiles::Name,
                UserProfiles::ObservedAt,
            ])
            .values_panic([user.as_str().into(), name.into(), UnixNanos::new(0).into()])
            .on_conflict(
                OnConflict::column(UserProfiles::UserId)
                    .update_columns([UserProfiles::Name])
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}

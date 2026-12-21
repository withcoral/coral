//! Profile persistence mechanics and shared member-list profile ordering; callers own authorization and commit.
use super::profile::{DirectoryUserProfile, VerifiedUserProfile};
use crate::list_query::{MemberCursor, MemberOrder};
use crate::list_repository::Users;
use crate::{Error, UserId};
use coral_db::{DatabaseSystem, Transaction, UnixNanos};
use sea_query::{
    Alias, CaseStatement, Expr, ExprTrait as _, Iden, IntoColumnRef, OnConflict, Order, Query,
    SelectStatement,
};
use std::collections::{HashMap, HashSet};

#[derive(Iden)]
enum UserProfiles {
    Table,
    UserId,
    Name,
    GivenName,
    FamilyName,
    Email,
    EmailKey,
    EmailVerified,
    HostedDomain,
    ObservedAt,
}

#[derive(sqlx::FromRow)]
pub(super) struct ProfileRow {
    pub name: Option<String>,
    pub given_name: Option<String>,
    pub family_name: Option<String>,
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
                UserProfiles::GivenName,
                UserProfiles::FamilyName,
                UserProfiles::Email,
                UserProfiles::EmailKey,
                UserProfiles::EmailVerified,
                UserProfiles::HostedDomain,
                UserProfiles::ObservedAt,
            ])
            .values_panic([
                user.as_str().into(),
                profile.name.into(),
                Option::<&str>::None.into(),
                Option::<&str>::None.into(),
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
                        UserProfiles::GivenName,
                        UserProfiles::FamilyName,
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
                .columns([
                    UserProfiles::Name,
                    UserProfiles::GivenName,
                    UserProfiles::FamilyName,
                    UserProfiles::Email,
                ])
                .from(UserProfiles::Table)
                .and_where(Expr::col(UserProfiles::UserId).eq(user.as_str()))
                .to_owned(),
        )
        .await?)
}
#[derive(sqlx::FromRow)]
struct UserProfileRow {
    user_id: String,
    name: Option<String>,
    given_name: Option<String>,
    family_name: Option<String>,
    email: Option<String>,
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
    let rows: Vec<UserProfileRow> = tx
        .fetch_all(
            Query::select()
                .columns([
                    UserProfiles::UserId,
                    UserProfiles::Name,
                    UserProfiles::GivenName,
                    UserProfiles::FamilyName,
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
        .map(|row| {
            (
                row.user_id,
                ProfileRow {
                    name: row.name,
                    given_name: row.given_name,
                    family_name: row.family_name,
                    email: row.email,
                },
            )
        })
        .collect())
}
/// The tables of the User directory (`coral-auth`), which this module reads
/// and never writes.
#[derive(Iden)]
enum UserIdentifiers {
    Table,
    Kind,
    UserId,
}

/// Mirrors `coral-auth`'s Identity Provider sign-in identifier kinds
/// (`Subject`, `NameId`); `coral-workspace` sits below `coral-auth` and reads
/// `user_identifiers` directly for email-candidate eligibility.
const SIGN_IN_IDENTIFIER_KINDS: [&str; 2] = ["subject", "name_id"];

/// Mirrors `coral-auth`'s Directory identifier kinds (`DirectoryUserName`,
/// `DirectoryExternalId`); `coral-workspace` sits below `coral-auth` and reads
/// `user_identifiers` directly for Directory profile and removal locks.
const DIRECTORY_IDENTIFIER_KINDS: [&str; 2] = ["directory_user_name", "directory_external_id"];

/// Whether `user` holds at least one Directory identifier
/// (`directory_user_name` or `directory_external_id`).
pub(crate) async fn has_directory_identifier(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<bool, Error> {
    let found: Option<(i64,)> = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::val(1_i64))
                .from(UserIdentifiers::Table)
                .and_where(Expr::col(UserIdentifiers::UserId).eq(user.as_str()))
                .and_where(Expr::col(UserIdentifiers::Kind).is_in(DIRECTORY_IDENTIFIER_KINDS))
                .limit(1)
                .to_owned(),
        )
        .await?;
    Ok(found.is_some())
}

/// The subset of `users` holding at least one Directory identifier
/// (`directory_user_name` or `directory_external_id`), read in one statement.
pub(crate) async fn directory_managed_users(
    tx: &mut Transaction<'_>,
    users: &[&UserId],
) -> Result<HashSet<UserId>, Error> {
    if users.is_empty() {
        return Ok(HashSet::new());
    }
    let rows: Vec<(String,)> = tx
        .fetch_all(
            Query::select()
                .distinct()
                .column(UserIdentifiers::UserId)
                .from(UserIdentifiers::Table)
                .and_where(
                    Expr::col(UserIdentifiers::UserId).is_in(users.iter().map(|u| u.as_str())),
                )
                .and_where(Expr::col(UserIdentifiers::Kind).is_in(DIRECTORY_IDENTIFIER_KINDS))
                .to_owned(),
        )
        .await?;
    rows.into_iter().map(|(id,)| UserId::parse(&id)).collect()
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
/// whether `email_verified = 1` and whether the User holds an Identity Provider
/// sign-in identifier (`subject`, `name_id`) or legacy `users.subject`.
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
        .and_where(
            Expr::col((UserIdentifiers::Table, UserIdentifiers::Kind))
                .is_in(SIGN_IN_IDENTIFIER_KINDS),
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

/// Writes a Directory-authoritative profile unconditionally, marking any
/// supplied primary email verified (`email_verified = 1`). `observed_at` is
/// zero so a later Identity Provider sign-in refreshes the row once Directory
/// provisioning is explicitly switched off.
pub(super) async fn write_directory_profile(
    tx: &mut Transaction<'_>,
    user: &UserId,
    profile: &DirectoryUserProfile,
) -> Result<(), Error> {
    let email_verified = profile.email().map(|_| 1_i64);
    tx.execute(
        Query::insert()
            .into_table(UserProfiles::Table)
            .columns([
                UserProfiles::UserId,
                UserProfiles::Name,
                UserProfiles::GivenName,
                UserProfiles::FamilyName,
                UserProfiles::Email,
                UserProfiles::EmailKey,
                UserProfiles::EmailVerified,
                UserProfiles::HostedDomain,
                UserProfiles::ObservedAt,
            ])
            .values_panic([
                user.as_str().into(),
                profile.name().into(),
                profile.given_name().into(),
                profile.family_name().into(),
                profile.email().into(),
                profile.email_key().into(),
                email_verified.into(),
                Option::<&str>::None.into(),
                UnixNanos::new(0).into(),
            ])
            .on_conflict(
                OnConflict::column(UserProfiles::UserId)
                    .update_columns([
                        UserProfiles::Name,
                        UserProfiles::GivenName,
                        UserProfiles::FamilyName,
                        UserProfiles::Email,
                        UserProfiles::EmailKey,
                        UserProfiles::EmailVerified,
                        UserProfiles::HostedDomain,
                        UserProfiles::ObservedAt,
                    ])
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Writes the User's name and clears any stale Directory `given_name` /
/// `family_name`, keeping any stored email, verification state, and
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
                UserProfiles::GivenName,
                UserProfiles::FamilyName,
                UserProfiles::ObservedAt,
            ])
            .values_panic([
                user.as_str().into(),
                name.into(),
                Option::<&str>::None.into(),
                Option::<&str>::None.into(),
                UnixNanos::new(0).into(),
            ])
            .on_conflict(
                OnConflict::column(UserProfiles::UserId)
                    .update_columns([
                        UserProfiles::Name,
                        UserProfiles::GivenName,
                        UserProfiles::FamilyName,
                    ])
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Left-joins `user_profiles` onto `statement` by matching `user_id_col`.
pub(super) fn left_join(statement: &mut SelectStatement, user_id_col: impl IntoColumnRef) {
    statement.left_join(
        UserProfiles::Table,
        Expr::col((UserProfiles::Table, UserProfiles::UserId)).equals(user_id_col),
    );
}

/// SQL predicate matching `user_profiles.email_key = email_key` on an already
/// joined `user_profiles` table.
pub(super) fn email_key_eq_expr(email_key: &str) -> Expr {
    Expr::col((UserProfiles::Table, UserProfiles::EmailKey)).eq(email_key)
}

fn is_local_user_expr(user_id_col: impl IntoColumnRef) -> Expr {
    Expr::col(user_id_col).eq(crate::local_organization_owner().user_id().as_str())
}

/// `0` when the joined `user_profiles` row (or implicit local User) has a
/// non-empty display name, `1` otherwise, so unnamed rows stay after named rows
/// in both directions.
pub(super) fn has_no_name_expr(user_id_col: impl IntoColumnRef) -> Expr {
    CaseStatement::new()
        .case(is_local_user_expr(user_id_col), 0_i64)
        .case(
            Expr::col((UserProfiles::Table, UserProfiles::Name))
                .is_null()
                .or(Expr::col((UserProfiles::Table, UserProfiles::Name)).eq("")),
            1_i64,
        )
        .finally(0_i64)
        .into()
}

/// Lowercased display name when named (including the implicit local User), or
/// lowercased email when unnamed, collated in byte order on both `SQLite` and
/// Postgres.
pub(super) fn name_sort_label_expr(
    system: DatabaseSystem,
    user_id_col: impl IntoColumnRef,
) -> Expr {
    let email_key = Expr::col((UserProfiles::Table, UserProfiles::EmailKey)).if_null("");
    let name_col = Expr::col((UserProfiles::Table, UserProfiles::Name)).if_null("");
    let raw: Expr = CaseStatement::new()
        .case(
            is_local_user_expr(user_id_col),
            crate::profile::LOCAL_USER_DISPLAY_NAME,
        )
        .case(
            Expr::col((UserProfiles::Table, UserProfiles::Name))
                .is_null()
                .or(Expr::col((UserProfiles::Table, UserProfiles::Name)).eq("")),
            email_key,
        )
        .finally(name_col)
        .into();
    coral_db::ascii_lowercase_key(system, raw)
}

/// `0` when the joined `user_profiles` row has a non-empty email, `1`
/// otherwise (including the implicit local User, whose projected email is
/// always absent).
pub(super) fn has_no_email_expr(user_id_col: impl IntoColumnRef) -> Expr {
    CaseStatement::new()
        .case(is_local_user_expr(user_id_col), 1_i64)
        .case(
            Expr::col((UserProfiles::Table, UserProfiles::EmailKey))
                .is_null()
                .or(Expr::col((UserProfiles::Table, UserProfiles::EmailKey)).eq("")),
            1_i64,
        )
        .finally(0_i64)
        .into()
}

/// Lowercased email collated in byte order on both `SQLite` and Postgres.
pub(super) fn email_sort_expr(system: DatabaseSystem, user_id_col: impl IntoColumnRef) -> Expr {
    let raw: Expr = CaseStatement::new()
        .case(is_local_user_expr(user_id_col), "")
        .finally(Expr::col((UserProfiles::Table, UserProfiles::EmailKey)).if_null(""))
        .into();
    coral_db::ascii_lowercase_key(system, raw)
}

/// Whether the joined `user_profiles` row's projected name or email contains
/// `needle_ascii_lower`.
pub(super) fn matches_query_expr(
    system: DatabaseSystem,
    user_id_col: impl IntoColumnRef + Clone,
    needle_ascii_lower: &str,
) -> Expr {
    let effective_name: Expr = CaseStatement::new()
        .case(
            is_local_user_expr(user_id_col.clone()),
            crate::profile::LOCAL_USER_DISPLAY_NAME,
        )
        .finally(Expr::col((UserProfiles::Table, UserProfiles::Name)).if_null(""))
        .into();
    let effective_email: Expr = CaseStatement::new()
        .case(is_local_user_expr(user_id_col), "")
        .finally(Expr::col((UserProfiles::Table, UserProfiles::EmailKey)).if_null(""))
        .into();
    let name_match = coral_db::ascii_contains(system, effective_name, needle_ascii_lower);
    let email_match = coral_db::ascii_contains(system, effective_email, needle_ascii_lower);
    name_match.or(email_match)
}

/// Applies Member sorting and keyset cursor continuation to a query that has
/// already left-joined `user_profiles`.
pub(super) fn apply_member_order_and_cursor(
    statement: &mut SelectStatement,
    system: DatabaseSystem,
    user_id_col: impl IntoColumnRef + Clone,
    role_rank_expr: Expr,
    state_rank_expr: Expr,
    order: MemberOrder,
    after: Option<&MemberCursor>,
) -> Result<(), Error> {
    if let Some(cursor) = after
        && !cursor.matches_order(order)
    {
        return Err(Error::InvalidInput(
            "list cursor does not match requested order".to_string(),
        ));
    }
    let uid = coral_db::text_key_order(system, user_id_col.clone());
    match order {
        MemberOrder::UserId => {
            if let Some(MemberCursor::UserId(after_id)) = after {
                statement.and_where(uid.clone().gt(after_id.as_str()));
            }
            statement.order_by_expr(uid, Order::Asc);
        }
        MemberOrder::NameAsc | MemberOrder::NameDesc => {
            apply_member_text_order(
                statement,
                has_no_name_expr(user_id_col.clone()),
                name_sort_label_expr(system, user_id_col),
                uid,
                direction(order == MemberOrder::NameAsc),
                after.and_then(|c| match c {
                    MemberCursor::Name {
                        has_no_name,
                        label,
                        user_id,
                    } => Some((*has_no_name, label.as_str(), user_id)),
                    _ => None,
                }),
            );
        }
        MemberOrder::EmailAsc | MemberOrder::EmailDesc => {
            apply_member_text_order(
                statement,
                has_no_email_expr(user_id_col.clone()),
                email_sort_expr(system, user_id_col),
                uid,
                direction(order == MemberOrder::EmailAsc),
                after.and_then(|c| match c {
                    MemberCursor::Email {
                        has_no_email,
                        email,
                        user_id,
                    } => Some((*has_no_email, email.as_str(), user_id)),
                    _ => None,
                }),
            );
        }
        MemberOrder::RoleAsc | MemberOrder::RoleDesc => {
            apply_member_ranked_order(
                statement,
                system,
                user_id_col,
                role_rank_expr,
                uid,
                direction(order == MemberOrder::RoleAsc),
                after.and_then(|c| match c {
                    MemberCursor::Role {
                        role_rank,
                        has_no_name,
                        label,
                        user_id,
                    } => Some((*role_rank, *has_no_name, label.as_str(), user_id)),
                    _ => None,
                }),
            );
        }
        MemberOrder::StateAsc | MemberOrder::StateDesc => {
            apply_member_ranked_order(
                statement,
                system,
                user_id_col,
                state_rank_expr,
                uid,
                direction(order == MemberOrder::StateAsc),
                after.and_then(|c| match c {
                    MemberCursor::State {
                        state_rank,
                        has_no_name,
                        label,
                        user_id,
                    } => Some((*state_rank, *has_no_name, label.as_str(), user_id)),
                    _ => None,
                }),
            );
        }
    }
    Ok(())
}

const fn direction(asc: bool) -> Order {
    if asc { Order::Asc } else { Order::Desc }
}

fn apply_member_text_order(
    statement: &mut SelectStatement,
    missing_flag: Expr,
    text_expr: Expr,
    uid: Expr,
    dir: Order,
    after: Option<(bool, &str, &UserId)>,
) {
    if let Some((flag, after_text, after_id)) = after {
        statement.and_where(coral_db::keyset_after(&[
            (missing_flag.clone(), i64::from(flag).into(), Order::Asc),
            (text_expr.clone(), after_text.into(), dir.clone()),
            (uid.clone(), after_id.as_str().into(), Order::Asc),
        ]));
    }
    statement
        .order_by_expr(missing_flag, Order::Asc)
        .order_by_expr(text_expr, dir)
        .order_by_expr(uid, Order::Asc);
}

fn apply_member_ranked_order(
    statement: &mut SelectStatement,
    system: DatabaseSystem,
    user_id_col: impl IntoColumnRef + Clone,
    rank_expr: Expr,
    uid: Expr,
    dir: Order,
    after: Option<(u8, bool, &str, &UserId)>,
) {
    let has_no_name = has_no_name_expr(user_id_col.clone());
    let label = name_sort_label_expr(system, user_id_col);
    if let Some((rank, flag, after_label, after_id)) = after {
        statement.and_where(coral_db::keyset_after(&[
            (rank_expr.clone(), i64::from(rank).into(), dir.clone()),
            (has_no_name.clone(), i64::from(flag).into(), Order::Asc),
            (label.clone(), after_label.into(), Order::Asc),
            (uid.clone(), after_id.as_str().into(), Order::Asc),
        ]));
    }
    statement
        .order_by_expr(rank_expr, dir)
        .order_by_expr(has_no_name, Order::Asc)
        .order_by_expr(label, Order::Asc)
        .order_by_expr(uid, Order::Asc);
}

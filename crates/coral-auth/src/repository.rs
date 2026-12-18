//! Authentication directory persistence, joining the provisioning transaction.
//!
//! `users` keeps the issuer and the Subject of an OIDC User: User access
//! tokens read them for `idp_iss` and `idp_sub`, and the release before this
//! one also finds a User there. The store for User Identifiers finds every User
//! at sign-in in this release.

use std::collections::HashSet;

use coral_db::{QueryExecutor, RowLock, Transaction};
use sea_query::{ColumnRef, Expr, ExprTrait as _, Iden, Query, UnionType};

use crate::user_identifiers::repository::{SIGN_IN_KIND_NAMES, UserIdentifiers};
use crate::{Error, UpstreamLogin, UserId};

#[derive(sqlx::FromRow)]
struct UserIdRow {
    user_id: String,
}

#[derive(sqlx::FromRow)]
struct IssuerRow {
    issuer: Option<String>,
}

#[derive(sqlx::FromRow)]
struct UpstreamSubjectRow {
    issuer: Option<String>,
    subject: Option<String>,
}

/// The identity provider's issuer and Subject stored on a User's `users` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UpstreamSubject {
    pub(crate) issuer: String,
    pub(crate) subject: String,
}

/// What `users` holds for a User's upstream issuer and Subject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StoredUpstreamSubject {
    /// Both columns are set, as an OIDC login writes them.
    Present(UpstreamSubject),
    /// Both columns are empty, as a login without a Subject writes them.
    Absent,
    /// `users` has no row for the User.
    MissingRow,
    /// `users` holds only one of `issuer` or `subject`.
    Corrupt,
}

#[derive(Iden)]
enum Users {
    Table,
    UserId,
    Issuer,
    Subject,
    DisplayName,
    CreatedAtUnixNanos,
    LastLoginAtUnixNanos,
}

/// The User whose `users.subject` is `subject` and who holds no sign-in
/// identifier (`subject` or `name_id`) in the store.
pub(super) async fn find_unlinked_subject(
    transaction: &mut Transaction<'_>,
    subject: &str,
) -> Result<Option<UserId>, Error> {
    let row: Option<UserIdRow> = transaction
        .fetch_optional(
            Query::select()
                .column(Users::UserId)
                .from(Users::Table)
                .and_where(Expr::col(Users::Subject).eq(subject))
                .and_where(no_stored_sign_in_identifier((Users::Table, Users::UserId)))
                .to_owned(),
        )
        .await?;
    row.map(|row| {
        UserId::parse(&row.user_id).map_err(|_error| {
            Error::CorruptData(
                "authentication directory row has invalid Coral User identity".into(),
            )
        })
    })
    .transpose()
}

/// Adds the `users` row of a new User, with the issuer and the Subject that
/// the login keeps there, or with both empty.
pub(super) async fn insert_user(
    transaction: &mut Transaction<'_>,
    user_id: &UserId,
    login: &UpstreamLogin<'_>,
    occurred_at: coral_db::UnixNanos,
) -> Result<(), Error> {
    let (issuer, subject) = login.kept_columns().unzip();
    insert_user_columns(
        transaction,
        user_id,
        issuer,
        subject,
        login.display_name,
        occurred_at,
    )
    .await?;
    Ok(())
}

pub(crate) async fn insert_user_columns(
    transaction: &mut Transaction<'_>,
    user_id: &UserId,
    issuer: Option<&str>,
    subject: Option<&str>,
    display_name: Option<&str>,
    occurred_at: coral_db::UnixNanos,
) -> Result<(), coral_db::Error> {
    transaction
        .execute(
            Query::insert()
                .into_table(Users::Table)
                .columns([
                    Users::UserId,
                    Users::Issuer,
                    Users::Subject,
                    Users::DisplayName,
                    Users::CreatedAtUnixNanos,
                    Users::LastLoginAtUnixNanos,
                ])
                .values_panic([
                    Expr::val(user_id.as_str()),
                    Expr::val(issuer.map(ToString::to_string)),
                    Expr::val(subject.map(ToString::to_string)),
                    Expr::val(display_name.map(ToString::to_string)),
                    Expr::val(occurred_at),
                    Expr::val(occurred_at),
                ])
                .to_owned(),
        )
        .await?;
    Ok(())
}

/// OIDC `(issuer, subject)` columns written when binding an unjoined `users` row.
pub(super) struct OidcSubjectColumns<'a> {
    pub(super) issuer: &'a str,
    pub(super) subject: &'a str,
}

/// Records `oidc_subject` and `display_name` on an unjoined `users` row when
/// an upstream identity is bound to it.
pub(super) async fn bind_unjoined_user_columns(
    transaction: &mut Transaction<'_>,
    user_id: &UserId,
    oidc_subject: Option<OidcSubjectColumns<'_>>,
    display_name: Option<&str>,
) -> Result<(), Error> {
    if oidc_subject.is_none() && display_name.is_none() {
        return Ok(());
    }
    let mut update = Query::update();
    update
        .table(Users::Table)
        .and_where(Expr::col(Users::UserId).eq(user_id.as_str()))
        .and_where(Expr::col(Users::Issuer).is_null())
        .and_where(Expr::col(Users::Subject).is_null());
    if let Some(OidcSubjectColumns { issuer, subject }) = oidc_subject {
        update.values([
            (Users::Issuer, Expr::val(Some(issuer.to_string()))),
            (Users::Subject, Expr::val(Some(subject.to_string()))),
        ]);
    }
    if let Some(name) = display_name {
        update.value(Users::DisplayName, Expr::val(Some(name.to_string())));
    }
    transaction.execute(update).await?;
    Ok(())
}

/// Executes `query` (selecting a single `user_id` column) and parses the rows
/// into a [`HashSet<UserId>`].
pub(crate) async fn fetch_user_id_set(
    tx: &mut Transaction<'_>,
    query: sea_query::SelectStatement,
    corrupt_message: &'static str,
) -> Result<HashSet<UserId>, Error> {
    let rows: Vec<UserIdRow> = tx.fetch_all(query).await?;
    rows.into_iter()
        .map(|row| {
            UserId::parse(&row.user_id).map_err(|_error| Error::CorruptData(corrupt_message.into()))
        })
        .collect()
}

fn has_stored_sign_in_identifier_expr(member_user_id: Expr) -> Expr {
    Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from(UserIdentifiers::Table)
            .and_where(
                Expr::col((UserIdentifiers::Table, UserIdentifiers::UserId)).eq(member_user_id),
            )
            .and_where(
                Expr::col((UserIdentifiers::Table, UserIdentifiers::Kind))
                    .is_in(SIGN_IN_KIND_NAMES),
            )
            .to_owned(),
    )
}

fn no_stored_sign_in_identifier(user: impl sea_query::IntoColumnRef) -> Expr {
    has_stored_sign_in_identifier_expr(Expr::col(user)).not()
}

/// SQL predicate: whether `member_user_id` holds an Identity Provider sign-in
/// identifier (`subject` or `name_id`) in `user_identifiers`, or a legacy OIDC
/// Subject on `users.subject`.
fn has_sign_in_identifier_expr(member_user_id: Expr) -> Expr {
    let in_store = has_stored_sign_in_identifier_expr(member_user_id.clone());
    let on_users = Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from(Users::Table)
            .and_where(Expr::col((Users::Table, Users::UserId)).eq(member_user_id))
            .and_where(Expr::col((Users::Table, Users::Subject)).is_not_null())
            .to_owned(),
    );
    in_store.or(on_users)
}

/// Restricts `query` to rows whose `user` holds neither an Identity Provider
/// sign-in identifier (`subject` or `name_id`) in `user_identifiers` nor a
/// legacy Subject on `users.subject`. Directory identifiers alone do not
/// exclude a User.
pub(crate) fn restrict_without_upstream_identity(
    query: &mut sea_query::SelectStatement,
    user: ColumnRef,
) {
    query.and_where(has_sign_in_identifier_expr(Expr::col(user)).not());
}

/// Every User selected by `restrict` who holds an Identity Provider sign-in
/// identifier (`subject` or `name_id`) in the store or a Subject from before
/// the store on `users.subject`, read in one statement.
async fn upstream_identity_holders(
    tx: &mut Transaction<'_>,
    restrict: impl Fn(&mut sea_query::SelectStatement, ColumnRef),
) -> Result<HashSet<UserId>, Error> {
    let mut legacy = Query::select();
    legacy
        .column(Users::UserId)
        .from(Users::Table)
        .and_where(Expr::col(Users::Subject).is_not_null());
    restrict(&mut legacy, ColumnRef::Column(Users::UserId.into()));

    let mut identifiers = Query::select();
    identifiers
        .column(UserIdentifiers::UserId)
        .from(UserIdentifiers::Table)
        .and_where(Expr::col(UserIdentifiers::Kind).is_in(SIGN_IN_KIND_NAMES));
    restrict(
        &mut identifiers,
        ColumnRef::Column(UserIdentifiers::UserId.into()),
    );
    identifiers.union(UnionType::Distinct, legacy);

    fetch_user_id_set(
        tx,
        identifiers,
        "authentication directory row has invalid Coral User identity",
    )
    .await
}

/// Reads one sorted, filtered forward page of current Organization Memberships
/// (up to `query.size + 1` rows) inside an already Owner-authorized snapshot,
/// composing the workspace member table with `coral-auth`'s joined predicates.
pub(super) async fn list_organization_memberships_query(
    tx: &mut Transaction<'_>,
    invite_mode: coral_workspace::InviteMode,
    query: &coral_workspace::OrganizationMembershipQuery,
) -> Result<Vec<coral_workspace::OrganizationMembership>, Error> {
    let joined_predicate = |member_user_id: Expr| match invite_mode {
        coral_workspace::InviteMode::CredentialLink => {
            crate::sign_in_credentials::repository::has_credential_expr(member_user_id)
        }
        coral_workspace::InviteMode::IdentityProvider | coral_workspace::InviteMode::None => {
            has_sign_in_identifier_expr(member_user_id)
        }
    };
    Ok(
        coral_workspace::organization_member_repository::current_memberships_query(
            tx,
            query,
            invite_mode,
            joined_predicate,
        )
        .await?,
    )
}

/// The Users among `users` holding a User Identifier in the store or a Subject
/// from before the store on `users.subject`, read in one statement.
pub(super) async fn identifier_holders_among(
    tx: &mut Transaction<'_>,
    users: &[&UserId],
) -> Result<HashSet<UserId>, Error> {
    if users.is_empty() {
        return Ok(HashSet::new());
    }
    upstream_identity_holders(tx, |query, user| {
        query.and_where(Expr::col(user).is_in(users.iter().map(|id| id.as_str())));
    })
    .await
}

/// Every current Organization Member with `email` holding a User Identifier in
/// the store or a Subject from before the store on `users.subject`, read in
/// one statement without expanding candidate IDs into bind parameters.
pub(crate) async fn current_member_identifier_holders_with_email(
    tx: &mut Transaction<'_>,
    email: &str,
) -> Result<HashSet<UserId>, Error> {
    upstream_identity_holders(tx, |query, user| {
        coral_workspace::organization_member_repository::restrict_current_members_with_email(
            query, user, email,
        );
    })
    .await
}

/// Whether `users` holds a legacy or OIDC `subject` for `user_id`.
pub(super) async fn has_subject(
    executor: impl QueryExecutor,
    user_id: &UserId,
) -> Result<bool, Error> {
    let row: Option<(Option<String>,)> = executor
        .fetch_optional(
            Query::select()
                .column(Users::Subject)
                .from(Users::Table)
                .and_where(Expr::col(Users::UserId).eq(user_id.as_str()))
                .to_owned(),
        )
        .await?;
    Ok(row.is_some_and(|(subject,)| subject.is_some()))
}

/// Whether any row in `users` holds an upstream `subject` or `issuer`.
pub(super) async fn any_subject_exists(
    executor: impl QueryExecutor,
) -> Result<bool, coral_db::Error> {
    let row: Option<(i64,)> = executor
        .fetch_optional(
            Query::select()
                .expr(Expr::val(1_i64))
                .from(Users::Table)
                .and_where(
                    Expr::col(Users::Subject)
                        .is_not_null()
                        .or(Expr::col(Users::Issuer).is_not_null()),
                )
                .limit(1)
                .to_owned(),
        )
        .await?;
    Ok(row.is_some())
}

/// The issuer that the User's row keeps, or `None` when it keeps none. The row
/// is held exclusively: the login goes on to write it.
pub(super) async fn issuer(
    transaction: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<Option<String>, Error> {
    let row: IssuerRow = transaction
        .fetch_optional_locked(
            Query::select()
                .column(Users::Issuer)
                .from(Users::Table)
                .and_where(Expr::col(Users::UserId).eq(user_id.as_str()))
                .to_owned(),
            RowLock::Exclusive,
        )
        .await?
        .ok_or_else(|| {
            Error::CorruptData(
                "a User Identifier names a User that the authentication directory lacks"
                    .to_string(),
            )
        })?;
    Ok(row.issuer)
}

/// Reads the identity provider's issuer and Subject stored for `user_id`.
pub(crate) async fn upstream_subject(
    executor: impl QueryExecutor,
    user_id: &UserId,
) -> Result<StoredUpstreamSubject, coral_db::Error> {
    let row: Option<UpstreamSubjectRow> = executor
        .fetch_optional(
            Query::select()
                .columns([Users::Issuer, Users::Subject])
                .from(Users::Table)
                .and_where(Expr::col(Users::UserId).eq(user_id.as_str()))
                .to_owned(),
        )
        .await?;
    Ok(match row {
        Some(UpstreamSubjectRow {
            issuer: Some(issuer),
            subject: Some(subject),
        }) => StoredUpstreamSubject::Present(UpstreamSubject { issuer, subject }),
        Some(UpstreamSubjectRow {
            issuer: None,
            subject: None,
        }) => StoredUpstreamSubject::Absent,
        None => StoredUpstreamSubject::MissingRow,
        Some(
            UpstreamSubjectRow {
                issuer: Some(_),
                subject: None,
            }
            | UpstreamSubjectRow {
                issuer: None,
                subject: Some(_),
            },
        ) => StoredUpstreamSubject::Corrupt,
    })
}

/// Records a later login of a User. An older completion cannot replace newer
/// metadata.
pub(super) async fn record_login(
    transaction: &mut Transaction<'_>,
    user_id: &UserId,
    login: &UpstreamLogin<'_>,
    occurred_at: coral_db::UnixNanos,
) -> Result<(), Error> {
    transaction
        .execute(
            Query::update()
                .table(Users::Table)
                .values([
                    (
                        Users::DisplayName,
                        Expr::val(login.display_name.map(ToString::to_string)),
                    ),
                    (Users::LastLoginAtUnixNanos, Expr::val(occurred_at)),
                ])
                .and_where(Expr::col(Users::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(Users::LastLoginAtUnixNanos).lt(occurred_at))
                .to_owned(),
        )
        .await?;
    Ok(())
}

/// Holds `user_id`'s row in `users` exclusively and records a sign-in at
/// `occurred_at` without changing `display_name`, `issuer`, or `subject`.
pub(super) async fn record_existing_user_login(
    transaction: &mut Transaction<'_>,
    user_id: &UserId,
    occurred_at: coral_db::UnixNanos,
) -> Result<(), Error> {
    let row: Option<UserIdRow> = transaction
        .fetch_optional_locked(
            Query::select()
                .column(Users::UserId)
                .from(Users::Table)
                .and_where(Expr::col(Users::UserId).eq(user_id.as_str()))
                .to_owned(),
            RowLock::Exclusive,
        )
        .await?;
    if row.is_none() {
        return Err(Error::CorruptData(
            "an Organization Membership names a User that the authentication directory lacks"
                .to_string(),
        ));
    }
    transaction
        .execute(
            Query::update()
                .table(Users::Table)
                .value(Users::LastLoginAtUnixNanos, Expr::val(occurred_at))
                .and_where(Expr::col(Users::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(Users::LastLoginAtUnixNanos).lt(occurred_at))
                .to_owned(),
        )
        .await?;
    Ok(())
}

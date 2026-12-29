//! Organization persistence mechanics. All operations join the caller's transaction;
//! authority policy, sequencing, and commit/rollback belong to `OrganizationModule`.

use std::collections::HashMap;

use coral_db::{DatabaseSystem, Transaction, UnixNanos, Version};
use sea_query::{
    Alias, CaseStatement, Expr, ExprTrait as _, Iden, IntoColumnRef, OnConflict, Order, Query,
};

use super::{
    DirectoryUserChange, InviteMode, OrganizationLifecycleAction, OrganizationLifecycleEvent,
    OrganizationMembership,
};
use crate::list_query::{MemberOrder, OrganizationMemberState, OrganizationMembershipQuery};
use crate::{ChangeContext, Error, OrganizationRole, UserId};

#[derive(Clone, Copy, Iden)]
enum OrganizationAuthorityRecords {
    Table,
    UserId,
    Revision,
    Role,
    UpstreamDisabled,
    Removed,
}
#[derive(Iden)]
enum OrganizationAuthorityGuard {
    Table,
    Id,
}
#[derive(Iden)]
enum OrganizationLifecycleEvents {
    Table,
    Id,
    ActorUserId,
    TargetUserId,
    Action,
    OccurredAtUnixNanos,
    TraceId,
    Channel,
    RequestMethod,
    ChangedFieldPaths,
}

pub(super) async fn insert_membership_if_absent(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    role: OrganizationRole,
) -> Result<bool, Error> {
    insert_membership_with_state_if_absent(tx, user_id, role, false).await
}

pub(super) async fn insert_membership_with_state_if_absent(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    role: OrganizationRole,
    upstream_disabled: bool,
) -> Result<bool, Error> {
    let inserted = tx
        .execute(
            Query::insert()
                .into_table(OrganizationAuthorityRecords::Table)
                .columns([
                    OrganizationAuthorityRecords::UserId,
                    OrganizationAuthorityRecords::Revision,
                    OrganizationAuthorityRecords::Role,
                    OrganizationAuthorityRecords::UpstreamDisabled,
                ])
                .values_panic([
                    user_id.as_str().into(),
                    1_i64.into(),
                    role_str(role).into(),
                    i64::from(upstream_disabled).into(),
                ])
                .on_conflict(
                    OnConflict::column(OrganizationAuthorityRecords::UserId)
                        .do_nothing()
                        .to_owned(),
                )
                .to_owned(),
        )
        .await?;
    Ok(inserted == 1)
}

pub(super) struct RemovedAuthority {
    pub(super) revision: Version,
    pub(super) upstream_disabled: bool,
}

pub(super) async fn removed_authority(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<Option<RemovedAuthority>, Error> {
    let row: Option<(i64, i64)> = tx
        .fetch_optional(
            Query::select()
                .columns([
                    OrganizationAuthorityRecords::Revision,
                    OrganizationAuthorityRecords::UpstreamDisabled,
                ])
                .from(OrganizationAuthorityRecords::Table)
                .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(1_i64))
                .to_owned(),
        )
        .await?;
    row.map(|(revision, upstream_disabled)| {
        Ok(RemovedAuthority {
            revision: decode_version(revision)?,
            upstream_disabled: upstream_disabled == 1,
        })
    })
    .transpose()
}

/// Restores a removed, non-suspended Membership with the sign-in's role.
/// A suspended User (`upstream_disabled = 1`) cannot return by signing in
/// (ADR 0049).
pub(super) async fn rejoin_membership(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    role: OrganizationRole,
    revision: i64,
) -> Result<(), Error> {
    let updated = tx
        .execute(
            Query::update()
                .table(OrganizationAuthorityRecords::Table)
                .value(OrganizationAuthorityRecords::Role, role_str(role))
                .value(OrganizationAuthorityRecords::Removed, 0_i64)
                .value(OrganizationAuthorityRecords::Revision, revision)
                .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(1_i64))
                .and_where(Expr::col(OrganizationAuthorityRecords::UpstreamDisabled).eq(0_i64))
                .and_where(Expr::col(OrganizationAuthorityRecords::Revision).eq(revision - 1))
                .to_owned(),
        )
        .await?;
    if updated != 1 {
        return Err(Error::OrganizationAuthorityConflict);
    }
    Ok(())
}

/// Holds the Organization administration guard for the rest of the
/// transaction, so Organization administration runs one change at a time.
pub(super) async fn hold_administration(tx: &mut Transaction<'_>) -> Result<(), Error> {
    let _guard: Option<(i64,)> = tx
        .fetch_optional_locked(
            Query::select()
                .column(OrganizationAuthorityGuard::Id)
                .from(OrganizationAuthorityGuard::Table)
                .and_where(Expr::col(OrganizationAuthorityGuard::Id).eq(1_i64))
                .to_owned(),
            coral_db::RowLock::Exclusive,
        )
        .await?;
    Ok(())
}

/// Holds the User's Organization authority row, removed or not, for the rest
/// of the transaction. An unknown User holds nothing.
pub(super) async fn hold_user(tx: &mut Transaction<'_>, user_id: &UserId) -> Result<(), Error> {
    hold_user_row(tx, user_id).await.map(drop)
}

/// [`hold_user`], and whether there was a row to hold.
pub(super) async fn hold_user_row(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<bool, Error> {
    Ok(held_authority_row(tx, user_id).await?.is_some())
}

/// Holds the User's Organization authority row as [`hold_user`] does and
/// reads the Membership from the held row. `None` means the User is unknown
/// or removed; a removed User's row is still held.
pub(super) enum HeldAuthority {
    Current(OrganizationMembership),
    Removed {
        revision: Version,
        upstream_disabled: bool,
    },
}

pub(super) async fn hold_authority(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<Option<HeldAuthority>, Error> {
    match held_authority_row(tx, user_id).await? {
        Some((revision, role, upstream_disabled, 0)) => {
            decode_membership(user_id, revision, &role, upstream_disabled)
                .map(|membership| Some(HeldAuthority::Current(membership)))
        }
        Some((revision, _role, upstream_disabled, _removed)) => {
            decode_version(revision).map(|revision| {
                Some(HeldAuthority::Removed {
                    revision,
                    upstream_disabled: upstream_disabled == 1,
                })
            })
        }
        None => Ok(None),
    }
}

pub(super) async fn hold_membership(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<Option<OrganizationMembership>, Error> {
    match hold_authority(tx, user_id).await? {
        Some(HeldAuthority::Current(membership)) => Ok(Some(membership)),
        Some(HeldAuthority::Removed { .. }) | None => Ok(None),
    }
}

/// The exclusive hold that role and upstream-suspension administration, and
/// every decision that must exclude them, take on a User's row: its revision,
/// role, `upstream_disabled` and removed columns.
async fn held_authority_row(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<Option<(i64, String, i64, i64)>, Error> {
    Ok(tx
        .fetch_optional_locked(
            Query::select()
                .columns([
                    OrganizationAuthorityRecords::Revision,
                    OrganizationAuthorityRecords::Role,
                    OrganizationAuthorityRecords::UpstreamDisabled,
                    OrganizationAuthorityRecords::Removed,
                ])
                .from(OrganizationAuthorityRecords::Table)
                .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user_id.as_str()))
                .to_owned(),
            coral_db::RowLock::Exclusive,
        )
        .await?)
}

pub(super) async fn find_membership(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<Option<OrganizationMembership>, Error> {
    find_membership_locked(tx, user_id, coral_db::RowLock::None).await
}

/// Reads the User's Organization authority row holding it as `lock` says: a
/// shared hold lets decisions read it side by side while role or suspension
/// administration, which writes it, waits for them.
pub(super) async fn find_membership_locked(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    lock: coral_db::RowLock,
) -> Result<Option<OrganizationMembership>, Error> {
    let row: Option<(i64, String, i64)> = tx
        .fetch_optional_locked(
            Query::select()
                .columns([
                    OrganizationAuthorityRecords::Revision,
                    OrganizationAuthorityRecords::Role,
                    OrganizationAuthorityRecords::UpstreamDisabled,
                ])
                .from(OrganizationAuthorityRecords::Table)
                .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(0_i64))
                .to_owned(),
            lock,
        )
        .await?;
    row.map(|(revision, role, upstream_disabled)| {
        decode_membership(user_id, revision, &role, upstream_disabled)
    })
    .transpose()
}

fn decode_membership(
    user_id: &UserId,
    revision: i64,
    role: &str,
    upstream_disabled: i64,
) -> Result<OrganizationMembership, Error> {
    let role = match role {
        "owner" => OrganizationRole::Owner,
        "member" => OrganizationRole::Member,
        _ => return Err(Error::CorruptData("invalid Organization role".into())),
    };
    Ok(OrganizationMembership {
        user_id: user_id.clone(),
        role,
        upstream_disabled: upstream_disabled == 1,
        version: decode_version(revision)?,
    })
}

/// The version an Organization Membership's row holds as its revision.
fn decode_version(revision: i64) -> Result<Version, Error> {
    Version::new(revision)
        .ok_or_else(|| Error::CorruptData("invalid Organization authority revision".into()))
}

/// One page of current Organization Memberships, ordered by User in byte order.
pub(super) async fn current_memberships_page(
    tx: &mut Transaction<'_>,
    request: &coral_db::PageRequest<UserId>,
) -> Result<coral_db::Page<OrganizationMembership, UserId>, Error> {
    let key = coral_db::text_key_order(tx.system(), OrganizationAuthorityRecords::UserId);
    let mut statement = current_memberships_statement();
    if let Some(after) = &request.after {
        statement.and_where(key.clone().gt(after.as_str()));
    }
    statement
        .order_by_expr(key, sea_query::Order::Asc)
        .limit(request.size.lookahead_limit());
    let memberships = fetch_memberships(tx, statement).await?;
    Ok(coral_db::Page::from_lookahead(
        memberships,
        request.size,
        |membership| membership.user_id().clone(),
    ))
}

/// One sorted, filtered page of current Organization Memberships, returning
/// up to `query.size + 1` rows so the owning repository can enrich profiles and
/// credential/identifier flags in the same owner-authorized snapshot.
///
/// Only owning repositories compose SQL with this facet; domain callers must
/// authorize the read first via [`crate::OrganizationModule::require_owner_in_transaction`].
///
/// # Errors
///
/// Rejects mismatched cursors or database failures.
pub async fn current_memberships_query(
    tx: &mut Transaction<'_>,
    query: &OrganizationMembershipQuery,
    invite_mode: InviteMode,
    joined_predicate: impl FnOnce(Expr) -> Expr,
) -> Result<Vec<OrganizationMembership>, Error> {
    let system = tx.system();
    let user_col = (
        OrganizationAuthorityRecords::Table,
        OrganizationAuthorityRecords::UserId,
    );
    let mut statement = Query::select();
    statement
        .columns([
            user_col,
            (
                OrganizationAuthorityRecords::Table,
                OrganizationAuthorityRecords::Revision,
            ),
            (
                OrganizationAuthorityRecords::Table,
                OrganizationAuthorityRecords::Role,
            ),
            (
                OrganizationAuthorityRecords::Table,
                OrganizationAuthorityRecords::UpstreamDisabled,
            ),
        ])
        .from(OrganizationAuthorityRecords::Table)
        .and_where(
            Expr::col((
                OrganizationAuthorityRecords::Table,
                OrganizationAuthorityRecords::Removed,
            ))
            .eq(0_i64),
        );
    let check_directory =
        invite_mode == InviteMode::IdentityProvider && !query.active_directory_emails.is_empty();
    let needs_profile = query.page.order != MemberOrder::UserId
        || query.page.query.is_some()
        || (check_directory && query.state.is_some());
    if needs_profile {
        crate::profile_repository::left_join(&mut statement, user_col);
    }
    if let Some(role) = query.role {
        statement.and_where(
            Expr::col((
                OrganizationAuthorityRecords::Table,
                OrganizationAuthorityRecords::Role,
            ))
            .eq(role_str(role)),
        );
    }
    let state_rank_expr = if query.state.is_some()
        || matches!(
            query.page.order,
            MemberOrder::StateAsc | MemberOrder::StateDesc
        ) {
        let mut joined = joined_predicate(Expr::col(user_col));
        // Rank accepted invitations before filtering and applying the cursor.
        // Their sign-in identity remains unlinked until the first sign-in.
        if check_directory {
            joined = joined.or(directory_match(
                system,
                crate::profile_repository::email_sort_expr(system, user_col),
                serde_json::to_string(&query.active_directory_emails)?,
            ));
        }
        let unjoined = OrganizationMemberState::unjoined(invite_mode, query.can_resend_invitation);
        Some(member_state_rank(unjoined, joined))
    } else {
        None
    };
    if let Some(state) = query.state
        && let Some(rank_expr) = &state_rank_expr
    {
        statement.and_where(rank_expr.clone().eq(i64::from(state.rank())));
    }
    if let Some(needle) = query.page.query.as_deref() {
        statement.and_where(crate::profile_repository::matches_query_expr(
            system, user_col, needle,
        ));
    }
    let role_rank_expr: Expr = CaseStatement::new()
        .case(
            Expr::col((
                OrganizationAuthorityRecords::Table,
                OrganizationAuthorityRecords::Role,
            ))
            .eq("owner"),
            0_i64,
        )
        .finally(1_i64)
        .into();
    let state_rank_for_order = state_rank_expr.unwrap_or_else(|| Expr::val(0_i64));
    crate::profile_repository::apply_member_order_and_cursor(
        &mut statement,
        system,
        user_col,
        role_rank_expr,
        state_rank_for_order,
        query.page.order,
        query.page.after.as_ref(),
    )?;
    statement.limit(query.page.size.lookahead_limit());
    fetch_memberships(tx, statement).await
}

// The state expression can appear in the filter, cursor and sort. Bind one
// JSON array each time so the number of parameters is independent of size.
fn directory_match(system: DatabaseSystem, email: Expr, emails_json: String) -> Expr {
    let sql = match system {
        DatabaseSystem::Sqlite => "? IN (SELECT value FROM json_each(?))",
        DatabaseSystem::Postgres => "$1 IN (SELECT jsonb_array_elements_text($2::jsonb))",
    };
    Expr::cust_with_exprs(sql, [email, Expr::val(emails_json)])
}

fn member_state_rank(unjoined: OrganizationMemberState, joined: Expr) -> Expr {
    CaseStatement::new()
        .case(
            Expr::col((
                OrganizationAuthorityRecords::Table,
                OrganizationAuthorityRecords::UpstreamDisabled,
            ))
            .ne(0_i64),
            i64::from(OrganizationMemberState::Disabled.rank()),
        )
        .case(joined.not(), i64::from(unjoined.rank()))
        .finally(i64::from(OrganizationMemberState::Enabled.rank()))
        .into()
}

/// SQL predicate: whether `user_id_col` holds an enabled current Organization
/// Membership (`removed = 0 AND upstream_disabled = 0`).
pub(crate) fn user_enabled_expr(user_id_col: impl IntoColumnRef) -> Expr {
    Expr::exists(
        Query::select()
            .expr(Expr::val(1_i64))
            .from(OrganizationAuthorityRecords::Table)
            .and_where(
                Expr::col((
                    OrganizationAuthorityRecords::Table,
                    OrganizationAuthorityRecords::UserId,
                ))
                .equals(user_id_col),
            )
            .and_where(
                Expr::col((
                    OrganizationAuthorityRecords::Table,
                    OrganizationAuthorityRecords::Removed,
                ))
                .eq(0_i64),
            )
            .and_where(
                Expr::col((
                    OrganizationAuthorityRecords::Table,
                    OrganizationAuthorityRecords::UpstreamDisabled,
                ))
                .eq(0_i64),
            )
            .to_owned(),
    )
}

/// The current Organization Membership of each of `users` that has one, in one
/// statement and in no order.
pub(super) async fn find_memberships_for_users(
    tx: &mut Transaction<'_>,
    users: &[&UserId],
) -> Result<Vec<OrganizationMembership>, Error> {
    if users.is_empty() {
        return Ok(Vec::new());
    }
    let statement = current_memberships_statement()
        .and_where(
            Expr::col(OrganizationAuthorityRecords::UserId)
                .is_in(users.iter().map(|user| user.as_str())),
        )
        .to_owned();
    fetch_memberships(tx, statement).await
}

/// Selects the User ids of the current Organization Memberships, in one column.
pub(crate) fn current_member_ids() -> sea_query::SelectStatement {
    member_ids_by_removed(0)
}

/// Restricts an owning repository's selection to Users with a current
/// Organization Membership (`removed = 0`). Call in the same snapshot that
/// authorized Organization Owner directory inspection.
pub fn restrict_current_members(
    query: &mut sea_query::SelectStatement,
    user: sea_query::ColumnRef,
) {
    query.and_where(Expr::col(user).in_subquery(current_member_ids()));
}

/// Selects the User ids of removed Organization Memberships (`removed = 1`).
pub(crate) fn removed_member_ids() -> sea_query::SelectStatement {
    member_ids_by_removed(1)
}

fn member_ids_by_removed(removed: i64) -> sea_query::SelectStatement {
    Query::select()
        .column(OrganizationAuthorityRecords::UserId)
        .from(OrganizationAuthorityRecords::Table)
        .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(removed))
        .to_owned()
}

fn current_memberships_statement() -> sea_query::SelectStatement {
    Query::select()
        .columns([
            OrganizationAuthorityRecords::UserId,
            OrganizationAuthorityRecords::Revision,
            OrganizationAuthorityRecords::Role,
            OrganizationAuthorityRecords::UpstreamDisabled,
        ])
        .from(OrganizationAuthorityRecords::Table)
        .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(0_i64))
        .to_owned()
}

async fn fetch_memberships(
    tx: &mut Transaction<'_>,
    statement: sea_query::SelectStatement,
) -> Result<Vec<OrganizationMembership>, Error> {
    let rows: Vec<(String, i64, String, i64)> = tx.fetch_all(statement).await?;
    rows.into_iter()
        .map(|(user, revision, role, upstream_disabled)| {
            decode_membership(&UserId::parse(&user)?, revision, &role, upstream_disabled)
        })
        .collect()
}

pub(super) async fn has_current_owner(tx: &mut Transaction<'_>) -> Result<bool, Error> {
    let row: Option<(i64,)> = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::val(1_i64))
                .from(OrganizationAuthorityRecords::Table)
                .and_where(Expr::col(OrganizationAuthorityRecords::Role).eq("owner"))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(0_i64))
                .limit(1)
                .to_owned(),
        )
        .await?;
    Ok(row.is_some())
}

pub(super) async fn enabled_owner_count(tx: &mut Transaction<'_>) -> Result<i64, Error> {
    let (count,): (i64,) = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(OrganizationAuthorityRecords::UserId).count())
                .from(OrganizationAuthorityRecords::Table)
                .and_where(Expr::col(OrganizationAuthorityRecords::Role).eq("owner"))
                .and_where(Expr::col(OrganizationAuthorityRecords::UpstreamDisabled).eq(0_i64))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(0_i64))
                .to_owned(),
        )
        .await?
        .ok_or_else(|| Error::CorruptData("Organization Owner count is missing".into()))?;
    Ok(count)
}

pub(super) async fn update_membership(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    role: OrganizationRole,
    revision: i64,
) -> Result<(), Error> {
    let updated = tx
        .execute(
            Query::update()
                .table(OrganizationAuthorityRecords::Table)
                .value(OrganizationAuthorityRecords::Role, role_str(role))
                .value(OrganizationAuthorityRecords::Revision, revision)
                .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(0_i64))
                .and_where(Expr::col(OrganizationAuthorityRecords::Revision).eq(revision - 1))
                .to_owned(),
        )
        .await?;
    if updated != 1 {
        return Err(Error::OrganizationAuthorityConflict);
    }
    Ok(())
}

pub(super) async fn update_upstream_disabled(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    upstream_disabled: bool,
    revision: i64,
) -> Result<(), Error> {
    let updated = tx
        .execute(
            Query::update()
                .table(OrganizationAuthorityRecords::Table)
                .value(
                    OrganizationAuthorityRecords::UpstreamDisabled,
                    i64::from(upstream_disabled),
                )
                .value(OrganizationAuthorityRecords::Revision, revision)
                .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(OrganizationAuthorityRecords::Revision).eq(revision - 1))
                .to_owned(),
        )
        .await?;
    if updated != 1 {
        return Err(Error::OrganizationAuthorityConflict);
    }
    Ok(())
}

pub(super) async fn designate_owner_membership(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    revision: i64,
) -> Result<(), Error> {
    let updated = tx
        .execute(
            Query::update()
                .table(OrganizationAuthorityRecords::Table)
                .value(
                    OrganizationAuthorityRecords::Role,
                    role_str(OrganizationRole::Owner),
                )
                .value(OrganizationAuthorityRecords::UpstreamDisabled, 0_i64)
                .value(OrganizationAuthorityRecords::Revision, revision)
                .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(0_i64))
                .and_where(Expr::col(OrganizationAuthorityRecords::Revision).eq(revision - 1))
                .to_owned(),
        )
        .await?;
    if updated != 1 {
        return Err(Error::OrganizationAuthorityConflict);
    }
    Ok(())
}

async fn rejoin_membership_with_state(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    role: OrganizationRole,
    upstream_disabled: bool,
    revision: i64,
) -> Result<(), Error> {
    let updated = tx
        .execute(
            Query::update()
                .table(OrganizationAuthorityRecords::Table)
                .value(OrganizationAuthorityRecords::Role, role_str(role))
                .value(
                    OrganizationAuthorityRecords::UpstreamDisabled,
                    i64::from(upstream_disabled),
                )
                .value(OrganizationAuthorityRecords::Removed, 0_i64)
                .value(OrganizationAuthorityRecords::Revision, revision)
                .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(1_i64))
                .and_where(Expr::col(OrganizationAuthorityRecords::Revision).eq(revision - 1))
                .to_owned(),
        )
        .await?;
    if updated != 1 {
        return Err(Error::OrganizationAuthorityConflict);
    }
    Ok(())
}

pub(super) async fn rejoin_owner_membership(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    revision: i64,
) -> Result<(), Error> {
    rejoin_membership_with_state(tx, user_id, OrganizationRole::Owner, false, revision).await
}

pub(super) async fn readd_directory_member(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    upstream_disabled: bool,
    revision: i64,
) -> Result<(), Error> {
    rejoin_membership_with_state(
        tx,
        user_id,
        OrganizationRole::Member,
        upstream_disabled,
        revision,
    )
    .await
}

pub(super) async fn record_event(
    tx: &mut Transaction<'_>,
    context: &ChangeContext,
    target: &UserId,
    action: &OrganizationLifecycleAction,
) -> Result<(), Error> {
    let statement = match action {
        OrganizationLifecycleAction::DirectoryUserChanged(change) => {
            let paths = serde_json::to_string(change.changed_field_paths())?;
            Query::insert()
                .into_table(OrganizationLifecycleEvents::Table)
                .columns([
                    OrganizationLifecycleEvents::Id,
                    OrganizationLifecycleEvents::ActorUserId,
                    OrganizationLifecycleEvents::TargetUserId,
                    OrganizationLifecycleEvents::Action,
                    OrganizationLifecycleEvents::OccurredAtUnixNanos,
                    OrganizationLifecycleEvents::TraceId,
                    OrganizationLifecycleEvents::Channel,
                    OrganizationLifecycleEvents::RequestMethod,
                    OrganizationLifecycleEvents::ChangedFieldPaths,
                ])
                .values_panic([
                    uuid::Uuid::new_v4().to_string().into(),
                    context.actor().user_id().as_str().into(),
                    target.as_str().into(),
                    action.as_str().into(),
                    context.occurred_at().into(),
                    context.trace_id().as_str().into(),
                    change.channel().into(),
                    change.request_method().into(),
                    paths.into(),
                ])
                .to_owned()
        }
        OrganizationLifecycleAction::Created
        | OrganizationLifecycleAction::RoleUpdated
        | OrganizationLifecycleAction::StateUpdated
        | OrganizationLifecycleAction::Removed
        | OrganizationLifecycleAction::EmailUpdated => Query::insert()
            .into_table(OrganizationLifecycleEvents::Table)
            .columns([
                OrganizationLifecycleEvents::Id,
                OrganizationLifecycleEvents::ActorUserId,
                OrganizationLifecycleEvents::TargetUserId,
                OrganizationLifecycleEvents::Action,
                OrganizationLifecycleEvents::OccurredAtUnixNanos,
                OrganizationLifecycleEvents::TraceId,
            ])
            .values_panic([
                uuid::Uuid::new_v4().to_string().into(),
                context.actor().user_id().as_str().into(),
                target.as_str().into(),
                action.as_str().into(),
                context.occurred_at().into(),
                context.trace_id().as_str().into(),
            ])
            .to_owned(),
    };
    tx.execute_change(statement).await?;
    Ok(())
}

pub(super) async fn list_lifecycle_events(
    tx: &mut Transaction<'_>,
) -> Result<Vec<OrganizationLifecycleEvent>, Error> {
    let events: Vec<EventRow> = tx
        .fetch_all(
            Query::select()
                .columns([
                    OrganizationLifecycleEvents::Id,
                    OrganizationLifecycleEvents::ActorUserId,
                    OrganizationLifecycleEvents::TargetUserId,
                    OrganizationLifecycleEvents::Action,
                    OrganizationLifecycleEvents::OccurredAtUnixNanos,
                    OrganizationLifecycleEvents::TraceId,
                    OrganizationLifecycleEvents::Channel,
                    OrganizationLifecycleEvents::RequestMethod,
                    OrganizationLifecycleEvents::ChangedFieldPaths,
                ])
                .from(OrganizationLifecycleEvents::Table)
                .order_by(
                    OrganizationLifecycleEvents::OccurredAtUnixNanos,
                    sea_query::Order::Asc,
                )
                .order_by(OrganizationLifecycleEvents::Id, sea_query::Order::Asc)
                .to_owned(),
        )
        .await?;
    events.into_iter().map(EventRow::into_event).collect()
}

const fn role_str(role: OrganizationRole) -> &'static str {
    match role {
        OrganizationRole::Owner => "owner",
        OrganizationRole::Member => "member",
    }
}

#[derive(sqlx::FromRow)]
struct EventRow {
    id: String,
    actor_user_id: String,
    target_user_id: String,
    action: String,
    occurred_at_unix_nanos: UnixNanos,
    trace_id: String,
    channel: Option<String>,
    request_method: Option<String>,
    changed_field_paths: Option<String>,
}
impl EventRow {
    fn into_event(self) -> Result<OrganizationLifecycleEvent, Error> {
        let corrupt = || Error::CorruptData("invalid Organization lifecycle evidence".into());
        let action = match self.action.as_str() {
            "organization_membership.created" => {
                reject_directory_fields(&self, corrupt)?;
                OrganizationLifecycleAction::Created
            }
            "organization_membership.role_updated" => {
                reject_directory_fields(&self, corrupt)?;
                OrganizationLifecycleAction::RoleUpdated
            }
            "organization_membership.removed" => {
                reject_directory_fields(&self, corrupt)?;
                OrganizationLifecycleAction::Removed
            }
            "organization_membership.state_updated" => {
                reject_directory_fields(&self, corrupt)?;
                OrganizationLifecycleAction::StateUpdated
            }
            "organization_membership.email_updated" => {
                reject_directory_fields(&self, corrupt)?;
                OrganizationLifecycleAction::EmailUpdated
            }
            "directory.user_changed" => {
                let channel = self.channel.ok_or_else(corrupt)?;
                let paths_json = self.changed_field_paths.ok_or_else(corrupt)?;
                let paths: Vec<String> = serde_json::from_str(&paths_json)?;
                let validated =
                    DirectoryUserChange::parse(&channel, self.request_method.as_deref(), &paths)
                        .map_err(|_error| corrupt())?;
                OrganizationLifecycleAction::DirectoryUserChanged(validated)
            }
            _ => return Err(corrupt()),
        };
        Ok(OrganizationLifecycleEvent {
            id: uuid::Uuid::parse_str(&self.id).map_err(|_error| corrupt())?,
            actor_user_id: UserId::parse(&self.actor_user_id).map_err(|_error| corrupt())?,
            target_user_id: UserId::parse(&self.target_user_id).map_err(|_error| corrupt())?,
            action,
            outcome: crate::LifecycleOutcome::Accepted,
            occurred_at: self.occurred_at_unix_nanos,
            trace_id: crate::TraceId::parse(&self.trace_id).map_err(|_error| corrupt())?,
        })
    }
}

fn reject_directory_fields(row: &EventRow, corrupt: impl FnOnce() -> Error) -> Result<(), Error> {
    if row.channel.is_some() || row.request_method.is_some() || row.changed_field_paths.is_some() {
        return Err(corrupt());
    }
    Ok(())
}

pub(super) async fn remove_membership(
    tx: &mut Transaction<'_>,
    user: &UserId,
    revision: i64,
) -> Result<(), Error> {
    let updated = tx
        .execute(
            Query::update()
                .table(OrganizationAuthorityRecords::Table)
                .value(OrganizationAuthorityRecords::Removed, 1_i64)
                .value(OrganizationAuthorityRecords::Revision, revision)
                .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user.as_str()))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(0_i64))
                .and_where(Expr::col(OrganizationAuthorityRecords::Revision).eq(revision - 1))
                .to_owned(),
        )
        .await?;
    if updated != 1 {
        return Err(Error::OrganizationAuthorityConflict);
    }
    Ok(())
}

/// Workspace-owned filter predicates for visible Directory-managed Memberships.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DirectoryMembershipFilter<'a> {
    /// Exact Coral User ID filter, when present. Kept as a raw string rather
    /// than [`UserId`] so an inbound filter carrying a non-UUID value matches
    /// zero rows instead of failing query parsing.
    pub user_id: Option<&'a str>,
    /// Case-insensitive primary-email filter (normalized via `email_key`), when
    /// present.
    pub email: Option<&'a str>,
    /// Active (`!upstream_disabled`) filter, when present.
    pub active: Option<bool>,
}

/// Counts and reads one offset/limit page of current (`removed = 0`)
/// Organization Memberships matching `filter` and the caller-supplied
/// `directory_predicate` (e.g. holding a Directory identifier and optional
/// `userName` / `externalId` matches), ordered by `UserId` in byte order.
///
/// Only owning repositories compose SQL with this facet; domain callers
/// receive typed records.
///
/// # Errors
///
/// Returns persistence or corrupt-data failures.
pub async fn directory_memberships_page_query(
    tx: &mut Transaction<'_>,
    filter: &DirectoryMembershipFilter<'_>,
    directory_predicate: impl Fn(Expr) -> Expr,
    offset: u64,
    limit: u64,
) -> Result<(u64, Vec<OrganizationMembership>), Error> {
    let system = tx.system();
    let email_key = match filter.email {
        Some(email) => {
            let key = crate::profile::email_key(email);
            if key.is_empty() || key.len() > crate::profile::MAX_EMAIL_BYTES {
                return Ok((0, Vec::new()));
            }
            Some(key)
        }
        None => None,
    };
    let user_col = (
        OrganizationAuthorityRecords::Table,
        OrganizationAuthorityRecords::UserId,
    );
    let apply_filters = |statement: &mut sea_query::SelectStatement| {
        statement
            .from(OrganizationAuthorityRecords::Table)
            .and_where(
                Expr::col((
                    OrganizationAuthorityRecords::Table,
                    OrganizationAuthorityRecords::Removed,
                ))
                .eq(0_i64),
            );
        if let Some(email_key) = email_key.as_deref() {
            crate::profile_repository::left_join(statement, user_col);
            statement.and_where(crate::profile_repository::email_key_eq_expr(email_key));
        }
        if let Some(user_id) = filter.user_id {
            statement.and_where(Expr::col(user_col).eq(user_id));
        }
        if let Some(active) = filter.active {
            statement.and_where(
                Expr::col((
                    OrganizationAuthorityRecords::Table,
                    OrganizationAuthorityRecords::UpstreamDisabled,
                ))
                .eq(i64::from(!active)),
            );
        }
        statement.and_where(directory_predicate(Expr::col(user_col)));
    };

    let mut count_stmt = Query::select();
    count_stmt.expr(Expr::col(user_col).count());
    apply_filters(&mut count_stmt);
    let total: Option<(i64,)> = tx.fetch_optional(count_stmt).await?;
    let total_results = total.map_or(0, |(count,)| u64::try_from(count).unwrap_or_default());

    let max_sql_int = u64::try_from(i64::MAX).unwrap_or(u64::MAX);
    if limit == 0 || offset > max_sql_int {
        return Ok((total_results, Vec::new()));
    }
    let clamped_limit = Ord::min(limit, max_sql_int);

    let mut page_stmt = Query::select();
    page_stmt.columns([
        user_col,
        (
            OrganizationAuthorityRecords::Table,
            OrganizationAuthorityRecords::Revision,
        ),
        (
            OrganizationAuthorityRecords::Table,
            OrganizationAuthorityRecords::Role,
        ),
        (
            OrganizationAuthorityRecords::Table,
            OrganizationAuthorityRecords::UpstreamDisabled,
        ),
    ]);
    apply_filters(&mut page_stmt);
    page_stmt
        .order_by_expr(coral_db::text_key_order(system, user_col), Order::Asc)
        .limit(clamped_limit)
        .offset(offset);
    let memberships = fetch_memberships(tx, page_stmt).await?;
    Ok((total_results, memberships))
}

/// Reads the latest `organization_lifecycle_events.occurred_at_unix_nanos` for
/// each User among `users` that has at least one event, in one statement.
pub(super) async fn latest_lifecycle_event_times(
    tx: &mut Transaction<'_>,
    users: &[&UserId],
) -> Result<HashMap<UserId, UnixNanos>, Error> {
    if users.is_empty() {
        return Ok(HashMap::new());
    }
    let rows: Vec<(String, UnixNanos)> = tx
        .fetch_all(
            Query::select()
                .column(OrganizationLifecycleEvents::TargetUserId)
                .expr_as(
                    Expr::col(OrganizationLifecycleEvents::OccurredAtUnixNanos).max(),
                    Alias::new("latest_occurred_at"),
                )
                .from(OrganizationLifecycleEvents::Table)
                .and_where(
                    Expr::col(OrganizationLifecycleEvents::TargetUserId)
                        .is_in(users.iter().map(|user| user.as_str())),
                )
                .group_by_col(OrganizationLifecycleEvents::TargetUserId)
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(user_id, latest)| Ok((UserId::parse(&user_id)?, latest)))
        .collect()
}

/// Counts the Organization Members whose membership is enabled.
pub(crate) async fn enabled_member_total(tx: &mut Transaction<'_>) -> Result<u64, Error> {
    let total: Option<(i64,)> = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(OrganizationAuthorityRecords::UserId).count())
                .from(OrganizationAuthorityRecords::Table)
                .and_where(Expr::col(OrganizationAuthorityRecords::UpstreamDisabled).eq(0_i64))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(0_i64))
                .to_owned(),
        )
        .await?;
    Ok(total.map_or(0, |(total,)| u64::try_from(total).unwrap_or_default()))
}

//! Organization persistence mechanics. All operations join the caller's transaction;
//! authority policy, sequencing, and commit/rollback belong to `OrganizationModule`.

use coral_db::{Transaction, UnixNanos, Version};
use sea_query::{Expr, ExprTrait as _, Iden, OnConflict, Query};

use super::{OrganizationLifecycleAction, OrganizationLifecycleEvent, OrganizationMembership};
use crate::list_repository::Users;
use crate::{ChangeContext, Error, OrganizationRole, UserId};

#[derive(Iden)]
enum OrganizationAuthorityRecords {
    Table,
    UserId,
    Revision,
    Role,
    Enabled,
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
}

pub(super) async fn insert_membership_if_absent(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    role: OrganizationRole,
) -> Result<bool, Error> {
    let inserted = tx
        .execute(
            Query::insert()
                .into_table(OrganizationAuthorityRecords::Table)
                .columns([
                    OrganizationAuthorityRecords::UserId,
                    OrganizationAuthorityRecords::Revision,
                    OrganizationAuthorityRecords::Role,
                    OrganizationAuthorityRecords::Enabled,
                ])
                .values_panic([
                    user_id.as_str().into(),
                    1_i64.into(),
                    role_str(role).into(),
                    1_i64.into(),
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

pub(super) async fn removed_version(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<Option<Version>, Error> {
    let row: Option<(i64,)> = tx
        .fetch_optional(
            Query::select()
                .column(OrganizationAuthorityRecords::Revision)
                .from(OrganizationAuthorityRecords::Table)
                .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(1_i64))
                .to_owned(),
        )
        .await?;
    row.map(|(revision,)| decode_version(revision)).transpose()
}

/// Restores a removed Membership with the sign-in's role. The recorded
/// disablement stays as removal left it, so removal never lifts it.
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
        Some((revision, role, enabled, upstream_disabled, 0)) => {
            decode_membership(user_id, revision, &role, enabled, upstream_disabled)
                .map(|membership| Some(HeldAuthority::Current(membership)))
        }
        Some((revision, _role, _enabled, upstream_disabled, _removed)) => decode_version(revision)
            .map(|revision| {
                Some(HeldAuthority::Removed {
                    revision,
                    upstream_disabled: upstream_disabled == 1,
                })
            }),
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

/// The exclusive hold that role and disablement administration, and every
/// decision that must exclude them, take on a User's row: its revision, role,
/// enabled, `upstream_disabled` and removed columns.
async fn held_authority_row(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
) -> Result<Option<(i64, String, i64, i64, i64)>, Error> {
    Ok(tx
        .fetch_optional_locked(
            Query::select()
                .columns([
                    OrganizationAuthorityRecords::Revision,
                    OrganizationAuthorityRecords::Role,
                    OrganizationAuthorityRecords::Enabled,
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
/// shared hold lets decisions read it side by side while role or disablement
/// administration, which writes it, waits for them.
pub(super) async fn find_membership_locked(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    lock: coral_db::RowLock,
) -> Result<Option<OrganizationMembership>, Error> {
    let row: Option<(i64, String, i64, i64)> = tx
        .fetch_optional_locked(
            Query::select()
                .columns([
                    OrganizationAuthorityRecords::Revision,
                    OrganizationAuthorityRecords::Role,
                    OrganizationAuthorityRecords::Enabled,
                    OrganizationAuthorityRecords::UpstreamDisabled,
                ])
                .from(OrganizationAuthorityRecords::Table)
                .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user_id.as_str()))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(0_i64))
                .to_owned(),
            lock,
        )
        .await?;
    row.map(|(revision, role, enabled, upstream_disabled)| {
        decode_membership(user_id, revision, &role, enabled, upstream_disabled)
    })
    .transpose()
}

fn decode_membership(
    user_id: &UserId,
    revision: i64,
    role: &str,
    enabled: i64,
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
        owner_enabled: enabled == 1,
        upstream_disabled: upstream_disabled == 1,
        version: decode_version(revision)?,
    })
}

/// The version an Organization Membership's row holds as its revision.
fn decode_version(revision: i64) -> Result<Version, Error> {
    Version::new(revision)
        .ok_or_else(|| Error::CorruptData("invalid Organization authority revision".into()))
}

/// Every current Organization Membership, ordered by User.
pub(super) async fn current_memberships(
    tx: &mut Transaction<'_>,
) -> Result<Vec<OrganizationMembership>, Error> {
    let statement = current_memberships_statement()
        .order_by(OrganizationAuthorityRecords::UserId, sea_query::Order::Asc)
        .to_owned();
    fetch_memberships(tx, statement).await
}

/// The current Organization Membership of every User of one list that has
/// one, in one statement and in no order.
pub(super) async fn find_listed_memberships(
    tx: &mut Transaction<'_>,
    users: Users<'_>,
) -> Result<Vec<OrganizationMembership>, Error> {
    let statement = current_memberships_statement()
        .and_where(Expr::col(OrganizationAuthorityRecords::UserId).in_subquery(users.ids()))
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
            OrganizationAuthorityRecords::Enabled,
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
    let rows: Vec<(String, i64, String, i64, i64)> = tx.fetch_all(statement).await?;
    rows.into_iter()
        .map(|(user, revision, role, enabled, upstream_disabled)| {
            decode_membership(
                &UserId::parse(&user)?,
                revision,
                &role,
                enabled,
                upstream_disabled,
            )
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
                .and_where(Expr::col(OrganizationAuthorityRecords::Enabled).eq(1_i64))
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
    enabled: bool,
    revision: i64,
) -> Result<(), Error> {
    tx.execute(
        Query::update()
            .table(OrganizationAuthorityRecords::Table)
            .value(OrganizationAuthorityRecords::Role, role_str(role))
            .value(OrganizationAuthorityRecords::Enabled, i64::from(enabled))
            .value(OrganizationAuthorityRecords::Revision, revision)
            .and_where(Expr::col(OrganizationAuthorityRecords::UserId).eq(user_id.as_str()))
            .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(0_i64))
            .to_owned(),
    )
    .await?;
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

pub(super) async fn rejoin_owner_membership(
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

pub(super) async fn record_event(
    tx: &mut Transaction<'_>,
    context: &ChangeContext,
    target: &UserId,
    action: OrganizationLifecycleAction,
) -> Result<(), Error> {
    tx.execute_change(
        Query::insert()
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
    )
    .await?;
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
}
impl EventRow {
    fn into_event(self) -> Result<OrganizationLifecycleEvent, Error> {
        let corrupt = || Error::CorruptData("invalid Organization lifecycle evidence".into());
        let action = match self.action.as_str() {
            "organization_membership.created" => OrganizationLifecycleAction::Created,
            "organization_membership.role_updated" => OrganizationLifecycleAction::RoleUpdated,
            "organization_membership.removed" => OrganizationLifecycleAction::Removed,
            "organization_membership.state_updated" => OrganizationLifecycleAction::StateUpdated,
            "organization_membership.email_updated" => OrganizationLifecycleAction::EmailUpdated,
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

/// Counts the Organization Members whose membership is enabled.
pub(crate) async fn enabled_member_total(tx: &mut Transaction<'_>) -> Result<u64, Error> {
    let total: Option<(i64,)> = tx
        .fetch_optional(
            Query::select()
                .expr(Expr::col(OrganizationAuthorityRecords::UserId).count())
                .from(OrganizationAuthorityRecords::Table)
                .and_where(Expr::col(OrganizationAuthorityRecords::Enabled).eq(1_i64))
                .and_where(Expr::col(OrganizationAuthorityRecords::UpstreamDisabled).eq(0_i64))
                .and_where(Expr::col(OrganizationAuthorityRecords::Removed).eq(0_i64))
                .to_owned(),
        )
        .await?;
    Ok(total.map_or(0, |(total,)| u64::try_from(total).unwrap_or_default()))
}

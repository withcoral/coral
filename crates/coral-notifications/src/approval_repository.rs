//! Active Web Push deliveries. These private worker writes must not wake the
//! activity signal which schedules discovery.
use crate::Error;
use crate::repository::{NotificationSubscriptions as Browser, active};
use coral_db::{
    Database, Page, PageRequest, PageSize, RowLock, Transaction, UnixNanos, col, text_key_order,
};
use coral_run::approval::ApprovalId;
use coral_run::history_repository::agent_approval_column as q;
use coral_workspace::{UserId, WorkspaceId};
use sea_query::{Alias, Expr, ExprTrait as _, Iden, Order, Query, SimpleExpr};
use uuid::Uuid;

#[derive(Iden)]
#[iden = "approval_deliveries"]
enum Delivery {
    Table,
    Id,
    WorkspaceId,
    ApprovalId,
    UserId,
    EndpointDigest,
    MembershipUpdatedAtUnixNanos,
    DueAtUnixNanos,
    ClaimId,
}
use Delivery as D;

pub(super) struct Recipient {
    pub workspace: WorkspaceId,
    pub approval: ApprovalId,
    pub user: UserId,
    /// The Owner's Membership `updated_at` when the queue was read. A
    /// delivery counts as observed only for the Membership it was written for.
    pub membership: UnixNanos,
}

impl Recipient {
    fn decode(
        (workspace, approval, user, membership): (String, String, String, UnixNanos),
    ) -> Result<Self, Error> {
        Ok(Self {
            workspace: WorkspaceId::parse(&workspace)?,
            approval: ApprovalId::parse(&approval).map_err(|_invalid| Error::Unavailable)?,
            user: UserId::parse(&user)?,
            membership,
        })
    }

    fn matches(&self) -> SimpleExpr {
        Expr::col(D::WorkspaceId)
            .eq(self.workspace.to_string())
            .and(Expr::col(D::ApprovalId).eq(self.approval.to_string()))
            .and(Expr::col(D::UserId).eq(self.user.as_str()))
    }
}

// Discovery and cleanup must agree on which delivery belongs to a queue entry.
// A delivery written for an earlier Membership belongs to none: an Owner who
// was demoted and promoted again is a new recipient.
fn matches_queued_recipient() -> SimpleExpr {
    col("q", q::WORKSPACE)
        .eq(Expr::col((D::Table, D::WorkspaceId)))
        .and(col("q", q::APPROVAL).eq(Expr::col((D::Table, D::ApprovalId))))
        .and(col("q", q::USER).eq(Expr::col((D::Table, D::UserId))))
        .and(
            col("q", q::MEMBERSHIP_UPDATED_AT)
                .eq(Expr::col((D::Table, D::MembershipUpdatedAtUnixNanos))),
        )
}

/// A delivery for any browser means this User's request was already observed.
/// Limit after exclusion, so the next batch advances even with a full queue.
pub(super) async fn unseen(
    db: &Database,
    now: UnixNanos,
    limit: u64,
) -> Result<Vec<Recipient>, Error> {
    let subscribed = Query::select()
        .expr(Expr::val(1))
        .from(Browser::Table)
        .and_where(Expr::col(Browser::UserId).eq(col("q", q::USER)))
        .and_where(active(now))
        .to_owned();
    let observed = Query::select()
        .expr(Expr::val(1))
        .from(D::Table)
        .and_where(matches_queued_recipient())
        .to_owned();
    let rows = db
        .fetch_all(
            Query::select()
                .from_subquery(
                    coral_run::history_repository::agent_approvals(now),
                    Alias::new("q"),
                )
                .expr(col("q", q::WORKSPACE))
                .expr(col("q", q::APPROVAL))
                .expr(col("q", q::USER))
                .expr(col("q", q::MEMBERSHIP_UPDATED_AT))
                .and_where(Expr::exists(subscribed))
                .and_where(Expr::exists(observed).not())
                .order_by(Alias::new(q::DEADLINE), Order::Asc)
                .order_by(Alias::new(q::APPROVAL), Order::Asc)
                .order_by(Alias::new(q::USER), Order::Asc)
                .limit(limit)
                .to_owned(),
        )
        .await?;
    rows.into_iter().map(Recipient::decode).collect()
}

/// The caller holds this User's membership, serializing first observations
/// with registration. Hold the browsers against deletion and transfer too.
pub(super) async fn observe(
    tx: &mut Transaction<'_>,
    recipient: &Recipient,
    now: UnixNanos,
) -> Result<(), Error> {
    let already_observed = Query::select()
        .expr(Expr::val(1))
        .from(D::Table)
        .and_where(recipient.matches())
        .and_where(Expr::col(D::MembershipUpdatedAtUnixNanos).eq(recipient.membership))
        .to_owned();
    let browsers: Vec<(String,)> = tx
        .fetch_all_locked(
            Query::select()
                .column(Browser::EndpointDigest)
                .from(Browser::Table)
                .and_where(Expr::col(Browser::UserId).eq(recipient.user.as_str()))
                .and_where(active(now))
                .and_where(Expr::exists(already_observed).not())
                .order_by(Browser::EndpointDigest, Order::Asc)
                .limit(crate::MAX_BROWSERS)
                .to_owned(),
            RowLock::Shared,
        )
        .await?;
    if browsers.is_empty() {
        return Ok(());
    }
    // What remains was written for an earlier Membership.
    tx.execute(
        Query::delete()
            .from_table(D::Table)
            .and_where(recipient.matches())
            .to_owned(),
    )
    .await?;
    let mut insert = Query::insert();
    insert.into_table(D::Table).columns([
        D::Id,
        D::WorkspaceId,
        D::ApprovalId,
        D::UserId,
        D::EndpointDigest,
        D::MembershipUpdatedAtUnixNanos,
        D::DueAtUnixNanos,
    ]);
    for (browser,) in browsers {
        insert.values_panic([
            Uuid::new_v4().to_string().into(),
            recipient.workspace.to_string().into(),
            recipient.approval.to_string().into(),
            recipient.user.as_str().into(),
            browser.into(),
            recipient.membership.into(),
            now.into(),
        ]);
    }
    tx.execute(insert).await?;
    Ok(())
}

/// How many deliveries one cleanup statement checks.
pub(super) const CLEANUP_PAGE: u32 = 64;

/// Check one bounded page of existing deliveries against the full current
/// queue. The page cursor only positions the read, never proves absence.
pub(super) async fn discard_obsolete(
    db: &Database,
    now: UnixNanos,
    after: Option<String>,
) -> Result<Option<String>, Error> {
    let page = PageRequest {
        after,
        size: PageSize::new(CLEANUP_PAGE).ok_or(Error::Unavailable)?,
    };
    let key = text_key_order(db.system(), D::Id);
    let mut query = Query::select();
    query
        .column(D::Id)
        .from(D::Table)
        .order_by_expr(key.clone(), Order::Asc)
        .limit(page.size.lookahead_limit());
    if let Some(id) = page.after {
        query.and_where(key.gt(id));
    }
    let rows: Vec<(String,)> = db.fetch_all(query).await?;
    let page = Page::from_lookahead(rows, page.size, |(id,)| id.clone());
    if page.items.is_empty() {
        return Ok(None);
    }
    let current = Query::select()
        .expr(Expr::val(1))
        .from_subquery(
            coral_run::history_repository::agent_approvals(now),
            Alias::new("q"),
        )
        .and_where(matches_queued_recipient())
        .to_owned();
    let owned = Query::select()
        .expr(Expr::val(1))
        .from(Browser::Table)
        .and_where(Expr::col(Browser::EndpointDigest).eq(Expr::col((D::Table, D::EndpointDigest))))
        .and_where(Expr::col(Browser::UserId).eq(Expr::col((D::Table, D::UserId))))
        .and_where(active(now))
        .to_owned();
    let obsolete = Expr::col(D::Id)
        .is_in(page.items.into_iter().map(|(id,)| id))
        .and(Expr::exists(current).not().or(Expr::exists(owned).not()));
    // Most pages hold nothing obsolete. Read first, so an idle page takes no
    // write lock.
    let found: Option<(String,)> = db
        .fetch_optional(
            Query::select()
                .column(D::Id)
                .from(D::Table)
                .and_where(obsolete.clone())
                .limit(1)
                .to_owned(),
        )
        .await?;
    if found.is_some() {
        db.execute(
            Query::delete()
                .from_table(D::Table)
                .and_where(obsolete)
                .to_owned(),
        )
        .await?;
    }
    Ok(page.next_after)
}

pub(super) async fn transfer(
    tx: &mut Transaction<'_>,
    browser: &str,
    user: &UserId,
) -> Result<(), Error> {
    tx.execute(
        Query::delete()
            .from_table(D::Table)
            .and_where(Expr::col(D::EndpointDigest).eq(browser))
            .and_where(Expr::col(D::UserId).ne(user.as_str()))
            .to_owned(),
    )
    .await?;
    Ok(())
}

pub(super) struct Due {
    id: String,
    pub recipient: Recipient,
    pub browser: String,
}

pub(super) async fn due(db: &Database, now: UnixNanos, limit: u64) -> Result<Vec<Due>, Error> {
    let rows = db
        .fetch_all(
            Query::select()
                .columns([
                    D::Id,
                    D::WorkspaceId,
                    D::ApprovalId,
                    D::UserId,
                    D::MembershipUpdatedAtUnixNanos,
                    D::EndpointDigest,
                ])
                .from(D::Table)
                .and_where(Expr::col(D::DueAtUnixNanos).lte(now))
                .order_by(D::DueAtUnixNanos, Order::Asc)
                .order_by(D::Id, Order::Asc)
                .limit(limit)
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(id, workspace, approval, user, membership, browser)| {
            Ok(Due {
                id,
                recipient: Recipient::decode((workspace, approval, user, membership))?,
                browser,
            })
        })
        .collect()
}

pub(super) struct Claim {
    pub due: Due,
    token: String,
}

pub(super) async fn claim(
    db: &Database,
    due: Due,
    now: UnixNanos,
    until: UnixNanos,
) -> Result<Option<Claim>, Error> {
    let token = Uuid::new_v4().to_string();
    let updated = db
        .execute(
            Query::update()
                .table(D::Table)
                .value(D::DueAtUnixNanos, until)
                .value(D::ClaimId, token.as_str())
                .and_where(Expr::col(D::Id).eq(due.id.as_str()))
                .and_where(due.recipient.matches())
                .and_where(Expr::col(D::DueAtUnixNanos).lte(now))
                .to_owned(),
        )
        .await?;
    Ok((updated == 1).then_some(Claim { due, token }))
}

impl Claim {
    fn held(&self, now: UnixNanos) -> SimpleExpr {
        self.due
            .recipient
            .matches()
            .and(Expr::col(D::Id).eq(self.due.id.as_str()))
            .and(Expr::col(D::ClaimId).eq(self.token.as_str()))
            .and(Expr::col(D::DueAtUnixNanos).gt(now))
    }

    pub(super) async fn current(
        &self,
        tx: &mut Transaction<'_>,
        now: UnixNanos,
    ) -> Result<bool, Error> {
        let row: Option<(String,)> = tx
            .fetch_optional(
                Query::select()
                    .column(D::Id)
                    .from(D::Table)
                    .and_where(self.held(now))
                    .to_owned(),
            )
            .await?;
        Ok(row.is_some())
    }

    pub(super) async fn finish(&self, db: &Database, now: UnixNanos) -> Result<bool, Error> {
        let changed = db
            .execute(
                Query::update()
                    .table(D::Table)
                    .value(D::DueAtUnixNanos, Option::<UnixNanos>::None)
                    .value(D::ClaimId, Option::<String>::None)
                    .and_where(self.held(now))
                    .to_owned(),
            )
            .await?;
        Ok(changed == 1)
    }

    pub(super) async fn discard(&self, db: &Database, now: UnixNanos) -> Result<(), Error> {
        db.execute(
            Query::delete()
                .from_table(D::Table)
                .and_where(self.held(now))
                .to_owned(),
        )
        .await?;
        Ok(())
    }
}

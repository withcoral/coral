//! Active Web Push deliveries, of Approval Requests and of Account Connection
//! Requests. These private worker writes wake nobody: they mark no change
//! and ring no signal. Discovery follows `coral_run`'s notification queue
//! signal.
use crate::Error;
use crate::repository::{NotificationSubscriptions as Browser, active};
use coral_db::{
    Database, Page, PageRequest, PageSize, RowLock, Transaction, UnixNanos, col, text_key_order,
};
use coral_run::RequiredActionRequest;
use coral_run::history_repository::{
    notification_recipient_column as q, notification_recipient_waits, notification_recipients,
};
use coral_workspace::{PrincipalKind, UserId, WorkspaceId};
use sea_query::{Alias, Expr, ExprTrait as _, Iden, Order, Query, SimpleExpr};
use uuid::Uuid;

#[derive(Iden)]
#[iden = "notification_deliveries"]
enum Delivery {
    Table,
    Id,
    WorkspaceId,
    RequestKind,
    RequestId,
    UserId,
    EndpointDigest,
    RecipientStamp,
    DueAtUnixNanos,
    ClaimId,
    Attempts,
}
use Delivery as D;

pub(super) struct Recipient {
    pub workspace: WorkspaceId,
    pub request: RequiredActionRequest,
    pub user: UserId,
    /// An Owner's Membership `updated_at` when the queue was read, or zero
    /// for the User's own request. A delivery counts as observed only for
    /// the stamp it was written for.
    pub stamp: UnixNanos,
}

impl Recipient {
    fn decode(
        (workspace, kind, request, user, stamp): (String, String, String, String, UnixNanos),
    ) -> Result<Self, Error> {
        Ok(Self {
            workspace: WorkspaceId::parse(&workspace)?,
            request: RequiredActionRequest::from_parts(&kind, &request)
                .ok_or(Error::Unavailable)?,
            user: UserId::parse(&user)?,
            stamp,
        })
    }

    fn matches(&self) -> SimpleExpr {
        Expr::col(D::WorkspaceId)
            .eq(self.workspace.to_string())
            .and(Expr::col(D::RequestKind).eq(self.request.kind()))
            .and(Expr::col(D::RequestId).eq(self.request.id()))
            .and(Expr::col(D::UserId).eq(self.user.as_str()))
    }
}

/// A request that no delivery records yet for this recipient.
pub(super) struct Unseen {
    pub recipient: Recipient,
    /// The kind of Principal that invoked, which decides how long the
    /// request is held before the first send.
    pub principal: PrincipalKind,
}

// Discovery and cleanup must agree on which delivery belongs to a queue entry.
// A delivery written for an earlier Membership belongs to none: an Owner who
// was demoted and promoted again is a new recipient.
fn matches_queued_recipient() -> SimpleExpr {
    col("q", q::WORKSPACE)
        .eq(Expr::col((D::Table, D::WorkspaceId)))
        .and(col("q", q::KIND).eq(Expr::col((D::Table, D::RequestKind))))
        .and(col("q", q::REQUEST).eq(Expr::col((D::Table, D::RequestId))))
        .and(col("q", q::USER).eq(Expr::col((D::Table, D::UserId))))
        .and(col("q", q::STAMP).eq(Expr::col((D::Table, D::RecipientStamp))))
}

/// A delivery for any browser means this User's request was already observed.
/// Limit after exclusion, so the next batch advances even with a full queue.
pub(super) async fn unseen(
    db: &Database,
    now: UnixNanos,
    limit: u64,
) -> Result<Vec<Unseen>, Error> {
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
    let rows: Vec<(String, String, String, String, UnixNanos, String)> = db
        .fetch_all(
            Query::select()
                .from_subquery(notification_recipients(now), Alias::new("q"))
                .expr(col("q", q::WORKSPACE))
                .expr(col("q", q::KIND))
                .expr(col("q", q::REQUEST))
                .expr(col("q", q::USER))
                .expr(col("q", q::STAMP))
                .expr(col("q", q::PRINCIPAL))
                .and_where(Expr::exists(subscribed))
                .and_where(Expr::exists(observed).not())
                .order_by(Alias::new(q::DEADLINE), Order::Asc)
                .order_by(Alias::new(q::REQUEST), Order::Asc)
                .order_by(Alias::new(q::USER), Order::Asc)
                .limit(limit)
                .to_owned(),
        )
        .await?;
    rows.into_iter()
        .map(|(workspace, kind, request, user, stamp, principal)| {
            Ok(Unseen {
                recipient: Recipient::decode((workspace, kind, request, user, stamp))?,
                principal: PrincipalKind::from_storage_str(&principal)?,
            })
        })
        .collect()
}

/// The caller holds this User's membership, serializing first observations
/// with registration. Hold the browsers against deletion and transfer too.
/// Each browser active at `now` gets one delivery, due at `due`: a browser
/// enabled later gets none.
pub(super) async fn observe(
    tx: &mut Transaction<'_>,
    recipient: &Recipient,
    now: UnixNanos,
    due: UnixNanos,
) -> Result<(), Error> {
    let already_observed = Query::select()
        .expr(Expr::val(1))
        .from(D::Table)
        .and_where(recipient.matches())
        .and_where(Expr::col(D::RecipientStamp).eq(recipient.stamp))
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
        D::RequestKind,
        D::RequestId,
        D::UserId,
        D::EndpointDigest,
        D::RecipientStamp,
        D::DueAtUnixNanos,
    ]);
    for (browser,) in browsers {
        insert.values_panic([
            Uuid::new_v4().to_string().into(),
            recipient.workspace.to_string().into(),
            recipient.request.kind().into(),
            recipient.request.id().into(),
            recipient.user.as_str().into(),
            browser.into(),
            recipient.stamp.into(),
            due.into(),
        ]);
    }
    tx.execute(insert).await?;
    Ok(())
}

/// Whether the delivery's recipient is queued. It reads the ungrouped waits,
/// so the database can look the delivery's request up instead of building
/// the whole queue for each check.
fn queued_recipient(now: UnixNanos) -> sea_query::SelectStatement {
    Query::select()
        .expr(Expr::val(1))
        .from_subquery(notification_recipient_waits(now), Alias::new("q"))
        .and_where(matches_queued_recipient())
        .to_owned()
}

/// Drop at most `limit` deliveries whose request has left the queue, held or
/// sent, and return how many. A connection request keeps its id when it
/// returns: a delivery left behind would pass for an observation of the
/// returned request, which then sends on the old hold or not at all.
pub(super) async fn discard_departed(
    db: &Database,
    now: UnixNanos,
    limit: u64,
) -> Result<u64, Error> {
    let departed: Vec<(String,)> = db
        .fetch_all(
            Query::select()
                .column(D::Id)
                .from(D::Table)
                .and_where(Expr::exists(queued_recipient(now)).not())
                .limit(limit)
                .to_owned(),
        )
        .await?;
    if departed.is_empty() {
        return Ok(0);
    }
    // By id alone: a request that returned since the read was still seen gone.
    Ok(db
        .execute(
            Query::delete()
                .from_table(D::Table)
                .and_where(Expr::col(D::Id).is_in(departed.into_iter().map(|(id,)| id)))
                .to_owned(),
        )
        .await?)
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
    let current = queued_recipient(now);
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
    /// How many attempts the push service did not accept.
    pub attempts: u32,
}

pub(super) async fn due(db: &Database, now: UnixNanos, limit: u64) -> Result<Vec<Due>, Error> {
    type Row = (
        String,
        String,
        String,
        String,
        String,
        UnixNanos,
        String,
        i64,
    );
    let rows = db
        .fetch_all(
            Query::select()
                .columns([
                    D::Id,
                    D::WorkspaceId,
                    D::RequestKind,
                    D::RequestId,
                    D::UserId,
                    D::RecipientStamp,
                    D::EndpointDigest,
                    D::Attempts,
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
        .map(
            |(id, workspace, kind, request, user, stamp, browser, attempts): Row| {
                Ok(Due {
                    id,
                    recipient: Recipient::decode((workspace, kind, request, user, stamp))?,
                    browser,
                    attempts: u32::try_from(attempts).unwrap_or(u32::MAX),
                })
            },
        )
        .collect()
}

/// When the earliest hold or wait ends, or the earliest claim lapses, after
/// `now`.
pub(super) async fn next_due(db: &Database, now: UnixNanos) -> Result<Option<UnixNanos>, Error> {
    let row: Option<(Option<UnixNanos>,)> = db
        .fetch_optional(
            Query::select()
                .expr(Expr::col(D::DueAtUnixNanos).min())
                .from(D::Table)
                .and_where(Expr::col(D::DueAtUnixNanos).gt(now))
                .to_owned(),
        )
        .await?;
    Ok(row.and_then(|(due,)| due))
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

    /// Release the claim after an attempt that the push service did not
    /// accept. The next attempt is due at `due`. Changes nothing once the
    /// claim is lost.
    pub(super) async fn retry(
        &self,
        db: &Database,
        now: UnixNanos,
        due: UnixNanos,
    ) -> Result<(), Error> {
        db.execute(
            Query::update()
                .table(D::Table)
                .value(D::DueAtUnixNanos, due)
                .value(D::ClaimId, Option::<String>::None)
                .value(D::Attempts, Expr::col(D::Attempts).add(1))
                .and_where(self.held(now))
                .to_owned(),
        )
        .await?;
        Ok(())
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

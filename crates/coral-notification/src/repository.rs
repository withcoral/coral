//! Persistence for Coral's VAPID key pair and User Notification Subscriptions.
//!
//! Callers own authorization, transaction boundaries, and cryptographic sealing.

use coral_db::{RowLock, Transaction, UnixNanos};
use coral_run::RequiredActionRequest;
use coral_workspace::UserId;
use sea_query::{Expr, ExprTrait as _, Iden, OnConflict, Query};

use crate::Error;
use crate::channel::{SubscriptionAddress, SubscriptionTarget, WebPushSubscriptionTarget};

/// Channel value stored for browser Web Push subscriptions.
pub(crate) const CHANNEL_WEB_PUSH: &str = "web_push";

const DELIVERY_STATE_SENDING: &str = "sending";
const DELIVERY_STATE_SENT: &str = "sent";

#[derive(Iden)]
enum NotificationVapidKeys {
    Table,
    KeyId,
    Singleton,
    PublicKey,
    SealedPrivateKey,
    CreatedAtUnixNanos,
}

#[derive(Iden)]
enum NotificationSubscriptions {
    Table,
    SubscriptionId,
    UserId,
    Channel,
    Endpoint,
    P256dh,
    SealedAuth,
    CreatedAtUnixNanos,
    LastSeenAtUnixNanos,
}

#[derive(Iden)]
enum RequiredActionNotifications {
    Table,
    NotificationId,
    UserId,
    RequestKind,
    RequestId,
    FirstSeenAtUnixNanos,
    ClearedAtUnixNanos,
}

#[derive(Iden)]
enum NotificationDeliveries {
    Table,
    NotificationId,
    SubscriptionId,
    State,
    ClaimToken,
    ClaimExpiresAtUnixNanos,
    SentAtUnixNanos,
    ClearedAtUnixNanos,
}

#[derive(Clone, Debug, sqlx::FromRow)]
struct SubscriptionRow {
    subscription_id: String,
    user_id: String,
    channel: String,
    endpoint: Option<String>,
    p256dh: Option<String>,
    sealed_auth: Option<String>,
    created_at_unix_nanos: UnixNanos,
}

#[derive(Clone, Debug, sqlx::FromRow)]
struct RequiredActionNotificationRow {
    notification_id: String,
    user_id: String,
    request_kind: String,
    request_id: String,
    first_seen_at_unix_nanos: UnixNanos,
    cleared_at_unix_nanos: Option<UnixNanos>,
}

#[derive(Clone, Debug, sqlx::FromRow)]
struct NotificationDeliveryRow {
    notification_id: String,
    subscription_id: String,
    state: String,
    claim_expires_at_unix_nanos: Option<UnixNanos>,
    cleared_at_unix_nanos: Option<UnixNanos>,
}

/// Typed Required Action Notification record returned to domain callers.
#[derive(Clone, Debug)]
pub(crate) struct RequiredActionNotification {
    pub(crate) notification_id: String,
    pub(crate) user_id: UserId,
    pub(crate) request: RequiredActionRequest,
    pub(crate) first_seen_at: UnixNanos,
    pub(crate) cleared_at: Option<UnixNanos>,
}

/// Persisted delivery mark state for one `(notification_id, subscription_id)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeliveryState {
    Sending { claim_expires_at: Option<UnixNanos> },
    Sent,
}

/// Owned composite identity for one per-subscription delivery mark.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct DeliveryKey {
    pub(crate) notification_id: String,
    pub(crate) subscription_id: String,
}

/// Borrowed composite identity for one per-subscription delivery mark, keeping
/// `notification_id` and `subscription_id` distinct across repository calls.
#[derive(Clone, Copy, Debug)]
pub(crate) struct DeliveryRef<'a> {
    pub(crate) notification_id: &'a str,
    pub(crate) subscription_id: &'a str,
}

/// Typed delivery mark returned to domain callers.
#[derive(Clone, Debug)]
pub(crate) struct NotificationDelivery {
    pub(crate) key: DeliveryKey,
    pub(crate) state: DeliveryState,
    pub(crate) cleared_at: Option<UnixNanos>,
}

fn decode_subscription(row: SubscriptionRow) -> Result<Option<SubscriptionTarget>, Error> {
    let address = match row.channel.as_str() {
        CHANNEL_WEB_PUSH => SubscriptionAddress::WebPush(WebPushSubscriptionTarget {
            endpoint: row
                .endpoint
                .ok_or(Error::CorruptData("web_push subscription missing endpoint"))?,
            p256dh: row
                .p256dh
                .ok_or(Error::CorruptData("web_push subscription missing p256dh"))?,
            sealed_auth: row
                .sealed_auth
                .ok_or(Error::CorruptData("web_push subscription missing auth"))?,
        }),
        // Ignore future channel kinds written by newer releases during rolling upgrades.
        _ => return Ok(None),
    };
    let user_id = UserId::parse(&row.user_id)
        .map_err(|_error| Error::CorruptData("invalid user id in subscriptions table"))?;
    Ok(Some(SubscriptionTarget {
        subscription_id: row.subscription_id,
        user_id,
        created_at: row.created_at_unix_nanos,
        address,
    }))
}

fn decode_notification(
    row: RequiredActionNotificationRow,
) -> Result<RequiredActionNotification, Error> {
    let user_id = UserId::parse(&row.user_id)
        .map_err(|_error| Error::CorruptData("invalid user id in notifications table"))?;
    let request = RequiredActionRequest::from_parts(&row.request_kind, &row.request_id).ok_or(
        Error::CorruptData("invalid required action identity in notifications table"),
    )?;
    Ok(RequiredActionNotification {
        notification_id: row.notification_id,
        user_id,
        request,
        first_seen_at: row.first_seen_at_unix_nanos,
        cleared_at: row.cleared_at_unix_nanos,
    })
}

fn decode_delivery(row: NotificationDeliveryRow) -> Result<NotificationDelivery, Error> {
    let state = match row.state.as_str() {
        DELIVERY_STATE_SENDING => DeliveryState::Sending {
            claim_expires_at: row.claim_expires_at_unix_nanos,
        },
        DELIVERY_STATE_SENT => DeliveryState::Sent,
        _ => return Err(Error::CorruptData("unknown notification delivery state")),
    };
    Ok(NotificationDelivery {
        key: DeliveryKey {
            notification_id: row.notification_id,
            subscription_id: row.subscription_id,
        },
        state,
        cleared_at: row.cleared_at_unix_nanos,
    })
}

/// Persisted VAPID key row.
#[derive(Clone, Debug, sqlx::FromRow)]
pub(crate) struct VapidKeyRow {
    pub(crate) key_id: String,
    pub(crate) public_key: String,
    pub(crate) sealed_private_key: String,
    pub(crate) created_at_unix_nanos: UnixNanos,
}

/// Persisted Web Push Notification Subscription row.
#[derive(Clone, Debug, sqlx::FromRow)]
pub(crate) struct WebPushSubscriptionRow {
    pub(crate) subscription_id: String,
    pub(crate) user_id: String,
    pub(crate) endpoint: String,
    pub(crate) p256dh: String,
    pub(crate) sealed_auth: String,
    pub(crate) created_at_unix_nanos: UnixNanos,
    pub(crate) last_seen_at_unix_nanos: UnixNanos,
}

/// Reads the singleton VAPID key row, if one exists.
pub(crate) async fn read_vapid_key(tx: &mut Transaction<'_>) -> Result<Option<VapidKeyRow>, Error> {
    let row = tx
        .fetch_optional(
            Query::select()
                .columns([
                    NotificationVapidKeys::KeyId,
                    NotificationVapidKeys::PublicKey,
                    NotificationVapidKeys::SealedPrivateKey,
                    NotificationVapidKeys::CreatedAtUnixNanos,
                ])
                .from(NotificationVapidKeys::Table)
                .and_where(Expr::col(NotificationVapidKeys::Singleton).eq(1_i64))
                .to_owned(),
        )
        .await?;
    Ok(row)
}

/// Inserts the singleton VAPID key row if no row exists yet.
pub(crate) async fn insert_vapid_key_if_absent(
    tx: &mut Transaction<'_>,
    row: &VapidKeyRow,
) -> Result<(), Error> {
    tx.execute_change(
        Query::insert()
            .into_table(NotificationVapidKeys::Table)
            .columns([
                NotificationVapidKeys::KeyId,
                NotificationVapidKeys::Singleton,
                NotificationVapidKeys::PublicKey,
                NotificationVapidKeys::SealedPrivateKey,
                NotificationVapidKeys::CreatedAtUnixNanos,
            ])
            .values_panic([
                row.key_id.as_str().into(),
                1_i64.into(),
                row.public_key.as_str().into(),
                row.sealed_private_key.as_str().into(),
                row.created_at_unix_nanos.into(),
            ])
            .on_conflict(
                OnConflict::column(NotificationVapidKeys::Singleton)
                    .do_nothing()
                    .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Replaces the singleton VAPID key row only if its `key_id` still equals `expected_key_id`.
/// Returns whether the replacement took effect.
pub(crate) async fn replace_vapid_key_if_matching(
    tx: &mut Transaction<'_>,
    expected_key_id: &str,
    replacement: &VapidKeyRow,
) -> Result<bool, Error> {
    let updated = tx
        .execute_change(
            Query::update()
                .table(NotificationVapidKeys::Table)
                .value(NotificationVapidKeys::KeyId, replacement.key_id.as_str())
                .value(
                    NotificationVapidKeys::PublicKey,
                    replacement.public_key.as_str(),
                )
                .value(
                    NotificationVapidKeys::SealedPrivateKey,
                    replacement.sealed_private_key.as_str(),
                )
                .value(
                    NotificationVapidKeys::CreatedAtUnixNanos,
                    replacement.created_at_unix_nanos,
                )
                .and_where(Expr::col(NotificationVapidKeys::Singleton).eq(1_i64))
                .and_where(Expr::col(NotificationVapidKeys::KeyId).eq(expected_key_id))
                .to_owned(),
        )
        .await?;
    Ok(updated > 0)
}

fn select_web_push_subscriptions() -> sea_query::SelectStatement {
    Query::select()
        .columns([
            NotificationSubscriptions::SubscriptionId,
            NotificationSubscriptions::UserId,
            NotificationSubscriptions::Endpoint,
            NotificationSubscriptions::P256dh,
            NotificationSubscriptions::SealedAuth,
            NotificationSubscriptions::CreatedAtUnixNanos,
            NotificationSubscriptions::LastSeenAtUnixNanos,
        ])
        .from(NotificationSubscriptions::Table)
        .and_where(Expr::col(NotificationSubscriptions::Channel).eq(CHANNEL_WEB_PUSH))
        .and_where(Expr::col(NotificationSubscriptions::Endpoint).is_not_null())
        .and_where(Expr::col(NotificationSubscriptions::P256dh).is_not_null())
        .and_where(Expr::col(NotificationSubscriptions::SealedAuth).is_not_null())
        .to_owned()
}

/// Finds a Web Push subscription by endpoint globally, holding it exclusively for update/delete.
pub(crate) async fn find_web_push_by_endpoint_locked(
    tx: &mut Transaction<'_>,
    endpoint: &str,
) -> Result<Option<WebPushSubscriptionRow>, Error> {
    let row = tx
        .fetch_optional_locked(
            select_web_push_subscriptions()
                .and_where(Expr::col(NotificationSubscriptions::Endpoint).eq(endpoint))
                .to_owned(),
            RowLock::Exclusive,
        )
        .await?;
    Ok(row)
}

/// Finds a Web Push subscription owned by `user_id` at `endpoint`.
pub(crate) async fn find_user_web_push_by_endpoint(
    tx: &mut Transaction<'_>,
    user_id: &str,
    endpoint: &str,
) -> Result<Option<WebPushSubscriptionRow>, Error> {
    let row = tx
        .fetch_optional(
            select_web_push_subscriptions()
                .and_where(Expr::col(NotificationSubscriptions::UserId).eq(user_id))
                .and_where(Expr::col(NotificationSubscriptions::Endpoint).eq(endpoint))
                .to_owned(),
        )
        .await?;
    Ok(row)
}

/// Inserts a new Web Push subscription row.
pub(crate) async fn insert_web_push_subscription(
    tx: &mut Transaction<'_>,
    row: &WebPushSubscriptionRow,
) -> Result<(), Error> {
    tx.execute_change(
        Query::insert()
            .into_table(NotificationSubscriptions::Table)
            .columns([
                NotificationSubscriptions::SubscriptionId,
                NotificationSubscriptions::UserId,
                NotificationSubscriptions::Channel,
                NotificationSubscriptions::Endpoint,
                NotificationSubscriptions::P256dh,
                NotificationSubscriptions::SealedAuth,
                NotificationSubscriptions::CreatedAtUnixNanos,
                NotificationSubscriptions::LastSeenAtUnixNanos,
            ])
            .values_panic([
                row.subscription_id.as_str().into(),
                row.user_id.as_str().into(),
                CHANNEL_WEB_PUSH.into(),
                row.endpoint.as_str().into(),
                row.p256dh.as_str().into(),
                row.sealed_auth.as_str().into(),
                row.created_at_unix_nanos.into(),
                row.last_seen_at_unix_nanos.into(),
            ])
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Renews the `last_seen_at_unix_nanos` mark of one subscription monotonically.
pub(crate) async fn touch_web_push_subscription(
    tx: &mut Transaction<'_>,
    subscription_id: &str,
    now: UnixNanos,
) -> Result<(), Error> {
    tx.execute_change(
        Query::update()
            .table(NotificationSubscriptions::Table)
            .value(NotificationSubscriptions::LastSeenAtUnixNanos, now)
            .and_where(Expr::col(NotificationSubscriptions::SubscriptionId).eq(subscription_id))
            .and_where(Expr::col(NotificationSubscriptions::LastSeenAtUnixNanos).lt(now))
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Updates the keys of one subscription and advances `last_seen_at_unix_nanos` monotonically.
pub(crate) async fn update_web_push_keys_and_seen(
    tx: &mut Transaction<'_>,
    subscription_id: &str,
    p256dh: &str,
    sealed_auth: &str,
    now: UnixNanos,
) -> Result<(), Error> {
    tx.execute_change(
        Query::update()
            .table(NotificationSubscriptions::Table)
            .value(NotificationSubscriptions::P256dh, p256dh)
            .value(NotificationSubscriptions::SealedAuth, sealed_auth)
            .value(
                NotificationSubscriptions::LastSeenAtUnixNanos,
                Expr::case(
                    Expr::col(NotificationSubscriptions::LastSeenAtUnixNanos).lt(now),
                    now,
                )
                .finally(Expr::col(NotificationSubscriptions::LastSeenAtUnixNanos)),
            )
            .and_where(Expr::col(NotificationSubscriptions::SubscriptionId).eq(subscription_id))
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Deletes one subscription by its primary key.
pub(crate) async fn delete_web_push_by_id(
    tx: &mut Transaction<'_>,
    subscription_id: &str,
) -> Result<bool, Error> {
    let deleted = tx
        .execute_change(
            Query::delete()
                .from_table(NotificationSubscriptions::Table)
                .and_where(Expr::col(NotificationSubscriptions::SubscriptionId).eq(subscription_id))
                .to_owned(),
        )
        .await?;
    Ok(deleted > 0)
}

/// Deletes a User's Web Push subscription matching `endpoint`.
pub(crate) async fn delete_user_web_push_by_endpoint(
    tx: &mut Transaction<'_>,
    user_id: &str,
    endpoint: &str,
) -> Result<bool, Error> {
    let deleted = tx
        .execute_change(
            Query::delete()
                .from_table(NotificationSubscriptions::Table)
                .and_where(Expr::col(NotificationSubscriptions::Channel).eq(CHANNEL_WEB_PUSH))
                .and_where(Expr::col(NotificationSubscriptions::UserId).eq(user_id))
                .and_where(Expr::col(NotificationSubscriptions::Endpoint).eq(endpoint))
                .to_owned(),
        )
        .await?;
    Ok(deleted > 0)
}

/// Reads every Notification Subscription across all channels in a deterministic order.
pub(crate) async fn list_all_subscriptions(
    tx: &mut Transaction<'_>,
) -> Result<Vec<SubscriptionTarget>, Error> {
    let rows: Vec<SubscriptionRow> = tx
        .fetch_all(
            Query::select()
                .columns([
                    NotificationSubscriptions::SubscriptionId,
                    NotificationSubscriptions::UserId,
                    NotificationSubscriptions::Channel,
                    NotificationSubscriptions::Endpoint,
                    NotificationSubscriptions::P256dh,
                    NotificationSubscriptions::SealedAuth,
                    NotificationSubscriptions::CreatedAtUnixNanos,
                ])
                .from(NotificationSubscriptions::Table)
                .order_by(
                    NotificationSubscriptions::CreatedAtUnixNanos,
                    sea_query::Order::Asc,
                )
                .order_by(
                    NotificationSubscriptions::SubscriptionId,
                    sea_query::Order::Asc,
                )
                .to_owned(),
        )
        .await?;
    let mut subscriptions = Vec::with_capacity(rows.len());
    for row in rows {
        if let Some(target) = decode_subscription(row)? {
            subscriptions.push(target);
        }
    }
    Ok(subscriptions)
}

/// Reads every tracked Required Action Notification.
pub(crate) async fn list_all_notifications(
    tx: &mut Transaction<'_>,
) -> Result<Vec<RequiredActionNotification>, Error> {
    let rows: Vec<RequiredActionNotificationRow> = tx
        .fetch_all(
            Query::select()
                .columns([
                    RequiredActionNotifications::NotificationId,
                    RequiredActionNotifications::UserId,
                    RequiredActionNotifications::RequestKind,
                    RequiredActionNotifications::RequestId,
                    RequiredActionNotifications::FirstSeenAtUnixNanos,
                    RequiredActionNotifications::ClearedAtUnixNanos,
                ])
                .from(RequiredActionNotifications::Table)
                .order_by(
                    RequiredActionNotifications::FirstSeenAtUnixNanos,
                    sea_query::Order::Asc,
                )
                .order_by(
                    RequiredActionNotifications::NotificationId,
                    sea_query::Order::Asc,
                )
                .to_owned(),
        )
        .await?;
    rows.into_iter().map(decode_notification).collect()
}

/// Reads every tracked delivery mark.
pub(crate) async fn list_all_deliveries(
    tx: &mut Transaction<'_>,
) -> Result<Vec<NotificationDelivery>, Error> {
    let rows: Vec<NotificationDeliveryRow> = tx
        .fetch_all(
            Query::select()
                .columns([
                    NotificationDeliveries::NotificationId,
                    NotificationDeliveries::SubscriptionId,
                    NotificationDeliveries::State,
                    NotificationDeliveries::ClaimExpiresAtUnixNanos,
                    NotificationDeliveries::ClearedAtUnixNanos,
                ])
                .from(NotificationDeliveries::Table)
                .to_owned(),
        )
        .await?;
    rows.into_iter().map(decode_delivery).collect()
}

/// Inserts a Required Action Notification row if no row exists yet for
/// `(user_id, request)`. Uses `execute` so internal pass bookkeeping does not
/// wake activity observers or re-trigger the pass.
pub(crate) async fn insert_notification_if_absent(
    tx: &mut Transaction<'_>,
    notification: &RequiredActionNotification,
) -> Result<(), Error> {
    let request_id = notification.request.id();
    tx.execute(
        Query::insert()
            .into_table(RequiredActionNotifications::Table)
            .columns([
                RequiredActionNotifications::NotificationId,
                RequiredActionNotifications::UserId,
                RequiredActionNotifications::RequestKind,
                RequiredActionNotifications::RequestId,
                RequiredActionNotifications::FirstSeenAtUnixNanos,
                RequiredActionNotifications::ClearedAtUnixNanos,
            ])
            .values_panic([
                notification.notification_id.as_str().into(),
                notification.user_id.as_str().into(),
                notification.request.storage_kind().into(),
                request_id.as_str().into(),
                notification.first_seen_at.into(),
                notification.cleared_at.into(),
            ])
            .on_conflict(
                OnConflict::columns([
                    RequiredActionNotifications::UserId,
                    RequiredActionNotifications::RequestKind,
                    RequiredActionNotifications::RequestId,
                ])
                .do_nothing()
                .to_owned(),
            )
            .to_owned(),
    )
    .await?;
    Ok(())
}

/// Finds the canonical Required Action Notification for `(user_id, request)`.
pub(crate) async fn find_notification(
    tx: &mut Transaction<'_>,
    user_id: &UserId,
    request: &RequiredActionRequest,
) -> Result<Option<RequiredActionNotification>, Error> {
    let row: Option<RequiredActionNotificationRow> = tx
        .fetch_optional(
            Query::select()
                .columns([
                    RequiredActionNotifications::NotificationId,
                    RequiredActionNotifications::UserId,
                    RequiredActionNotifications::RequestKind,
                    RequiredActionNotifications::RequestId,
                    RequiredActionNotifications::FirstSeenAtUnixNanos,
                    RequiredActionNotifications::ClearedAtUnixNanos,
                ])
                .from(RequiredActionNotifications::Table)
                .and_where(Expr::col(RequiredActionNotifications::UserId).eq(user_id.as_str()))
                .and_where(
                    Expr::col(RequiredActionNotifications::RequestKind).eq(request.storage_kind()),
                )
                .and_where(Expr::col(RequiredActionNotifications::RequestId).eq(request.id()))
                .to_owned(),
        )
        .await?;
    row.map(decode_notification).transpose()
}

/// Conditionally claims `delivery` for sending.
///
/// Succeeds if the notification row is still uncleared and either:
/// - no delivery mark exists yet (and the subscription still exists), or
/// - an earlier sender's `'sending'` claim lapsed (`claim_expires_at_unix_nanos <= now`).
pub(crate) async fn try_claim_delivery(
    tx: &mut Transaction<'_>,
    delivery: DeliveryRef<'_>,
    claim_token: &str,
    claim_expires_at: UnixNanos,
    now: UnixNanos,
) -> Result<bool, Error> {
    let notification_active = Query::select()
        .expr(Expr::val(1_i64))
        .from(RequiredActionNotifications::Table)
        .and_where(
            Expr::col(RequiredActionNotifications::NotificationId).eq(delivery.notification_id),
        )
        .and_where(Expr::col(RequiredActionNotifications::ClearedAtUnixNanos).is_null())
        .to_owned();
    let subscription_present = Query::select()
        .expr(Expr::val(1_i64))
        .from(NotificationSubscriptions::Table)
        .and_where(
            Expr::col(NotificationSubscriptions::SubscriptionId).eq(delivery.subscription_id),
        )
        .to_owned();
    let source = Query::select()
        .expr(Expr::val(delivery.notification_id))
        .expr(Expr::val(delivery.subscription_id))
        .expr(Expr::val(DELIVERY_STATE_SENDING))
        .expr(Expr::val(claim_token))
        .expr(Expr::val(claim_expires_at))
        .and_where(Expr::exists(notification_active.clone()))
        .and_where(Expr::exists(subscription_present))
        .to_owned();

    let inserted = tx
        .execute(
            Query::insert()
                .into_table(NotificationDeliveries::Table)
                .columns([
                    NotificationDeliveries::NotificationId,
                    NotificationDeliveries::SubscriptionId,
                    NotificationDeliveries::State,
                    NotificationDeliveries::ClaimToken,
                    NotificationDeliveries::ClaimExpiresAtUnixNanos,
                ])
                .select_from(source)
                .expect("delivery claim column count matches SELECT")
                .on_conflict(
                    OnConflict::columns([
                        NotificationDeliveries::NotificationId,
                        NotificationDeliveries::SubscriptionId,
                    ])
                    .do_nothing()
                    .to_owned(),
                )
                .to_owned(),
        )
        .await?;
    if inserted > 0 {
        return Ok(true);
    }

    let reclaimed = tx
        .execute(
            Query::update()
                .table(NotificationDeliveries::Table)
                .value(NotificationDeliveries::ClaimToken, claim_token)
                .value(
                    NotificationDeliveries::ClaimExpiresAtUnixNanos,
                    claim_expires_at,
                )
                .and_where(
                    Expr::col(NotificationDeliveries::NotificationId).eq(delivery.notification_id),
                )
                .and_where(
                    Expr::col(NotificationDeliveries::SubscriptionId).eq(delivery.subscription_id),
                )
                .and_where(Expr::col(NotificationDeliveries::State).eq(DELIVERY_STATE_SENDING))
                .and_where(Expr::col(NotificationDeliveries::ClaimExpiresAtUnixNanos).lte(now))
                .and_where(Expr::exists(notification_active))
                .to_owned(),
        )
        .await?;
    Ok(reclaimed > 0)
}

/// Conditionally marks a claimed delivery as `'sent'` after the channel accepted it.
pub(crate) async fn mark_delivery_sent(
    tx: &mut Transaction<'_>,
    delivery: DeliveryRef<'_>,
    now: UnixNanos,
) -> Result<bool, Error> {
    let updated = tx
        .execute(
            Query::update()
                .table(NotificationDeliveries::Table)
                .value(NotificationDeliveries::State, DELIVERY_STATE_SENT)
                .value(NotificationDeliveries::SentAtUnixNanos, now)
                .value(NotificationDeliveries::ClaimToken, Option::<String>::None)
                .value(
                    NotificationDeliveries::ClaimExpiresAtUnixNanos,
                    Option::<UnixNanos>::None,
                )
                .and_where(
                    Expr::col(NotificationDeliveries::NotificationId).eq(delivery.notification_id),
                )
                .and_where(
                    Expr::col(NotificationDeliveries::SubscriptionId).eq(delivery.subscription_id),
                )
                .and_where(Expr::col(NotificationDeliveries::State).eq(DELIVERY_STATE_SENDING))
                .to_owned(),
        )
        .await?;
    Ok(updated > 0)
}

/// Releases an active `'sending'` claim owned by `claim_token` after a failed send.
pub(crate) async fn release_delivery_claim(
    tx: &mut Transaction<'_>,
    delivery: DeliveryRef<'_>,
    claim_token: &str,
) -> Result<bool, Error> {
    let deleted = tx
        .execute(
            Query::delete()
                .from_table(NotificationDeliveries::Table)
                .and_where(
                    Expr::col(NotificationDeliveries::NotificationId).eq(delivery.notification_id),
                )
                .and_where(
                    Expr::col(NotificationDeliveries::SubscriptionId).eq(delivery.subscription_id),
                )
                .and_where(Expr::col(NotificationDeliveries::State).eq(DELIVERY_STATE_SENDING))
                .and_where(Expr::col(NotificationDeliveries::ClaimToken).eq(claim_token))
                .to_owned(),
        )
        .await?;
    Ok(deleted > 0)
}

/// Marks a delivery row cleared once the channel cleared it.
pub(crate) async fn mark_delivery_cleared(
    tx: &mut Transaction<'_>,
    delivery: DeliveryRef<'_>,
    now: UnixNanos,
) -> Result<bool, Error> {
    let updated = tx
        .execute(
            Query::update()
                .table(NotificationDeliveries::Table)
                .value(NotificationDeliveries::ClearedAtUnixNanos, now)
                .and_where(
                    Expr::col(NotificationDeliveries::NotificationId).eq(delivery.notification_id),
                )
                .and_where(
                    Expr::col(NotificationDeliveries::SubscriptionId).eq(delivery.subscription_id),
                )
                .and_where(Expr::col(NotificationDeliveries::ClearedAtUnixNanos).is_null())
                .to_owned(),
        )
        .await?;
    Ok(updated > 0)
}

/// Marks a Required Action Notification row cleared after its request leaves the User's queue.
pub(crate) async fn mark_notification_cleared(
    tx: &mut Transaction<'_>,
    notification_id: &str,
    now: UnixNanos,
) -> Result<bool, Error> {
    let updated = tx
        .execute(
            Query::update()
                .table(RequiredActionNotifications::Table)
                .value(RequiredActionNotifications::ClearedAtUnixNanos, now)
                .and_where(
                    Expr::col(RequiredActionNotifications::NotificationId).eq(notification_id),
                )
                .and_where(Expr::col(RequiredActionNotifications::ClearedAtUnixNanos).is_null())
                .to_owned(),
        )
        .await?;
    Ok(updated > 0)
}

/// Deletes notification rows whose underlying request is terminal (cascading to
/// their delivery marks).
pub(crate) async fn delete_notifications(
    tx: &mut Transaction<'_>,
    notification_ids: &[String],
) -> Result<(), Error> {
    const CHUNK_SIZE: usize = 500;
    for chunk in notification_ids.chunks(CHUNK_SIZE) {
        if chunk.is_empty() {
            continue;
        }
        tx.execute(
            Query::delete()
                .from_table(RequiredActionNotifications::Table)
                .and_where(
                    Expr::col(RequiredActionNotifications::NotificationId)
                        .is_in(chunk.iter().map(String::as_str)),
                )
                .to_owned(),
        )
        .await?;
    }
    Ok(())
}

//! Persistence for Coral's VAPID key pair and User Notification Subscriptions.
//!
//! Callers own authorization, transaction boundaries, and cryptographic sealing.

use coral_db::{RowLock, Transaction, UnixNanos};
use sea_query::{Expr, ExprTrait as _, Iden, OnConflict, Query};

use crate::Error;

/// Channel value stored for browser Web Push subscriptions.
pub(crate) const CHANNEL_WEB_PUSH: &str = "web_push";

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

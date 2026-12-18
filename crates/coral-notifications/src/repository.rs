//! Web Push persistence. Lock the singleton through any key repair.
use super::{CredentialVault, Error, IDLE_LIMIT, SecretKey, Subscription, URL_SAFE_NO_PAD};
use base64::Engine as _;
use coral_db::{RowLock, Transaction, UnixNanos};
use coral_outbound::{EndpointUrl, PushEndpoint};
use coral_workspace::UserId;
use sea_query::{Expr, ExprTrait as _, Iden, OnConflict, Query, SimpleExpr};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

#[derive(Iden)]
enum WebPushKeys {
    Table,
    SealedPrivateKey,
}

const KEY_RECORD: &str = "web_push_keys:1";

fn open_key(vault: &CredentialVault, sealed: &str) -> Option<SecretKey> {
    let encoded = vault.open_sealed(KEY_RECORD, sealed).ok()?;
    let bytes = Zeroizing::new(URL_SAFE_NO_PAD.decode(encoded.as_bytes()).ok()?);
    SecretKey::from_slice(&bytes).ok()
}

pub(super) async fn hold_key(
    tx: &mut Transaction<'_>,
    vault: &CredentialVault,
) -> Result<Option<SecretKey>, Error> {
    let (sealed,): (Option<String>,) = tx
        .fetch_optional_locked(
            Query::select()
                .column(WebPushKeys::SealedPrivateKey)
                .from(WebPushKeys::Table)
                .to_owned(),
            RowLock::Exclusive,
        )
        .await?
        .ok_or(Error::Unavailable)?;
    Ok(sealed.and_then(|value| {
        let key = open_key(vault, &value);
        if key.is_none() {
            tracing::warn!("Cannot decrypt Web Push signing key, replacing it");
        }
        key
    }))
}

pub(super) async fn store_key(
    tx: &mut Transaction<'_>,
    vault: &CredentialVault,
    key: &SecretKey,
) -> Result<(), Error> {
    let encoded = Zeroizing::new(URL_SAFE_NO_PAD.encode(key.to_bytes()));
    let sealed = vault
        .seal(KEY_RECORD, &encoded)
        .map_err(|_failure| Error::Unavailable)?;
    tx.execute_change(
        Query::update()
            .table(WebPushKeys::Table)
            .value(WebPushKeys::SealedPrivateKey, sealed)
            .to_owned(),
    )
    .await?;
    Ok(())
}

#[derive(Iden)]
pub(super) enum NotificationSubscriptions {
    Table,
    EndpointDigest,
    UserId,
    SealedSubscription,
    LastSignedInAt,
}

#[cfg(test)]
pub(super) async fn subscription_snapshot(
    db: &coral_db::Database,
) -> Result<Vec<(String, String, String, UnixNanos)>, coral_db::Error> {
    use NotificationSubscriptions as S;
    db.fetch_all(
        Query::select()
            .columns([
                S::EndpointDigest,
                S::UserId,
                S::SealedSubscription,
                S::LastSignedInAt,
            ])
            .from(S::Table)
            .order_by(S::EndpointDigest, sea_query::Order::Asc)
            .to_owned(),
    )
    .await
}

#[derive(serde::Serialize, serde::Deserialize)]
struct StoredSubscription<'a> {
    endpoint: &'a str,
    p256dh: &'a str,
    auth: &'a str,
}

pub(super) fn digest(endpoint: &EndpointUrl<PushEndpoint>) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(endpoint.as_url().as_str().as_bytes()))
}

fn subscription_record(id: &str, user: &UserId) -> String {
    format!("notification_subscriptions:{id}:{user}")
}

fn seal_subscription(
    vault: &CredentialVault,
    user: &UserId,
    subscription: &Subscription<'_>,
) -> Result<(String, String), Error> {
    let id = digest(&subscription.endpoint);
    let stored = StoredSubscription {
        endpoint: subscription.endpoint.as_url().as_str(),
        p256dh: subscription.p256dh,
        auth: subscription.auth,
    };
    let json =
        Zeroizing::new(serde_json::to_string(&stored).map_err(|_failure| Error::Unavailable)?);
    let sealed = vault
        .seal(&subscription_record(&id, user), &json)
        .map_err(|_failure| Error::Unavailable)?;
    Ok((id, sealed))
}

// Re-registering a browser must not move its last use backwards.
// A transfer starts the new owner's own last-use time.
fn last_use(user: &UserId, now: UnixNanos) -> sea_query::SimpleExpr {
    use NotificationSubscriptions as S;
    let previous = Expr::col((S::Table, S::LastSignedInAt));
    Expr::case(
        Expr::col((S::Table, S::UserId))
            .eq(user.as_str())
            .and(previous.clone().gt(now)),
        previous,
    )
    .finally(now)
    .into()
}

pub(super) async fn register(
    tx: &mut Transaction<'_>,
    vault: &CredentialVault,
    user: &UserId,
    subscription: &Subscription<'_>,
    now: UnixNanos,
    transfer: bool,
) -> Result<Option<String>, Error> {
    use NotificationSubscriptions as S;
    let (id, sealed) = seal_subscription(vault, user, subscription)?;
    let mut conflict = OnConflict::column(S::EndpointDigest);
    if transfer {
        conflict
            .update_columns([S::UserId, S::SealedSubscription])
            .value(S::LastSignedInAt, last_use(user, now));
    } else {
        // Restore a missing browser, but only advance last use for an existing one.
        conflict
            .value(S::LastSignedInAt, now)
            .action_and_where(Expr::col((S::Table, S::UserId)).eq(user.as_str()))
            .action_and_where(Expr::col((S::Table, S::LastSignedInAt)).lt(now));
    }
    let written = tx
        .execute_change(
            Query::insert()
                .into_table(S::Table)
                .columns([
                    S::EndpointDigest,
                    S::UserId,
                    S::SealedSubscription,
                    S::LastSignedInAt,
                ])
                .values_panic([
                    id.as_str().into(),
                    user.as_str().into(),
                    sealed.into(),
                    now.into(),
                ])
                .on_conflict(conflict)
                .to_owned(),
        )
        .await?;
    Ok((written == 1).then_some(id))
}

/// A browser used within `IDLE_LIMIT`. `expire_idle` ends the rest.
pub(super) fn active(now: UnixNanos) -> SimpleExpr {
    use NotificationSubscriptions as S;
    Expr::col(S::LastSignedInAt).gt(now
        .checked_sub(IDLE_LIMIT)
        .unwrap_or(UnixNanos::new(i64::MIN)))
}

pub(super) struct RegisteredBrowser {
    pub endpoint: EndpointUrl<PushEndpoint>,
    pub keys: super::BrowserKeys,
}

/// This User's active browser.
pub(super) async fn browser(
    tx: &mut Transaction<'_>,
    vault: &CredentialVault,
    user: &UserId,
    id: &str,
    hosts: &coral_outbound::PushHosts,
    now: UnixNanos,
) -> Result<Option<RegisteredBrowser>, Error> {
    use NotificationSubscriptions as S;
    let row: Option<(String,)> = tx
        .fetch_optional(
            Query::select()
                .column(S::SealedSubscription)
                .from(S::Table)
                .and_where(Expr::col(S::EndpointDigest).eq(id))
                .and_where(Expr::col(S::UserId).eq(user.as_str()))
                .and_where(active(now))
                .to_owned(),
        )
        .await?;
    let Some((sealed,)) = row else {
        return Ok(None);
    };
    let json = vault
        .open_sealed(&subscription_record(id, user), &sealed)
        .map_err(|_failure| Error::Unavailable)?;
    let stored: StoredSubscription<'_> =
        serde_json::from_str(&json).map_err(|_failure| Error::Unavailable)?;
    let endpoint = hosts.endpoint(stored.endpoint)?;
    if digest(&endpoint) != id {
        return Err(Error::Unavailable);
    }
    let keys = super::BrowserKeys::decode(stored.p256dh, stored.auth)?;
    Ok(Some(RegisteredBrowser { endpoint, keys }))
}

pub(super) async fn signing_key(
    tx: &mut Transaction<'_>,
    vault: &CredentialVault,
) -> Result<SecretKey, Error> {
    let row: Option<(Option<String>,)> = tx
        .fetch_optional(
            Query::select()
                .column(WebPushKeys::SealedPrivateKey)
                .from(WebPushKeys::Table)
                .to_owned(),
        )
        .await?;
    row.and_then(|(value,)| value)
        .and_then(|sealed| open_key(vault, &sealed))
        .ok_or(Error::Unavailable)
}

pub(super) async fn remove(
    tx: &mut Transaction<'_>,
    user: &UserId,
    endpoint: &EndpointUrl<PushEndpoint>,
) -> Result<bool, coral_db::Error> {
    use NotificationSubscriptions as S;
    // A renewal keeps the same endpoint. A transfer changes its owner.
    Ok(tx
        .execute_change(
            Query::delete()
                .from_table(S::Table)
                .and_where(Expr::col(S::UserId).eq(user.as_str()))
                .and_where(Expr::col(S::EndpointDigest).eq(digest(endpoint)))
                .to_owned(),
        )
        .await?
        == 1)
}

pub(super) async fn delete_user_subscriptions(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<(), coral_db::Error> {
    use NotificationSubscriptions as S;
    tx.execute_change(
        Query::delete()
            .from_table(S::Table)
            .and_where(Expr::col(S::UserId).eq(user.as_str()))
            .to_owned(),
    )
    .await?;
    Ok(())
}

pub(super) async fn expire_idle(
    tx: &mut Transaction<'_>,
    cutoff: UnixNanos,
    limit: u64,
) -> Result<u64, coral_db::Error> {
    use NotificationSubscriptions as S;
    let idle = Expr::col(S::LastSignedInAt).lte(cutoff);
    let oldest = Query::select()
        .column(S::EndpointDigest)
        .from(S::Table)
        .and_where(idle.clone())
        .order_by(S::LastSignedInAt, sea_query::Order::Asc)
        .order_by(S::EndpointDigest, sea_query::Order::Asc)
        .limit(limit)
        .to_owned();
    // Recheck after waiting for a concurrent renewal or transfer on Postgres.
    tx.execute_change(
        Query::delete()
            .from_table(S::Table)
            .and_where(idle)
            .and_where(Expr::col(S::EndpointDigest).in_subquery(oldest))
            .to_owned(),
    )
    .await
}

pub(super) async fn trim_others(
    tx: &mut Transaction<'_>,
    user: &UserId,
    current: &str,
    limit: u64,
) -> Result<(), coral_db::Error> {
    use NotificationSubscriptions as S;
    let owned = Expr::col(S::UserId).eq(user.as_str());
    let overflow = Query::select()
        .column(S::EndpointDigest)
        .from(S::Table)
        .and_where(owned.clone())
        .and_where(Expr::col(S::EndpointDigest).ne(current))
        .order_by(S::LastSignedInAt, sea_query::Order::Desc)
        .order_by(S::EndpointDigest, sea_query::Order::Desc)
        .limit(1)
        .offset(limit)
        .to_owned();
    // A concurrent transfer may have changed the oldest browser's owner.
    tx.execute_change(
        Query::delete()
            .from_table(S::Table)
            .and_where(owned)
            .and_where(Expr::col(S::EndpointDigest).in_subquery(overflow))
            .to_owned(),
    )
    .await?;
    Ok(())
}

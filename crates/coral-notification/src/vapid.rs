//! Deployment Web Push settings, VAPID key persistence, and sealed record keys.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use coral_credentials::CredentialVault;
use coral_db::{Database, UnixNanos};
use coral_outbound::PushHost;
use url::Url;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::repository::{self, VapidKeyRow};
use crate::{Error, VapidKey};

/// Web Push deployment settings resolved at bootstrap.
#[derive(Clone, Debug)]
pub struct WebPushConfig {
    /// Whether `[notifications] web_push` is enabled (defaults to `true`).
    pub enabled: bool,
    /// Additional operator-allowed push hosts (`[notifications] push_hosts`).
    pub push_hosts: Vec<PushHost>,
    /// `listeners.web.public_url`, set only when signed-in Reef is configured on
    /// an `https:` URL.
    pub web_public_url: Option<Url>,
}

impl WebPushConfig {
    /// Returns the `https:` contact URL for VAPID `sub` when Web Push is
    /// offered in this deployment, or `None` when disabled or not on `https:`.
    #[must_use]
    pub fn contact_url(&self) -> Option<&Url> {
        if !self.enabled {
            return None;
        }
        let url = self.web_public_url.as_ref()?;
        (url.scheme() == "https"
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none())
        .then_some(url)
    }

    /// Reports whether Web Push is offered by this deployment.
    #[must_use]
    pub fn is_available(&self) -> bool {
        self.contact_url().is_some()
    }
}

pub(crate) async fn get_or_create_vapid_key(
    database: &Database,
    vault: &CredentialVault,
    now: UnixNanos,
) -> Result<VapidKey, Error> {
    let mut tx = database.begin_read_snapshot().await?;
    let existing = repository::read_vapid_key(&mut tx).await?;
    tx.commit().await?;

    if let Some(row) = existing {
        if let Ok(key) = open_vapid_row(vault, &row) {
            return Ok(key);
        }
        tracing::warn!("stored VAPID private key could not be decrypted; replacing with a new key");
        return replace_unreadable_vapid_key(database, vault, &row.key_id, now).await;
    }

    let (candidate, candidate_row) = generate_sealed_vapid_row(vault, now)?;
    let mut tx = database.begin().await?;
    repository::insert_vapid_key_if_absent(&mut tx, &candidate_row).await?;
    let stored = repository::read_vapid_key(&mut tx)
        .await?
        .ok_or(Error::CorruptData("VAPID key row missing after insert"))?;
    tx.commit().await?;

    if stored.key_id == candidate_row.key_id {
        return Ok(candidate);
    }
    if let Ok(key) = open_vapid_row(vault, &stored) {
        return Ok(key);
    }
    tracing::warn!("stored VAPID private key could not be decrypted; replacing with a new key");
    replace_unreadable_vapid_key(database, vault, &stored.key_id, now).await
}

async fn replace_unreadable_vapid_key(
    database: &Database,
    vault: &CredentialVault,
    unreadable_key_id: &str,
    now: UnixNanos,
) -> Result<VapidKey, Error> {
    let (replacement, replacement_row) = generate_sealed_vapid_row(vault, now)?;
    let mut tx = database.begin().await?;
    let replaced =
        repository::replace_vapid_key_if_matching(&mut tx, unreadable_key_id, &replacement_row)
            .await?;
    if replaced {
        tx.commit().await?;
        return Ok(replacement);
    }
    let current = repository::read_vapid_key(&mut tx)
        .await?
        .ok_or(Error::CorruptData(
            "VAPID key row missing during replacement",
        ))?;
    tx.commit().await?;
    open_vapid_row(vault, &current)
        .map_err(|()| Error::CorruptData("replaced VAPID key could not be opened"))
}

fn generate_sealed_vapid_row(
    vault: &CredentialVault,
    now: UnixNanos,
) -> Result<(VapidKey, VapidKeyRow), Error> {
    let key = VapidKey::generate()?;
    let key_id = Uuid::new_v4().to_string();
    let pkcs8 = key.to_pkcs8()?;
    let encoded = Zeroizing::new(STANDARD.encode(pkcs8.as_slice()));
    let sealed_private_key = vault
        .seal(&vapid_key_record(&key_id), &encoded)
        .map_err(|_error| Error::Cryptography)?;
    let row = VapidKeyRow {
        key_id,
        public_key: key.public_key(),
        sealed_private_key,
        created_at_unix_nanos: now,
    };
    Ok((key, row))
}

fn open_vapid_row(vault: &CredentialVault, row: &VapidKeyRow) -> Result<VapidKey, ()> {
    let encoded = vault
        .open_sealed(&vapid_key_record(&row.key_id), &row.sealed_private_key)
        .map_err(|_error| ())?;
    let der = Zeroizing::new(STANDARD.decode(encoded.as_str()).map_err(|_error| ())?);
    let key = VapidKey::from_pkcs8(&der).map_err(|_error| ())?;
    if key.public_key() != row.public_key {
        return Err(());
    }
    Ok(key)
}

fn vapid_key_record(key_id: &str) -> String {
    format!("notification-vapid-keys/{key_id}/private-key")
}

pub(crate) fn subscription_auth_record(subscription_id: &str) -> String {
    format!("notification-subscriptions/{subscription_id}/auth")
}

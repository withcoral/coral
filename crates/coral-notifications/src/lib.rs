//! Browser Notification Subscriptions for Reef.
//!
//! `web-push-native` 0.6 supplies P-256 and builds an encrypted HTTP request
//! without sending it. Its optional VAPID helper drops non-default ports from
//! the audience and derives expiry from the system clock and message TTL.
//! The signing test uses Coral's `jsonwebtoken` instead so the audience keeps
//! the full origin ([RFC 8292](https://www.rfc-editor.org/rfc/rfc8292#section-2))
//! and Coral controls expiry independently of the request deadline.
mod repository;
#[cfg(test)]
mod tests;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use coral_credentials::CredentialVault;
use coral_db::{Database, Transaction, UnixNanos};
use coral_outbound::{EndpointUrl, PushEndpoint, PushError, PushHosts};
use coral_workspace::{AuthenticatedUser, OrganizationModule, UserId};
use std::sync::Arc;
use std::time::Duration;
use web_push_native::p256::{
    SecretKey,
    elliptic_curve::{Generate as _, sec1::ToSec1Point as _},
};

/// A bounded refusal, without browser or signing material.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Web Push is off or Reef has no HTTPS public URL.
    #[error("Web Push is unavailable")]
    Disabled,
    /// No current enabled Organization Membership or required live Web Session.
    #[error("permission denied")]
    PermissionDenied,
    /// The URL is malformed or uses an insecure transport.
    #[error("invalid push endpoint")]
    Endpoint,
    /// The operator did not allow this push service.
    #[error("push host is not allowed")]
    HostNotAllowed,
    /// Invalid subscription keys.
    #[error("invalid browser keys")]
    BrowserKeys,
    /// A storage operation failed.
    #[error("Web Push storage failed")]
    Database(#[from] coral_db::Error),
    /// The server cannot issue a key or read the caller's authority.
    #[error("Web Push setup failed")]
    Unavailable,
}

impl From<PushError> for Error {
    fn from(error: PushError) -> Self {
        match error {
            PushError::Endpoint => Self::Endpoint,
            PushError::Host => Self::HostNotAllowed,
        }
    }
}

impl From<coral_workspace::Error> for Error {
    fn from(error: coral_workspace::Error) -> Self {
        match error.into_database_error() {
            Ok(db) => Self::Database(db),
            Err(error) if error.denies_access() => Self::PermissionDenied,
            Err(_) => Self::Unavailable,
        }
    }
}

/// Deployment-wide browser registration. No Workspace or Web Session owns it.
#[derive(Clone)]
pub struct WebPush {
    database: Arc<Database>,
    vault: CredentialVault,
    hosts: Option<PushHosts>,
}

const MAX_BROWSERS: u64 = 20;
const IDLE_LIMIT: Duration = Duration::from_hours(30 * 24);
const EXPIRY_BATCH: u64 = 100;

/// A validated registration holding the User's membership until commit.
/// The caller must verify authority in the same transaction before committing.
#[must_use]
pub struct Registration<'a> {
    transaction: Transaction<'a>,
    vault: &'a CredentialVault,
    user: &'a UserId,
    browser: Subscription<'a>,
}

impl<'a> Registration<'a> {
    /// The transaction in which the caller checks the registration.
    pub fn transaction(&mut self) -> &mut Transaction<'a> {
        &mut self.transaction
    }

    /// Register or transfer this browser, evicting the oldest other browser at capacity.
    ///
    /// # Errors
    /// A storage or encryption failure rolls back the registration.
    pub async fn commit(self, now: UnixNanos) -> Result<(), Error> {
        self.save(now, true).await
    }

    /// Restore a missing subscription or advance last use without changing ownership or keys.
    ///
    /// # Errors
    /// A storage or encryption failure rolls back the renewal.
    pub async fn renew(self, now: UnixNanos) -> Result<(), Error> {
        self.save(now, false).await
    }

    async fn save(mut self, now: UnixNanos, transfer: bool) -> Result<(), Error> {
        if let Some(id) = repository::register(
            &mut self.transaction,
            self.vault,
            self.user,
            &self.browser,
            now,
            transfer,
        )
        .await?
        {
            repository::trim_others(&mut self.transaction, self.user, &id, MAX_BROWSERS - 1)
                .await?;
        }
        self.transaction.commit().await?;
        Ok(())
    }
}

/// A browser subscription after endpoint and key validation.
#[derive(serde::Serialize)]
struct Subscription<'a> {
    #[serde(serialize_with = "repository::serialize_endpoint")]
    endpoint: EndpointUrl<PushEndpoint>,
    p256dh: &'a str,
    auth: &'a str,
}

impl<'a> Subscription<'a> {
    fn parse(
        hosts: &PushHosts,
        endpoint: &str,
        p256dh: &'a str,
        auth: &'a str,
    ) -> Result<Self, Error> {
        let endpoint = hosts.endpoint(endpoint)?;
        if p256dh.len() != 87 || auth.len() != 22 {
            return Err(Error::BrowserKeys);
        }
        let key = URL_SAFE_NO_PAD
            .decode(p256dh)
            .map_err(|_invalid| Error::BrowserKeys)?;
        if key.len() != 65
            || key.first() != Some(&4)
            || web_push_native::p256::PublicKey::from_sec1_bytes(&key).is_err()
            || !URL_SAFE_NO_PAD
                .decode(auth)
                .is_ok_and(|bytes| bytes.len() == 16)
        {
            return Err(Error::BrowserKeys);
        }
        Ok(Self {
            endpoint,
            p256dh,
            auth,
        })
    }
}

/// End every subscription of this User in the caller's transaction.
/// The caller holds the Organization Membership through commit, as registration does.
///
/// # Errors
/// A storage failure requires rolling back the transaction.
pub async fn remove_user_subscriptions_in_transaction(
    tx: &mut Transaction<'_>,
    user: &UserId,
) -> Result<(), coral_db::Error> {
    repository::delete_user_subscriptions(tx, user).await
}

impl WebPush {
    /// Pass no hosts when the deployment cannot offer Web Push.
    #[must_use]
    pub fn new(database: Arc<Database>, vault: CredentialVault, hosts: Option<PushHosts>) -> Self {
        Self {
            database,
            vault,
            hosts,
        }
    }

    async fn begin(&self, user: &AuthenticatedUser) -> Result<Transaction<'_>, Error> {
        let mut tx = self.database.begin().await?;
        OrganizationModule::new(self.database.clone())
            .hold_member_in_transaction(&mut tx, user.user_id())
            .await?;
        Ok(tx)
    }

    /// The base64url application server key for `PushManager.subscribe`.
    /// # Errors
    /// Refuses disabled deployments, callers without membership and storage failures.
    pub async fn public_key(&self, user: &AuthenticatedUser) -> Result<String, Error> {
        self.hosts.as_ref().ok_or(Error::Disabled)?;
        let mut tx = self.begin(user).await?;
        let key = if let Some(key) = repository::hold_key(&mut tx, &self.vault).await? {
            key
        } else {
            let key = SecretKey::generate();
            repository::store_key(&mut tx, &self.vault, &key).await?;
            key
        };
        tx.commit().await?;
        Ok(URL_SAFE_NO_PAD.encode(key.public_key().as_affine().to_sec1_point(false).as_bytes()))
    }

    fn subscription<'a>(
        &self,
        endpoint: &str,
        p256dh: &'a str,
        auth: &'a str,
    ) -> Result<Subscription<'a>, Error> {
        let hosts = self.hosts.as_ref().ok_or(Error::Disabled)?;
        Subscription::parse(hosts, endpoint, p256dh, auth)
    }

    /// Validate the browser and hold the membership that serializes registrations for this User.
    ///
    /// # Errors
    /// Refuses unavailable Web Push, invalid endpoints or keys, and inactive Users.
    pub async fn begin_registration<'a>(
        &'a self,
        user: &'a AuthenticatedUser,
        endpoint: &str,
        p256dh: &'a str,
        auth: &'a str,
    ) -> Result<Registration<'a>, Error> {
        let browser = self.subscription(endpoint, p256dh, auth)?;
        Ok(Registration {
            transaction: self.begin(user).await?,
            vault: &self.vault,
            user: user.user_id(),
            browser,
        })
    }

    /// Advance last use only for an existing subscription the caller still owns.
    ///
    /// # Errors
    /// Refuses unavailable Web Push, invalid endpoints or keys, and inactive Users.
    pub async fn renew(
        &self,
        user: &AuthenticatedUser,
        endpoint: &str,
        p256dh: &str,
        auth: &str,
        now: UnixNanos,
    ) -> Result<(), Error> {
        let browser = self.subscription(endpoint, p256dh, auth)?;
        let mut tx = self.begin(user).await?;
        repository::renew(&mut tx, user.user_id(), &browser.endpoint, now).await?;
        tx.commit().await?;
        Ok(())
    }

    /// End one batch of idle subscriptions, even when Web Push is off.
    /// # Errors
    /// Returns a storage failure if the pass cannot commit.
    pub async fn expire_idle(&self, now: UnixNanos) -> Result<u64, coral_db::Error> {
        let Some(cutoff) = now.checked_sub(IDLE_LIMIT) else {
            return Ok(0);
        };
        let mut tx = self.database.begin().await?;
        let removed = repository::expire_idle(&mut tx, cutoff, EXPIRY_BATCH).await?;
        tx.commit().await?;
        Ok(removed)
    }

    /// Remove just this User's browser, even after Web Push is switched off.
    /// # Errors
    /// Refuses invalid URLs, inactive Users and storage failures.
    pub async fn remove(&self, user: &AuthenticatedUser, endpoint: &str) -> Result<bool, Error> {
        let url = PushEndpoint::parse_for_removal(endpoint)?;
        let mut tx = self.begin(user).await?;
        let id = repository::digest(&url);
        let removed = repository::remove(&mut tx, user.user_id(), &id).await?;
        tx.commit().await?;
        Ok(removed)
    }
}

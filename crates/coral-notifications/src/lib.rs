//! Browser Notification Subscriptions for Reef.
//!
//! `web-push-native` 0.6 supplies P-256 and builds an encrypted HTTP request
//! without sending it. Its optional VAPID helper drops non-default ports from
//! the audience and derives expiry from the system clock and message TTL.
//! Delivery uses Coral's `jsonwebtoken` instead so the audience keeps
//! the full origin ([RFC 8292](https://www.rfc-editor.org/rfc/rfc8292#section-2))
//! and Coral controls expiry independently of the request deadline.
mod approval_repository;
mod delivery;
mod repository;
pub use delivery::ApprovalDeliveries;
#[cfg(test)]
mod tests;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use coral_credentials::CredentialVault;
use coral_db::{Database, Transaction, UnixNanos};
use coral_outbound::{
    DestinationPolicy, EndpointUrl, PushClient, PushEndpoint, PushError, PushHosts,
};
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
    /// The caller has no current registration for this browser.
    #[error("browser is not registered")]
    NotRegistered,
    /// The service reported that the selected subscription has expired.
    #[error("subscription expired")]
    Gone,
    /// The push service did not accept the test.
    #[error("push service refused the notification")]
    Refused,
    /// The push service may have received the request.
    #[error("push service acceptance unknown")]
    Unconfirmed,
    /// A storage operation failed.
    #[error("Web Push storage failed")]
    Database(#[from] coral_db::Error),
    /// The server cannot issue a key or read the caller's authority.
    #[error("Web Push setup failed")]
    Unavailable,
}

impl Error {
    /// The stable code of the error, for a log line: it never carries the
    /// error's text.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::PermissionDenied => "permission_denied",
            Self::Endpoint => "invalid_endpoint",
            Self::HostNotAllowed => "host_not_allowed",
            Self::BrowserKeys => "invalid_browser_keys",
            Self::NotRegistered => "not_registered",
            Self::Gone => "gone",
            Self::Refused => "refused",
            Self::Unconfirmed => "unconfirmed",
            Self::Database(error) => error.code(),
            Self::Unavailable => "unavailable",
        }
    }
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

impl From<coral_run::Error> for Error {
    fn from(error: coral_run::Error) -> Self {
        match error.into_database_error() {
            Ok(db) => Self::Database(db),
            Err(_) => Self::Unavailable,
        }
    }
}

/// Deployment-wide browser registration. No Workspace or Web Session owns it.
#[derive(Clone)]
pub struct WebPush {
    database: Arc<Database>,
    vault: CredentialVault,
    client: Option<PushClient>,
    reef: String,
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
            if transfer {
                approval_repository::transfer(&mut self.transaction, &id, self.user).await?;
            }
            repository::trim_others(&mut self.transaction, self.user, &id, MAX_BROWSERS - 1)
                .await?;
        }
        self.transaction.commit().await?;
        Ok(())
    }
}

/// A browser subscription after endpoint and key validation.
struct Subscription<'a> {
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
        BrowserKeys::decode(p256dh, auth)?;
        Ok(Self {
            endpoint,
            p256dh,
            auth,
        })
    }
}

struct BrowserKeys {
    public: web_push_native::p256::PublicKey,
    auth: web_push_native::Auth,
}

impl BrowserKeys {
    fn decode(p256dh: &str, auth: &str) -> Result<Self, Error> {
        if p256dh.len() != 87 || auth.len() != 22 {
            return Err(Error::BrowserKeys);
        }
        let key = URL_SAFE_NO_PAD
            .decode(p256dh)
            .map_err(|_invalid| Error::BrowserKeys)?;
        if key.first() != Some(&4) {
            return Err(Error::BrowserKeys);
        }
        let public = web_push_native::p256::PublicKey::from_sec1_bytes(&key)
            .map_err(|_failure| Error::BrowserKeys)?;
        let auth = URL_SAFE_NO_PAD
            .decode(auth)
            .map_err(|_failure| Error::BrowserKeys)?
            .try_into()
            .map_err(|_failure| Error::BrowserKeys)?;
        Ok(Self { public, auth })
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
    /// Pass the validated Reef origin and no hosts when Web Push is off.
    /// # Errors
    /// Returns a setup error if the guarded HTTP client cannot start.
    pub fn new(
        database: Arc<Database>,
        vault: CredentialVault,
        hosts: Option<PushHosts>,
        reef: &str,
        policy: DestinationPolicy,
    ) -> Result<Self, Error> {
        let client = hosts
            .filter(|_| reef.starts_with("https://"))
            .map(|hosts| PushClient::new(hosts, policy))
            .transpose()
            .map_err(|_failure| Error::Unavailable)?;
        Ok(Self {
            database,
            vault,
            client,
            reef: reef.to_owned(),
        })
    }

    async fn begin(&self, user: &UserId) -> Result<Transaction<'_>, Error> {
        let mut tx = self.database.begin().await?;
        OrganizationModule::new(self.database.clone())
            .hold_member_in_transaction(&mut tx, user)
            .await?;
        Ok(tx)
    }

    /// The base64url application server key for `PushManager.subscribe`.
    /// # Errors
    /// Refuses disabled deployments, callers without membership and storage failures.
    pub async fn public_key(&self, user: &AuthenticatedUser) -> Result<String, Error> {
        self.client.as_ref().ok_or(Error::Disabled)?;
        let mut tx = self.begin(user.user_id()).await?;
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
        let hosts = self.client.as_ref().ok_or(Error::Disabled)?.hosts();
        let browser = Subscription::parse(hosts, endpoint, p256dh, auth)?;
        Ok(Registration {
            transaction: self.begin(user.user_id()).await?,
            vault: &self.vault,
            user: user.user_id(),
            browser,
        })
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
        let mut tx = self.begin(user.user_id()).await?;
        let removed = repository::remove(&mut tx, user.user_id(), &url).await?;
        tx.commit().await?;
        Ok(removed)
    }
}

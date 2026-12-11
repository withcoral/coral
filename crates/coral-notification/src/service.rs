//! Domain interface for Notification Subscriptions and test Web Push delivery.

use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use coral_credentials::CredentialVault;
use coral_db::{Database, UnixNanos};
use coral_outbound::{EndpointUrl, PushEndpoint, PushHost};
use coral_workspace::{AuthenticatedUser, OrganizationModule};
use http::header::{HeaderName, HeaderValue};
use url::Url;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::error::PushEndpointRefusal;
use crate::payload::DeclarativeWebPushPayload;
use crate::repository::{self, VapidKeyRow, WebPushSubscriptionRow};
use crate::{Error, PushSender, PushTransport, SubscriptionKeys, VapidKey};

/// Time-to-live for a test notification sent from Reef's Notifications page.
const TEST_PUSH_TTL: Duration = Duration::from_secs(60);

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

/// Web Push availability and public VAPID key returned to Reef.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebPushSettings {
    /// Whether Web Push is available in this deployment.
    pub available: bool,
    /// Base64url uncompressed P-256 public VAPID key (`applicationServerKey`),
    /// present iff `available` is `true`.
    pub vapid_public_key: Option<String>,
}

impl WebPushSettings {
    const fn unavailable() -> Self {
        Self {
            available: false,
            vapid_public_key: None,
        }
    }

    const fn available(public_key: String) -> Self {
        Self {
            available: true,
            vapid_public_key: Some(public_key),
        }
    }
}

/// Browser-supplied Web Push subscription details.
#[derive(Clone)]
pub struct WebPushSubscriptionInput {
    /// The browser's push endpoint URL.
    pub endpoint: String,
    /// Base64url uncompressed P-256 public key (`p256dh`).
    pub p256dh: String,
    /// Base64url 16-byte authentication secret (`auth`).
    pub auth: Zeroizing<String>,
}

impl std::fmt::Debug for WebPushSubscriptionInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebPushSubscriptionInput")
            .field("endpoint", &"<redacted>")
            .field("p256dh_len", &self.p256dh.len())
            .field("auth_len", &self.auth.len())
            .finish()
    }
}

/// A persisted Web Push Notification Subscription.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebPushSubscription {
    /// Stable subscription identifier.
    pub id: String,
    /// Canonical push endpoint URL.
    pub endpoint: String,
    /// Instant the subscription was recorded for this User.
    pub created_at: UnixNanos,
    /// Instant this browser was last seen signed in with this subscription.
    pub last_seen_at: UnixNanos,
}

/// Owns Coral's VAPID key pair, Notification Subscriptions, and test push delivery.
#[derive(Clone)]
pub struct NotificationModule {
    database: Arc<Database>,
    organization: OrganizationModule,
    vault: CredentialVault,
    config: WebPushConfig,
    transport: Arc<dyn PushTransport>,
}

impl NotificationModule {
    /// Constructs a notification module backed by `database`, `vault`, and `transport`.
    #[must_use]
    pub fn new(
        database: Arc<Database>,
        organization: OrganizationModule,
        vault: CredentialVault,
        config: WebPushConfig,
        transport: Arc<dyn PushTransport>,
    ) -> Self {
        Self {
            database,
            organization,
            vault,
            config,
            transport,
        }
    }

    /// Returns whether Web Push is available and, when available, Coral's VAPID
    /// public key (creating the key pair on first request or replacing an
    /// undecryptable key with a logged warning).
    /// # Errors
    /// Denies callers without an enabled Organization Membership, or returns
    /// persistence/cryptography failures.
    pub async fn web_push_settings(
        &self,
        actor: &AuthenticatedUser,
        now: UnixNanos,
    ) -> Result<WebPushSettings, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        self.organization
            .check_inspection_in_transaction(&mut tx, actor)
            .await?;
        tx.commit().await?;

        if !self.config.is_available() {
            return Ok(WebPushSettings::unavailable());
        }

        let key = self.get_or_create_vapid_key(now).await?;
        Ok(WebPushSettings::available(key.public_key()))
    }

    /// Records or renews a browser Web Push subscription for `actor`.
    ///
    /// One endpoint names one Notification Subscription globally: if another
    /// User previously owned the endpoint, the row is replaced and owned by
    /// `actor`. Calling this again for the same User with unchanged keys only
    /// renews `last_seen_at`.
    /// # Errors
    /// Refuses when Web Push is unavailable, the endpoint host is not allowed,
    /// subscription keys are invalid, or `actor` lacks an enabled Organization
    /// Membership.
    pub async fn save_web_push_subscription(
        &self,
        actor: &AuthenticatedUser,
        input: WebPushSubscriptionInput,
        now: UnixNanos,
    ) -> Result<WebPushSubscription, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        self.organization
            .check_inspection_in_transaction(&mut tx, actor)
            .await?;
        tx.commit().await?;

        if !self.config.is_available() {
            return Err(Error::WebPushUnavailable);
        }
        let parsed_endpoint =
            EndpointUrl::<PushEndpoint>::parse(&input.endpoint, &self.config.push_hosts).map_err(
                |error| Error::InvalidPushEndpoint(PushEndpointRefusal::from_outbound(&error)),
            )?;
        let _keys = SubscriptionKeys::parse(&input.p256dh, &input.auth)
            .map_err(|_error| Error::InvalidSubscriptionKeys)?;

        // Retry once on a concurrent insert race on `UNIQUE (endpoint)`.
        for attempt in 0..2 {
            match self
                .save_web_push_subscription_once(actor, &parsed_endpoint, &input, now)
                .await
            {
                Ok(subscription) => return Ok(subscription),
                Err(error)
                    if attempt == 0
                        && error
                            .database_error()
                            .is_some_and(coral_db::Error::is_unique_violation) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::CorruptData(
            "concurrent push subscription conflict did not resolve",
        ))
    }

    async fn save_web_push_subscription_once(
        &self,
        actor: &AuthenticatedUser,
        endpoint: &EndpointUrl<PushEndpoint>,
        input: &WebPushSubscriptionInput,
        now: UnixNanos,
    ) -> Result<WebPushSubscription, Error> {
        let mut tx = self.database.begin().await?;
        self.organization
            .hold_member_in_transaction(&mut tx, actor.user_id())
            .await?;

        let existing =
            repository::find_web_push_by_endpoint_locked(&mut tx, endpoint.as_url().as_str())
                .await?;
        let subscription = match existing {
            Some(row) if row.user_id == actor.user_id().as_str() => {
                let effective_last_seen = row.last_seen_at_unix_nanos.max(now);
                let auth_matches = self
                    .vault
                    .open_sealed(
                        &subscription_auth_record(&row.subscription_id),
                        &row.sealed_auth,
                    )
                    .is_ok_and(|stored| stored.as_str() == input.auth.as_str());
                if row.p256dh == input.p256dh && auth_matches {
                    if now > row.last_seen_at_unix_nanos {
                        repository::touch_web_push_subscription(&mut tx, &row.subscription_id, now)
                            .await?;
                    }
                } else {
                    let sealed_auth = self
                        .vault
                        .seal(&subscription_auth_record(&row.subscription_id), &input.auth)
                        .map_err(|_error| Error::Cryptography)?;
                    repository::update_web_push_keys_and_seen(
                        &mut tx,
                        &row.subscription_id,
                        &input.p256dh,
                        &sealed_auth,
                        now,
                    )
                    .await?;
                }
                WebPushSubscription {
                    id: row.subscription_id,
                    endpoint: row.endpoint,
                    created_at: row.created_at_unix_nanos,
                    last_seen_at: effective_last_seen,
                }
            }
            Some(other_user_row) => {
                repository::delete_web_push_by_id(&mut tx, &other_user_row.subscription_id).await?;
                self.insert_new_subscription(&mut tx, actor, endpoint, input, now)
                    .await?
            }
            None => {
                self.insert_new_subscription(&mut tx, actor, endpoint, input, now)
                    .await?
            }
        };

        tx.commit().await?;
        Ok(subscription)
    }

    async fn insert_new_subscription(
        &self,
        tx: &mut coral_db::Transaction<'_>,
        actor: &AuthenticatedUser,
        endpoint: &EndpointUrl<PushEndpoint>,
        input: &WebPushSubscriptionInput,
        now: UnixNanos,
    ) -> Result<WebPushSubscription, Error> {
        let subscription_id = Uuid::new_v4().to_string();
        let sealed_auth = self
            .vault
            .seal(&subscription_auth_record(&subscription_id), &input.auth)
            .map_err(|_error| Error::Cryptography)?;
        let row = WebPushSubscriptionRow {
            subscription_id: subscription_id.clone(),
            user_id: actor.user_id().as_str().to_owned(),
            endpoint: endpoint.as_url().as_str().to_owned(),
            p256dh: input.p256dh.clone(),
            sealed_auth,
            created_at_unix_nanos: now,
            last_seen_at_unix_nanos: now,
        };
        repository::insert_web_push_subscription(tx, &row).await?;
        Ok(WebPushSubscription {
            id: subscription_id,
            endpoint: row.endpoint,
            created_at: now,
            last_seen_at: now,
        })
    }

    /// Removes `actor`'s Web Push subscription at `endpoint`, if they own it.
    /// Returns whether a subscription was removed.
    /// # Errors
    /// Denies callers without an enabled Organization Membership, or returns
    /// persistence failures.
    pub async fn remove_web_push_subscription(
        &self,
        actor: &AuthenticatedUser,
        endpoint: &str,
    ) -> Result<bool, Error> {
        let canonical =
            Url::parse(endpoint).map_or_else(|_error| endpoint.to_owned(), |url| url.to_string());
        let mut tx = self.database.begin().await?;
        self.organization
            .hold_member_in_transaction(&mut tx, actor.user_id())
            .await?;
        let removed = repository::delete_user_web_push_by_endpoint(
            &mut tx,
            actor.user_id().as_str(),
            &canonical,
        )
        .await?;
        tx.commit().await?;
        Ok(removed)
    }

    /// Sends one test notification to `actor`'s Web Push subscription at
    /// `endpoint`, outside the Required Actions queue, in the Declarative Web
    /// Push shape encrypted with `aes128gcm`.
    /// # Errors
    /// Refuses when Web Push is unavailable, the endpoint host is no longer
    /// allowed, `actor` does not own a subscription at `endpoint`, the stored
    /// secret cannot be opened, or the push service rejects/fails the send.
    pub async fn send_test_web_push(
        &self,
        actor: &AuthenticatedUser,
        endpoint: &str,
        now: UnixNanos,
    ) -> Result<(), Error> {
        let contact = self.config.contact_url().ok_or(Error::WebPushUnavailable)?;
        let parsed_endpoint = EndpointUrl::<PushEndpoint>::parse(endpoint, &self.config.push_hosts)
            .map_err(|error| {
                Error::InvalidPushEndpoint(PushEndpointRefusal::from_outbound(&error))
            })?;

        let mut tx = self.database.begin_read_snapshot().await?;
        self.organization
            .check_inspection_in_transaction(&mut tx, actor)
            .await?;
        let row = repository::find_user_web_push_by_endpoint(
            &mut tx,
            actor.user_id().as_str(),
            parsed_endpoint.as_url().as_str(),
        )
        .await?
        .ok_or(Error::SubscriptionNotFound)?;
        tx.commit().await?;

        let auth = self
            .vault
            .open_sealed(
                &subscription_auth_record(&row.subscription_id),
                &row.sealed_auth,
            )
            .map_err(|_error| Error::SubscriptionUnreadable)?;
        let keys = SubscriptionKeys::parse(&row.p256dh, &auth)
            .map_err(|_error| Error::CorruptData("stored push subscription keys are invalid"))?;

        let vapid = self.get_or_create_vapid_key(now).await?;
        let sender = PushSender::new(vapid, contact.clone())?;
        let payload = DeclarativeWebPushPayload::test()
            .to_json_bytes()
            .map_err(|_error| Error::CorruptData("test notification payload failed to encode"))?;
        let mut message = sender.message(&parsed_endpoint, &keys, &payload, TEST_PUSH_TTL, now)?;
        message.headers.insert(
            HeaderName::from_static("urgency"),
            HeaderValue::from_static("high"),
        );

        let response = self
            .transport
            .post(&parsed_endpoint, message.headers, message.body)
            .await?;
        if response.status.is_success() {
            return Ok(());
        }
        tracing::warn!(
            status = response.status.as_u16(),
            reason = response.reason.as_deref().unwrap_or(""),
            "test Web Push was rejected by the push service"
        );
        Err(Error::PushDeliveryRejected {
            status: response.status.as_u16(),
            reason: response.reason,
        })
    }

    async fn get_or_create_vapid_key(&self, now: UnixNanos) -> Result<VapidKey, Error> {
        let mut tx = self.database.begin_read_snapshot().await?;
        let existing = repository::read_vapid_key(&mut tx).await?;
        tx.commit().await?;

        if let Some(row) = existing {
            if let Ok(key) = self.open_vapid_row(&row) {
                return Ok(key);
            }
            tracing::warn!(
                "stored VAPID private key could not be decrypted; replacing with a new key"
            );
            return self.replace_unreadable_vapid_key(&row.key_id, now).await;
        }

        let (candidate, candidate_row) = self.generate_sealed_vapid_row(now)?;
        let mut tx = self.database.begin().await?;
        repository::insert_vapid_key_if_absent(&mut tx, &candidate_row).await?;
        let stored = repository::read_vapid_key(&mut tx)
            .await?
            .ok_or(Error::CorruptData("VAPID key row missing after insert"))?;
        tx.commit().await?;

        if stored.key_id == candidate_row.key_id {
            return Ok(candidate);
        }
        if let Ok(key) = self.open_vapid_row(&stored) {
            return Ok(key);
        }
        tracing::warn!("stored VAPID private key could not be decrypted; replacing with a new key");
        self.replace_unreadable_vapid_key(&stored.key_id, now).await
    }

    async fn replace_unreadable_vapid_key(
        &self,
        unreadable_key_id: &str,
        now: UnixNanos,
    ) -> Result<VapidKey, Error> {
        let (replacement, replacement_row) = self.generate_sealed_vapid_row(now)?;
        let mut tx = self.database.begin().await?;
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
        self.open_vapid_row(&current)
            .map_err(|()| Error::CorruptData("replaced VAPID key could not be opened"))
    }

    fn generate_sealed_vapid_row(&self, now: UnixNanos) -> Result<(VapidKey, VapidKeyRow), Error> {
        let key = VapidKey::generate()?;
        let key_id = Uuid::new_v4().to_string();
        let pkcs8 = key.to_pkcs8()?;
        let encoded = Zeroizing::new(STANDARD.encode(pkcs8.as_slice()));
        let sealed_private_key = self
            .vault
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

    fn open_vapid_row(&self, row: &VapidKeyRow) -> Result<VapidKey, ()> {
        let encoded = self
            .vault
            .open_sealed(&vapid_key_record(&row.key_id), &row.sealed_private_key)
            .map_err(|_error| ())?;
        let der = Zeroizing::new(STANDARD.decode(encoded.as_str()).map_err(|_error| ())?);
        let key = VapidKey::from_pkcs8(&der).map_err(|_error| ())?;
        if key.public_key() != row.public_key {
            return Err(());
        }
        Ok(key)
    }
}

fn vapid_key_record(key_id: &str) -> String {
    format!("notification-vapid-keys/{key_id}/private-key")
}

fn subscription_auth_record(subscription_id: &str) -> String {
    format!("notification-subscriptions/{subscription_id}/auth")
}

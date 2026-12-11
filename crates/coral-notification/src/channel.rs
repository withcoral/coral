//! Notification delivery channels (ADR 0048).
//!
//! The notification core decides who is told, when, with what summary, and when
//! a notification is cleared. Each channel only delivers for its own
//! Notification Subscriptions (`show` and `clear`).

use std::sync::Arc;
use std::time::Duration;

use coral_credentials::CredentialVault;
use coral_db::{Database, UnixNanos};
use coral_outbound::{EndpointUrl, PushEndpoint};
use coral_workspace::UserId;
use http::header::{HeaderName, HeaderValue};

use crate::error::PushEndpointRefusal;
use crate::payload::NotificationSummary;
use crate::repository::CHANNEL_WEB_PUSH;
use crate::vapid::{WebPushConfig, get_or_create_vapid_key, subscription_auth_record};
use crate::{Error, PushSender, PushTransport, SubscriptionKeys};

/// Web Push addressing and sealed key material for one browser subscription.
#[derive(Clone)]
pub struct WebPushSubscriptionTarget {
    /// Canonical push endpoint URL.
    pub endpoint: String,
    /// Base64url uncompressed P-256 public key (`p256dh`).
    pub p256dh: String,
    /// Sealed 16-byte authentication secret (`auth`).
    pub sealed_auth: String,
}

impl std::fmt::Debug for WebPushSubscriptionTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebPushSubscriptionTarget")
            .field("endpoint", &"<redacted>")
            .field("p256dh_len", &self.p256dh.len())
            .field("sealed_auth", &"<redacted>")
            .finish()
    }
}

/// Channel-specific delivery address for one Notification Subscription.
#[derive(Clone, Debug)]
pub enum SubscriptionAddress {
    /// Browser Web Push subscription address and keys.
    WebPush(WebPushSubscriptionTarget),
}

impl SubscriptionAddress {
    /// Channel kind matching `notification_subscriptions.channel`.
    #[must_use]
    pub const fn channel_kind(&self) -> &'static str {
        match self {
            Self::WebPush(_) => CHANNEL_WEB_PUSH,
        }
    }
}

/// One Notification Subscription handed to a [`NotificationChannel`].
#[derive(Clone, Debug)]
pub struct SubscriptionTarget {
    /// Stable Notification Subscription identifier.
    pub subscription_id: String,
    /// User who owns this Notification Subscription.
    pub user_id: UserId,
    /// Instant the Notification Subscription was turned on.
    pub created_at: UnixNanos,
    /// Channel kind and addressing for this subscription.
    pub address: SubscriptionAddress,
}

/// Delivers Required Action Notifications for one channel kind (e.g. Web Push).
#[async_trait::async_trait]
pub trait NotificationChannel: Send + Sync {
    /// Channel kind matching `notification_subscriptions.channel`.
    fn channel_kind(&self) -> &'static str;

    /// Shows `notification` on `subscription`. Returns `Ok(())` only when the
    /// channel accepted the delivery.
    async fn show(
        &self,
        subscription: &SubscriptionTarget,
        notification: &NotificationSummary,
        now: UnixNanos,
    ) -> Result<(), Error>;

    /// Clears a previously shown notification on `subscription`.
    async fn clear(
        &self,
        subscription: &SubscriptionTarget,
        notification_id: &str,
        now: UnixNanos,
    ) -> Result<(), Error>;
}

/// Delivers Required Action Notifications as Declarative Web Push messages
/// encrypted with RFC 8291 (`aes128gcm`) and signed with RFC 8292 (VAPID).
#[derive(Clone)]
pub struct WebPushChannel {
    database: Arc<Database>,
    vault: CredentialVault,
    config: WebPushConfig,
    transport: Arc<dyn PushTransport>,
}

impl WebPushChannel {
    /// Constructs a Web Push channel sharing Coral's database, vault, config,
    /// and outbound push transport.
    #[must_use]
    pub fn new(
        database: Arc<Database>,
        vault: CredentialVault,
        config: WebPushConfig,
        transport: Arc<dyn PushTransport>,
    ) -> Self {
        Self {
            database,
            vault,
            config,
            transport,
        }
    }

    /// Sends one plaintext Declarative Web Push payload to a stored Web Push
    /// subscription, re-checking push availability and the allowed push host
    /// policy at send time.
    pub(crate) async fn send_payload(
        &self,
        subscription_id: &str,
        target: &WebPushSubscriptionTarget,
        payload: &[u8],
        ttl: Duration,
        now: UnixNanos,
    ) -> Result<(), Error> {
        let contact = self.config.contact_url().ok_or(Error::WebPushUnavailable)?;
        // Coral checks the push host again at every send (ADR 0048).
        let parsed_endpoint =
            EndpointUrl::<PushEndpoint>::parse(&target.endpoint, &self.config.push_hosts).map_err(
                |error| Error::InvalidPushEndpoint(PushEndpointRefusal::from_outbound(&error)),
            )?;
        let auth = self
            .vault
            .open_sealed(
                &subscription_auth_record(subscription_id),
                &target.sealed_auth,
            )
            .map_err(|_error| Error::SubscriptionUnreadable)?;
        let keys = SubscriptionKeys::parse(&target.p256dh, &auth)
            .map_err(|_error| Error::CorruptData("stored push subscription keys are invalid"))?;

        let vapid = get_or_create_vapid_key(&self.database, &self.vault, now).await?;
        let sender = PushSender::new(vapid, contact.clone())?;
        let mut message = sender.message(&parsed_endpoint, &keys, payload, ttl, now)?;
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
            http.response.status_code = coral_telemetry::safe::number(response.status.as_u16()),
            "Web Push was rejected by the push service"
        );
        Err(Error::PushDeliveryRejected {
            status: response.status.as_u16(),
        })
    }
}

/// Computes the Web Push `TTL` from a Required Action's deadline and `now`.
/// A past deadline sends `TTL: 0`; a positive sub-second remainder rounds up to
/// 1 second so the push service does not drop an active notification at once.
#[must_use]
pub(crate) fn ttl_from_deadline(deadline: UnixNanos, now: UnixNanos) -> Duration {
    let remaining = deadline.saturating_duration_since(now);
    if remaining.is_zero() {
        return Duration::ZERO;
    }
    let secs = remaining.as_secs() + u64::from(remaining.subsec_nanos() > 0);
    Duration::from_secs(secs)
}

#[async_trait::async_trait]
impl NotificationChannel for WebPushChannel {
    fn channel_kind(&self) -> &'static str {
        CHANNEL_WEB_PUSH
    }

    async fn show(
        &self,
        subscription: &SubscriptionTarget,
        notification: &NotificationSummary,
        now: UnixNanos,
    ) -> Result<(), Error> {
        let SubscriptionAddress::WebPush(target) = &subscription.address;
        let payload = notification
            .declarative_web_push_json_bytes()
            .map_err(|_error| Error::CorruptData("notification payload failed to encode"))?;
        let ttl = ttl_from_deadline(notification.deadline, now);
        self.send_payload(&subscription.subscription_id, target, &payload, ttl, now)
            .await
    }

    async fn clear(
        &self,
        _subscription: &SubscriptionTarget,
        _notification_id: &str,
        _now: UnixNanos,
    ) -> Result<(), Error> {
        // Coral sends no push that clears or replaces a notification (ADR 0048).
        Ok(())
    }
}

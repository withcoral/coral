//! Required Action Notifications and Notification Subscriptions (ADR 0048).
//!
//! This crate owns Coral's VAPID key pair, User Notification Subscriptions,
//! and RFC 8291/8292 Web Push message encoding. `coral_outbound::PushClient`
//! delivers each encoded message.

mod error;
mod payload;
mod repository;
mod service;
mod transport;
mod web_push;

#[cfg(test)]
mod tests;

pub use error::{Error, PushEndpointRefusal};
pub use payload::{
    DeclarativeWebPushPayload, TEST_NOTIFICATION_BODY, TEST_NOTIFICATION_PATH,
    TEST_NOTIFICATION_TAG, TEST_NOTIFICATION_TITLE,
};
pub use service::{
    NotificationModule, WebPushConfig, WebPushSettings, WebPushSubscription,
    WebPushSubscriptionInput,
};
pub use transport::PushTransport;
pub use web_push::{PushMessage, PushSender, SubscriptionKeys, VapidKey, WebPushError};

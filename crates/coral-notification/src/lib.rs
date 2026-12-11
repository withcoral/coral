//! Required Action Notifications and Notification Subscriptions (ADR 0048).
//!
//! This crate owns Coral's VAPID key pair, User Notification Subscriptions,
//! Declarative Web Push payloads, and RFC 8291/8292 Web Push message encoding.
//! `coral_outbound::PushClient` delivers each encoded message.

mod error;
mod repository;
mod service;
mod web_push;

#[cfg(test)]
mod tests;

pub use error::{Error, PushEndpointRefusal};
pub use service::{
    NotificationModule, WebPushConfig, WebPushSettings, WebPushSubscription,
    WebPushSubscriptionInput,
};
pub use web_push::{PushMessage, PushSender, SubscriptionKeys, VapidKey, WebPushError};

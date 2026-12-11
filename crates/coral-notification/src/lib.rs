//! Required Action Notifications (ADR 0048).
//!
//! Today this crate holds the Web Push message: a payload encrypted for one
//! browser and signed with Coral's VAPID key. `coral_outbound::PushClient`
//! sends it.

mod web_push;

pub use web_push::{PushMessage, PushSender, SubscriptionKeys, VapidKey, WebPushError};

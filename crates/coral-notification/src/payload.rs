//! Declarative Web Push payload encoding (ADR 0048).

use serde::Serialize;

/// The Declarative Web Push marker defined by the specification (`web_push: 8030`).
const DECLARATIVE_WEB_PUSH_MARKER: u16 = 8030;

/// The Reef path opened when a User clicks a test notification.
pub const TEST_NOTIFICATION_PATH: &str = "/settings/notifications";

/// The title shown on a test notification.
pub const TEST_NOTIFICATION_TITLE: &str = "Test notification";

/// The body shown on a test notification.
pub const TEST_NOTIFICATION_BODY: &str = "Notifications are working in this browser.";

/// The tag carried on a test notification.
pub const TEST_NOTIFICATION_TAG: &str = "coral-test";

/// One Declarative Web Push notification payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DeclarativeWebPushPayload<'a> {
    web_push: u16,
    notification: DeclarativeNotification<'a>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct DeclarativeNotification<'a> {
    title: &'a str,
    body: &'a str,
    navigate: &'a str,
    tag: &'a str,
}

impl<'a> DeclarativeWebPushPayload<'a> {
    /// Builds a Declarative Web Push payload for one notification.
    #[must_use]
    pub const fn new(title: &'a str, body: &'a str, navigate: &'a str, tag: &'a str) -> Self {
        Self {
            web_push: DECLARATIVE_WEB_PUSH_MARKER,
            notification: DeclarativeNotification {
                title,
                body,
                navigate,
                tag,
            },
        }
    }

    /// Builds the fixed payload for a test notification.
    #[must_use]
    pub const fn test() -> Self {
        Self::new(
            TEST_NOTIFICATION_TITLE,
            TEST_NOTIFICATION_BODY,
            TEST_NOTIFICATION_PATH,
            TEST_NOTIFICATION_TAG,
        )
    }

    /// Serializes the payload to UTF-8 JSON bytes.
    /// # Errors
    /// Returns a JSON serialization error (infallible for string fields).
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }
}

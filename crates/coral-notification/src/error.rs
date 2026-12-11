//! Errors returned by `coral-notification`.

use coral_outbound::OutboundUrlPolicyError;

use crate::WebPushError;

/// Why a notification operation failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Web Push is unavailable in this deployment (`[notifications] web_push = false`
    /// or `listeners.web.public_url` is unset or not `https:`).
    #[error("web push notifications are not available")]
    WebPushUnavailable,
    /// A browser supplied a push endpoint that is not `https:` or names a host
    /// outside the allowed push hosts.
    #[error("push endpoint is not allowed: {0}")]
    InvalidPushEndpoint(PushEndpointRefusal),
    /// A browser supplied invalid `p256dh` or `auth` subscription keys.
    #[error("push subscription keys are invalid")]
    InvalidSubscriptionKeys,
    /// Signing or encrypting the Web Push message failed.
    #[error("web push encoding failed: {0}")]
    WebPush(#[from] WebPushError),
    /// Encrypting or sealing notification material failed.
    #[error("credential cryptography failed")]
    Cryptography,
    /// Organization authority check failed.
    #[error(transparent)]
    Workspace(#[from] coral_workspace::Error),
    /// Persistence failed.
    #[error("notification storage failed: {0}")]
    Database(#[from] coral_db::Error),
    /// Stored notification rows are not what Coral writes.
    #[error("notification data is corrupt: {0}")]
    CorruptData(&'static str),
}

/// Why Coral refused a browser-supplied push endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PushEndpointRefusal {
    /// The value is not a valid URL, lacks a host, or carries credentials/fragment.
    #[error("endpoint must be a valid https URL without credentials or a fragment")]
    InvalidUrl,
    /// The URL scheme is not `https:`.
    #[error("endpoint must use https")]
    HttpsRequired,
    /// The host is neither a built-in vendor push host nor an operator-configured push host.
    #[error("push host is not allowed")]
    HostNotAllowed,
}

impl PushEndpointRefusal {
    /// Stable refusal code for clients and logs.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::InvalidUrl => "PUSH_ENDPOINT_INVALID",
            Self::HttpsRequired => "PUSH_ENDPOINT_HTTPS_REQUIRED",
            Self::HostNotAllowed => "PUSH_HOST_NOT_ALLOWED",
        }
    }

    pub(crate) fn from_outbound(error: &OutboundUrlPolicyError) -> Self {
        match error {
            OutboundUrlPolicyError::PushEndpointTransport => Self::HttpsRequired,
            OutboundUrlPolicyError::PushHostNotAllowed => Self::HostNotAllowed,
            OutboundUrlPolicyError::InvalidUrl(_)
            | OutboundUrlPolicyError::MissingHost
            | OutboundUrlPolicyError::ConfiguredEndpointTransport
            | OutboundUrlPolicyError::DiscoveredEndpointTransport
            | OutboundUrlPolicyError::PublicMetadataTransport
            | OutboundUrlPolicyError::ClientMetadataTransport
            | OutboundUrlPolicyError::ResourceIdentifierTransport
            | OutboundUrlPolicyError::BrowserRedirectTransport
            | OutboundUrlPolicyError::InvalidPushHost
            | OutboundUrlPolicyError::MetadataPathRequired
            | OutboundUrlPolicyError::CredentialsNotAllowed
            | OutboundUrlPolicyError::FragmentNotAllowed
            | OutboundUrlPolicyError::DotPathSegment
            | OutboundUrlPolicyError::EncodedPathSeparator
            | OutboundUrlPolicyError::NonPublicHost
            | OutboundUrlPolicyError::BodyRead(_)
            | OutboundUrlPolicyError::BodyTooLarge { .. } => Self::InvalidUrl,
        }
    }
}

impl Error {
    /// The database error behind this failure, if any.
    #[must_use]
    pub fn database_error(&self) -> Option<&coral_db::Error> {
        match self {
            Self::Database(error) => Some(error),
            Self::Workspace(error) => error.database_error(),
            Self::WebPushUnavailable
            | Self::InvalidPushEndpoint(_)
            | Self::InvalidSubscriptionKeys
            | Self::WebPush(_)
            | Self::Cryptography
            | Self::CorruptData(_) => None,
        }
    }

    /// Consumes this failure, returning the database error behind it if any.
    /// # Errors
    /// Returns `self` when the failure is not a database error.
    pub fn into_database_error(self) -> Result<coral_db::Error, Self> {
        match self {
            Self::Database(error) => Ok(error),
            Self::Workspace(error) => error.into_database_error().map_err(Self::Workspace),
            other @ (Self::WebPushUnavailable
            | Self::InvalidPushEndpoint(_)
            | Self::InvalidSubscriptionKeys
            | Self::WebPush(_)
            | Self::Cryptography
            | Self::CorruptData(_)) => Err(other),
        }
    }

    /// The Workspace refusal this error wraps, if any.
    #[must_use]
    pub fn workspace_refusal(&self) -> Option<coral_workspace::AuthorityRefusal> {
        match self {
            Self::Workspace(error) => error.refusal(),
            Self::WebPushUnavailable
            | Self::InvalidPushEndpoint(_)
            | Self::InvalidSubscriptionKeys
            | Self::WebPush(_)
            | Self::Cryptography
            | Self::Database(_)
            | Self::CorruptData(_) => None,
        }
    }
}

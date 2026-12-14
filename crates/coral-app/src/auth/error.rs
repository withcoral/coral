//! Errors surfaced by auth-support listener lifecycle and OAuth configuration.

use std::io;
use std::net::SocketAddr;

/// Failure preparing OAuth dependencies or starting/stopping auth-support.
///
/// Callers distinguish a listener failure ([`Self::Bind`]) from an invalid
/// configuration ([`Self::Config`]) by matching, rather than by inspecting
/// message text.
#[derive(Debug, thiserror::Error)]
pub enum AuthServerError {
    /// An `[auth]` field or cross-section relationship is invalid.
    ///
    /// The message names the offending section or setting and is safe to show
    /// an operator; it never contains secret values.
    #[error("{0}")]
    Config(String),
    /// The resolved session-token issuer disagrees with the settings it was
    /// resolved from.
    #[error("resolved session-token issuer does not match authorization-server settings")]
    SessionIssuerMismatch,
    /// The upstream OIDC provider client could not be constructed.
    ///
    /// Carries the client's own message rather than its type, which is crate
    /// internal.
    #[error("failed to initialize the OIDC provider client: {0}")]
    ProviderClient(String),
    /// The OAuth client metadata resolver could not be constructed.
    ///
    /// Distinct from [`Self::ProviderClient`] so a failure fetching client
    /// metadata documents does not point an operator at the upstream provider
    /// configuration. Carries the resolver's own message rather than its type,
    /// which is crate internal.
    #[error("failed to initialize the OAuth client metadata resolver: {0}")]
    ClientMetadataResolver(String),
    /// Checking whether the Organization already has an Owner failed.
    #[error("failed to check whether an Organization Owner exists")]
    OwnerCheck(#[source] coral_workspace::Error),
    /// Generating the in-memory first-owner claim value failed.
    #[error("failed to generate the first-owner claim value")]
    ClaimValue,
    /// The TCP listener could not bind.
    #[error("failed to bind auth-support listener to {address}")]
    Bind {
        /// Requested bind address.
        address: SocketAddr,
        /// Listener error.
        #[source]
        source: io::Error,
    },
    /// The bound listener's local address could not be read.
    #[error("failed to read auth-support listener address")]
    LocalAddr(#[source] io::Error),
    /// The HTTP server exited with an I/O error.
    #[error("auth-support listener failed")]
    Server(#[source] io::Error),
    /// The HTTP server task could not be joined.
    #[error("auth-support listener task failed")]
    Join(#[source] tokio::task::JoinError),
    /// Graceful shutdown exceeded its deadline and the task was aborted.
    #[error("auth-support listener shutdown timed out; task aborted")]
    ShutdownTimedOut,
}

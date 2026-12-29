use coral_auth::PrincipalAuthentication;
use coral_db::UnixNanos;
use coral_workspace::{AuthenticatedPrincipal, WorkspaceId};

use crate::McpEndpoint;

pub use coral_auth::AuthenticationError;

/// Public OAuth discovery information, derived only from configured URLs.
#[derive(Clone, Debug)]
pub struct OauthProtectedResource {
    /// Exact MCP resource and token audience.
    pub resource: String,
    /// Public authorization-server issuer.
    pub authorization_server: String,
    /// Public protected-resource metadata URL.
    pub metadata_url: String,
}

/// Authentication Adapter seam, invoked before every MCP transport request.
/// Implementations validate credentials, never client metadata or MCP sessions.
#[async_trait::async_trait]
pub trait WorkspaceAuthenticator: Send + Sync {
    /// Resolves the presented credential at `endpoint` and returns the
    /// Workspace the request acts in: the one a Workspace URL names, or the
    /// one the credential fixes at the Organization MCP Endpoint.
    ///
    /// The instant it returns is its one reading of the deployment's clock,
    /// the one the credential's expiry was checked against. It is the
    /// request's time: the Adapter reads no clock of its own.
    async fn authenticate(
        &self,
        endpoint: &McpEndpoint,
        bearer: Option<&str>,
    ) -> Result<(AuthenticatedPrincipal, WorkspaceId, UnixNanos), AuthenticationError>;
    /// Optional OAuth discovery. Unknown Workspaces reveal no resource existence.
    fn oauth_resource(&self, _endpoint: &McpEndpoint) -> Option<OauthProtectedResource> {
        None
    }
}

/// Auth-disabled local authentication: [`PrincipalAuthentication::local`] at an MCP endpoint.
pub(crate) struct LocalAuthentication(pub PrincipalAuthentication);
#[async_trait::async_trait]
impl WorkspaceAuthenticator for LocalAuthentication {
    async fn authenticate(
        &self,
        endpoint: &McpEndpoint,
        bearer: Option<&str>,
    ) -> Result<(AuthenticatedPrincipal, WorkspaceId, UnixNanos), AuthenticationError> {
        // Local mode verifies no User token, so no audience is read. An empty
        // audience matches no token if that ever changes.
        self.0
            .authenticate(endpoint.workspace_fixed_by(), bearer, "")
            .await
    }
}

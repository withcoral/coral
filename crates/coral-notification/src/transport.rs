//! Transport boundary for sending encoded Web Push messages.

use coral_outbound::{EndpointUrl, PushClient, PushEndpoint, PushError, PushResponse};
use http::HeaderMap;

/// Sends one encoded Web Push message to a validated push endpoint.
#[async_trait::async_trait]
pub trait PushTransport: Send + Sync {
    /// Delivers `body` with `headers` as one `POST` to `endpoint`.
    async fn post(
        &self,
        endpoint: &EndpointUrl<PushEndpoint>,
        headers: HeaderMap,
        body: Vec<u8>,
    ) -> Result<PushResponse, PushError>;
}

#[async_trait::async_trait]
impl PushTransport for PushClient {
    async fn post(
        &self,
        endpoint: &EndpointUrl<PushEndpoint>,
        headers: HeaderMap,
        body: Vec<u8>,
    ) -> Result<PushResponse, PushError> {
        Self::post(self, endpoint, headers, body).await
    }
}

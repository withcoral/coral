//! Bounded setup discovery: `server/discover` (falling back to `initialize`
//! for legacy servers) and every `tools/list` page, nothing else.
//! Raw tool definitions survive SDK decoding, and an authentication challenge is
//! returned as typed evidence instead of being collapsed into a request failure.

use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};

use rmcp::RoleClient;
use rmcp::model::{ClientConfig, PaginatedRequestParams, ProtocolVersion};
use rmcp::service::{
    ClientInitializeError, ClientLifecycleMode, ClientServiceExt as _, RunningService,
};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::common::client_side_sse::NeverRetry;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use serde_json::{Value, json};

use super::transport::{CaptureMethod, Captured, McpHttpClient};
use crate::McpDiscoveryError;

const DISCOVERY_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);
const MAX_DISCOVERY_PAGES: usize = 64;
const MAX_SCOPE_BYTES: usize = 256;
const MAX_RESOURCE_METADATA_BYTES: usize = 2048;

/// Safe facts parsed from one `WWW-Authenticate: Bearer` challenge.
///
/// Only the protected-resource metadata location and the requested scope set are
/// retained; realm, error, and error description never leave the Adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BearerChallenge {
    resource_metadata: Option<String>,
    scopes: Vec<String>,
}

impl BearerChallenge {
    /// Returns the advertised protected-resource metadata URL, if any.
    #[must_use]
    pub fn resource_metadata(&self) -> Option<&str> {
        self.resource_metadata.as_deref()
    }

    /// Returns the challenge's scope set in the order the server sent it.
    #[must_use]
    pub fn scopes(&self) -> &[String] {
        &self.scopes
    }

    pub(super) const fn new(resource_metadata: Option<String>, scopes: Vec<String>) -> Self {
        Self {
            resource_metadata,
            scopes,
        }
    }

    /// Parses the first Bearer challenge from one or more header values.
    pub(super) fn parse(headers: &[String]) -> Option<Self> {
        headers
            .iter()
            .flat_map(|value| split_challenges(value))
            .find_map(|(scheme, params)| {
                scheme
                    .eq_ignore_ascii_case("bearer")
                    .then(|| Self::from_params(&params))
            })
    }

    fn from_params(params: &[(String, String)]) -> Self {
        let resource_metadata = params
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("resource_metadata"))
            .map(|(_, value)| value.clone())
            .filter(|value| {
                value.len() <= MAX_RESOURCE_METADATA_BYTES && url::Url::parse(value).is_ok()
            });
        let scopes = params
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("scope"))
            .map_or_default(|(_, value)| {
                value
                    .split(' ')
                    .filter(|scope| !scope.is_empty())
                    .filter(|scope| scope.len() <= MAX_SCOPE_BYTES && is_scope_token(scope))
                    .map(str::to_owned)
                    .collect()
            });
        Self {
            resource_metadata,
            scopes,
        }
    }
}

fn is_scope_token(scope: &str) -> bool {
    scope
        .bytes()
        .all(|byte| byte == b'!' || (b'#'..=b'[').contains(&byte) || (b']'..=b'~').contains(&byte))
}

/// Splits one header value into `(scheme, params)` challenges per RFC 9110 §11.6.1.
fn split_challenges(value: &str) -> Vec<(String, Vec<(String, String)>)> {
    let mut challenges: Vec<(String, Vec<(String, String)>)> = Vec::new();
    let mut rest = skip_separators(value);
    while !rest.is_empty() {
        let (scheme, after_scheme) = take_token(rest);
        if scheme.is_empty() {
            // Skip an unparseable character rather than loop forever.
            rest = rest
                .char_indices()
                .nth(1)
                .and_then(|(index, _)| rest.get(index..))
                .unwrap_or("");
            continue;
        }
        if let Some(after_equals) = after_scheme.strip_prefix('=') {
            // A bare `name=value` outside a scheme belongs to the previous challenge.
            let (parsed, remaining) = parse_value(after_equals);
            if let Some((_, params)) = challenges.last_mut() {
                params.push((scheme.to_owned(), parsed));
            }
            rest = skip_separators(remaining);
            continue;
        }
        let mut params = Vec::new();
        rest = after_scheme.trim_start_matches([' ', '\t']);
        loop {
            rest = skip_separators(rest);
            let (name, after_name) = take_token(rest);
            let Some(after_equals) = after_name.strip_prefix('=') else {
                break;
            };
            if name.is_empty() {
                break;
            }
            let (parsed, remaining) = parse_value(after_equals);
            params.push((name.to_owned(), parsed));
            rest = remaining;
        }
        challenges.push((scheme.to_owned(), params));
        rest = skip_separators(rest);
    }
    challenges
}

fn skip_separators(input: &str) -> &str {
    input.trim_start_matches([' ', '\t', ','])
}

fn take_token(input: &str) -> (&str, &str) {
    let end = input
        .find(|character: char| !is_token_character(character))
        .unwrap_or(input.len());
    input.split_at_checked(end).unwrap_or((input, ""))
}

fn parse_value(input: &str) -> (String, &str) {
    if let Some(quoted) = input.strip_prefix('"') {
        let mut value = String::new();
        let mut characters = quoted.char_indices();
        while let Some((index, character)) = characters.next() {
            match character {
                '\\' => {
                    if let Some((_, escaped)) = characters.next() {
                        value.push(escaped);
                    }
                }
                '"' => {
                    return (value, quoted.get(index.saturating_add(1)..).unwrap_or(""));
                }
                other => value.push(other),
            }
        }
        (value, "")
    } else {
        let (token, remaining) = take_token(input);
        (token.to_owned(), remaining)
    }
}

fn is_token_character(character: char) -> bool {
    character.is_ascii_alphanumeric()
        || matches!(
            character,
            '!' | '#'
                | '$'
                | '%'
                | '&'
                | '\''
                | '*'
                | '+'
                | '-'
                | '.'
                | '^'
                | '_'
                | '`'
                | '|'
                | '~'
        )
}

/// Captures one exact bounded Streamable HTTP catalog for Provider Setup.
///
/// The credential, when supplied, is sent only to `url` and never embedded in the
/// snapshot. The caller supplies the secret-free credential contract to stamp.
///
/// # Errors
/// Returns [`McpDiscoveryError::Unauthorized`] when the server answers with an
/// authentication challenge, and deadline, request, protocol, size, or
/// malformed-discovery failures otherwise. Discovery never invokes a tool or
/// reads a resource.
pub async fn discover_mcp(
    policy: coral_outbound::DestinationPolicy,
    url: &str,
    credential: Option<&coral_credentials::Secret>,
    contract: &coral_catalog::ProviderCredentialContract,
    request_headers: &std::collections::BTreeMap<String, String>,
) -> Result<coral_catalog::McpDiscoverySnapshot, McpDiscoveryError> {
    tokio::time::timeout(
        DISCOVERY_DEADLINE,
        discover(policy, url, credential, contract, request_headers),
    )
    .await
    .map_err(|_deadline| McpDiscoveryError::Deadline)?
}

async fn discover(
    policy: coral_outbound::DestinationPolicy,
    url: &str,
    credential: Option<&coral_credentials::Secret>,
    contract: &coral_catalog::ProviderCredentialContract,
    request_headers: &std::collections::BTreeMap<String, String>,
) -> Result<coral_catalog::McpDiscoverySnapshot, McpDiscoveryError> {
    let limit = coral_catalog::MCP_DISCOVERY_SNAPSHOT_MAX_BYTES;
    let captured: Arc<Mutex<Option<Captured>>> = Arc::new(Mutex::new(None));
    let mut config = StreamableHttpClientTransportConfig::with_uri(url.to_owned())
        .reinit_on_expired_session(false)
        .max_sse_event_size(limit);
    config.retry_config = Arc::new(NeverRetry::default());
    config.auth_header = credential.map(|secret| secret.expose().to_owned());
    let transport = StreamableHttpClientTransport::with_client(
        McpHttpClient {
            request_headers: request_headers.clone(),
            client: crate::http_client(policy)?,
            limit,
            result: captured.clone(),
            // Discovery is not a Provider Tool dispatch: it sends no trace
            // context or attribution headers, and its bytes are no upstream
            // exchange.
            span: tracing::Span::none(),
            bytes: None,
            attribution: None,
            modern: false,
        },
        config,
    );
    let info = ClientConfig::default();
    let lifecycle = discovery_lifecycle()?;
    let mut client = match info.serve_with_lifecycle(transport, lifecycle).await {
        Ok(client) => client,
        Err(ClientInitializeError::NoCompatibleProtocolVersion { .. }) => {
            return Err(McpDiscoveryError::UnsupportedProtocol);
        }
        Err(ClientInitializeError::LegacyFallbackFailed { fallback, .. })
            if matches!(
                fallback.as_ref(),
                ClientInitializeError::NoCompatibleProtocolVersion { .. }
            ) =>
        {
            return Err(McpDiscoveryError::UnsupportedProtocol);
        }
        Err(_initialization) => return Err(failure(&captured)),
    };
    let result = async {
        let negotiated = client
            .peer_info()
            .map(|info| info.protocol_version.as_str().to_owned())
            .ok_or(McpDiscoveryError::UnsupportedProtocol)?;
        if !coral_catalog::MCP_PROTOCOL_VERSIONS.contains(&negotiated.as_str()) {
            return Err(McpDiscoveryError::UnsupportedProtocol);
        }
        let (handshake, initialization) = take(&captured)?;
        let negotiated_is_modern = coral_catalog::is_modern_mcp_protocol_version(&negotiated);
        if negotiated_is_modern != (handshake == CaptureMethod::Discover) {
            return Err(McpDiscoveryError::UnsupportedProtocol);
        }
        let mut tools = Vec::new();
        if initialization.pointer("/capabilities/tools").is_some() {
            visit_tool_pages(&client, &captured, |page| {
                tools.extend(page);
                ControlFlow::Continue(())
            })
            .await?;
        }
        snapshot(initialization, &negotiated, tools, url, contract)
    }
    .await;
    let _closed = client.close().await;
    result
}

/// Probes `server/discover` for modern MCP versions, newest first, and falls
/// back to legacy `initialize` at the newest pre-2026-07-28 version Coral
/// speaks.
fn discovery_lifecycle() -> Result<ClientLifecycleMode, McpDiscoveryError> {
    let mut preferred_versions = Vec::new();
    let mut legacy_version = None;
    for version in coral_catalog::MCP_PROTOCOL_VERSIONS.iter().rev() {
        let parsed: ProtocolVersion = serde_json::from_value(json!(version))
            .map_err(|_invalid_version| McpDiscoveryError::Internal)?;
        if coral_catalog::is_modern_mcp_protocol_version(version) {
            preferred_versions.push(parsed);
        } else {
            legacy_version.get_or_insert(parsed);
        }
    }
    Ok(ClientLifecycleMode::Auto {
        preferred_versions,
        legacy_version,
    })
}

fn failure(slot: &Mutex<Option<Captured>>) -> McpDiscoveryError {
    // A poisoned lock is broken Adapter state, as `take` reports it.
    let Ok(mut slot) = slot.lock() else {
        return McpDiscoveryError::Internal;
    };
    match slot.take() {
        Some(captured) => answer(captured).err().unwrap_or(McpDiscoveryError::Request),
        None => McpDiscoveryError::Request,
    }
}

/// What discovery reads from the capture.
fn answer(captured: Captured) -> Result<(CaptureMethod, Value), McpDiscoveryError> {
    match captured {
        Captured::Result(method, value) => Ok((method, value)),
        Captured::DestinationRejected => Err(McpDiscoveryError::DestinationRejected),
        Captured::InputTooLarge => Err(McpDiscoveryError::RequestTooLarge),
        Captured::ResultTooLarge => Err(McpDiscoveryError::SnapshotTooLarge),
        Captured::Unauthorized(challenge) => Err(McpDiscoveryError::Unauthorized(challenge)),
        Captured::AuthenticationUnsupported => Err(McpDiscoveryError::AuthenticationUnsupported),
        Captured::MalformedResult => Err(McpDiscoveryError::MalformedResult),
        Captured::ProtocolChanged => Err(McpDiscoveryError::UnsupportedProtocol),
        // The transport captures a JSON-RPC error only for a tool call or a
        // resource read, and discovery sends neither.
        Captured::Rejected(_) => Err(McpDiscoveryError::Request),
    }
}

/// Walks every `tools/list` page in order and hands each page's tools to
/// `visit`, which can end the walk early.
pub(super) async fn visit_tool_pages(
    client: &RunningService<RoleClient, ClientConfig>,
    captured: &Mutex<Option<Captured>>,
    mut visit: impl FnMut(Vec<Value>) -> ControlFlow<()>,
) -> Result<(), McpDiscoveryError> {
    let mut cursor: Option<String> = None;
    let mut seen = std::collections::HashSet::new();
    loop {
        let params = cursor.take().map(|cursor| {
            let mut params = PaginatedRequestParams::default();
            params.cursor = Some(cursor);
            params
        });
        if client.list_tools(params).await.is_err() {
            return Err(failure(captured));
        }
        let (_method, page) = take(captured)?;
        let tools = page
            .get("tools")
            .and_then(Value::as_array)
            .ok_or(McpDiscoveryError::MalformedResult)?
            .clone();
        if visit(tools).is_break() {
            return Ok(());
        }
        if seen.len() >= MAX_DISCOVERY_PAGES {
            return Err(McpDiscoveryError::SnapshotTooLarge);
        }
        cursor = match page.get("nextCursor") {
            None => None,
            Some(Value::String(next)) if !next.is_empty() && seen.insert(next.clone()) => {
                Some(next.clone())
            }
            Some(_) => return Err(McpDiscoveryError::MalformedResult),
        };
        if cursor.is_none() {
            return Ok(());
        }
    }
}

fn snapshot(
    mut initialization: Value,
    protocol_version: &str,
    tools: Vec<Value>,
    url: &str,
    contract: &coral_catalog::ProviderCredentialContract,
) -> Result<coral_catalog::McpDiscoverySnapshot, McpDiscoveryError> {
    let root = initialization
        .as_object_mut()
        .ok_or(McpDiscoveryError::MalformedResult)?;
    root.insert(
        "protocolVersion".into(),
        Value::String(protocol_version.to_owned()),
    );
    root.insert(
        "server".into(),
        json!({"url": url, "transport": "streamable_http"}),
    );
    root.insert("tools".into(), Value::Array(tools));
    root.insert(
        "credentialContract".into(),
        serde_json::to_value(contract).map_err(McpDiscoveryError::EncodeJson)?,
    );
    let text = serde_json::to_string(&initialization).map_err(McpDiscoveryError::EncodeJson)?;
    coral_catalog::McpDiscoverySnapshot::parse(&text)
        .map_err(|_invalid| McpDiscoveryError::SnapshotTooLarge)
}

fn take(slot: &Mutex<Option<Captured>>) -> Result<(CaptureMethod, Value), McpDiscoveryError> {
    let captured = slot
        .lock()
        .map_err(|_poisoned| McpDiscoveryError::Internal)?
        .take()
        .ok_or(McpDiscoveryError::MalformedResult)?;
    answer(captured)
}

#[cfg(test)]
mod tests {
    use super::BearerChallenge;

    #[test]
    fn parses_quoted_and_bare_parameters_across_several_challenges() {
        let parsed = BearerChallenge::parse(&[
            r#"Basic realm="x", Bearer realm="OAuth", resource_metadata="https://a.example/.well-known/oauth-protected-resource", scope="read write", error="invalid_token""#.to_owned(),
        ])
        .expect("bearer challenge");
        assert_eq!(
            parsed.resource_metadata(),
            Some("https://a.example/.well-known/oauth-protected-resource")
        );
        assert_eq!(parsed.scopes(), ["read", "write"]);
    }

    #[test]
    fn bare_scheme_and_missing_parameters_are_accepted() {
        let parsed = BearerChallenge::parse(&["bearer".to_owned()]).expect("bare bearer");
        assert_eq!(parsed.resource_metadata(), None);
        assert_eq!(parsed.scopes(), [] as [String; 0]);
        assert!(BearerChallenge::parse(&["Digest realm=\"x\"".to_owned()]).is_none());
    }

    #[test]
    fn invalid_metadata_urls_and_scope_tokens_are_dropped() {
        let parsed = BearerChallenge::parse(&[
            "Bearer resource_metadata=\"not a url\", scope=\"ok bad\\\"quote ok2\"".to_owned(),
        ])
        .expect("bearer");
        assert_eq!(parsed.resource_metadata(), None);
        assert_eq!(parsed.scopes(), ["ok", "ok2"]);
    }
}

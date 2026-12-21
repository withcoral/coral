//! Bounded raw result capture before SDK decoding. SDK content models narrow
//! numbers (annotation priority is f32) and discard extension fields. They may
//! validate protocol envelopes, but must not become our result authority.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use futures_util::{StreamExt as _, stream};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use rmcp::model::{
    CallToolResult, ClientJsonRpcMessage, ClientRequest, CreateTaskResult, ErrorData,
    InputRequiredResult, ReadResourceResult, ServerJsonRpcMessage,
};
use rmcp::transport::common::client_side_sse::BoxedSseResponse;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
};
use serde_json::Value;

use crate::SendError;
use crate::exchange::ExchangeBytes;

type TransportError = StreamableHttpError<SendError>;

pub(super) enum Captured {
    Result(Value),
    Rejected(McpRejection),
    InputTooLarge,
    DestinationRejected,
    ResultTooLarge,
    Unauthorized(Option<super::BearerChallenge>),
    AuthenticationUnsupported,
}

impl Captured {
    /// What a Tool dispatch reads from the capture.
    pub(super) fn into_result(self) -> Result<Value, SendError> {
        match self {
            Self::Result(value) => Ok(value),
            Self::Rejected(rejection) => Err(SendError::McpRejected(rejection)),
            Self::DestinationRejected => Err(SendError::DestinationRejected),
            Self::InputTooLarge => Err(SendError::InputTooLarge),
            Self::ResultTooLarge => Err(SendError::ResultTooLarge),
            Self::Unauthorized(challenge) => Err(SendError::McpUnauthorized(challenge)),
            Self::AuthenticationUnsupported => Err(SendError::McpAuthenticationUnsupported),
        }
    }
}

/// The JSON-RPC error an MCP peer returned for a tool call or a resource
/// read. Only the standard code is typed; the peer's message and data never
/// leave the Adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpRejection {
    /// JSON-RPC `-32602`: the peer refused the request parameters. For a tool
    /// the peer still lists, that is an unknown or malformed argument.
    InvalidParams,
    /// JSON-RPC `-32602` for a tool the peer no longer lists. MCP answers an
    /// unknown tool and invalid arguments with one code, so the Adapter reads
    /// the listing before it blames the arguments.
    UnknownTool,
    /// Any other JSON-RPC error code.
    Other(i64),
}

impl McpRejection {
    const INVALID_PARAMS: i64 = -32602;

    const fn from_code(code: i64) -> Self {
        if code == Self::INVALID_PARAMS {
            Self::InvalidParams
        } else {
            Self::Other(code)
        }
    }
}

impl std::fmt::Display for McpRejection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidParams => write!(formatter, "invalid params ({})", Self::INVALID_PARAMS),
            Self::UnknownTool => write!(formatter, "unlisted tool ({})", Self::INVALID_PARAMS),
            Self::Other(code) => write!(formatter, "JSON-RPC error {code}"),
        }
    }
}

#[derive(Clone)]
pub(super) struct McpHttpClient {
    pub(super) request_headers: std::collections::BTreeMap<String, String>,
    pub(super) client: coral_outbound::Client,
    pub(super) limit: usize,
    pub(super) result: Arc<Mutex<Option<Captured>>>,
    /// The dispatch's client span, whose trace context every request of its
    /// session carries.
    pub(super) span: tracing::Span,
    /// The dispatch the session's request and response bodies add to;
    /// `None` for a session that is no Provider Tool dispatch.
    pub(super) bytes: Option<Arc<ExchangeBytes>>,
    /// Run and Invocation attribution sent on every HTTP request of a Tool
    /// Invocation session when enabled; `None` for discovery or when disabled.
    pub(super) attribution: Option<crate::DispatchAttribution>,
}

impl StreamableHttpClient for McpHttpClient {
    // Coral does not read this error back from the SDK. A session reads why
    // it failed from the capture, so discovery shares the type without
    // returning it.
    type Error = SendError;

    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<StreamableHttpPostResponse, TransportError> {
        let request_json = serde_json::to_value(&message)?;
        let request_bytes = serde_json::to_vec(&request_json)?.len();
        if request_bytes > self.limit {
            *self
                .result
                .lock()
                .map_err(|_error| TransportError::Client(SendError::Internal))? =
                Some(Captured::InputTooLarge);
            return Err(TransportError::Client(SendError::InputTooLarge));
        }
        let capture_request = result_request(&request_json);
        if let Some(bytes) = &self.bytes {
            bytes.sent(request_bytes);
        }
        let mut request = self
            .client
            .post(uri.as_ref())
            .map_err(|error| self.capture_destination(error.into()))?
            .header("accept", "application/json, text/event-stream");
        for (name, value) in &self.request_headers {
            request = request.header(name, value);
        }
        for (name, value) in custom_headers {
            request = request.header(name, value);
        }
        if let Some(session_id) = &session_id {
            request = request.header("mcp-session-id", session_id.as_ref());
        }
        if let Some(token) = auth_header {
            request = request.bearer_auth(token);
        }
        let request = crate::prepare_outbound_request(
            request.json(&message),
            &self.span,
            self.attribution.as_ref(),
        )
        .map_err(TransportError::Client)?;
        let response = request
            .send()
            .await
            .map_err(|error| self.capture_destination(SendError::send(error)))?;
        self.handle_post_response(&message, session_id.is_some(), capture_request, response)
            .await
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(), TransportError> {
        let mut request = self
            .client
            .delete(uri.as_ref())
            .map_err(|error| self.capture_destination(error.into()))?
            .header("mcp-session-id", session_id.as_ref());
        for (name, value) in &self.request_headers {
            request = request.header(name, value);
        }
        for (name, value) in custom_headers {
            request = request.header(name, value);
        }
        if let Some(token) = auth_header {
            request = request.bearer_auth(token);
        }
        crate::prepare_outbound_request(request, &self.span, self.attribution.as_ref())
            .map_err(TransportError::Client)?
            .send()
            .await
            .map_err(|error| self.capture_destination(SendError::send(error)))?;
        Ok(())
    }

    fn get_stream(
        &self,
        _uri: Arc<str>,
        _session_id: Option<Arc<str>>,
        _last_event_id: Option<String>,
        _auth_header: Option<String>,
        _custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> impl Future<Output = Result<BoxedSseResponse, TransportError>> + Send {
        // Only request-associated SSE is needed. No unsolicited stream or replay.
        std::future::ready(Err(TransportError::ServerDoesNotSupportSse))
    }
}

impl McpHttpClient {
    async fn handle_post_response(
        &self,
        message: &ClientJsonRpcMessage,
        had_session: bool,
        capture_request: Option<CaptureRequest>,
        mut response: reqwest::Response,
    ) -> Result<StreamableHttpPostResponse, TransportError> {
        if response.status() == reqwest::StatusCode::ACCEPTED
            || response.status() == reqwest::StatusCode::NO_CONTENT
        {
            return Ok(StreamableHttpPostResponse::Accepted);
        }
        if response.status() == reqwest::StatusCode::NOT_FOUND && had_session {
            return Err(TransportError::SessionExpired);
        }
        if matches!(
            response.status(),
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
        ) {
            return Err(self.capture_authentication(response.headers()));
        }
        if !had_session
            && response.status().is_client_error()
            && let Some(fallback) = discover_client_error_response(
                message,
                response.status(),
                &mut response,
                self.limit,
            )
            .await
        {
            return Ok(fallback);
        }
        if !response.status().is_success() {
            return Err(TransportError::Client(SendError::McpRequest));
        }
        let session_id = response
            .headers()
            .get("mcp-session-id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let media_type = response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .map(crate::media_type_essence);
        match media_type.as_deref() {
            Some("application/json") => {
                let body = crate::read_bounded_body(&mut response, self.limit, true)
                    .await
                    .map_err(|error| {
                        if matches!(error, SendError::ResultTooLarge)
                            && let Ok(mut slot) = self.result.lock()
                        {
                            *slot = Some(Captured::ResultTooLarge);
                        }
                        TransportError::Client(error)
                    })?;
                if let Some(bytes) = &self.bytes {
                    bytes.received(body.len());
                }
                let mut value = serde_json::from_slice(&body)?;
                capture(&self.result, capture_request.as_ref(), &mut value)
                    .map_err(TransportError::Client)?;
                Ok(StreamableHttpPostResponse::Json(
                    serde_json::from_value(value)?,
                    session_id,
                ))
            }
            Some("text/event-stream") => Ok(StreamableHttpPostResponse::Sse(
                self.bounded_sse(response, capture_request),
                session_id,
            )),
            _ => Err(TransportError::Client(SendError::MalformedResult)),
        }
    }

    fn capture_authentication(&self, headers: &HeaderMap) -> TransportError {
        // The challenge is typed setup evidence; the body and realm are dropped.
        let challenges: Vec<String> = headers
            .get_all("www-authenticate")
            .iter()
            .filter_map(|value| value.to_str().ok())
            .map(str::to_owned)
            .collect();
        if let Ok(mut slot) = self.result.lock() {
            let challenge = super::BearerChallenge::parse(&challenges);
            *slot = Some(
                if challenge.is_none() && headers.contains_key("www-authenticate") {
                    Captured::AuthenticationUnsupported
                } else {
                    Captured::Unauthorized(challenge)
                },
            );
        }
        TransportError::Client(SendError::McpRequest)
    }

    fn capture_destination(&self, error: SendError) -> TransportError {
        if matches!(error, SendError::DestinationRejected)
            && let Ok(mut slot) = self.result.lock()
        {
            *slot = Some(Captured::DestinationRejected);
        }
        TransportError::Client(error)
    }

    fn bounded_sse(
        &self,
        response: reqwest::Response,
        capture_request: Option<CaptureRequest>,
    ) -> BoxedSseResponse {
        // Bound bytes before parsing, including peers that never finish an event.
        let bytes = stream::try_unfold(
            (
                response,
                self.limit,
                self.result.clone(),
                self.bytes.clone(),
            ),
            |(mut response, remaining, result, bytes)| async move {
                let Some(chunk) = response.chunk().await.map_err(SendError::Body)? else {
                    return Ok::<_, SendError>(None);
                };
                let remaining = remaining.checked_sub(chunk.len()).ok_or_else(|| {
                    if let Ok(mut slot) = result.lock() {
                        *slot = Some(Captured::ResultTooLarge);
                    }
                    SendError::ResultTooLarge
                })?;
                if let Some(bytes) = &bytes {
                    bytes.received(chunk.len());
                }
                Ok(Some((chunk, (response, remaining, result, bytes))))
            },
        );
        let result = self.result.clone();
        sse_stream::SseStream::from_bytes_stream(bytes)
            .map(move |event| {
                let mut event = event?;
                if let Some(data) = &event.data
                    && !data.trim().is_empty()
                {
                    let mut value = serde_json::from_str(data)
                        .map_err(|error| sse_stream::Error::Body(Box::new(error)))?;
                    capture(&result, capture_request.as_ref(), &mut value)
                        .map_err(|error| sse_stream::Error::Body(Box::new(error)))?;
                    event.data = Some(
                        serde_json::to_string(&value)
                            .map_err(|error| sse_stream::Error::Body(Box::new(error)))?,
                    );
                }
                Ok(event)
            })
            .boxed()
    }
}

struct CaptureRequest {
    method: String,
    id: Value,
    modern: bool,
}

fn result_request(request: &Value) -> Option<CaptureRequest> {
    let method = request.get("method")?.as_str()?;
    if !matches!(
        method,
        "tools/call" | "resources/read" | "initialize" | "server/discover" | "tools/list"
    ) {
        return None;
    }
    let modern = request
        .get("params")
        .and_then(|params| params.get("_meta"))
        .and_then(|meta| meta.get("io.modelcontextprotocol/protocolVersion"))
        .and_then(Value::as_str)
        .is_some_and(coral_catalog::is_modern_mcp_protocol_version);
    Some(CaptureRequest {
        method: method.to_string(),
        id: request.get("id")?.clone(),
        modern,
    })
}

/// Converts a sessionless 4xx rejection of `server/discover` into a correlated
/// JSON-RPC error so `rmcp`'s lifecycle can classify legacy peers vs. modern
/// protocol rejections, matching `rmcp`'s own HTTP client.
async fn discover_client_error_response(
    message: &ClientJsonRpcMessage,
    status: reqwest::StatusCode,
    response: &mut reqwest::Response,
    limit: usize,
) -> Option<StreamableHttpPostResponse> {
    const MAX_DISCOVER_ERROR_BYTES: usize = 64 * 1024;
    let ClientJsonRpcMessage::Request(request) = message else {
        return None;
    };
    if !matches!(request.request, ClientRequest::DiscoverRequest(_)) {
        return None;
    }
    let body = crate::read_bounded_body(response, limit.min(MAX_DISCOVER_ERROR_BYTES), false)
        .await
        .unwrap_or_default();
    let error = match serde_json::from_slice::<ServerJsonRpcMessage>(&body) {
        Ok(ServerJsonRpcMessage::Error(error)) => error.error,
        _ => {
            ErrorData::invalid_request(format!("server/discover rejected with HTTP {status}"), None)
        }
    };
    Some(StreamableHttpPostResponse::Json(
        ServerJsonRpcMessage::error(error, Some(request.id.clone())),
        None,
    ))
}

fn capture(
    slot: &Mutex<Option<Captured>>,
    request: Option<&CaptureRequest>,
    message: &mut Value,
) -> Result<(), SendError> {
    let Some(request) = request else {
        return Ok(());
    };
    if message.get("id") != Some(&request.id) {
        return Ok(());
    }
    if message.get("result").is_none() {
        return capture_rejection(slot, &request.method, message);
    }
    if message.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Err(SendError::MalformedResult);
    }
    let result = message
        .get_mut("result")
        .ok_or(SendError::MalformedResult)?;
    *slot.lock().map_err(|_poisoned| SendError::Internal)? = Some(Captured::Result(result.clone()));
    // Decode by the outstanding method. Otherwise the SDK's untagged
    // ServerResult can mistake a tool extension named `tools` for discovery.
    // Only the internal SDK envelope is narrowed; Programs get the raw copy.
    // On 2025 protocols, 2026-07-28 fields such as `resultType` and `ttlMs`
    // remain uninterpreted provider extensions; on 2026-07-28, `resultType`
    // distinguishes complete outcomes from `input_required` and `task`.
    *result = match request.method.as_str() {
        "tools/call" => decode_tool_result(result, request.modern),
        "resources/read" => decode_resource_result(result, request.modern),
        // Discovery keeps the raw result; the SDK decodes its own copy.
        "initialize" | "server/discover" | "tools/list" => Ok(result.clone()),
        // `result_request` captures no other method.
        _ => return Err(SendError::Internal),
    }
    .map_err(|_invalid_result| SendError::MalformedResult)?;
    Ok(())
}

fn decode_input_required(result: &Value) -> Result<Value, serde_json::Error> {
    serde_json::from_value::<InputRequiredResult>(protocol_fields(
        result,
        &["resultType", "inputRequests", "requestState", "_meta"],
    ))
    .and_then(serde_json::to_value)
}

fn decode_tool_result(result: &Value, modern: bool) -> Result<Value, serde_json::Error> {
    if modern {
        match result.get("resultType").and_then(Value::as_str) {
            Some("input_required") => return decode_input_required(result),
            Some("task") => {
                return serde_json::from_value::<CreateTaskResult>(result.clone())
                    .and_then(serde_json::to_value);
            }
            _ => {}
        }
    }
    let fields: &[&str] = if modern {
        &[
            "resultType",
            "content",
            "structuredContent",
            "isError",
            "_meta",
        ]
    } else {
        &["content", "structuredContent", "isError", "_meta"]
    };
    serde_json::from_value::<CallToolResult>(protocol_fields(result, fields))
        .and_then(serde_json::to_value)
}

fn decode_resource_result(result: &Value, modern: bool) -> Result<Value, serde_json::Error> {
    if modern {
        match result.get("resultType").and_then(Value::as_str) {
            Some("input_required") => return decode_input_required(result),
            Some("task") => {
                if let Ok(task) = serde_json::from_value::<CreateTaskResult>(result.clone()) {
                    return serde_json::to_value(task);
                }
            }
            _ => {}
        }
    }
    let fields: &[&str] = if modern {
        &["resultType", "ttlMs", "cacheScope", "contents", "_meta"]
    } else {
        &["contents", "_meta"]
    };
    serde_json::from_value::<ReadResourceResult>(protocol_fields(result, fields))
        .and_then(serde_json::to_value)
}

/// A JSON-RPC error is the peer's complete answer to the request, not
/// a missing result. A refused `initialize` is still no session at all.
fn capture_rejection(
    slot: &Mutex<Option<Captured>>,
    method: &str,
    message: &Value,
) -> Result<(), SendError> {
    if !matches!(method, "tools/call" | "resources/read")
        || message.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
    {
        return Ok(());
    }
    // JSON-RPC requires both members; an envelope missing either is malformed,
    // not an answer, and stays a request failure.
    if let Some(error) = message.get("error")
        && error.get("message").and_then(Value::as_str).is_some()
        && let Some(code) = error.get("code").and_then(Value::as_i64)
    {
        *slot.lock().map_err(|_poisoned| SendError::Internal)? =
            Some(Captured::Rejected(McpRejection::from_code(code)));
    }
    Ok(())
}

fn protocol_fields(result: &Value, fields: &[&str]) -> Value {
    Value::Object(
        fields
            .iter()
            .filter_map(|name| {
                result
                    .get(*name)
                    .map(|value| ((*name).to_string(), value.clone()))
            })
            .collect(),
    )
}

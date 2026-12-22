//! Bounded raw result capture before SDK decoding. SDK content models narrow
//! numbers (annotation priority is f32) and discard extension fields. They may
//! validate protocol envelopes, but must not become our result authority.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use futures_util::{StreamExt as _, stream};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use rmcp::model::{
    CallToolResult, ClientJsonRpcMessage, ClientRequest, ErrorCode, ErrorData, ReadResourceResult,
    ServerJsonRpcMessage,
};
use rmcp::transport::common::client_side_sse::BoxedSseResponse;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
};
use serde_json::Value;

use crate::SendError;
use crate::exchange::ExchangeBytes;

type TransportError = StreamableHttpError<SendError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CaptureMethod {
    Initialize,
    Discover,
    ListTools,
    CallTool,
    ReadResource,
}

impl CaptureMethod {
    fn parse(method: &str) -> Option<Self> {
        match method {
            "initialize" => Some(Self::Initialize),
            "server/discover" => Some(Self::Discover),
            "tools/list" => Some(Self::ListTools),
            "tools/call" => Some(Self::CallTool),
            "resources/read" => Some(Self::ReadResource),
            _ => None,
        }
    }
}

pub(super) enum Captured {
    Result(CaptureMethod, Value),
    Rejected(McpRejection),
    MalformedResult,
    ProtocolChanged,
    InputTooLarge,
    DestinationRejected,
    ResultTooLarge,
    Unauthorized(Option<super::BearerChallenge>),
    AuthenticationUnsupported,
}

impl Captured {
    /// The typed [`SendError`] recorded in this capture, if it is a failure.
    pub(super) fn to_send_error(&self) -> Option<SendError> {
        match self {
            Self::Result(..) => None,
            Self::Rejected(rejection) => Some(SendError::McpRejected(*rejection)),
            Self::MalformedResult => Some(SendError::MalformedResult),
            Self::ProtocolChanged => Some(SendError::McpProtocolChanged),
            Self::DestinationRejected => Some(SendError::DestinationRejected),
            Self::InputTooLarge => Some(SendError::InputTooLarge),
            Self::ResultTooLarge => Some(SendError::ResultTooLarge),
            Self::Unauthorized(challenge) => Some(SendError::McpUnauthorized(challenge.clone())),
            Self::AuthenticationUnsupported => Some(SendError::McpAuthenticationUnsupported),
        }
    }

    /// What a Tool dispatch reads from the capture.
    pub(super) fn into_result(self) -> Result<Value, SendError> {
        match self {
            Self::Result(_, value) => Ok(value),
            other => Err(other.to_send_error().unwrap_or(SendError::McpRequest)),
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
    /// Whether this transport is pinned to a modern (`2026-07-28`) protocol
    /// where `resultType: "complete"` is required on tool and resource results.
    pub(super) modern: bool,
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
        request = self.apply_request_headers(request, custom_headers);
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
        request = self.apply_request_headers(request, custom_headers);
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
            && is_discover_error_status(response.status())
            && let Some(fallback) = self
                .discover_client_error_response(message, response.status(), &mut response)
                .await
        {
            return Ok(fallback);
        }
        if self.modern && response.status() == reqwest::StatusCode::BAD_REQUEST {
            return Err(self.bad_request_error(&mut response).await);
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
                capture(
                    &self.result,
                    capture_request.as_ref(),
                    self.modern,
                    &mut value,
                )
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
        let modern = self.modern;
        sse_stream::SseStream::from_bytes_stream(bytes)
            .map(move |event| {
                let mut event = event?;
                if let Some(data) = &event.data
                    && !data.trim().is_empty()
                {
                    let mut value = serde_json::from_str(data)
                        .map_err(|error| sse_stream::Error::Body(Box::new(error)))?;
                    capture(&result, capture_request.as_ref(), modern, &mut value)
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
    method: CaptureMethod,
    id: Value,
}

fn result_request(request: &Value) -> Option<CaptureRequest> {
    let method = CaptureMethod::parse(request.get("method")?.as_str()?)?;
    Some(CaptureRequest {
        method,
        id: request.get("id")?.clone(),
    })
}

const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;

/// HTTP 4xx statuses that a legacy peer or proxy can return when rejecting
/// `server/discover` (missing session, unknown method, or unsupported protocol
/// header). Excludes rate limiting (`429`), request timeout (`408`), and
/// unrelated client errors.
fn is_discover_error_status(status: reqwest::StatusCode) -> bool {
    matches!(
        status,
        reqwest::StatusCode::BAD_REQUEST
            | reqwest::StatusCode::NOT_FOUND
            | reqwest::StatusCode::METHOD_NOT_ALLOWED
            | reqwest::StatusCode::NOT_ACCEPTABLE
            | reqwest::StatusCode::UNSUPPORTED_MEDIA_TYPE
            | reqwest::StatusCode::UNPROCESSABLE_ENTITY
    )
}

fn is_sdk_owned_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "accept" | "mcp-session-id" | "mcp-protocol-version" | "mcp-method" | "mcp-name"
    )
}

impl McpHttpClient {
    fn apply_request_headers(
        &self,
        mut request: reqwest::RequestBuilder,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> reqwest::RequestBuilder {
        // SDK transport headers always win over persisted custom headers so
        // pre-existing configurations cannot duplicate `Mcp-Method`/`Mcp-Name`.
        for (name, value) in &self.request_headers {
            if !is_sdk_owned_header(name)
                && !custom_headers
                    .keys()
                    .any(|custom| custom.as_str().eq_ignore_ascii_case(name))
            {
                request = request.header(name, value);
            }
        }
        for (name, value) in custom_headers {
            request = request.header(name, value);
        }
        request
    }

    async fn read_error_body(&self, response: &mut reqwest::Response) -> Vec<u8> {
        let body = crate::read_bounded_body(response, self.limit.min(MAX_ERROR_BODY_BYTES), false)
            .await
            .unwrap_or_default();
        if let Some(bytes) = &self.bytes {
            bytes.received(body.len());
        }
        body
    }

    /// Converts a sessionless 4xx rejection of `server/discover` into a
    /// correlated JSON-RPC error so `rmcp`'s lifecycle can classify legacy
    /// peers vs. modern protocol rejections.
    async fn discover_client_error_response(
        &self,
        message: &ClientJsonRpcMessage,
        status: reqwest::StatusCode,
        response: &mut reqwest::Response,
    ) -> Option<StreamableHttpPostResponse> {
        let ClientJsonRpcMessage::Request(request) = message else {
            return None;
        };
        if !matches!(request.request, ClientRequest::DiscoverRequest(_)) {
            return None;
        }
        let body = self.read_error_body(response).await;
        let error = match serde_json::from_slice::<ServerJsonRpcMessage>(&body) {
            Ok(ServerJsonRpcMessage::Error(error)) => error.error,
            _ => ErrorData::invalid_request(
                format!("server/discover rejected with HTTP {status}"),
                None,
            ),
        };
        Some(StreamableHttpPostResponse::Json(
            ServerJsonRpcMessage::error(error, Some(request.id.clone())),
            None,
        ))
    }

    /// Inspects an HTTP 400 body on a non-discover request for an explicit
    /// `UNSUPPORTED_PROTOCOL_VERSION` (`-32022`) JSON-RPC error without
    /// replaying the call.
    async fn bad_request_error(&self, response: &mut reqwest::Response) -> TransportError {
        let body = self.read_error_body(response).await;
        if let Ok(ServerJsonRpcMessage::Error(error)) =
            serde_json::from_slice::<ServerJsonRpcMessage>(&body)
            && error.error.code == ErrorCode::UNSUPPORTED_PROTOCOL_VERSION
        {
            if let Ok(mut slot) = self.result.lock() {
                *slot = Some(Captured::ProtocolChanged);
            }
            return TransportError::Client(SendError::McpProtocolChanged);
        }
        TransportError::Client(SendError::McpRequest)
    }
}

fn capture(
    slot: &Mutex<Option<Captured>>,
    request: Option<&CaptureRequest>,
    modern: bool,
    message: &mut Value,
) -> Result<(), SendError> {
    let Some(request) = request else {
        return Ok(());
    };
    if message.get("id") != Some(&request.id) {
        return Ok(());
    }
    if message.get("result").is_none() {
        return capture_rejection(slot, request.method, modern, message);
    }
    if message.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Err(SendError::MalformedResult);
    }
    let result = message
        .get_mut("result")
        .ok_or(SendError::MalformedResult)?;
    match request.method {
        CaptureMethod::CallTool | CaptureMethod::ReadResource => {
            // On 2026-07-28, only `resultType: "complete"` is usable; `input_required`,
            // `task`, unknown, or missing `resultType` are all rejected consistently
            // as `MalformedResult`. On 2025 protocols, `resultType` stays an
            // uninterpreted provider extension.
            if modern && result.get("resultType").and_then(Value::as_str) != Some("complete") {
                *slot.lock().map_err(|_poisoned| SendError::Internal)? =
                    Some(Captured::MalformedResult);
                return Err(SendError::MalformedResult);
            }
            *slot.lock().map_err(|_poisoned| SendError::Internal)? =
                Some(Captured::Result(request.method, result.clone()));
            // Decode by the outstanding method. Otherwise the SDK's untagged
            // ServerResult can mistake a tool extension named `tools` for discovery.
            // Only the internal SDK envelope is narrowed; Programs get the raw copy.
            *result = match request.method {
                CaptureMethod::CallTool => decode_complete_tool_result(result, modern),
                CaptureMethod::ReadResource => decode_complete_resource_result(result, modern),
                _ => unreachable!(),
            }
            .map_err(|_invalid_result| SendError::MalformedResult)?;
            Ok(())
        }
        CaptureMethod::Initialize | CaptureMethod::Discover | CaptureMethod::ListTools => {
            // Discovery keeps the raw result; the SDK decodes its own copy.
            *slot.lock().map_err(|_poisoned| SendError::Internal)? =
                Some(Captured::Result(request.method, result.clone()));
            Ok(())
        }
    }
}

fn decode_complete_tool_result(result: &Value, modern: bool) -> Result<Value, serde_json::Error> {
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

fn decode_complete_resource_result(
    result: &Value,
    modern: bool,
) -> Result<Value, serde_json::Error> {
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
    method: CaptureMethod,
    modern: bool,
    message: &Value,
) -> Result<(), SendError> {
    if !matches!(
        method,
        CaptureMethod::CallTool | CaptureMethod::ReadResource | CaptureMethod::ListTools
    ) || message.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
    {
        return Ok(());
    }
    // JSON-RPC requires both members; an envelope missing either is malformed,
    // not an answer, and stays a request failure.
    if let Some(error) = message.get("error")
        && error.get("message").and_then(Value::as_str).is_some()
        && let Some(code) = error.get("code").and_then(Value::as_i64)
    {
        if modern && code == i64::from(ErrorCode::UNSUPPORTED_PROTOCOL_VERSION.0) {
            *slot.lock().map_err(|_poisoned| SendError::Internal)? =
                Some(Captured::ProtocolChanged);
        } else if matches!(
            method,
            CaptureMethod::CallTool | CaptureMethod::ReadResource
        ) {
            *slot.lock().map_err(|_poisoned| SendError::Internal)? =
                Some(Captured::Rejected(McpRejection::from_code(code)));
        }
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

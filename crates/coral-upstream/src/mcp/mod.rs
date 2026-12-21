//! One-use Streamable HTTP MCP invocation and bounded setup discovery, without
//! retries or Tasks.

mod authorization;
mod discovery;
mod resources;
mod transport;

pub use authorization::{
    AuthorizationDiscoveryError, AuthorizationRequirement, RegisteredClient,
    discover_authorization, register_client,
};
pub use discovery::{BearerChallenge, discover_mcp};
pub use resources::McpResources;
pub use transport::McpRejection;

use coral_catalog::AuthenticationConfiguration;
use coral_telemetry::safe;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};

use tracing::Instrument as _;

use coral_catalog::{
    ExecutionBinding, MaterializedTool, McpExecutionBinding, McpInvocationMethod, ToolAvailability,
};
use rmcp::RoleClient;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, ClientConfig, ErrorCode, ProgressToken,
    ProtocolVersion, ReadResourceRequestParams, ReadResourceResponse, RequestMetaObject,
};
use rmcp::service::{
    ClientInitializeError, ClientLifecycleMode, ClientServiceExt as _, RunningService,
};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::common::client_side_sse::NeverRetry;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use serde_json::{Value, json};

use crate::span_field::{self, Declared};
use crate::{
    AuthorizeError, ClientError, DispatchAttribution, McpDiscoveryError, PlanError, SendError,
};

/// The MCP protocol version resolved once during planning and reused for
/// sizing, lifecycle connection, and result capture.
#[derive(Clone, Debug)]
struct PinnedProtocol {
    version: ProtocolVersion,
    modern: bool,
}

impl PinnedProtocol {
    fn parse(version: &str) -> Result<Self, PlanError> {
        if !coral_catalog::MCP_PROTOCOL_VERSIONS.contains(&version) {
            return Err(PlanError::UnsupportedProtocol);
        }
        let parsed: ProtocolVersion = serde_json::from_value(json!(version))
            .map_err(|_invalid_version| PlanError::UnsupportedProtocol)?;
        Ok(Self {
            version: parsed,
            modern: coral_catalog::is_modern_mcp_protocol_version(version),
        })
    }

    const fn is_modern(&self) -> bool {
        self.modern
    }
}

/// A validated, one-use request against an exact retained MCP binding.
pub struct ReadyMcpDispatch {
    credential: Option<coral_credentials::Secret>,
    binding: McpExecutionBinding,
    protocol: PinnedProtocol,
    arguments: serde_json::Map<String, Value>,
    limits: coral_value::ValueLimits,
    provider: String,
    resources: Arc<McpResources>,
    resource_uri: Option<String>,
    attribution: Option<DispatchAttribution>,
}

impl ReadyMcpDispatch {
    /// Plans a direct tool call without contacting the upstream server.
    ///
    /// # Errors
    /// Returns an error for unavailable Tools, unsupported bindings, invalid
    /// logical arguments, or a non-positive result limit.
    pub fn plan(
        tool: &MaterializedTool,
        arguments: &Value,
        provider: &str,
        resources: Arc<McpResources>,
        limits: coral_value::ValueLimits,
    ) -> Result<Self, PlanError> {
        if tool.availability() != ToolAvailability::Available {
            return Err(PlanError::ToolUnavailable);
        }
        limits
            .validate(arguments)
            .map_err(PlanError::invalid_value)?;
        let ExecutionBinding::Mcp(binding) = tool.execution_binding() else {
            return Err(PlanError::UnsupportedProtocol);
        };
        let arguments = arguments
            .as_object()
            .ok_or_else(|| {
                PlanError::InvalidArguments("Tool arguments must be an object".to_string())
            })?
            .clone();
        let resource_uri = if binding.invocation_method() == McpInvocationMethod::ReadResource {
            if arguments.len() != 1 {
                return Err(PlanError::InvalidArguments(
                    "resources.read requires only a reference".to_string(),
                ));
            }
            Some(resources.resolve(
                provider,
                arguments.get("reference").ok_or_else(|| {
                    PlanError::InvalidArguments("resources.read requires a reference".to_string())
                })?,
            )?)
        } else {
            None
        };
        let protocol = PinnedProtocol::parse(binding.protocol_version())?;
        validate_request_size(
            binding,
            &protocol,
            &arguments,
            resource_uri.as_deref(),
            limits.upstream_bytes(),
        )?;
        Ok(Self {
            credential: None,
            binding: binding.clone(),
            protocol,
            arguments,
            limits,
            provider: provider.to_string(),
            resources,
            resource_uri,
            attribution: None,
        })
    }

    /// Attaches non-secret Run and Invocation identifiers to this planned
    /// dispatch for optional outbound attribution headers.
    #[must_use]
    pub fn with_attribution(mut self, attribution: DispatchAttribution) -> Self {
        self.attribution = Some(attribution);
        self
    }

    /// Supplies the host-selected bearer credential without changing logical arguments.
    ///
    /// # Errors
    /// Rejects a credential-free contract, an HTTP-header contract, or a second
    /// credential for the same dispatch.
    pub fn authorize(
        &mut self,
        values: &coral_credentials::CredentialValues,
    ) -> Result<(), AuthorizeError> {
        let secret = values
            .get(coral_credentials::CredentialValues::TOKEN)
            .and_then(|token| coral_credentials::Secret::new(token.expose().to_owned()).ok())
            .ok_or(AuthorizeError::CredentialRequired)?;
        if self.credential.is_some() {
            return Err(AuthorizeError::AlreadyAuthorized);
        }
        if !matches!(
            self.binding.credential_contract().authentication(),
            AuthenticationConfiguration::Bearer
                | AuthenticationConfiguration::OAuthAuthorizationCode { .. }
                | AuthenticationConfiguration::OAuthDeviceCode { .. }
        ) {
            return Err(AuthorizeError::CredentialRequired);
        }
        self.credential = Some(secret);
        Ok(())
    }

    fn credential_header(&self) -> Result<Option<String>, SendError> {
        let required =
            self.binding.credential_contract() != &coral_catalog::ProviderCredentialContract::NONE;
        if required != self.credential.is_some() {
            return Err(SendError::CredentialRequired);
        }
        Ok(self
            .credential
            .as_ref()
            .map(|secret| secret.expose().to_owned()))
    }
}

fn validate_request_size(
    binding: &McpExecutionBinding,
    protocol: &PinnedProtocol,
    arguments: &serde_json::Map<String, Value>,
    resource_uri: Option<&str>,
    maximum: usize,
) -> Result<(), PlanError> {
    let (method, params) = if let Some(uri) = resource_uri {
        (
            "resources/read",
            serde_json::to_value(ReadResourceRequestParams::new(uri.to_string())),
        )
    } else {
        (
            "tools/call",
            serde_json::to_value(
                CallToolRequestParams::new(
                    binding
                        .tool_name()
                        .ok_or(PlanError::MissingToolName)?
                        .to_string(),
                )
                .with_arguments(arguments.clone()),
            ),
        )
    };
    let mut params = params.map_err(PlanError::EncodeJson)?;
    // Each dispatch opens a fresh SDK lifecycle (`initialize` or
    // `server/discover` as request 0), then sends one request (1) with its
    // first progress token (0). Modern protocols also carry client request
    // context in `_meta`. The wire-boundary tests pin these SDK facts so
    // dependency changes cannot silently undercount requests.
    let meta = if protocol.is_modern() {
        let info = ClientConfig::default();
        let mut meta = RequestMetaObject::with_client_context(
            protocol.version.clone(),
            info.client_info,
            info.capabilities,
        );
        meta.set_progress_token(ProgressToken(rmcp::model::NumberOrString::Number(0)));
        serde_json::to_value(meta).map_err(PlanError::EncodeJson)?
    } else {
        json!({"progressToken": 0})
    };
    params
        .as_object_mut()
        .ok_or(PlanError::Internal)?
        .insert("_meta".to_string(), meta);
    let request = json!({"jsonrpc":"2.0", "id":1, "method":method, "params":params});
    if serde_json::to_vec(&request)
        .map_err(PlanError::EncodeJson)?
        .len()
        > maximum
    {
        return Err(PlanError::InputTooLarge);
    }
    Ok(())
}

/// One complete MCP result, already projected without transport envelopes.
#[derive(Debug, Clone, PartialEq)]
pub struct McpOutcome {
    result: Value,
    method: McpInvocationMethod,
}

impl McpOutcome {
    fn from_data(
        mut data: Value,
        method: McpInvocationMethod,
        limits: coral_value::ValueLimits,
    ) -> Result<Self, SendError> {
        let object = data.as_object_mut().ok_or(SendError::MalformedResult)?;
        let mut metadata = serde_json::Map::from_iter([("kind".to_string(), json!("mcp"))]);
        if let Some(meta) = object.remove("_meta") {
            metadata.insert("_meta".to_string(), meta);
        }
        let result = json!({"data": data, "metadata": metadata});
        let encoded = serde_json::to_string(&result).map_err(SendError::EncodeJson)?;
        if encoded.len() > limits.upstream_bytes() {
            return Err(SendError::ResultTooLarge);
        }
        limits
            .validate_json(&encoded)
            .map_err(SendError::invalid_result)?;
        Ok(Self { result, method })
    }

    /// Returns distinct provider-native data and safe MCP metadata.
    #[must_use]
    pub const fn tool_result(&self) -> &Value {
        &self.result
    }

    /// Returns [`crate::OutcomeClass::ErrorResponse`] for a tool result with
    /// `isError: true`, and a success otherwise. A resource read has no
    /// `isError`; a field of that name there is a provider extension.
    #[must_use]
    pub fn class(&self) -> crate::OutcomeClass {
        if self.method == McpInvocationMethod::CallTool
            && self.result.pointer("/data/isError") == Some(&Value::Bool(true))
        {
            crate::OutcomeClass::ErrorResponse
        } else {
            crate::OutcomeClass::Success
        }
    }
}

/// Whether the peer currently lists a tool by this name.
async fn lists_tool(
    client: &RunningService<RoleClient, ClientConfig>,
    captured: &Mutex<Option<transport::Captured>>,
    name: &str,
) -> Result<bool, McpDiscoveryError> {
    let mut listed = false;
    discovery::visit_tool_pages(client, captured, |tools| {
        listed = tools
            .iter()
            .any(|tool| tool.get("name").and_then(Value::as_str) == Some(name));
        if listed {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .await?;
    Ok(listed)
}

fn request_failure(captured: &Mutex<Option<transport::Captured>>) -> SendError {
    match captured
        .lock()
        .ok()
        .as_deref()
        .and_then(|slot| slot.as_ref())
    {
        Some(transport::Captured::DestinationRejected) => SendError::DestinationRejected,
        Some(transport::Captured::InputTooLarge) => SendError::InputTooLarge,
        Some(transport::Captured::ResultTooLarge) => SendError::ResultTooLarge,
        Some(transport::Captured::AuthenticationUnsupported) => {
            SendError::McpAuthenticationUnsupported
        }
        Some(transport::Captured::Unauthorized(challenge)) => {
            SendError::McpUnauthorized(challenge.clone())
        }
        Some(transport::Captured::MalformedResult) => SendError::MalformedResult,
        Some(transport::Captured::ProtocolChanged) => SendError::McpProtocolChanged,
        Some(transport::Captured::Rejected(rejection)) => SendError::McpRejected(*rejection),
        _ => SendError::McpRequest,
    }
}

/// Host-authorized MCP sender. Each dispatch owns a fresh, bounded session.
#[derive(Clone)]
pub struct McpUpstream {
    client: coral_outbound::Client,
    attribution_headers: bool,
}

impl McpUpstream {
    /// Builds a sender with the deployment-selected outbound policy.
    /// Outbound attribution headers stay off unless enabled with
    /// [`Self::with_attribution_headers`].
    /// # Errors
    /// Returns an HTTP client initialization error.
    pub fn new(policy: coral_outbound::DestinationPolicy) -> Result<Self, ClientError> {
        Ok(Self {
            client: crate::http_client(policy)?,
            attribution_headers: false,
        })
    }

    /// Controls whether Tool Invocation sessions send `coral-run-id` and
    /// `coral-invocation-id` headers on each HTTP request.
    #[must_use]
    pub const fn with_attribution_headers(mut self, enabled: bool) -> Self {
        self.attribution_headers = enabled;
        self
    }

    /// Consumes one request; an explicit tool `isError: true` still resolves.
    ///
    /// # Errors
    /// Returns an error when no complete bounded MCP result is available.
    pub async fn send(&self, dispatch: ReadyMcpDispatch) -> Result<McpOutcome, SendError> {
        let span = client_span(&dispatch);
        let measure =
            crate::exchange::ExchangeMeasure::start(coral_telemetry::metric::ProviderProtocol::Mcp);
        let sent = self
            .send_session(dispatch, span.clone(), Arc::clone(measure.bytes()))
            .instrument(span.clone())
            .await;
        measure.end(sent.as_ref().map(|_outcome| ()));
        match &sent {
            Ok(outcome) if outcome.class() == crate::OutcomeClass::ErrorResponse => {
                coral_telemetry::record_failure(&span, "tool_error");
            }
            Ok(_) => {}
            // The JSON-RPC error code, as the MCP conventions name it.
            Err(SendError::McpRejected(rejection)) => coral_telemetry::record_failure(
                &span,
                safe::json_rpc_code(match rejection {
                    McpRejection::InvalidParams | McpRejection::UnknownTool => -32602,
                    McpRejection::Other(code) => *code,
                }),
            ),
            Err(_) => coral_telemetry::record_failure(&span, "incomplete"),
        }
        sent
    }

    fn session_transport(
        &self,
        dispatch: &ReadyMcpDispatch,
        captured: Arc<Mutex<Option<transport::Captured>>>,
        span: tracing::Span,
        bytes: Arc<crate::exchange::ExchangeBytes>,
    ) -> Result<StreamableHttpClientTransport<transport::McpHttpClient>, SendError> {
        let mut config = StreamableHttpClientTransportConfig::with_uri(
            dispatch.binding.server_url().to_string(),
        )
        .reinit_on_expired_session(false)
        .max_sse_event_size(dispatch.limits.upstream_bytes());
        config.retry_config = Arc::new(NeverRetry::default());
        config.auth_header = dispatch.credential_header()?;
        let attribution = self
            .attribution_headers
            .then(|| dispatch.attribution.clone())
            .flatten();
        Ok(StreamableHttpClientTransport::with_client(
            transport::McpHttpClient {
                request_headers: dispatch.binding.request_headers().clone(),
                client: self.client.clone(),
                limit: dispatch.limits.upstream_bytes(),
                result: captured,
                span,
                bytes: Some(bytes),
                attribution,
                modern: dispatch.protocol.is_modern(),
            },
            config,
        ))
    }

    /// One session that sends `dispatch`, each of its requests carrying the
    /// trace context of `span`, its client span.
    async fn send_session(
        &self,
        dispatch: ReadyMcpDispatch,
        span: tracing::Span,
        bytes: Arc<crate::exchange::ExchangeBytes>,
    ) -> Result<McpOutcome, SendError> {
        let captured = Arc::new(Mutex::new(None));
        let request_error = || request_failure(&captured);
        let transport = self.session_transport(&dispatch, captured.clone(), span, bytes)?;
        let client = connect_pinned_client(transport, &dispatch.protocol, &captured).await?;
        // The SDK's multi-round convenience API can repeat a tool call. Never use it here.
        let required_content = match dispatch.binding.invocation_method() {
            McpInvocationMethod::CallTool => {
                // A planned tool call names its tool.
                let tool_name = dispatch.binding.tool_name().ok_or(SendError::Internal)?;
                let call = client
                    .call_tool_once(
                        CallToolRequestParams::new(tool_name.to_string())
                            .with_arguments(dispatch.arguments),
                    )
                    .await;
                let response = match call {
                    Ok(response) => response,
                    Err(_request) => {
                        let error = request_error();
                        // MCP answers an unknown tool with the same code as invalid
                        // arguments. A listing that cannot be read keeps the peer's answer.
                        if matches!(error, SendError::McpRejected(McpRejection::InvalidParams))
                            && matches!(lists_tool(&client, &captured, tool_name).await, Ok(false))
                        {
                            return Err(SendError::McpRejected(McpRejection::UnknownTool));
                        }
                        return Err(error);
                    }
                };
                if !matches!(response, CallToolResponse::Complete(_)) {
                    return Err(SendError::MalformedResult);
                }
                "content"
            }
            McpInvocationMethod::ReadResource => {
                let response = client
                    .read_resource_once(ReadResourceRequestParams::new(
                        // A planned resource read holds its URI.
                        dispatch.resource_uri.ok_or(SendError::Internal)?,
                    ))
                    .await
                    .map_err(|_request| request_error())?;
                if !matches!(response, ReadResourceResponse::Complete(_)) {
                    return Err(SendError::MalformedResult);
                }
                "contents"
            }
        };
        let mut data = captured
            .lock()
            .map_err(|_poisoned| SendError::Internal)?
            .take()
            .ok_or(SendError::MalformedResult)?
            .into_result()?;
        if !data.get(required_content).is_some_and(Value::is_array) {
            return Err(SendError::MalformedResult);
        }
        if dispatch.binding.invocation_method() == McpInvocationMethod::ReadResource
            && let Some(contents) = data.get("contents").and_then(Value::as_array)
        {
            for resource in contents {
                dispatch
                    .limits
                    .validate_mcp_resource(resource)
                    .map_err(SendError::invalid_result)?;
            }
        }
        dispatch.resources.project(
            &dispatch.provider,
            dispatch.binding.invocation_method(),
            &mut data,
        )?;
        McpOutcome::from_data(data, dispatch.binding.invocation_method(), dispatch.limits)
    }
}

/// Connects one fresh SDK client pinned to `protocol`, using `initialize`
/// for legacy protocols and `server/discover` for modern protocols.
async fn connect_pinned_client(
    transport: StreamableHttpClientTransport<transport::McpHttpClient>,
    protocol: &PinnedProtocol,
    captured: &Mutex<Option<transport::Captured>>,
) -> Result<RunningService<RoleClient, ClientConfig>, SendError> {
    let mut info = ClientConfig::default();
    let lifecycle = if protocol.is_modern() {
        ClientLifecycleMode::Discover {
            preferred_versions: vec![protocol.version.clone()],
        }
    } else {
        info.protocol_version = protocol.version.clone();
        ClientLifecycleMode::Initialize
    };
    let client = info
        .serve_with_lifecycle(transport, lifecycle)
        .await
        .map_err(|error| match error {
            ClientInitializeError::NoCompatibleProtocolVersion { .. } => {
                SendError::McpProtocolChanged
            }
            // Explicit version rejection or legacy `server/discover` refusal
            // (`-32601` method not found, `-32600` invalid request, or legacy
            // `-32000` missing-session rejection) signals that the peer no
            // longer speaks the pinned modern version. Transient/internal
            // errors (such as `-32603` or HTTP 429) stay `McpRequest`.
            ClientInitializeError::JsonRpcError(data)
                if protocol.is_modern()
                    && matches!(
                        data.code,
                        ErrorCode::UNSUPPORTED_PROTOCOL_VERSION
                            | ErrorCode::METHOD_NOT_FOUND
                            | ErrorCode::INVALID_REQUEST
                            | ErrorCode(-32000)
                    ) =>
            {
                SendError::McpProtocolChanged
            }
            _ => request_failure(captured),
        })?;
    if client
        .peer_info()
        .is_none_or(|info| info.protocol_version != protocol.version)
    {
        return Err(SendError::McpProtocolChanged);
    }
    Ok(client)
}

/// The OpenTelemetry MCP client span of one dispatch: its method, the
/// upstream tool name, and the server's scheme, address and port. Never the
/// arguments, the result, a session identifier or the full URL.
fn client_span(dispatch: &ReadyMcpDispatch) -> tracing::Span {
    let (method, target) = match dispatch.binding.invocation_method() {
        McpInvocationMethod::CallTool => ("tools/call", Declared::tool_name(&dispatch.binding)),
        McpInvocationMethod::ReadResource => ("resources/read", None),
    };
    let server = url::Url::parse(dispatch.binding.server_url()).ok();
    tracing::info_span!(
        "mcp.client",
        otel.name = safe::span_name(method, target.as_ref()),
        otel.kind = "client",
        mcp.method.name = safe::kind(method),
        gen_ai.tool.name = target.as_ref().map(safe::id),
        url.scheme = server.as_ref().map(span_field::scheme).map(safe::kind),
        server.address = server.as_ref().and_then(span_field::host).as_ref().map(safe::id),
        server.port = server.as_ref().and_then(url::Url::port_or_known_default).map(safe::number),
        error.type = tracing::field::Empty,
    )
}

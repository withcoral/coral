//! Opt-in internal HTTP listener for inbound identity-directory
//! synchronization and Organization Owner recovery (`[listeners.lifecycle]`).

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::to_bytes;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::serve::ListenerExt as _;
use coral_administration::{
    DesignateOwner, DesignatedOwner, LifecycleError, LifecycleTarget, MemberSyncOutcome,
    SyncMember, UpstreamLifecycleWorkflow,
};
use coral_auth::UpstreamIdentity;
use coral_db::Clock;
use coral_workspace::{OwnerDesignationChange, TraceId, WorkspaceModule};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use zeroize::Zeroizing;

use crate::ListenerReadiness;

const BODY_LIMIT_BYTES: usize = 16 * 1024;
const MAX_TOKEN_BYTES: usize = 16 * 1024;
pub(crate) const MIN_LIFECYCLE_TOKEN_CHARS: usize = 32;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Errors starting or stopping the lifecycle HTTP listener.
#[derive(Debug, thiserror::Error)]
pub enum LifecycleServerError {
    /// Binding the configured TCP socket failed.
    #[error("failed to bind lifecycle listener on {address}: {source}")]
    Bind {
        /// Configured socket address.
        address: SocketAddr,
        /// OS bind failure.
        #[source]
        source: std::io::Error,
    },
    /// Reading the bound local socket address failed.
    #[error("failed to read lifecycle listener local address: {0}")]
    LocalAddr(#[source] std::io::Error),
    /// Server task exited with an I/O error during shutdown.
    #[error("lifecycle HTTP server failed: {0}")]
    Serve(#[source] std::io::Error),
    /// Server task failed to join during shutdown.
    #[error("lifecycle HTTP server task panicked or was cancelled")]
    Join,
    /// Graceful shutdown exceeded the timeout.
    #[error("lifecycle HTTP server shutdown timed out")]
    ShutdownTimedOut,
}

/// Invalid operator token supplied via `listeners.lifecycle.token_env`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum LifecycleTokenError {
    /// No bearer tokens were supplied.
    #[error("requires at least one bearer token")]
    Missing,
    /// Fewer than [`MIN_LIFECYCLE_TOKEN_CHARS`] characters.
    #[error("is under 32 characters")]
    TooShort,
    /// Outside visible ASCII or longer than 16 KiB.
    #[error("must be visible ASCII, at most 16 KiB")]
    InvalidFormat,
}

/// SHA-256 verifiers for the bearer tokens configured on `[listeners.lifecycle]`.
///
/// Raw token values are zeroized immediately after hashing and never retained.
#[derive(Clone)]
pub(crate) struct LifecycleCredentials {
    verifiers: Arc<Vec<[u8; 32]>>,
}

impl fmt::Debug for LifecycleCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LifecycleCredentials")
            .field("tokens", &self.verifiers.len())
            .finish()
    }
}

impl LifecycleCredentials {
    /// Validates each token and stores only its SHA-256 verifier.
    ///
    /// # Errors
    ///
    /// Rejects short, non-graphic-ASCII, or oversized tokens without repeating
    /// any token characters.
    pub(crate) fn from_tokens(
        tokens: impl IntoIterator<Item = Zeroizing<String>>,
    ) -> Result<Self, (usize, LifecycleTokenError)> {
        let mut verifiers = Vec::new();
        for (index, token) in tokens.into_iter().enumerate() {
            if token.chars().count() < MIN_LIFECYCLE_TOKEN_CHARS {
                return Err((index, LifecycleTokenError::TooShort));
            }
            if token.len() > MAX_TOKEN_BYTES || !token.bytes().all(|byte| byte.is_ascii_graphic()) {
                return Err((index, LifecycleTokenError::InvalidFormat));
            }
            let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
            verifiers.push(digest);
        }
        if verifiers.is_empty() {
            return Err((0, LifecycleTokenError::Missing));
        }
        Ok(Self {
            verifiers: Arc::new(verifiers),
        })
    }

    /// Number of configured bearer tokens (`1`, or `2` during secret rotation).
    #[cfg(test)]
    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.verifiers.len()
    }

    /// Constant-time verification of an incoming `Authorization` header value.
    #[must_use]
    pub(crate) fn admits(&self, authorization: Option<&str>) -> bool {
        if self.verifiers.is_empty() {
            return false;
        }
        let Some((scheme, token)) = authorization.and_then(|value| value.split_once(' ')) else {
            return false;
        };
        if !scheme.eq_ignore_ascii_case("Bearer")
            || token.is_empty()
            || token.len() > MAX_TOKEN_BYTES
        {
            return false;
        }
        let presented: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let mut matched = subtle::Choice::from(0);
        for verifier in self.verifiers.iter() {
            matched |= presented.ct_eq(verifier);
        }
        bool::from(matched)
    }
}

/// Resolved `[listeners.lifecycle]` configuration ready to bind.
#[derive(Clone)]
pub(crate) struct LifecycleListener {
    bind: SocketAddr,
    credentials: LifecycleCredentials,
}

impl fmt::Debug for LifecycleListener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LifecycleListener")
            .field("bind", &self.bind)
            .field("credentials", &self.credentials)
            .finish()
    }
}

impl LifecycleListener {
    pub(crate) const fn new(bind: SocketAddr, credentials: LifecycleCredentials) -> Self {
        Self { bind, credentials }
    }

    /// Configured socket address.
    #[cfg(test)]
    #[must_use]
    pub(crate) const fn bind(&self) -> SocketAddr {
        self.bind
    }

    /// Configured bearer token verifiers.
    #[cfg(test)]
    #[must_use]
    pub(crate) const fn credentials(&self) -> &LifecycleCredentials {
        &self.credentials
    }

    /// Binds and starts the lifecycle HTTP listener over the booted `Engine`'s
    /// database, readiness probe, and clock.
    pub(crate) async fn start(
        self,
        database: Arc<coral_db::Database>,
        readiness: ListenerReadiness,
        clock: Arc<dyn Clock>,
        cloud: Option<coral_cloud::CloudModule>,
    ) -> Result<RunningLifecycleServer, LifecycleServerError> {
        let listener =
            TcpListener::bind(self.bind)
                .await
                .map_err(|source| LifecycleServerError::Bind {
                    address: self.bind,
                    source,
                })?;
        let local_addr = listener
            .local_addr()
            .map_err(LifecycleServerError::LocalAddr)?;
        let workspaces = WorkspaceModule::new(Arc::clone(&database));
        let has_cloud = cloud.is_some();
        let state = LifecycleHttpState {
            credentials: self.credentials,
            workflow: UpstreamLifecycleWorkflow::new(database, workspaces),
            clock,
            cloud,
        };
        let mut api_routes = Router::new()
            .route(
                "/lifecycle/v1/members/sync",
                post(sync_member).layer(DefaultBodyLimit::max(BODY_LIMIT_BYTES)),
            )
            .route(
                "/lifecycle/v1/owners/designate",
                post(designate_owner).layer(DefaultBodyLimit::max(BODY_LIMIT_BYTES)),
            );
        if has_cloud {
            api_routes = api_routes.route(
                "/lifecycle/v1/cloud/state",
                post(push_cloud_state).layer(DefaultBodyLimit::max(BODY_LIMIT_BYTES)),
            );
        }
        let api_routes = api_routes.with_state(state);
        let router = health_routes(
            coral_telemetry::trace_http_routes(
                api_routes,
                coral_telemetry::metric::Interface::Lifecycle,
            ),
            readiness,
        );
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let listener = listener.tap_io(|stream| {
            if stream.set_nodelay(true).is_err() {
                tracing::warn!("failed to set TCP_NODELAY on a lifecycle connection");
            }
        });
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _result = shutdown_rx.await;
                })
                .await
        });
        Ok(RunningLifecycleServer {
            local_addr,
            shutdown_tx: Some(shutdown_tx),
            task: Some(task),
        })
    }
}

/// Active lifecycle HTTP server with deterministic graceful shutdown.
pub(crate) struct RunningLifecycleServer {
    local_addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<std::io::Result<()>>>,
}

impl fmt::Debug for RunningLifecycleServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunningLifecycleServer")
            .field("local_addr", &self.local_addr)
            .finish_non_exhaustive()
    }
}

impl RunningLifecycleServer {
    /// Bound socket address, including an OS-assigned port.
    #[must_use]
    pub(crate) const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Signals graceful shutdown and joins the HTTP server task.
    ///
    /// # Errors
    ///
    /// Returns [`LifecycleServerError`] when the task fails or exceeds the
    /// shutdown timeout.
    pub(crate) async fn shutdown(mut self) -> Result<(), LifecycleServerError> {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _result = shutdown_tx.send(());
        }
        if let Some(mut task) = self.task.take() {
            let Ok(joined) = tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut task).await else {
                task.abort();
                let _aborted = task.await;
                return Err(LifecycleServerError::ShutdownTimedOut);
            };
            joined
                .map_err(|_join_error| LifecycleServerError::Join)?
                .map_err(LifecycleServerError::Serve)?;
        }
        Ok(())
    }
}

impl Drop for RunningLifecycleServer {
    fn drop(&mut self) {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _result = shutdown_tx.send(());
        }
    }
}

#[derive(Clone)]
struct LifecycleHttpState {
    credentials: LifecycleCredentials,
    workflow: UpstreamLifecycleWorkflow,
    clock: Arc<dyn Clock>,
    cloud: Option<coral_cloud::CloudModule>,
}

#[derive(Deserialize)]
struct TargetFields {
    idp_iss: Option<String>,
    idp_sub: Option<String>,
    name_id: Option<String>,
    email: Option<String>,
}

impl TargetFields {
    fn to_lifecycle_target(&self) -> Result<LifecycleTarget<'_>, &'static str> {
        let identity = match (
            self.idp_iss.as_deref(),
            self.idp_sub.as_deref(),
            self.name_id.as_deref(),
        ) {
            (Some(issuer), Some(subject), None) => Some(UpstreamIdentity::Oidc { issuer, subject }),
            (None, None, Some(name_id)) => Some(UpstreamIdentity::NameId(name_id)),
            (None, None, None) => None,
            _ => return Err("supply both idp_iss and idp_sub, or name_id, not both"),
        };
        Ok(LifecycleTarget {
            identity,
            email: self.email.as_deref(),
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncMemberRequest {
    #[serde(flatten)]
    target: TargetFields,
    upstream_disabled: bool,
    #[serde(default)]
    removed: bool,
}

#[derive(Serialize)]
struct SyncMemberResponse {
    outcome: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    enabled: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DesignateOwnerRequest {
    #[serde(flatten)]
    target: TargetFields,
    name: Option<String>,
}

#[derive(Serialize)]
struct DesignateOwnerResponse {
    outcome: &'static str,
    user_id: String,
    created: bool,
    enabled: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PushCloudStateRequest {
    plan: coral_cloud::CloudPlan,
    features: Vec<String>,
    #[serde(default)]
    executions_paused_reason: Option<coral_cloud::ExecutionsPausedReason>,
}

#[derive(Serialize)]
struct PushCloudStateResponse {
    outcome: &'static str,
}

#[derive(Serialize)]
struct ErrorBody {
    error: &'static str,
    message: &'static str,
}

fn health_routes(router: Router, readiness: ListenerReadiness) -> Router {
    router
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route(
            "/readyz",
            get(move || {
                let readiness = readiness.clone();
                async move {
                    if readiness.is_ready().await {
                        StatusCode::OK
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    }
                }
            }),
        )
}

fn admit_lifecycle_post(
    headers: &HeaderMap,
    credentials: &LifecycleCredentials,
) -> Option<Response> {
    if headers.contains_key(header::ORIGIN) || headers.contains_key("sec-fetch-site") {
        return Some(error_response(
            StatusCode::FORBIDDEN,
            "forbidden",
            "browser requests are not permitted",
        ));
    }
    let mut auth_values = headers.get_all(header::AUTHORIZATION).iter();
    let presented = match (auth_values.next(), auth_values.next()) {
        (Some(value), None) => value.to_str().ok(),
        _ => None,
    };
    if !credentials.admits(presented) {
        return Some(
            (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, "Bearer")],
                json_response(&ErrorBody {
                    error: "unauthorized",
                    message: "valid bearer token required",
                }),
            )
                .into_response(),
        );
    }
    if !has_json_content_type(headers) {
        return Some(error_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
            "content-type must be application/json",
        ));
    }
    None
}

fn has_json_content_type(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    value.to_str().is_ok_and(|value| {
        value
            .split(';')
            .next()
            .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("application/json"))
    })
}

async fn sync_member(State(state): State<LifecycleHttpState>, request: Request) -> Response {
    if let Some(rejected) = admit_lifecycle_post(request.headers(), &state.credentials) {
        return rejected;
    }
    let Ok(body) = to_bytes(request.into_body(), BODY_LIMIT_BYTES).await else {
        return error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            "request body must be at most 16 KiB",
        );
    };
    let Ok(payload) = serde_json::from_slice::<SyncMemberRequest>(&body) else {
        return error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "request body must be valid JSON matching the sync schema",
        );
    };
    let target = match payload.target.to_lifecycle_target() {
        Ok(target) => target,
        Err(message) => {
            return error_response(StatusCode::BAD_REQUEST, "invalid_request", message);
        }
    };
    let now = state.clock.now();
    let trace_id = TraceId::current_or_new();
    match state
        .workflow
        .sync_member(
            SyncMember {
                target,
                upstream_disabled: payload.upstream_disabled,
                removed: payload.removed,
            },
            now,
            trace_id,
        )
        .await
    {
        Ok(MemberSyncOutcome::Updated { user_id, enabled }) => (
            StatusCode::OK,
            json_response(&SyncMemberResponse {
                outcome: "updated",
                user_id: Some(user_id.to_string()),
                enabled: Some(enabled),
            }),
        )
            .into_response(),
        Ok(MemberSyncOutcome::Unchanged { user_id, enabled }) => (
            StatusCode::OK,
            json_response(&SyncMemberResponse {
                outcome: "unchanged",
                user_id: Some(user_id.to_string()),
                enabled: Some(enabled),
            }),
        )
            .into_response(),
        Ok(MemberSyncOutcome::InvitationRemoved { user_id }) => (
            StatusCode::OK,
            json_response(&SyncMemberResponse {
                outcome: "invitation_removed",
                user_id: Some(user_id.to_string()),
                enabled: None,
            }),
        )
            .into_response(),
        Ok(MemberSyncOutcome::NotFound) => (
            StatusCode::OK,
            json_response(&SyncMemberResponse {
                outcome: "not_found",
                user_id: None,
                enabled: None,
            }),
        )
            .into_response(),
        Err(error) => map_lifecycle_error(&error),
    }
}

async fn designate_owner(State(state): State<LifecycleHttpState>, request: Request) -> Response {
    if let Some(rejected) = admit_lifecycle_post(request.headers(), &state.credentials) {
        return rejected;
    }
    let Ok(body) = to_bytes(request.into_body(), BODY_LIMIT_BYTES).await else {
        return error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            "request body must be at most 16 KiB",
        );
    };
    let Ok(payload) = serde_json::from_slice::<DesignateOwnerRequest>(&body) else {
        return error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "request body must be valid JSON matching the owner-designation schema",
        );
    };
    let target = match payload.target.to_lifecycle_target() {
        Ok(target) => target,
        Err(message) => {
            return error_response(StatusCode::BAD_REQUEST, "invalid_request", message);
        }
    };
    let now = state.clock.now();
    let trace_id = TraceId::current_or_new();
    match state
        .workflow
        .designate_owner(
            DesignateOwner {
                target,
                name: payload.name.as_deref(),
            },
            now,
            trace_id,
        )
        .await
    {
        Ok(DesignatedOwner {
            user_id,
            change,
            enabled,
        }) => {
            let (outcome, created) = match change {
                OwnerDesignationChange::Created => ("created", true),
                OwnerDesignationChange::Updated => ("updated", false),
                OwnerDesignationChange::Unchanged => ("unchanged", false),
            };
            (
                StatusCode::OK,
                json_response(&DesignateOwnerResponse {
                    outcome,
                    user_id: user_id.to_string(),
                    created,
                    enabled,
                }),
            )
                .into_response()
        }
        Err(error) => map_lifecycle_error(&error),
    }
}

async fn push_cloud_state(State(state): State<LifecycleHttpState>, request: Request) -> Response {
    let Some(cloud) = &state.cloud else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if let Some(rejected) = admit_lifecycle_post(request.headers(), &state.credentials) {
        return rejected;
    }
    let Ok(body) = to_bytes(request.into_body(), BODY_LIMIT_BYTES).await else {
        return error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            "request body must be at most 16 KiB",
        );
    };
    let Ok(payload) = serde_json::from_slice::<PushCloudStateRequest>(&body) else {
        return error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "request body must be valid JSON matching the cloud-state schema",
        );
    };
    let snapshot = coral_cloud::CloudStateSnapshot {
        plan: payload.plan,
        features: payload.features,
        executions_paused_reason: payload.executions_paused_reason,
    };
    match cloud.apply_pushed_state(snapshot, state.clock.now()).await {
        Ok(()) => (
            StatusCode::OK,
            json_response(&PushCloudStateResponse { outcome: "updated" }),
        )
            .into_response(),
        Err(error) => {
            if let Some(response) = unanswered_database_response(error.database_error()) {
                return response;
            }
            tracing::error!(
                error.type = coral_telemetry::safe::kind(error.code()),
                "cloud state push failed"
            );
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "lifecycle operation failed",
            )
        }
    }
}

fn unanswered_database_response(db_error: Option<&coral_db::Error>) -> Option<Response> {
    let db_error = db_error.filter(|err| err.is_unanswered())?;
    tracing::warn!(
        error.type = coral_telemetry::safe::kind(db_error.code()),
        "the database did not answer the lifecycle listener"
    );
    Some(error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "lifecycle storage is temporarily unavailable",
    ))
}

fn map_lifecycle_error(error: &LifecycleError) -> Response {
    if let Some(response) = unanswered_database_response(error.database_error()) {
        return response;
    }
    match error {
        LifecycleError::InvalidInput(message) => {
            error_response(StatusCode::BAD_REQUEST, "invalid_request", message)
        }
        LifecycleError::IssuerMismatch => error_response(
            StatusCode::CONFLICT,
            "issuer_mismatch",
            "upstream subject is already bound to another issuer",
        ),
        LifecycleError::AmbiguousEmail => error_response(
            StatusCode::CONFLICT,
            "ambiguous_email",
            "more than one current Organization Member matches this email",
        ),
        LifecycleError::Administration(_) => {
            tracing::error!("lifecycle operation failed");
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "lifecycle operation failed",
            )
        }
    }
}

fn error_response(status: StatusCode, error: &'static str, message: &'static str) -> Response {
    (status, json_response(&ErrorBody { error, message })).into_response()
}

fn json_response<T: Serialize>(value: &T) -> ([(header::HeaderName, &'static str); 1], String) {
    (
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::to_string(value).unwrap_or_else(|_| {
            "{\"error\":\"internal\",\"message\":\"serialization failed\"}".to_owned()
        }),
    )
}

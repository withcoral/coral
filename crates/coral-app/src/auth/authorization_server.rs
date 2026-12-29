//! HTTP lifecycle for Coral's authorization server.

use std::collections::BTreeSet;
use std::net::SocketAddr;
#[cfg(test)]
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use super::config::ResolvedAuthSettings;
#[cfg(test)]
use super::config::{AuthSettings, signing_key_env_error};
use super::error::AuthServerError;
use super::query;
use crate::oauth_resource::{CanonicalOauthUrl, OauthUrlError};
use crate::workspace_mcp_urls::WorkspaceMcpUrls;
use axum::Router;
use axum::extract::{DefaultBodyLimit, State};
use axum::handler::Handler as _;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::serve::ListenerExt as _;
use coral_auth::authorization_codes::AuthorizationCodes;
use coral_auth::oauth_clients::OAuthClients;
use coral_auth::{SessionTokenIssuer, UserDirectory};
use coral_sign_in::{ModeMethod, ModeName};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub(in crate::auth) mod approval_page;
mod authorize;
mod callback;
mod claim_page;
mod client_authentication;
mod client_metadata;
mod cookies;
pub(in crate::auth) mod credential_link_page;
mod password_change_page;
mod password_join_page;
mod provider_callback;
mod registration;
mod response;
mod revoke;
mod sign_in_cookie;
mod token;
mod web_session;
mod workspace_choice;

use self::client_metadata::{ClientMetadataResolver, HttpClientMetadataResolver};

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Prepared Coral authorization server with validated settings and runtime dependencies.
pub struct CoralAuthorizationServer {
    outbound_policy: coral_outbound::DestinationPolicy,
    settings: Arc<ResolvedAuthSettings>,
    session_tokens: SessionTokenIssuer,
    authorization_resources: BTreeSet<String>,
    workspace_resource_family: Option<WorkspaceMcpUrls>,
    database: Arc<coral_db::Database>,
    clock: Arc<dyn coral_db::Clock>,
    readiness: Option<crate::ListenerReadiness>,
    workspace_workflow: Option<coral_administration::WorkspaceWorkflow>,
    provisioning_mode: Option<Arc<dyn coral_provisioning::ProvisioningMode>>,
}

impl CoralAuthorizationServer {
    /// Builds the Coral authorization server from validated auth settings.
    ///
    /// [`AuthSettings`] has one constructor, which validates, so the settings
    /// arrive already validated and are not rechecked here.
    /// This resolves what parsing cannot: the provider secret and the session
    /// signing key.
    ///
    /// `config_path` is used only to resolve a relative session signing-key
    /// path. Config parsing and the `config.toml` filesystem read remain the
    /// caller's responsibility.
    ///
    /// `database` is the initialized deployment database. The server records
    /// verified logins, authorization codes, and registered clients in it.
    /// Processes that share it and the session signing key can each finish a
    /// sign-in another one started.
    ///
    /// `clock` is the deployment's one clock. It dates every token, code and
    /// cookie the server issues, so whatever verifies them must read it too.
    ///
    /// # Errors
    ///
    /// Returns an error when the provider secret cannot be resolved from its
    /// environment variable, the session signing key cannot be resolved, the
    /// session-token key material is invalid, or a configured authorization
    /// resource is invalid.
    #[cfg(test)]
    pub(crate) fn from_settings(
        config_path: &Path,
        settings: AuthSettings,
        outbound_policy: coral_outbound::DestinationPolicy,
        database: Arc<coral_db::Database>,
        clock: Arc<dyn coral_db::Clock>,
    ) -> Result<Self, AuthServerError> {
        let authorization_resources = settings.allowed_audiences().to_vec();
        let (settings, session_tokens) = settings
            .resolve_runtime_dependencies(config_path, &|name| {
                crate::bootstrap::env_var(name).map_err(|error| signing_key_env_error(&error))
            })?;
        let workflow = test_workspace_workflow(&database);
        let mut server = Self::from_resolved_settings(
            settings,
            session_tokens,
            outbound_policy,
            database,
            clock,
        )?
        .with_workspace_workflow(workflow);
        for resource in authorization_resources {
            server = server
                .with_authorization_resource(resource)
                .map_err(AuthServerError::Config)?;
        }
        Ok(server)
    }

    pub(crate) fn from_resolved_settings(
        settings: ResolvedAuthSettings,
        session_tokens: SessionTokenIssuer,
        outbound_policy: coral_outbound::DestinationPolicy,
        database: Arc<coral_db::Database>,
        clock: Arc<dyn coral_db::Clock>,
    ) -> Result<Self, AuthServerError> {
        if !settings.matches_session_token_issuer(&session_tokens) {
            return Err(AuthServerError::SessionIssuerMismatch);
        }
        let provisioning_mode =
            settings.provisioning_mode(Arc::clone(&database), Arc::clone(&clock))?;
        Ok(Self {
            outbound_policy,
            settings: Arc::new(settings),
            session_tokens,
            authorization_resources: BTreeSet::new(),
            workspace_resource_family: None,
            database,
            clock,
            readiness: None,
            workspace_workflow: None,
            provisioning_mode,
        })
    }

    pub(crate) fn with_readiness(mut self, readiness: crate::ListenerReadiness) -> Self {
        self.readiness = Some(readiness);
        self
    }

    /// Attaches the booted `Engine`'s Workspace workflow, giving the
    /// Organization MCP Endpoint's Workspace picker its Provider Module and
    /// bootstrap Owner login provisioning the Engine's Provider Module and
    /// `SearchIndex`.
    pub(crate) fn with_workspace_workflow(
        mut self,
        workspace_workflow: coral_administration::WorkspaceWorkflow,
    ) -> Self {
        self.workspace_workflow = Some(workspace_workflow);
        self
    }

    /// Starts the distinct local auth-support listener without User OAuth routes.
    ///
    /// # Errors
    /// Rejects non-loopback binds and reports listener startup failures.
    pub async fn start_local(
        bind: SocketAddr,
        readiness: crate::ListenerReadiness,
    ) -> Result<RunningCoralAuthorizationServer, AuthServerError> {
        if !crate::bootstrap::is_loopback_ip(bind.ip()) {
            return Err(AuthServerError::Config(
                "local auth-support bind must be loopback".to_owned(),
            ));
        }
        start_listener(
            bind,
            health_routes(Router::new(), Some(readiness)),
            None,
            None,
        )
        .await
    }

    /// Starts local auth support with the Provider domain's upstream callback,
    /// which `clock`, the deployment's one clock, dates.
    /// # Errors
    /// Requires loopback and reports the configured port's bind failure unchanged.
    pub async fn start_local_with_provider_oauth(
        bind: SocketAddr,
        readiness: crate::ListenerReadiness,
        accounts: coral_provider::account::AccountModule,
        clock: Arc<dyn coral_db::Clock>,
    ) -> Result<RunningCoralAuthorizationServer, AuthServerError> {
        if !crate::bootstrap::is_loopback_ip(bind.ip()) {
            return Err(AuthServerError::Config(
                "local auth-support bind must be loopback".into(),
            ));
        }
        start_listener(
            bind,
            health_routes(
                coral_telemetry::trace_http_routes(
                    provider_callback::router(accounts, clock),
                    coral_telemetry::metric::Interface::Auth,
                ),
                Some(readiness),
            ),
            None,
            None,
        )
        .await
    }

    /// Registers a resource identifier that authorization requests may target.
    ///
    /// Call this once for each public resource server that shares this
    /// authorization server.
    ///
    /// # Errors
    ///
    /// Returns an error when `resource` is not an HTTPS URL or an explicit
    /// loopback HTTP URL, or when it contains credentials, a query, or a
    /// fragment.
    pub fn with_authorization_resource(
        mut self,
        resource: impl AsRef<str>,
    ) -> Result<Self, String> {
        self.authorization_resources.insert(
            canonical_authorization_resource(resource.as_ref())
                .map_err(|error| format!("authorization resource {error}"))?,
        );
        Ok(self)
    }

    /// Registers the per-workspace MCP resource family under one base URL.
    ///
    /// Authorization requests may then target any canonical per-workspace
    /// resource — `<origin>/workspaces/<workspace_id>/mcp` — in addition to the exact
    /// resources registered individually. Membership in the family is decided
    /// by the URL template alone, never by whether a workspace by that name
    /// exists: existence is concealed from the OAuth flow on purpose, and a
    /// token minted for a workspace nobody created authorizes nothing because
    /// MCP admission checks the caller's memberships per session.
    #[must_use]
    pub fn with_workspace_resource_family(mut self, family: WorkspaceMcpUrls) -> Self {
        self.workspace_resource_family = Some(family);
        self
    }

    /// Starts the HTTP listener.
    ///
    /// The server is intended to run on loopback or behind a TLS-terminating
    /// reverse proxy that forwards at the origin root. Every endpoint is served
    /// and advertised relative to `listeners.auth.public_url`, which must
    /// mount at the root, so a proxy that adds a path prefix strands discovery,
    /// the authorize route, and the sign-in mode's URLs.
    ///
    /// Telemetry has started and the License is applied by now, so this is
    /// where the server tells the sign-in mode it started, for what the mode
    /// logs.
    /// # Errors
    /// Returns an error when the listener cannot start.
    pub async fn start(self) -> Result<RunningCoralAuthorizationServer, AuthServerError> {
        let workspace_workflow = self.workspace_workflow.ok_or_else(|| {
            AuthServerError::Config(
                "authorization server requires the Engine's Workspace workflow".into(),
            )
        })?;
        let bind_addr = self.settings.bind_addr();
        let organization = self.settings.organization_module(self.database.clone());
        let first_owner_claim =
            claim_page::FirstOwnerClaim::prepare(&self.settings, &organization).await?;
        let sign_in_mode = self.settings.sign_in_mode(
            self.outbound_policy,
            UserDirectory::new(self.database.clone()),
        )?;
        let state = AuthorizationServerHttpState::new(
            self.settings,
            self.session_tokens,
            Arc::new(self.authorization_resources),
            self.workspace_resource_family,
            self.database,
            self.outbound_policy,
            sign_in_mode,
            workspace_workflow,
            first_owner_claim.clone(),
            self.provisioning_mode.as_ref(),
            self.clock,
        )?;
        let now = state.clock.now();
        state.sign_in_mode.started(now);
        let mut router = auth_router(state);
        if let Some(provisioning) = &self.provisioning_mode {
            provisioning.started(now);
            router = router.merge(provisioning.router());
        }
        start_listener(
            bind_addr,
            health_routes(
                coral_telemetry::trace_http_routes(
                    router,
                    coral_telemetry::metric::Interface::Auth,
                ),
                self.readiness,
            ),
            first_owner_claim,
            self.provisioning_mode,
        )
        .await
    }
}

const JWKS_PATH: &str = "/.well-known/jwks.json";

fn auth_router(state: AuthorizationServerHttpState) -> Router {
    let router = Router::new()
        .route(
            "/.well-known/oauth-authorization-server",
            get(authorization_server_metadata),
        )
        .route(JWKS_PATH, get(jwks))
        .route(
            "/oauth/authorize",
            get(authorize::oauth_authorize_get).post(authorize::oauth_authorize_post),
        )
        .route("/oauth/token", post(token::oauth_token))
        .route("/oauth/revoke", post(revoke::oauth_revoke))
        .route("/oauth/session", post(web_session::start))
        .route("/oauth/session/token", post(web_session::token))
        .route("/oauth/session/end", post(web_session::end))
        .route("/oauth/register", post(registration::register))
        .route(
            workspace_choice::WORKSPACE_CHOICE_PATH,
            post(workspace_choice::oauth_workspace_post),
        )
        .route(
            password_join_page::PASSWORD_JOIN_PATH,
            post(password_join_page::oauth_join_post),
        )
        .route(
            coral_auth::credential_links::CREDENTIAL_LINK_PATH,
            get(credential_link_page::get).post(credential_link_page::post),
        );
    let router = if state.first_owner_claim.is_some() {
        router.route(
            claim_page::CLAIM_PATH,
            get(claim_page::claim_get).post(claim_page::claim_post),
        )
    } else {
        router
    };
    let router = if state.settings.is_built_in() {
        router
            .route(
                "/oauth/session/password-ticket",
                post(web_session::password_ticket),
            )
            .route(
                password_change_page::PASSWORD_CHANGE_PATH,
                get(password_change_page::get).post(password_change_page::post),
            )
    } else {
        router
    };
    // One path can take a GET and a POST.
    let router = state
        .sign_in_routes
        .iter()
        .fold(router, |router, route| match route.method {
            ModeMethod::Get => {
                let segment = route.segment;
                router.route(
                    &route.path,
                    get(move |state, query, headers| {
                        callback::mode_get(state, segment, query, headers)
                    }),
                )
            }
            ModeMethod::Post { body_limit } => {
                let segment = route.segment;
                router.route(
                    &route.path,
                    post(
                        (move |state, query, headers, body| {
                            callback::mode_post(state, segment, query, headers, body)
                        })
                        .layer(DefaultBodyLimit::max(body_limit)),
                    ),
                )
            }
        });
    // A static asset needs no sign-in, so it reads nothing of the request.
    // The mode says at each request whether it serves its assets.
    let router = state.sign_in_static_assets.iter().cloned().fold(
        router,
        |router, (path, media_type, body)| {
            router.route(
                &path,
                get(
                    move |State(state): State<AuthorizationServerHttpState>| async move {
                        if !state.sign_in_mode.serves_static_assets() {
                            return axum::http::StatusCode::NOT_FOUND.into_response();
                        }
                        ([(header::CONTENT_TYPE, media_type)], body).into_response()
                    },
                ),
            )
        },
    );
    router.with_state(state)
}

fn health_routes(router: Router, readiness: Option<crate::ListenerReadiness>) -> Router {
    use axum::http::StatusCode;
    router
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route(
            "/readyz",
            get(move || {
                let readiness = readiness.clone();
                async move {
                    match readiness {
                        Some(readiness) if readiness.is_ready().await => StatusCode::OK,
                        _ => StatusCode::SERVICE_UNAVAILABLE,
                    }
                }
            }),
        )
}

async fn start_listener(
    bind_addr: SocketAddr,
    router: Router,
    first_owner_claim: Option<claim_page::FirstOwnerClaim>,
    provisioning_mode: Option<Arc<dyn coral_provisioning::ProvisioningMode>>,
) -> Result<RunningCoralAuthorizationServer, AuthServerError> {
    let listener = TcpListener::bind(bind_addr)
        .await
        .map_err(|source| AuthServerError::Bind {
            address: bind_addr,
            source,
        })?;
    let local_addr = listener.local_addr().map_err(AuthServerError::LocalAddr)?;
    let endpoint_uri = format!("http://{local_addr}");
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    // axum leaves Nagle's algorithm on, so a small write can wait for the
    // client's delayed ACK.
    let listener = listener.tap_io(|stream| {
        if stream.set_nodelay(true).is_err() {
            tracing::warn!("failed to set TCP_NODELAY on an accepted connection");
        }
    });
    let task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _result = shutdown_rx.await;
            })
            .await
    });
    Ok(RunningCoralAuthorizationServer {
        local_addr,
        endpoint_uri,
        first_owner_claim,
        provisioning_mode,
        shutdown_tx: Some(shutdown_tx),
        task: Some(task),
    })
}

/// An active Coral authorization-server listener with deterministic graceful shutdown.
///
/// Only [`Self::shutdown`] guarantees the listening port has been released when
/// it returns: it joins the serve task. Dropping the handle signals shutdown but
/// leaves the task detached, so a caller that drops and immediately rebinds the
/// same fixed address can still lose the race and see `EADDRINUSE`.
pub struct RunningCoralAuthorizationServer {
    local_addr: SocketAddr,
    endpoint_uri: String,
    first_owner_claim: Option<claim_page::FirstOwnerClaim>,
    provisioning_mode: Option<Arc<dyn coral_provisioning::ProvisioningMode>>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<std::io::Result<()>>>,
}

impl RunningCoralAuthorizationServer {
    /// Returns the listener address, including an OS-assigned port.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns the cleartext listener endpoint, including an assigned port.
    #[must_use]
    pub fn endpoint_uri(&self) -> &str {
        &self.endpoint_uri
    }

    /// The claim URL for the first Organization Owner, generated in memory
    /// when Built-in Sign-in starts with no Owner yet. Returns `None` if
    /// startup found an Owner, after this instance's claim retires (on
    /// completion or when a claim request observes an existing Owner), or
    /// under any other sign-in mode.
    #[must_use]
    pub fn first_owner_claim_url(&self) -> Option<String> {
        self.first_owner_claim
            .as_ref()
            .and_then(claim_page::FirstOwnerClaim::claim_url)
            .map(|url| url.as_str().to_owned())
    }

    /// Whether a configured inbound provisioning mode is currently enabled.
    ///
    /// Queried live on every call (never cached at startup). Returns `false`
    /// when `[auth.provisioning]` is not configured.
    #[must_use]
    pub fn is_provisioning_enabled(&self) -> bool {
        self.provisioning_mode
            .as_ref()
            .is_some_and(|mode| mode.is_enabled())
    }

    /// Requests graceful shutdown and joins the HTTP server task.
    /// # Errors
    /// Returns an error when the server task fails.
    pub async fn shutdown(self) -> Result<(), AuthServerError> {
        self.shutdown_with_timeout(SHUTDOWN_TIMEOUT).await
    }

    async fn shutdown_with_timeout(mut self, timeout: Duration) -> Result<(), AuthServerError> {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _result = shutdown_tx.send(());
        }
        if let Some(mut task) = self.task.take() {
            let Ok(result) = tokio::time::timeout(timeout, &mut task).await else {
                task.abort();
                let _result = task.await;
                return Err(AuthServerError::ShutdownTimedOut);
            };
            result
                .map_err(AuthServerError::Join)?
                .map_err(AuthServerError::Server)?;
        }
        Ok(())
    }
}

impl Drop for RunningCoralAuthorizationServer {
    fn drop(&mut self) {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _result = shutdown_tx.send(());
        }
    }
}

/// One route registered from the sign-in mode's declared URLs.
struct SignInRoute {
    segment: &'static str,
    path: String,
    method: ModeMethod,
}

#[derive(Clone)]
struct AuthorizationServerHttpState {
    settings: Arc<ResolvedAuthSettings>,
    /// The deployment's public JWK Set JSON document, built once at startup.
    jwks_json: axum::body::Bytes,
    /// Authorization codes awaiting redemption, shared by every process.
    codes: AuthorizationCodes,
    /// Redeems codes and refresh tokens into access tokens.
    tokens: coral_auth::user_tokens::UserTokens,
    /// Begins each sign-in and proves its person.
    sign_in_mode: Arc<dyn coral_sign_in::SignInMode>,
    /// The segment, path and method of each of the sign-in mode's URLs, read
    /// once and checked.
    sign_in_routes: Arc<[SignInRoute]>,
    /// The path, `Content-Type` and body of each of the sign-in mode's
    /// static assets, read once and checked.
    sign_in_static_assets: Arc<[(String, header::HeaderValue, axum::body::Bytes)]>,
    authorization_resources: Arc<BTreeSet<String>>,
    workspace_resource_family: Option<Arc<WorkspaceMcpUrls>>,
    client_metadata_resolver: Arc<dyn ClientMetadataResolver>,
    clients: OAuthClients,
    /// Provisions stable User identities and, when the bootstrap Owner signs in
    /// to an empty Organization, the initial `General` Workspace.
    login_workflow: coral_administration::LoginWorkflow,
    /// User directory for Built-in Sign-in's first-owner claim and
    /// password-join Sign-in Credential checks.
    user_directory: UserDirectory,
    /// This Coral Instance's in-memory first-owner claim state, present only
    /// under Built-in Sign-in.
    first_owner_claim: Option<claim_page::FirstOwnerClaim>,
    /// The Workspaces a User can pick when they sign in at the Organization
    /// MCP Endpoint.
    workspaces: coral_workspace::WorkspaceModule,
    /// The current authority of a User who signs in there.
    organization: coral_workspace::OrganizationModule,
    /// Names each Workspace's Providers on that page; display only.
    providers: coral_provider::ProviderModule,
    /// The deployment database, used for Credential Link inspection and consumption.
    database: Arc<coral_db::Database>,
    /// The deployment's one clock. A handler reads it once and passes that
    /// instant to everything the request decides.
    clock: Arc<dyn coral_db::Clock>,
}

impl AuthorizationServerHttpState {
    #[expect(
        clippy::too_many_arguments,
        reason = "each argument is one part of the prepared server, which is the one production caller"
    )]
    fn new(
        settings: Arc<ResolvedAuthSettings>,
        session_tokens: SessionTokenIssuer,
        authorization_resources: Arc<BTreeSet<String>>,
        workspace_resource_family: Option<WorkspaceMcpUrls>,
        database: Arc<coral_db::Database>,
        outbound_policy: coral_outbound::DestinationPolicy,
        (sign_in_name, sign_in_mode): (ModeName, Arc<dyn coral_sign_in::SignInMode>),
        workspace_workflow: coral_administration::WorkspaceWorkflow,
        first_owner_claim: Option<claim_page::FirstOwnerClaim>,
        provisioning_mode: Option<&Arc<dyn coral_provisioning::ProvisioningMode>>,
        clock: Arc<dyn coral_db::Clock>,
    ) -> Result<Self, AuthServerError> {
        let urls = sign_in_mode.urls();
        let assets = sign_in_mode.static_assets();
        coral_sign_in::ModeUrl::check_all(&urls, &assets).map_err(|error| {
            AuthServerError::Config(format!(
                "sign-in mode `{}` cannot serve its URLs: {error}",
                sign_in_name.as_str()
            ))
        })?;
        let sign_in_routes = urls
            .into_iter()
            .map(|url| SignInRoute {
                segment: url.segment(),
                path: url.path(sign_in_name),
                method: url.method(),
            })
            .collect();
        // `check_all` refused a media type that is not a header value.
        let sign_in_static_assets = assets
            .into_iter()
            .map(|asset| {
                (
                    asset.path(sign_in_name),
                    header::HeaderValue::from_static(asset.media_type()),
                    axum::body::Bytes::from(asset.body().to_owned()),
                )
            })
            .collect();
        // Preserve local MCP client-ID derivation, but never treat an HTTPS
        // MCP base as an operator-registered Reef metadata destination. Only
        // the explicit Reef resource registry can grant private HTTPS fetching.
        let mut client_id_derivation_resources = (*authorization_resources).clone();
        if let Some(family) = &workspace_resource_family
            && family.base().url().scheme() == "http"
        {
            client_id_derivation_resources.insert(family.base().identifier().to_string());
        }
        let client_metadata_resolver = HttpClientMetadataResolver::new(
            settings.authorization_server().issuer(),
            &client_id_derivation_resources,
            outbound_policy,
        )
        .map_err(|error| AuthServerError::ClientMetadataResolver(error.to_string()))?;
        // Config validation already held these entries to canonical spellings;
        // only the constructed resolver knows the topology that decides
        // whether each one can ever equal an accepted client ID.
        for client_id in settings.authorization_server().trusted_clients() {
            client_metadata_resolver
                .check_trusted_client_id(client_id)
                .map_err(|error| {
                    AuthServerError::Config(format!(
                        "invalid auth configuration: auth.trusted_clients \
                         entry `{client_id}` cannot match a client ID this server accepts: {error}"
                    ))
                })?;
        }
        // Registered clients resolve from the database; every other client ID
        // falls through to its metadata document.
        let clients = OAuthClients::new(database.clone(), Arc::new(client_metadata_resolver));
        let user_directory = settings.user_directory(
            database.clone(),
            sign_in_name,
            sign_in_mode.as_ref(),
            provisioning_mode,
        );
        let workspaces = coral_workspace::WorkspaceModule::new(database.clone());
        let organization = settings.organization_module(database.clone());
        let providers = workspace_workflow.providers().clone();
        let login_workflow = coral_administration::LoginWorkflow::new(
            database.clone(),
            user_directory.clone(),
            workspace_workflow,
        );
        let jwks_json = axum::body::Bytes::from(session_tokens.jwks_json().to_owned());
        let tokens = coral_auth::user_tokens::UserTokens::new(database.clone(), session_tokens)
            .with_refresh_grant_lifetime(settings.refresh_token_ttl());
        Ok(Self {
            settings,
            jwks_json,
            codes: AuthorizationCodes::new(database.clone()),
            tokens,
            sign_in_mode,
            sign_in_routes,
            sign_in_static_assets,
            authorization_resources,
            workspace_resource_family: workspace_resource_family.map(Arc::new),
            client_metadata_resolver: Arc::new(clients.clone()),
            clients,
            login_workflow,
            user_directory,
            first_owner_claim,
            workspaces,
            organization,
            providers,
            database,
            clock,
        })
    }

    /// What authorization requests that target `resource` reach, or `None`
    /// when they may not target it.
    ///
    /// A canonical resource is acceptable when it was registered exactly or
    /// when it is one of the MCP endpoints. Workspace existence is
    /// deliberately not consulted: the OAuth flow answers identically for
    /// every well-formed workspace resource, so it discloses nothing about
    /// which workspaces exist.
    pub(super) fn authorization_resource(&self, resource: &str) -> Option<AuthorizationResource> {
        if let Some(endpoint) = self
            .workspace_resource_family
            .as_ref()
            .and_then(|family| family.parse_endpoint(resource))
        {
            return Some(AuthorizationResource::Mcp(endpoint));
        }
        self.authorization_resources
            .contains(resource)
            .then_some(AuthorizationResource::Registered)
    }

    /// The authorization server's `issuer` URL.
    pub(super) fn issuer(&self) -> &str {
        self.settings.authorization_server().issuer()
    }

    /// Rebuilds the client callback sealed in `request` with this server's
    /// `iss`.
    ///
    /// `redirect_uri` is only ever sealed after `authorize`'s
    /// `registered_redirect` matched it against a registered URI and parsed it
    /// under [`BrowserRedirect`](coral_outbound::BrowserRedirect).
    pub(super) fn sealed_redirect(
        &self,
        request: &super::sealed_handshake::ClientRequest,
    ) -> Option<response::TrustedRedirect<'_>> {
        response::TrustedRedirect::parse(
            &request.redirect_uri,
            request.client_state.clone(),
            self.issuer(),
        )
    }

    /// Whether `request` is Coral's own web login, rather than another OAuth
    /// Client such as an MCP client.
    pub(super) fn is_web_login(&self, request: &super::sealed_handshake::ClientRequest) -> bool {
        self.settings
            .authorization_server()
            .web_login(&request.client_id, &request.redirect_uri)
            .is_some()
    }

    /// Which client began `session`, for a sign-in mode's page to name.
    pub(super) fn sign_in_client<'a>(
        &self,
        session: &'a super::sealed_handshake::SignInSession,
    ) -> coral_sign_in::SignInClient<'a> {
        if self.is_web_login(&session.request) {
            coral_sign_in::SignInClient::Web
        } else {
            coral_sign_in::SignInClient::OAuth {
                name: session.client_name.as_deref(),
            }
        }
    }

    /// Whether the browser cookies this server sets carry `Secure` and the
    /// `__Host-` prefix, which only an HTTPS issuer can use.
    pub(super) fn secure_cookies(&self) -> bool {
        self.issuer().starts_with("https://")
    }

    /// The attributes of every sign-in cookie: this server's, with the
    /// sign-in mode's `SameSite`.
    pub(super) fn sign_in_cookie_attributes(&self) -> sign_in_cookie::Attributes {
        sign_in_cookie::Attributes::new(self.secure_cookies(), self.sign_in_mode.same_site())
    }

    /// Which current Organization Members may use the Credential Link page in
    /// this server's sign-in mode (ADR 0045).
    pub(super) fn credential_link_eligibility(
        &self,
    ) -> coral_auth::credential_links::CredentialLinkEligibility {
        if self.settings.is_built_in() {
            coral_auth::credential_links::CredentialLinkEligibility::AnyMember
        } else {
            coral_auth::credential_links::CredentialLinkEligibility::UnjoinedCredentialHolder
        }
    }
}

/// What an acceptable authorization resource names on this server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum AuthorizationResource {
    /// One of the MCP endpoints.
    Mcp(coral_mcp::McpEndpoint),
    /// A resource registered exactly, such as the web interface.
    Registered,
}

impl AuthorizationResource {
    /// Whether a sign-in for it ends with the User picking a Workspace, on
    /// the page where they also approve the client.
    pub(super) fn picks_workspace(&self) -> bool {
        *self == Self::Mcp(coral_mcp::McpEndpoint::Organization)
    }
}

/// Builds a test [`coral_administration::WorkspaceWorkflow`] with an inert
/// `SearchIndex` for authorization-server tests started outside `Engine`
/// composition.
#[cfg(test)]
pub(crate) fn test_workspace_workflow(
    database: &Arc<coral_db::Database>,
) -> coral_administration::WorkspaceWorkflow {
    let workspaces = coral_workspace::WorkspaceModule::new(database.clone());
    let providers = coral_provider::ProviderModule::new(
        crate::auth::test_config::loopback_policy(),
        database.clone(),
        workspaces.clone(),
        coral_catalog::BuiltinCatalog::running().expect("the built-in catalog prepares"),
        coral_catalog::SchemaGraphCache::with_default_budget(),
    );
    coral_administration::WorkspaceWorkflow::new(
        database.clone(),
        workspaces,
        providers,
        coral_search::SearchIndex::inert(database.clone()),
    )
}

/// Handler state for the route tests in this module's children and sibling
/// sign-in modes.
#[cfg(test)]
pub(in crate::auth) mod test_state {
    use std::sync::Arc;

    use coral_test_support::TestDatabase;

    use super::AuthorizationServerHttpState;
    use crate::auth::test_config::{
        loopback_policy, resolved_built_in_settings, resolved_settings, resolved_test_mode_settings,
    };

    /// The public URL client `client_id`, authenticated as a token request
    /// that presents no credential authenticates it.
    pub(super) async fn authenticated(
        database: Arc<coral_db::Database>,
        client_id: &str,
    ) -> coral_auth::oauth_clients::AuthenticatedClient {
        coral_auth::oauth_clients::OAuthClients::new(database, Arc::new(NoFetch))
            .authenticate(
                client_id,
                &coral_auth::oauth_clients::PresentedCredential::None,
            )
            .await
            .expect("a URL client authenticates as a public client")
    }

    /// A URL client authenticates without its metadata document.
    struct NoFetch;

    #[async_trait::async_trait]
    impl super::ClientMetadataResolver for NoFetch {
        async fn resolve(
            &self,
            _: &str,
        ) -> Result<
            coral_auth::oauth_clients::OAuthClientRegistration,
            coral_auth::oauth_clients::ClientMetadataError,
        > {
            panic!("client authentication must never fetch URLs")
        }
    }

    /// Opens a migrated database for the server to record its sign-ins in.
    pub(in crate::auth) async fn database() -> TestDatabase {
        TestDatabase::new(coral_db::migration_plan())
            .await
            .expect("test database")
    }

    /// Builds the production state over `database` for a provider at
    /// `provider_issuer`, accepting only the exact `resources`.
    ///
    /// `extra` is passed to [`resolved_settings`]. Tests replace individual
    /// fields, such as the client metadata resolver, on the returned state.
    pub(super) fn http_state(
        database: &TestDatabase,
        provider_issuer: &str,
        extra: &str,
        resources: &[&str],
    ) -> AuthorizationServerHttpState {
        resolved_state(
            database,
            resolved_settings(provider_issuer, extra),
            resources,
        )
    }

    /// [`http_state`] with `mode` as the sign-in mode, named `test`.
    pub(super) fn http_state_with_mode(
        database: &TestDatabase,
        provider_issuer: &str,
        extra: &str,
        resources: &[&str],
        mode: Arc<dyn coral_sign_in::SignInMode>,
    ) -> AuthorizationServerHttpState {
        let (settings, session_tokens) = resolved_settings(provider_issuer, extra);
        let name = coral_sign_in::ModeName::new("test").expect("a mode's name");
        state_over(
            database,
            settings,
            session_tokens,
            resources,
            (name, mode),
            Arc::new(coral_db::SystemClock),
        )
    }

    /// The production state over `database` for a build that registers
    /// `coral-sign-in`'s test mode and a config that selects it, with
    /// `settings` beside its `sign_in_url` and `extra` as for
    /// [`http_state`].
    pub(super) fn test_mode_state(
        database: &TestDatabase,
        settings: &str,
        extra: &str,
        resources: &[&str],
    ) -> AuthorizationServerHttpState {
        resolved_state(
            database,
            resolved_test_mode_settings(settings, extra),
            resources,
        )
    }

    fn resolved_state(
        database: &TestDatabase,
        resolved: (super::ResolvedAuthSettings, coral_auth::SessionTokenIssuer),
        resources: &[&str],
    ) -> AuthorizationServerHttpState {
        resolved_state_with_clock(
            database,
            resolved,
            resources,
            Arc::new(coral_db::SystemClock),
        )
    }

    fn resolved_state_with_clock(
        database: &TestDatabase,
        (settings, session_tokens): (super::ResolvedAuthSettings, coral_auth::SessionTokenIssuer),
        resources: &[&str],
        clock: Arc<dyn coral_db::Clock>,
    ) -> AuthorizationServerHttpState {
        let mode = settings
            .sign_in_mode(
                loopback_policy(),
                super::UserDirectory::new(database.database()),
            )
            .expect("sign-in mode");
        state_over(database, settings, session_tokens, resources, mode, clock)
    }

    /// Builds the production state over `database` for a test configuration
    /// that selects `mode = "built-in"` driven by `clock`.
    pub(super) fn built_in_http_state(
        database: &TestDatabase,
        clock: Arc<dyn coral_db::Clock>,
        extra: &str,
        resources: &[&str],
    ) -> AuthorizationServerHttpState {
        resolved_state_with_clock(
            database,
            resolved_built_in_settings(extra),
            resources,
            clock,
        )
    }

    /// Serves a test configuration that selects `mode = "built-in"` on a
    /// loopback port driven by `clock`, resolving the configured HTTPS web
    /// client in-memory so `.test` origins need no external DNS.
    pub(in crate::auth) async fn serve_built_in_mode(
        database: &TestDatabase,
        clock: Arc<dyn coral_db::Clock>,
        extra: &str,
        resources: &[&str],
        workspace_family: Option<super::WorkspaceMcpUrls>,
    ) -> super::RunningCoralAuthorizationServer {
        let mut state = built_in_http_state(database, clock, extra, resources);
        let first_owner_claim =
            super::claim_page::FirstOwnerClaim::prepare(&state.settings, &state.organization)
                .await
                .expect("prepare first-owner claim");
        state.first_owner_claim = first_owner_claim;
        if let Some(web_origin) = state.settings.authorization_server().web_public_url() {
            let clients = coral_auth::oauth_clients::OAuthClients::new(
                database.database(),
                Arc::new(ConfiguredWebClient(web_origin.to_owned())),
            );
            state.client_metadata_resolver = Arc::new(clients.clone());
            state.clients = clients;
        }
        state.workspace_resource_family = workspace_family.map(Arc::new);
        serve(state).await
    }

    struct ConfiguredWebClient(String);

    #[async_trait::async_trait]
    impl super::ClientMetadataResolver for ConfiguredWebClient {
        async fn resolve(
            &self,
            client_id: &str,
        ) -> Result<
            coral_auth::oauth_clients::OAuthClientRegistration,
            coral_auth::oauth_clients::ClientMetadataError,
        > {
            let expected = format!("{}/.well-known/oauth-client", self.0);
            if client_id == expected {
                Ok(coral_auth::oauth_clients::OAuthClientRegistration {
                    redirect_uris: vec![format!("{}/auth/callback", self.0)],
                    client_name: "Coral".into(),
                    refresh_eligible: true,
                })
            } else {
                Err(coral_auth::oauth_clients::ClientMetadataError::InvalidClientId)
            }
        }
    }

    /// Row counts for each table in `tables`, read in one snapshot.
    pub(super) async fn table_row_counts(
        database: &TestDatabase,
        tables: &[&'static str],
    ) -> Vec<(&'static str, i64)> {
        let db = database.database();
        let mut transaction = db.begin_read_snapshot().await.expect("snapshot");
        let mut counts = Vec::new();
        for &table in tables {
            let rows: Vec<(i64,)> = transaction
                .fetch_all_sql(
                    &format!("SELECT COUNT(*) FROM {table}"),
                    sea_query::Values(Vec::new()),
                )
                .await
                .expect("count");
            counts.extend(rows.into_iter().map(|(count,)| (table, count)));
        }
        transaction.rollback().await.expect("rollback");
        counts
    }

    /// How many rows each table that a sign-in writes holds: Users, User
    /// Identifiers and authorization codes.
    pub(in crate::auth) async fn sign_in_rows(database: &TestDatabase) -> Vec<(&'static str, i64)> {
        table_row_counts(
            database,
            &["users", "user_identifiers", "oauth_authorization_codes"],
        )
        .await
    }

    /// How many rows each table touched by a first-owner claim holds.
    pub(super) async fn claim_rows(database: &TestDatabase) -> Vec<(&'static str, i64)> {
        table_row_counts(
            database,
            &[
                "users",
                "user_profiles",
                "organization_authority_records",
                "sign_in_credentials",
                "organization_lifecycle_events",
                "oauth_authorization_codes",
            ],
        )
        .await
    }

    /// A browser that follows no redirect.
    pub(in crate::auth) fn browser() -> reqwest::Client {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("client")
    }

    /// Builds the traced HTTP router for `state` for in-process route tests.
    pub(super) fn router(state: AuthorizationServerHttpState) -> super::Router {
        coral_telemetry::trace_http_routes(
            super::auth_router(state),
            coral_telemetry::metric::Interface::Auth,
        )
    }

    /// Serves `state` on a loopback port, as the server does.
    pub(super) async fn serve(
        state: AuthorizationServerHttpState,
    ) -> super::RunningCoralAuthorizationServer {
        let first_owner_claim = state.first_owner_claim.clone();
        super::start_listener(
            state.settings.bind_addr(),
            super::auth_router(state),
            first_owner_claim,
            None,
        )
        .await
        .expect("the listener starts")
    }

    fn state_over(
        database: &TestDatabase,
        settings: super::ResolvedAuthSettings,
        session_tokens: coral_auth::SessionTokenIssuer,
        resources: &[&str],
        mode: (coral_sign_in::ModeName, Arc<dyn coral_sign_in::SignInMode>),
        clock: Arc<dyn coral_db::Clock>,
    ) -> AuthorizationServerHttpState {
        let provisioning_mode = settings
            .provisioning_mode(database.database(), Arc::clone(&clock))
            .expect("provisioning mode");
        AuthorizationServerHttpState::new(
            Arc::new(settings),
            session_tokens,
            Arc::new(
                resources
                    .iter()
                    .map(|resource| (*resource).to_owned())
                    .collect(),
            ),
            None,
            database.database(),
            loopback_policy(),
            mode,
            super::test_workspace_workflow(&database.database()),
            None,
            provisioning_mode.as_ref(),
            clock,
        )
        .expect("authorization server state")
    }

    pub(super) fn login_workflow(database: &TestDatabase) -> coral_administration::LoginWorkflow {
        coral_administration::LoginWorkflow::new(
            database.database(),
            super::UserDirectory::new(database.database()),
            super::test_workspace_workflow(&database.database()),
        )
    }

    /// Asserts that `headers` carry every security header of the approval
    /// page: HTML content type, no cache, `same-origin` referrer policy,
    /// `nosniff`, `X-Frame-Options: DENY`, and the CSP pinned to the approval
    /// stylesheet.
    pub(in crate::auth) fn assert_approval_page_headers(
        headers: &axum::http::HeaderMap,
        case: &str,
    ) {
        use axum::http::header;
        use base64::Engine as _;
        use base64::engine::general_purpose::STANDARD;
        use sha2::{Digest as _, Sha256};

        let style_hash = STANDARD.encode(Sha256::digest(
            super::approval_page::APPROVAL_PAGE_STYLES.as_bytes(),
        ));
        let expected_csp = format!(
            "default-src 'none'; base-uri 'none'; frame-ancestors 'none'; \
             style-src 'sha256-{style_hash}'"
        );
        for (name, value) in [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
            (header::PRAGMA, "no-cache"),
            (header::REFERRER_POLICY, "same-origin"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CONTENT_SECURITY_POLICY, expected_csp.as_str()),
            (header::X_FRAME_OPTIONS, "DENY"),
        ] {
            assert_eq!(
                headers.get(&name).and_then(|v| v.to_str().ok()),
                Some(value),
                "{case}: header {name}"
            );
        }
    }

    /// Asserts that `html` carries no `<script>`, no inline `style=`, no
    /// unexpanded `@@` template slot, and embeds the exact shared approval
    /// stylesheet so its CSP hash matches.
    pub(in crate::auth) fn assert_script_free_styled_html(html: &str, case: &str) {
        assert!(!html.to_ascii_lowercase().contains("<script"), "{case}");
        assert!(!html.contains(" style="), "{case}");
        assert!(!html.contains("@@"), "{case}: unexpanded slot");
        let styles = html
            .split_once("<style>")
            .and_then(|(_, rest)| rest.split_once("</style>"))
            .expect("one embedded stylesheet")
            .0;
        assert_eq!(styles, super::approval_page::APPROVAL_PAGE_STYLES, "{case}");
    }

    /// Extracts the sealed `ticket` hidden input from an approval or picker page.
    pub(in crate::auth) fn ticket_from_page(page: &str) -> String {
        page.split("name=\"ticket\" value=\"")
            .nth(1)
            .and_then(|tail| tail.split('"').next())
            .expect("approval ticket")
            .to_owned()
    }

    /// The first `name=value` pair a response sets whose name starts with `prefix`.
    pub(in crate::auth) fn cookie_pair(response: &reqwest::Response, prefix: &str) -> String {
        response
            .headers()
            .get_all(reqwest::header::SET_COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .filter_map(|value| value.split(';').next())
            .find(|pair| pair.starts_with(prefix))
            .expect("cookie")
            .to_owned()
    }

    /// `coral-sign-in`'s test mode at `https://idp.example.test/start`,
    /// with `settings` beside it.
    pub(super) fn test_mode(settings: &str) -> Arc<dyn coral_sign_in::SignInMode> {
        coral_sign_in::testing::mode(&format!(
            "sign_in_url = 'https://idp.example.test/start'\n{settings}"
        ))
    }

    /// A mode that names the sign-in whose value is the whole query, and
    /// refuses the begin, the check and a sign-in with no cookie with its
    /// refusal.
    pub(super) struct Refusing(pub(super) coral_sign_in::Refusal);

    #[async_trait::async_trait]
    impl coral_sign_in::SignInMode for Refusing {
        fn urls(&self) -> Vec<coral_sign_in::ModeUrl> {
            Vec::new()
        }

        async fn begin(
            &self,
            _sign_in: &coral_sign_in::SignInValue,
            _now: coral_db::UnixNanos,
        ) -> Result<url::Url, coral_sign_in::Refusal> {
            Err(self.0.clone())
        }

        fn names(
            &self,
            request: &coral_sign_in::ModeRequest<'_>,
            _now: coral_db::UnixNanos,
        ) -> coral_sign_in::Named {
            coral_sign_in::Named::SignIn(coral_sign_in::SignInValue::new(request.query.to_owned()))
        }

        fn no_sign_in_cookie(&self, _now: coral_db::UnixNanos) -> coral_sign_in::Refusal {
            self.0.clone()
        }

        async fn check(
            &self,
            _request: &coral_sign_in::ModeRequest<'_>,
            _sign_in: &coral_sign_in::SignInValue,
            _client: &coral_sign_in::SignInClient<'_>,
            _clock: &dyn coral_db::Clock,
        ) -> Result<coral_sign_in::Checked, coral_sign_in::Refusal> {
            Err(self.0.clone())
        }
    }
}

/// Canonicalizes an RFC 8707 `resource` for comparison and recording.
///
/// The identifier a client asks for must land on exactly the string the
/// operator configured, so both sides run the one canonicalizer in
/// [`crate::oauth_resource`].
fn canonical_authorization_resource(value: &str) -> Result<String, OauthUrlError> {
    CanonicalOauthUrl::parse(value).map(CanonicalOauthUrl::into_identifier)
}

async fn authorization_server_metadata(
    State(state): State<AuthorizationServerHttpState>,
) -> impl IntoResponse {
    let authorization_server = state.settings.authorization_server();
    json_response(&serde_json::json!({
        "issuer": authorization_server.issuer,
        "authorization_endpoint": format!("{}/oauth/authorize", authorization_server.issuer),
        "token_endpoint": format!("{}/oauth/token", authorization_server.issuer),
        "jwks_uri": format!("{}{JWKS_PATH}", authorization_server.issuer),
        "registration_endpoint": format!("{}/oauth/register", authorization_server.issuer),
        // Revocation accepts refresh tokens only; access tokens expire.
        "revocation_endpoint": format!("{}/oauth/revoke", authorization_server.issuer),
        "revocation_endpoint_auth_methods_supported": ["none", "client_secret_post"],
        // Reef's web sessions; `/token` and `/end` sit beneath it.
        "coral_web_session_endpoint": format!("{}/oauth/session", authorization_server.issuer),
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code", "refresh_token"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none", "client_secret_post"],
        "client_id_metadata_document_supported": true,
        "authorization_response_iss_parameter_supported": true,
    }))
}

async fn jwks(State(state): State<AuthorizationServerHttpState>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "application/json")],
        state.jwks_json,
    )
}

fn json_response(value: &serde_json::Value) -> impl IntoResponse + use<> {
    (
        [(header::CONTENT_TYPE, "application/json")],
        value.to_string(),
    )
}

#[cfg(test)]
mod tests {
    use crate::auth::test_config::loopback_policy;
    use std::fs;
    use std::net::SocketAddr;

    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use coral_auth::authorization_codes::{AuthorizationCodes, AuthorizationGrant};
    use coral_db::Database;
    use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header, jwk::JwkSet};
    use serde_json::{Value, json};
    use sha2::{Digest as _, Sha256};

    use super::test_state::database;
    use super::{Arc, CoralAuthorizationServer};

    use crate::auth::test_config::{AUTHORIZATION_SERVER, PROVIDER, SESSION};

    fn config(auth: &str) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        let signing_key = coral_test_support::p256_pkcs8();
        fs::write(dir.path().join("session.key"), &signing_key).expect("session key");
        // A section auth does not own stands beside it.
        let config = format!("[otel]\nservice_name = 'preserved'\n[auth]\n{auth}{SESSION}");
        fs::write(dir.path().join("config.toml"), config).expect("config");
        dir
    }

    fn authorization_server(auth_fields: &str) -> tempfile::TempDir {
        config(&format!("{auth_fields}{AUTHORIZATION_SERVER}\n{PROVIDER}"))
    }

    fn server(dir: &tempfile::TempDir, database: Arc<Database>) -> CoralAuthorizationServer {
        server_with_clock(dir, database, Arc::new(coral_db::SystemClock))
    }

    fn server_with_clock(
        dir: &tempfile::TempDir,
        database: Arc<Database>,
        clock: Arc<dyn coral_db::Clock>,
    ) -> CoralAuthorizationServer {
        let config_path = dir.path().join("config.toml");
        let raw = fs::read_to_string(&config_path).expect("config snapshot");
        let settings = crate::bootstrap::auth_settings(&raw)
            .expect("valid config")
            .expect("auth settings");
        CoralAuthorizationServer::from_settings(
            &config_path,
            settings,
            loopback_policy(),
            database,
            clock,
        )
        .expect("valid server dependencies")
    }

    async fn json(client: &reqwest::Client, url: String) -> Value {
        let response = client.get(url).send().await.expect("request");
        assert!(response.status().is_success());
        response.json().await.expect("JSON")
    }

    #[tokio::test]
    async fn uses_passed_settings_without_reopening_config() {
        let fixture = database().await;
        let dir = authorization_server("");
        let config_path = dir.path().join("config.toml");
        let raw = fs::read_to_string(&config_path).expect("config snapshot");
        let settings = crate::bootstrap::auth_settings(&raw)
            .expect("valid config")
            .expect("auth settings");
        fs::remove_file(&config_path).expect("remove config after parsing");

        CoralAuthorizationServer::from_settings(
            &config_path,
            settings,
            loopback_policy(),
            fixture.database(),
            Arc::new(coral_db::SystemClock),
        )
        .expect("prepared from snapshot");
    }

    #[tokio::test]
    async fn rejects_session_tokens_resolved_from_different_settings() {
        let fixture = database().await;
        let dir = authorization_server("");
        let config_path = dir.path().join("config.toml");
        let raw = fs::read_to_string(&config_path).expect("config snapshot");
        let (settings, _issuer) = crate::bootstrap::auth_settings(&raw)
            .expect("valid config")
            .expect("auth settings")
            .resolve_runtime_dependencies(&config_path, &|_| Ok(None))
            .expect("resolved runtime dependencies");
        let signing_key = fs::read(dir.path().join("session.key")).expect("session key");
        let session_tokens = super::SessionTokenIssuer::new(
            Some("http://localhost:9999"),
            signing_key,
            std::time::Duration::from_hours(720),
        )
        .expect("session token issuer");

        let Err(error) = CoralAuthorizationServer::from_resolved_settings(
            settings,
            session_tokens,
            loopback_policy(),
            fixture.database(),
            Arc::new(coral_db::SystemClock),
        ) else {
            panic!("expected mismatched session settings");
        };
        assert!(
            error
                .to_string()
                .contains("does not match authorization-server settings")
        );
    }

    /// The per-workspace MCP family is an authorization resource an authorize
    /// request may target, decided by the URL template rather than by any
    /// registered set: every canonical stable-ID Workspace MCP URL is accepted,
    /// the base itself is not, and no non-canonical spelling sneaks in. Every
    /// exactly-registered resource, configured or added, still stands beside
    /// the family in its canonical spelling. This is the acceptance
    /// `authorize` consults, so a regression that dropped the family would
    /// refuse every real MCP login with `invalid_target`.
    #[tokio::test]
    async fn accepts_the_workspace_family_beside_exact_resources() {
        use crate::oauth_resource::CanonicalOauthUrl;
        use crate::workspace_mcp_urls::WorkspaceMcpUrls;

        let fixture = database().await;
        let dir =
            authorization_server("allowed_audiences = ['https://CONFIGURED.example.test/']\n");
        let base = CanonicalOauthUrl::parse("https://mcp.example.test").expect("origin");
        let prepared = server(&dir, fixture.database())
            .with_authorization_resource("https://CORAL-WEB.example.test/")
            .expect("register the exact extra")
            .with_workspace_resource_family(WorkspaceMcpUrls::new(base).expect("Workspace URLs"));

        let sign_in_mode = prepared
            .settings
            .sign_in_mode(
                prepared.outbound_policy,
                super::UserDirectory::new(prepared.database.clone()),
            )
            .expect("OIDC sign-in");
        let state = super::AuthorizationServerHttpState::new(
            prepared.settings,
            prepared.session_tokens,
            Arc::new(prepared.authorization_resources),
            prepared.workspace_resource_family,
            prepared.database,
            prepared.outbound_policy,
            sign_in_mode,
            prepared
                .workspace_workflow
                .expect("test server attaches workflow"),
            None,
            prepared.provisioning_mode.as_ref(),
            prepared.clock,
        )
        .expect("authorization server state");

        for accepted in [
            "https://mcp.example.test/workspaces/01234567-89ab-4cde-8fab-0123456789ab/mcp",
            "https://mcp.example.test/workspaces/11234567-89ab-4cde-8fab-0123456789ab/mcp",
            // The Organization MCP Endpoint; its sign-in picks the Workspace.
            "https://mcp.example.test/mcp",
            "https://coral-web.example.test",
            "https://configured.example.test",
        ] {
            assert!(
                state.authorization_resource(accepted).is_some(),
                "must accept {accepted}"
            );
        }

        for refused in [
            // Neither the origin nor the retired name-based endpoint is a resource.
            "https://mcp.example.test",
            "https://mcp.example.test/mcp/workspace/team",
            "https://mcp.example.test/workspaces/team/mcp",
            // Non-canonical Workspace identifiers, trailing slashes, and other origins fail.
            "https://mcp.example.test/workspaces/01234567-89AB-4CDE-8FAB-0123456789AB/mcp",
            "https://mcp.example.test/workspaces/01234567-89ab-4cde-8fab-0123456789ab/mcp/",
            "https://mcp.example.test/workspaces/%301234567-89ab-4cde-8fab-0123456789ab/mcp",
            "https://mcp.example.test/workspaces/01234567-89ab-4cde-8fab-0123456789ab/extra/mcp",
            "https://other.example.test/workspaces/01234567-89ab-4cde-8fab-0123456789ab/mcp",
            "https://mcp.example.test/mcp/",
            "https://other.example.test/mcp",
            // Registration stores the canonical spelling only.
            "https://coral-web.example.test/",
        ] {
            assert!(
                state.authorization_resource(refused).is_none(),
                "must refuse {refused}"
            );
        }

        for resource in [
            "http://mcp.example.test",
            "https://user@mcp.example.test",
            "https://mcp.example.test?tenant=one",
            "https://mcp.example.test/#fragment",
        ] {
            let error = server(&dir, fixture.database())
                .with_authorization_resource(resource)
                .err()
                .expect("invalid resource");
            assert!(error.starts_with("authorization resource"), "{error}");
        }
    }

    /// `from_toml` holds `trusted_clients` to canonical spellings, but whether
    /// an entry can ever equal an accepted client ID also depends on the
    /// issuer's scheme and the loopback IDs derived from registered resources.
    /// Every entry here passes config validation, so the topology check at
    /// construction is the only thing standing between it and a server that
    /// silently never skips the approval page.
    #[tokio::test]
    async fn trusted_clients_no_request_could_name_fail_startup() {
        let fixture = database().await;
        for (trusted_client, expected) in [
            (
                "https://client.example.test/",
                "must include a non-root path",
            ),
            ("https://127.0.0.1/oauth/client.json", "host must be public"),
            (
                "http://127.0.0.1:9080/.well-known/oauth-client",
                "authorized explicit-loopback HTTP endpoint",
            ),
        ] {
            let dir = config(&format!(
                "trusted_clients = ['{trusted_client}']\n{AUTHORIZATION_SERVER}{PROVIDER}"
            ));
            let Err(error) = server(&dir, fixture.database()).start().await else {
                panic!("started with dead trusted client `{trusted_client}`");
            };
            let error = error.to_string();
            assert!(error.contains(trusted_client), "{error}");
            assert!(error.contains(expected), "{error}");
        }
    }

    #[tokio::test]
    async fn https_mcp_origin_does_not_authorize_private_reef_metadata() {
        use crate::oauth_resource::CanonicalOauthUrl;
        use crate::workspace_mcp_urls::WorkspaceMcpUrls;

        let client_id = "https://100.64.0.1/.well-known/oauth-client";
        let dir = config(&format!(
            "trusted_clients = ['{client_id}']\n{AUTHORIZATION_SERVER}{PROVIDER}"
        ));
        let base = CanonicalOauthUrl::parse("https://100.64.0.1").expect("MCP origin");
        let fixture = database().await;
        let prepared = server(&dir, fixture.database())
            .with_workspace_resource_family(WorkspaceMcpUrls::new(base).expect("MCP family"));
        let Err(error) = prepared.start().await else {
            panic!("MCP origin must not grant private Reef metadata fetching");
        };
        assert!(error.to_string().contains("host must be public"));
    }

    /// Public HTTPS needs no registration. Private HTTPS and loopback HTTP
    /// require their exact operator-derived client IDs.
    #[tokio::test]
    async fn trusted_clients_the_topology_can_name_start_and_serve() {
        let fixture = database().await;
        for (auth_fields, trusted_client) in [
            ("", "https://client.example.test/oauth/client.json"),
            (
                "allowed_audiences = ['https://100.64.0.1']\n",
                "https://100.64.0.1/.well-known/oauth-client",
            ),
            (
                "allowed_audiences = ['http://127.0.0.1:9080/']\n",
                "http://127.0.0.1:9080/.well-known/oauth-client",
            ),
        ] {
            let dir = config(&format!(
                "{auth_fields}trusted_clients = ['{trusted_client}']\n{AUTHORIZATION_SERVER}{PROVIDER}"
            ));
            let server = server(&dir, fixture.database())
                .start()
                .await
                .expect("start");
            server.shutdown().await.expect("shutdown");
        }
    }

    #[tokio::test]
    async fn serves_metadata_and_stops_cleanly() {
        let dir = authorization_server("");
        let fixture = database().await;
        let server = server(&dir, fixture.database())
            .start()
            .await
            .expect("start");
        let endpoint = server.endpoint_uri().to_string();
        let client = reqwest::Client::new();
        let metadata_url = format!("{endpoint}/.well-known/oauth-authorization-server");
        let metadata = json(&client, metadata_url).await;
        assert_eq!(
            metadata,
            json!({
                "issuer": "http://localhost:9080",
                "authorization_endpoint": "http://localhost:9080/oauth/authorize",
                "token_endpoint": "http://localhost:9080/oauth/token",
                "jwks_uri": "http://localhost:9080/.well-known/jwks.json",
                "registration_endpoint": "http://localhost:9080/oauth/register",
                "revocation_endpoint": "http://localhost:9080/oauth/revoke",
                "revocation_endpoint_auth_methods_supported": ["none", "client_secret_post"],
                "coral_web_session_endpoint": "http://localhost:9080/oauth/session",
                "response_types_supported": ["code"],
                "grant_types_supported": ["authorization_code", "refresh_token"],
                "code_challenge_methods_supported": ["S256"],
                "token_endpoint_auth_methods_supported": ["none", "client_secret_post"],
                "client_id_metadata_document_supported": true,
                "authorization_response_iss_parameter_supported": true,
            })
        );
        let response = client
            .get(format!("{endpoint}/oauth/clients/anything"))
            .send()
            .await
            .expect("request");
        assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
        server.shutdown().await.expect("shutdown");
        let bind_addr = endpoint
            .strip_prefix("http://")
            .expect("HTTP endpoint")
            .parse::<SocketAddr>()
            .expect("socket address");
        tokio::net::TcpListener::bind(bind_addr)
            .await
            .expect("listener released after shutdown");
    }

    #[tokio::test]
    async fn publishes_public_jwks_that_verifies_issued_access_tokens() {
        use super::token::tests::{CLIENT, REDIRECT, VERIFIER, provisioned_user};

        /// An instant in 2100: neither issuance nor verification reads the host clock.
        const NOW: coral_db::UnixNanos = coral_db::UnixNanos::new(4_102_444_800 * 1_000_000_000);
        const RESOURCE: &str = "https://resource.example.test";

        let dir = authorization_server("");
        let fixture = database().await;
        let clock = Arc::new(coral_test_support::ManualClock::starting_at(NOW));
        let running = server_with_clock(&dir, fixture.database(), clock)
            .with_authorization_resource(RESOURCE)
            .expect("resource")
            .start()
            .await
            .expect("start");

        let user_id =
            provisioned_user(&super::test_state::login_workflow(&fixture), "jwks-subject").await;
        AuthorizationCodes::new(fixture.database())
            .issue(
                "jwks-code",
                "jwks-sign-in",
                &AuthorizationGrant {
                    user_id: user_id.clone(),
                    client_id: CLIENT.into(),
                    redirect_uri: REDIRECT.into(),
                    code_challenge: URL_SAFE_NO_PAD.encode(Sha256::digest(VERIFIER.as_bytes())),
                    resource: RESOURCE.into(),
                    workspace_id: None,
                    refresh_eligible: false,
                },
                NOW,
            )
            .await
            .expect("issue code");

        let http = reqwest::Client::new();
        let endpoint = running.endpoint_uri();
        let jwks_response = http
            .get(format!("{endpoint}/.well-known/jwks.json"))
            .send()
            .await
            .expect("GET jwks");
        assert_eq!(jwks_response.status(), reqwest::StatusCode::OK);
        assert_eq!(
            jwks_response.headers().get(reqwest::header::CONTENT_TYPE),
            Some(&reqwest::header::HeaderValue::from_static(
                "application/json"
            ))
        );
        let jwks: JwkSet = jwks_response.json().await.expect("JwkSet");
        assert_eq!(jwks.keys.len(), 1);

        let token_response: Value = http
            .post(format!("{endpoint}/oauth/token"))
            .form(&[
                ("grant_type", "authorization_code"),
                ("code", "jwks-code"),
                ("client_id", CLIENT),
                ("redirect_uri", REDIRECT),
                ("code_verifier", VERIFIER),
                ("resource", RESOURCE),
            ])
            .send()
            .await
            .expect("POST token")
            .json()
            .await
            .expect("token JSON");
        let access_token = token_response
            .get("access_token")
            .and_then(Value::as_str)
            .expect("access_token");

        let jwk = jwks.keys.first().expect("one key");
        let header = decode_header(access_token).expect("token header");
        assert!(header.kid.is_some());
        assert_eq!(jwk.common.key_id, header.kid);

        let mut validation = Validation::new(Algorithm::ES256);
        validation.validate_exp = false;
        validation.validate_nbf = false;
        validation.set_issuer(&["http://localhost:9080"]);
        validation.set_audience(&[RESOURCE]);
        let verified = decode::<Value>(
            access_token,
            &DecodingKey::from_jwk(jwk).expect("decoding key"),
            &validation,
        )
        .expect("token verifies against published key");
        assert_eq!(
            verified.claims.get("sub").and_then(Value::as_str),
            Some(user_id.as_str())
        );
        assert_eq!(
            verified.claims.get("iat").and_then(Value::as_u64),
            Some(NOW.whole_seconds())
        );

        running.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    #[expect(
        clippy::indexing_slicing,
        clippy::too_many_lines,
        reason = "one public HTTP registration and restart journey"
    )]
    async fn public_registration_is_bounded_and_durable_and_cannot_spoof_trust() {
        let dir = authorization_server(
            "trusted_clients = ['https://reef.example.test/.well-known/oauth-client']\n",
        );
        let fixture = database().await;
        let running = server(&dir, fixture.database())
            .with_authorization_resource("https://resource.example.test")
            .unwrap()
            .start()
            .await
            .unwrap();
        let client = super::test_state::browser();
        let endpoint = format!("{}/oauth/register", running.endpoint_uri());
        for (body, content_type, code) in [
            ("{".to_string(), "application/json", "invalid_client_metadata"),
            (r#"[["https://safe.test/callback"],null,null,null,null]"#.to_string(), "application/json", "invalid_client_metadata"),
            (r#"{"redirect_uris":["https://safe.test/callback"],"client_name":"one","client_name":"two"}"#.to_string(), "application/json", "invalid_client_metadata"),
            ("{}".to_string(), "text/plain", "invalid_client_metadata"),
            (json!({"redirect_uris": []}).to_string(), "application/json", "invalid_redirect_uri"),
            (json!({"redirect_uris": ["http://unsafe.test/callback"]}).to_string(), "application/json", "invalid_redirect_uri"),
            (json!({"redirect_uris": ["https://safe.test/callback"], "token_endpoint_auth_method": "client_secret_basic"}).to_string(), "application/json", "invalid_client_metadata"),
            (json!({"redirect_uris": ["https://safe.test/callback"], "unknown": "x".repeat(5120)}).to_string(), "application/json", "invalid_client_metadata"),
        ] {
            let response = client.post(&endpoint).header("content-type", content_type).body(body).send().await.unwrap();
            assert_eq!(response.status(), 400);
            assert_eq!(response.headers()["cache-control"], "no-store");
            let value: Value = response.json().await.unwrap();
            assert_eq!(value["error"], code);
            assert!(value.to_string().len() < 256);
        }
        let response = client
            .post(&endpoint)
            .json(&json!({
                "client_id": "https://reef.example.test/.well-known/oauth-client",
                "client_name": "Reef <script>alert(1)</script>",
                "software_id": "reef", "client_uri": "https://reef.example.test",
                "redirect_uris": ["http://127.0.0.1:1/callback"],
                "grant_types": ["authorization_code", "refresh_token"],
                "token_endpoint_auth_method": "none"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 201);
        assert_eq!(response.headers()["cache-control"], "no-store");
        assert_eq!(response.headers()["content-type"], "application/json");
        let registered: Value = response.json().await.unwrap();
        assert_eq!(
            registered["grant_types"],
            json!(["authorization_code", "refresh_token"])
        );
        let id = registered["client_id"].as_str().unwrap();
        assert!(id.starts_with("dcr_"));
        for _ in 0..59 {
            assert_eq!(
                client
                    .post(&endpoint)
                    .json(&json!({"redirect_uris": ["https://safe.test/callback"]}))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                201
            );
        }
        let throttled = client
            .post(&endpoint)
            .header("x-forwarded-for", "192.0.2.1")
            .json(&json!({"redirect_uris": ["https://safe.test/callback"]}))
            .send()
            .await
            .unwrap();
        assert_eq!(throttled.status(), 429);
        assert_eq!(throttled.headers()["retry-after"], "60");
        assert_eq!(throttled.headers()["cache-control"], "no-store");
        assert_eq!(
            throttled.json::<Value>().await.unwrap()["error"],
            "temporarily_unavailable"
        );
        running.shutdown().await.unwrap();
        let restarted = server(&dir, Arc::new(fixture.connect_peer().await.unwrap()))
            .with_authorization_resource("https://resource.example.test")
            .unwrap()
            .start()
            .await
            .unwrap();
        let authorize = format!("{}/oauth/authorize", restarted.endpoint_uri());
        let fields = [
            ("client_id", id),
            ("redirect_uri", "http://127.0.0.1:55555/callback"),
            ("response_type", "code"),
            ("code_challenge_method", "S256"),
            (
                "code_challenge",
                "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQ",
            ),
            ("resource", "https://resource.example.test"),
        ];
        let response = client.get(&authorize).query(&fields).send().await.unwrap();
        assert_eq!(
            response.status(),
            200,
            "DCR must require consent, not inherit Reef trust: {:?}",
            response.headers()
        );
        let html = response.text().await.unwrap();
        assert!(html.contains("&lt;script&gt;"));
        assert!(!html.contains("<script>alert(1)</script>"));
        for invalid_redirect in [
            "http://127.0.0.1:55555/other",
            "http://localhost:55555/callback",
            "https://evil.test/callback",
        ] {
            let mut invalid = fields;
            invalid[1].1 = invalid_redirect;
            assert_eq!(
                client
                    .get(&authorize)
                    .query(&invalid)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                400
            );
        }
        restarted.shutdown().await.unwrap();
    }

    /// An auth-support request opens a request span in the caller's trace.
    /// Probes open none.
    #[tokio::test]
    async fn requests_open_a_span_in_the_callers_trace() {
        const TRACE: &str = "0af7651916cd43dd8448eb211c80319c";

        let capture = coral_telemetry::testing::SpanCapture::default();
        let _subscriber = tracing::subscriber::set_default(capture.subscriber());
        let dir = authorization_server("");
        let fixture = database().await;
        let server = server(&dir, fixture.database())
            .start()
            .await
            .expect("start");
        let endpoint = server.endpoint_uri().to_string();
        let client = reqwest::Client::new();
        let metadata = client
            .get(format!("{endpoint}/.well-known/oauth-authorization-server"))
            .header("traceparent", format!("00-{TRACE}-b7ad6b7169203331-01"))
            .send()
            .await
            .expect("metadata");
        assert!(metadata.status().is_success());
        let probe = client
            .get(format!("{endpoint}/healthz"))
            .send()
            .await
            .expect("probe");
        assert!(probe.status().is_success());
        server.shutdown().await.expect("shutdown");

        let spans = capture.finished();
        assert!(
            spans
                .iter()
                .all(|span| span.span_context.trace_id().to_string() == TRACE),
            "the probe opens no span: {spans:?}"
        );
        assert!(
            spans
                .iter()
                .any(|span| span.name == "GET /.well-known/oauth-authorization-server"),
            "{spans:?}"
        );
    }

    #[tokio::test]
    async fn local_auth_support_has_no_user_oauth_or_registration_routes() {
        let fixture = database().await;
        let local = CoralAuthorizationServer::start_local(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            crate::ListenerReadiness::from_database(fixture.database()),
        )
        .await
        .unwrap();
        let http = reqwest::Client::new();
        for path in [
            "/.well-known/oauth-authorization-server",
            "/.well-known/jwks.json",
            "/oauth/authorize",
        ] {
            assert_eq!(
                http.get(format!("{}{path}", local.endpoint_uri()))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                404
            );
        }
        assert_eq!(
            http.post(format!("{}/oauth/register", local.endpoint_uri()))
                .json(&json!({"redirect_uris": ["http://127.0.0.1/callback"]}))
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
        local.shutdown().await.unwrap();
    }

    /// A server over `database`, configured for the test mode with `extra`
    /// settings and started, with what its start exported to the operator's
    /// log.
    async fn started_with_the_test_mode(
        database: &coral_test_support::TestDatabase,
        extra: &str,
    ) -> (super::RunningCoralAuthorizationServer, String) {
        use tracing_subscriber::layer::SubscriberExt as _;

        let dir = config(&format!(
            "{AUTHORIZATION_SERVER}\n[auth.provider]\nmode = 'test'\n\
             sign_in_url = 'https://idp.example.test/start'\n{extra}"
        ));
        let config_path = dir.path().join("config.toml");
        let raw = fs::read_to_string(&config_path).expect("config snapshot");
        let modes = coral_sign_in::SignInModes::default()
            .with(Arc::new(coral_sign_in::testing::TestModeFactory));
        let settings = crate::bootstrap::auth_settings_with(&raw, &modes)
            .expect("valid config")
            .expect("auth settings");
        let server = CoralAuthorizationServer::from_settings(
            &config_path,
            settings,
            loopback_policy(),
            database.database(),
            Arc::new(coral_test_support::ManualClock::starting_now()),
        )
        .expect("valid server dependencies");
        let logs = coral_telemetry::testing::ExportCapture::default();
        let running = {
            let _subscriber = tracing::subscriber::set_default(
                tracing_subscriber::registry().with(logs.log_layer()),
            );
            server.start().await.expect("the server starts")
        };
        (running, logs.text())
    }

    /// The server tells the sign-in mode once that it started, after
    /// telemetry starts, so what the mode logs reaches the operator.
    #[tokio::test]
    async fn tells_the_mode_once_that_it_started() {
        let fixture = database().await;
        let (running, logs) = started_with_the_test_mode(&fixture, "").await;
        assert_eq!(
            logs.matches("the test sign-in mode started").count(),
            1,
            "{logs}"
        );
        running.shutdown().await.expect("shutdown");
    }

    /// A mode's static asset answers a GET with its media type and body,
    /// with no sign-in and no cookie, while the mode serves its assets, and
    /// 404 Not Found while it does not.
    #[tokio::test]
    async fn serves_a_modes_static_asset_with_no_sign_in() {
        use reqwest::header::{CONTENT_TYPE, HeaderValue, SET_COOKIE};

        let about = HeaderValue::from_static(coral_sign_in::testing::ABOUT_MEDIA_TYPE);
        for (extra, status, media_type, body) in [
            (
                "",
                200,
                Some(&about),
                "the test sign-in mode of http://localhost:9080/",
            ),
            ("hide_static_assets = true\n", 404, None, ""),
        ] {
            let fixture = database().await;
            let (running, _logs) = started_with_the_test_mode(&fixture, extra).await;
            let response = reqwest::Client::new()
                .get(format!("{}/auth/test/about", running.endpoint_uri()))
                .send()
                .await
                .expect("GET");
            assert_eq!(response.status(), status, "{extra}");
            assert_eq!(response.headers().get(CONTENT_TYPE), media_type, "{extra}");
            assert!(response.headers().get(SET_COOKIE).is_none(), "{extra}");
            assert_eq!(response.text().await.expect("body"), body, "{extra}");
            running.shutdown().await.expect("shutdown");
        }
    }

    #[derive(Clone, Copy)]
    enum RedirectOutcome {
        Code,
        Error(&'static str),
    }

    /// Asserts that `response` redirects to `http://127.0.0.1:55555/callback`
    /// with `tenant=one`, `state`, `outcome`, and `iss` equal to `issuer`
    /// exactly once.
    fn assert_client_redirect(
        response: &reqwest::Response,
        issuer: &str,
        state: &str,
        outcome: RedirectOutcome,
        case: &str,
    ) {
        use reqwest::header::LOCATION;

        assert_eq!(response.status(), reqwest::StatusCode::FOUND, "{case}");
        let url = url::Url::parse(
            response
                .headers()
                .get(LOCATION)
                .expect("location")
                .to_str()
                .expect("ASCII location"),
        )
        .expect("redirect URL");
        assert_eq!(
            (url.scheme(), url.host_str(), url.port(), url.path()),
            ("http", Some("127.0.0.1"), Some(55555), "/callback"),
            "{case}"
        );
        let pairs = url.query_pairs().into_owned().collect::<Vec<_>>();
        assert!(
            pairs.contains(&("tenant".into(), "one".into())),
            "{case}: {pairs:?}"
        );
        match outcome {
            RedirectOutcome::Code => {
                assert!(
                    pairs
                        .iter()
                        .any(|(key, value)| key == "code" && !value.is_empty()),
                    "{case}: expected `code` in {pairs:?}"
                );
                assert!(
                    !pairs.iter().any(|(key, _)| key == "error"),
                    "{case}: unexpected `error` in {pairs:?}"
                );
            }
            RedirectOutcome::Error(expected) => {
                assert!(
                    pairs.contains(&("error".into(), expected.into())),
                    "{case}: expected `error={expected}` in {pairs:?}"
                );
                assert!(
                    !pairs.iter().any(|(key, _)| key == "code"),
                    "{case}: unexpected `code` in {pairs:?}"
                );
            }
        }
        assert_eq!(
            pairs
                .iter()
                .filter(|(key, _)| key == "iss")
                .map(|(_, value)| value.as_str())
                .collect::<Vec<_>>(),
            vec![issuer],
            "{case}: {pairs:?}"
        );
        assert!(
            pairs.contains(&("state".into(), state.into())),
            "{case}: {pairs:?}"
        );
    }

    fn sign_in_from_redirect(response: &reqwest::Response) -> (String, String) {
        let sign_in = url::Url::parse(
            response
                .headers()
                .get(reqwest::header::LOCATION)
                .expect("location")
                .to_str()
                .unwrap(),
        )
        .unwrap()
        .query_pairs()
        .find(|(key, _)| key == "sign_in")
        .expect("sign_in")
        .1
        .into_owned();
        (
            sign_in,
            super::test_state::cookie_pair(response, "__Host-coral_oauth_signin_"),
        )
    }

    async fn provision_workspace_for_test_person(
        db: Arc<Database>,
        person: &str,
        now: coral_db::UnixNanos,
    ) -> String {
        let provisioned = coral_auth::UserDirectory::new(db.clone())
            .provision_login(coral_auth::VerifiedLogin::name_id(person, None, now))
            .await
            .expect("provisioned");
        let coral_auth::LoginProvisioning::Provisioned(user_id) = provisioned else {
            panic!("expected provisioned {person}");
        };
        let actor = coral_workspace::OrganizationModule::new(db.clone())
            .resolve_user_authority(&user_id)
            .await
            .expect("authority");
        coral_workspace::WorkspaceModule::new(db)
            .create(
                &coral_workspace::ChangeContext::new(
                    actor,
                    now,
                    coral_workspace::TraceId::current_or_new(),
                ),
                coral_workspace::WorkspaceDisplayName::parse("Team").unwrap(),
            )
            .await
            .expect("workspace")
            .id()
            .to_string()
    }

    /// Every redirect back to an OAuth Client — on success and on error, across
    /// the authorize request, the approval decision, the identity provider's
    /// callback and the Workspace choice — carries `iss` once, equal to the
    /// `issuer` advertised in the authorization-server metadata (RFC 9207).
    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "walks one registered client through every step that redirects to it"
    )]
    async fn every_client_redirect_carries_the_issuer_once() {
        use super::test_state::{cookie_pair, ticket_from_page};
        use crate::oauth_resource::CanonicalOauthUrl;
        use crate::workspace_mcp_urls::WorkspaceMcpUrls;
        use coral_db::Clock as _;
        use reqwest::header::{CONTENT_TYPE, COOKIE, ORIGIN};

        const CALLBACK: &str = "http://127.0.0.1:55555/callback?tenant=one";
        const RESOURCE: &str = "https://resource.example.test";
        const ORGANIZATION_MCP: &str = "https://mcp.example.test/mcp";
        const CHALLENGE: &str = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQ";
        const STATE: &str = "client-state";

        let fixture = database().await;
        let clock = Arc::new(coral_test_support::ManualClock::starting_now());
        let now = clock.now();
        let workspace_id =
            provision_workspace_for_test_person(fixture.database(), "alice", now).await;
        let mut state = super::test_state::test_mode_state(&fixture, "", "", &[RESOURCE]);
        state.clock = clock;
        state.workspace_resource_family = Some(Arc::new(
            WorkspaceMcpUrls::new(CanonicalOauthUrl::parse("https://mcp.example.test").unwrap())
                .unwrap(),
        ));
        let server = super::test_state::serve(state).await;
        let endpoint = server.endpoint_uri().to_owned();
        let browser = super::test_state::browser();

        let metadata = json(
            &browser,
            format!("{endpoint}/.well-known/oauth-authorization-server"),
        )
        .await;
        let issuer = metadata
            .get("issuer")
            .and_then(Value::as_str)
            .expect("issuer");
        assert_eq!(issuer, crate::auth::test_config::AUTH_ISSUER);
        assert_eq!(
            metadata.get("authorization_response_iss_parameter_supported"),
            Some(&json!(true))
        );

        let registered: Value = browser
            .post(format!("{endpoint}/oauth/register"))
            .json(&json!({ "redirect_uris": [CALLBACK] }))
            .send()
            .await
            .expect("register")
            .json()
            .await
            .expect("registered client");
        let client_id = registered
            .get("client_id")
            .and_then(Value::as_str)
            .expect("client_id");
        let authorize_fields = |resource: &'static str| {
            vec![
                ("client_id", client_id),
                ("redirect_uri", CALLBACK),
                ("response_type", "code"),
                ("code_challenge_method", "S256"),
                ("code_challenge", CHALLENGE),
                ("resource", resource),
                ("state", STATE),
            ]
        };

        // 1. Authorize request: protocol error redirects to the client.
        let mut with_scope = authorize_fields(RESOURCE);
        with_scope.push(("scope", "unsupported"));
        let authorize_error = browser
            .get(format!("{endpoint}/oauth/authorize"))
            .query(&with_scope)
            .send()
            .await
            .expect("authorize error");
        assert_client_redirect(
            &authorize_error,
            issuer,
            STATE,
            RedirectOutcome::Error("invalid_scope"),
            "authorize request error",
        );

        // 2. Approval decision: Cancel redirects to the client with an error.
        let page = browser
            .get(format!("{endpoint}/oauth/authorize"))
            .query(&authorize_fields(RESOURCE))
            .send()
            .await
            .expect("consent page");
        let approval_cookie = cookie_pair(&page, "__Host-coral_oauth_approval=");
        let approval_ticket = ticket_from_page(&page.text().await.expect("HTML"));
        let submit_approval = |decision: &str| {
            browser
                .post(format!("{endpoint}/oauth/authorize"))
                .header(ORIGIN, issuer)
                .header(COOKIE, &approval_cookie)
                .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(format!("ticket={approval_ticket}&decision={decision}"))
                .send()
        };
        let cancelled = submit_approval("cancel").await.expect("approval cancel");
        assert_client_redirect(
            &cancelled,
            issuer,
            STATE,
            RedirectOutcome::Error("access_denied"),
            "approval cancel",
        );

        // 3. Identity provider's callback: error and success both carry `iss`.
        for (case, query, outcome) in [
            (
                "callback error",
                vec![],
                RedirectOutcome::Error("access_denied"),
            ),
            (
                "callback success",
                vec![("person", "alice")],
                RedirectOutcome::Code,
            ),
        ] {
            let (sign_in, cookie) =
                sign_in_from_redirect(&submit_approval("continue").await.expect("begin"));
            let mut params = vec![("sign_in", sign_in.as_str())];
            params.extend(query);
            let response = browser
                .get(format!("{endpoint}/auth/test/answer"))
                .header(COOKIE, cookie)
                .query(&params)
                .send()
                .await
                .expect(case);
            assert_client_redirect(&response, issuer, STATE, outcome, case);
        }

        // 4. Workspace choice: error, cancel and success all carry `iss`.
        let org_authorize = browser
            .get(format!("{endpoint}/oauth/authorize"))
            .query(&authorize_fields(ORGANIZATION_MCP))
            .send()
            .await
            .expect("org authorize");
        let (org_sign_in, org_cookie) = sign_in_from_redirect(&org_authorize);
        let picker = browser
            .get(format!("{endpoint}/auth/test/answer"))
            .header(COOKIE, org_cookie)
            .query(&[("sign_in", org_sign_in.as_str()), ("person", "alice")])
            .send()
            .await
            .expect("picker");
        let picker_cookie = cookie_pair(&picker, "__Host-coral_oauth_approval=");
        let picker_ticket = ticket_from_page(&picker.text().await.expect("picker HTML"));
        for (case, decision, choice, outcome) in [
            (
                "workspace choice unavailable",
                "continue",
                "not-an-id",
                RedirectOutcome::Error("access_denied"),
            ),
            (
                "workspace choice cancel",
                "cancel",
                workspace_id.as_str(),
                RedirectOutcome::Error("access_denied"),
            ),
            (
                "workspace choice success",
                "continue",
                workspace_id.as_str(),
                RedirectOutcome::Code,
            ),
        ] {
            let response = browser
                .post(format!("{endpoint}/oauth/workspace"))
                .header(ORIGIN, issuer)
                .header(COOKIE, &picker_cookie)
                .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(format!(
                    "ticket={picker_ticket}&decision={decision}&workspace={choice}"
                ))
                .send()
                .await
                .expect(case);
            assert_client_redirect(&response, issuer, STATE, outcome, case);
        }

        server.shutdown().await.expect("shutdown");
    }

    /// A registered provisioning mode's router mounts onto `[listeners.auth]`
    /// inside `trace_http_routes(..., Interface::Auth)` before `/healthz` and
    /// `/readyz`, receives `started(now)` once, and answers `is_enabled()` live.
    fn resolve_auth_with_modes(
        raw_extra: &str,
        sign_in_modes: &coral_sign_in::SignInModes,
        prov_modes: &coral_provisioning::ProvisioningModes,
        token: &str,
    ) -> (super::ResolvedAuthSettings, coral_auth::SessionTokenIssuer) {
        let dir = config(&format!("{AUTHORIZATION_SERVER}\n{raw_extra}"));
        let path = dir.path().join("config.toml");
        let raw = fs::read_to_string(&path).unwrap();
        crate::bootstrap::auth_settings_with_modes(&raw, sign_in_modes, prov_modes)
            .unwrap()
            .unwrap()
            .resolve_runtime_dependencies(&path, &|name| {
                Ok((name == "PROV_TOKEN").then(|| token.to_owned()))
            })
            .expect("resolved runtime dependencies")
    }

    #[tokio::test]
    async fn provisioning_mode_mounts_traced_routes_runs_started_and_checks_enabled_live() {
        use coral_provisioning::testing::{
            CapturedEnvironment, TEST_STATUS_PATH, TestProvisioningModeFactory,
        };
        use coral_provisioning::{DirectoryLinkAttribute, ProvisioningSignInTarget};
        use reqwest::StatusCode;

        const TRACE: &str = "0af7651916cd43dd8448eb211c80319c";
        const TOKEN: &str = "canary-auth-server-provisioning-token-0123456789";

        let now = coral_db::UnixNanos::new(1_810_000_000_000_000_000);
        let clock = Arc::new(coral_test_support::ManualClock::starting_at(now));
        let factory = Arc::new(TestProvisioningModeFactory::new());
        let prov_modes = coral_provisioning::ProvisioningModes::default().with(factory.clone());
        let (resolved, session_tokens) = resolve_auth_with_modes(
            &format!(
                "{PROVIDER}\n\
                 [auth.provisioning]\nmode = 'test-directory'\ntoken_env = 'PROV_TOKEN'\n\
                 link_by = 'external_id'\n"
            ),
            &coral_sign_in::SignInModes::default(),
            &prov_modes,
            TOKEN,
        );
        let fixture = database().await;
        let capture = coral_telemetry::testing::SpanCapture::default();
        let _subscriber = tracing::subscriber::set_default(capture.subscriber());
        let server = CoralAuthorizationServer::from_resolved_settings(
            resolved,
            session_tokens,
            loopback_policy(),
            fixture.database(),
            clock,
        )
        .expect("build authorization server")
        .with_readiness(crate::ListenerReadiness::from_database(fixture.database()))
        .with_workspace_workflow(super::test_workspace_workflow(&fixture.database()))
        .start()
        .await
        .expect("start authorization server");

        assert_eq!(factory.started_calls(), 1);
        assert_eq!(factory.started_at(), Some(now));
        assert_eq!(
            factory.captured_environment(),
            Some(CapturedEnvironment {
                coral_url: "http://localhost:9080/".to_owned(),
                token_count: 1,
                link_by: Some(DirectoryLinkAttribute::ExternalId),
                allow_owner_invitations: false,
            })
        );
        assert_eq!(
            factory.captured_sign_in_target(),
            Some(ProvisioningSignInTarget::OidcSubject {
                issuer: "https://accounts.example.test".to_owned(),
            })
        );
        assert!(server.is_provisioning_enabled());

        let endpoint = server.endpoint_uri().to_string();
        let client = reqwest::Client::new();
        let status_url = format!("{endpoint}{TEST_STATUS_PATH}");
        for (n, enabled, token, expected) in [
            (1, true, None, StatusCode::UNAUTHORIZED),
            (2, true, Some(TOKEN), StatusCode::OK),
            (3, false, Some(TOKEN), StatusCode::FORBIDDEN),
        ] {
            factory.set_enabled(enabled);
            assert_eq!(server.is_provisioning_enabled(), enabled);
            let mut req = client
                .get(&status_url)
                .header("traceparent", format!("00-{TRACE}-b7ad6b716920333{n}-01"));
            if let Some(bearer) = token {
                req = req.bearer_auth(bearer);
            }
            assert_eq!(req.send().await.unwrap().status(), expected);
        }
        factory.set_enabled(true);
        assert!(server.is_provisioning_enabled());

        for probe in ["/healthz", "/readyz"] {
            let status = client
                .get(format!("{endpoint}{probe}"))
                .send()
                .await
                .unwrap()
                .status();
            assert_eq!(status, StatusCode::OK, "{probe}");
        }
        server.shutdown().await.expect("shutdown");

        let spans = capture.finished();
        assert!(
            spans
                .iter()
                .all(|s| s.span_context.trace_id().to_string() == TRACE),
            "probes must open no span: {spans:?}"
        );
        let expected_span = format!("GET {TEST_STATUS_PATH}");
        let matching = spans.iter().filter(|s| s.name == expected_span).count();
        assert_eq!(matching, 3, "every request must open a span: {spans:?}");
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "verifies ProvisioningSignInTarget, DirectoryProvisioning::Configured profile locks, and live Directory join pause/resume"
    )]
    async fn provisioning_passes_sign_in_target_and_wires_live_directory_join_into_authorization_server()
     {
        use super::test_state::{browser, cookie_pair, ticket_from_page};
        use coral_administration::{
            DirectoryProvisioningWorkflow, DirectoryRequestContext, DirectoryUserInput,
        };
        use coral_provisioning::ProvisioningSignInTarget;
        use coral_provisioning::testing::TestProvisioningModeFactory;
        use coral_workspace::{OrganizationModule, TraceId, UserId};
        use reqwest::header::{CONTENT_TYPE, COOKIE, ORIGIN};

        const TOKEN: &str = "canary-auth-server-join-token-0123456789abcdef";
        const CALLBACK: &str = "http://127.0.0.1:55556/callback";
        const RESOURCE: &str = "https://resource.example.test";
        const VERIFIER: &str = "directory-join-test-pkce-verifier-0123456789abcdef";

        let now = coral_db::UnixNanos::new(1_815_000_000_000_000_000);
        let clock = Arc::new(coral_test_support::ManualClock::starting_at(now));
        let fixture = database().await;

        let factory = Arc::new(TestProvisioningModeFactory::new());
        let prov_modes = coral_provisioning::ProvisioningModes::default().with(factory.clone());
        let sign_in_modes = coral_sign_in::SignInModes::default()
            .with(Arc::new(coral_sign_in::testing::TestModeFactory));
        let (resolved, session_tokens) = resolve_auth_with_modes(
            "[auth.provider]\nmode = 'test'\nsign_in_url = 'https://idp.example.test/start'\n\
             [auth.provisioning]\nmode = 'test-directory'\ntoken_env = 'PROV_TOKEN'\n\
             link_by = 'external_id'\n",
            &sign_in_modes,
            &prov_modes,
            TOKEN,
        );
        let server = CoralAuthorizationServer::from_resolved_settings(
            resolved,
            session_tokens,
            loopback_policy(),
            fixture.database(),
            clock.clone(),
        )
        .unwrap()
        .with_authorization_resource(RESOURCE)
        .unwrap()
        .with_workspace_workflow(super::test_workspace_workflow(&fixture.database()))
        .start()
        .await
        .unwrap();
        assert_eq!(
            factory.captured_sign_in_target(),
            Some(ProvisioningSignInTarget::NameId)
        );

        let workflow = DirectoryProvisioningWorkflow::new(fixture.database());
        let trace = TraceId::current_or_new();
        let ctx = DirectoryRequestContext {
            channel: "test-directory",
            request_method: Some("POST"),
            occurred_at: now,
            trace_id: &trace,
        };
        let create_dir_user = |name: &'static str, ext: &'static str, email: &'static str| {
            let workflow = workflow.clone();
            async move {
                workflow
                    .create_user(
                        DirectoryUserInput {
                            user_name: email,
                            external_id: Some(ext),
                            display_name: Some(name),
                            given_name: None,
                            family_name: None,
                            email: Some(email),
                            active: true,
                        },
                        ctx,
                    )
                    .await
                    .unwrap()
                    .user_id
            }
        };
        let ada = create_dir_user("Directory Ada", "ext-ada", "ada@example.test").await;
        let bea = create_dir_user("Directory Bea", "ext-bea", "bea@example.test").await;
        let cam = create_dir_user("Directory Cam", "ext-cam", "cam@example.test").await;

        let endpoint = server.endpoint_uri().to_owned();
        let client = browser();
        let registered: Value = client
            .post(format!("{endpoint}/oauth/register"))
            .json(&json!({ "redirect_uris": [CALLBACK] }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let client_id = registered
            .get("client_id")
            .and_then(Value::as_str)
            .unwrap()
            .to_owned();
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(VERIFIER.as_bytes()));

        let query_param = |resp: &reqwest::Response, key: &str| -> String {
            let loc = resp.headers().get(reqwest::header::LOCATION).unwrap();
            url::Url::parse(loc.to_str().unwrap())
                .unwrap()
                .query_pairs()
                .find(|(k, _)| k == key)
                .unwrap()
                .1
                .into_owned()
        };
        let sign_in_as = |person: &'static str| {
            let (client, endpoint, client_id, challenge) = (
                client.clone(),
                endpoint.clone(),
                client_id.clone(),
                challenge.clone(),
            );
            async move {
                let page = client
                    .get(format!("{endpoint}/oauth/authorize"))
                    .query(&[
                        ("client_id", client_id.as_str()),
                        ("redirect_uri", CALLBACK),
                        ("response_type", "code"),
                        ("code_challenge_method", "S256"),
                        ("code_challenge", challenge.as_str()),
                        ("resource", RESOURCE),
                    ])
                    .send()
                    .await
                    .unwrap();
                let approval_cookie = cookie_pair(&page, "coral_oauth_approval=");
                let ticket = ticket_from_page(&page.text().await.unwrap());
                let begin = client
                    .post(format!("{endpoint}/oauth/authorize"))
                    .header(ORIGIN, "http://localhost:9080")
                    .header(COOKIE, &approval_cookie)
                    .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(format!("ticket={ticket}&decision=continue"))
                    .send()
                    .await
                    .unwrap();
                let sign_in = query_param(&begin, "sign_in");
                let sign_in_cookie = cookie_pair(&begin, "coral_oauth_signin_");
                let answer = client
                    .get(format!("{endpoint}/auth/test/answer"))
                    .header(COOKIE, &sign_in_cookie)
                    .query(&[("sign_in", sign_in.as_str()), ("person", person)])
                    .send()
                    .await
                    .unwrap();
                let code = query_param(&answer, "code");
                let token_json: Value = client
                    .post(format!("{endpoint}/oauth/token"))
                    .form(&[
                        ("grant_type", "authorization_code"),
                        ("code", code.as_str()),
                        ("client_id", client_id.as_str()),
                        ("redirect_uri", CALLBACK),
                        ("code_verifier", VERIFIER),
                        ("resource", RESOURCE),
                    ])
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                let payload_b64 = token_json
                    .get("access_token")
                    .and_then(Value::as_str)
                    .unwrap()
                    .split('.')
                    .nth(1)
                    .unwrap();
                let claims: Value =
                    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload_b64).unwrap()).unwrap();
                UserId::parse(claims.get("sub").and_then(Value::as_str).unwrap()).unwrap()
            }
        };
        let read_name = |user_id: UserId| {
            let db = fixture.database();
            async move {
                let mut tx = db.begin_read_snapshot().await.unwrap();
                let name = OrganizationModule::read_current_member_profile_in_transaction(
                    &mut tx, &user_id,
                )
                .await
                .unwrap()
                .name;
                tx.commit().await.unwrap();
                name
            }
        };

        // Enabled: Ada joins her Directory-provisioned UserId and keeps Directory profile intact.
        assert_eq!(sign_in_as("ext-ada").await, ada);
        assert_eq!(
            read_name(ada.clone()).await.as_deref(),
            Some("Directory Ada")
        );

        // Disabled live: Bea's join pauses, while linked Ada still signs in with profile locked.
        factory.set_enabled(false);
        assert_ne!(sign_in_as("ext-bea").await, bea);
        assert_eq!(sign_in_as("ext-ada").await, ada);
        assert_eq!(
            read_name(ada.clone()).await.as_deref(),
            Some("Directory Ada")
        );

        // Re-enabled live: Cam's Directory join resumes immediately.
        factory.set_enabled(true);
        assert_eq!(sign_in_as("ext-cam").await, cam);

        server.shutdown().await.unwrap();
    }
}

//! Host-owned authorization-code OAuth. No token exchange occurs in a transaction.
use coral_workspace::WorkspaceId;

use super::callback::CallbackResponse;
use super::{
    AccountModule, Authorization, AuthorizationId, AuthorizationState, CredentialMaterial,
    TokenExchangeFailure, event, expire, load_authorization, repository,
};
use crate::{Error, LifecycleAction, LifecycleOutcome, ProviderId};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use coral_catalog::AuthenticationConfiguration;
use coral_catalog::OAuthClientAuthenticationMethod as Method;
use coral_catalog::ProviderCredentialContract;
use coral_credentials::Secret;
use coral_db::UnixNanos;
use coral_workspace::ChangeContext;
use ring::rand::{SecureRandom as _, SystemRandom};
use serde::Deserialize;
use sha2::{Digest as _, Sha256};

/// Registered public OAuth client selected by host management, not a Program.
#[derive(Clone, PartialEq, Eq)]
pub struct OAuthClient {
    pub(super) client_id: Option<String>,
    pub(super) redirect_uri: String,
}
impl OAuthClient {
    /// Validates registered client metadata for mandatory S256 PKCE.
    /// # Errors
    /// Rejects empty IDs, unsafe redirects, and unbounded input.
    pub fn new(client_id: String, redirect_uri: String) -> Result<Self, Error> {
        validate_client_id(&client_id)?;
        validate_redirect_uri(&redirect_uri)?;
        Ok(Self {
            client_id: Some(client_id),
            redirect_uri,
        })
    }

    /// Supplies the host callback without interpreting mutable Provider configuration.
    /// The pinned contract chooses its OAuth client; secret-entry methods ignore the callback.
    /// Exact replay therefore keeps the original workflow even after configuration changes.
    /// # Errors
    /// Rejects unsafe or unbounded redirects.
    pub fn from_provider(redirect_uri: String) -> Result<Self, Error> {
        validate_redirect_uri(&redirect_uri)?;
        Ok(Self {
            client_id: None,
            redirect_uri,
        })
    }
}

/// Bounded, control-free client identifier.
pub(super) fn validate_client_id(client_id: &str) -> Result<(), Error> {
    coral_catalog::validate_oauth_client_id(client_id).map_err(|_invalid| Error::AccountInput)
}

/// HTTPS, or HTTP on an explicit loopback host, without credentials or fragment.
pub(super) fn validate_redirect_uri(redirect_uri: &str) -> Result<(), Error> {
    if redirect_uri.len() > 4096 {
        return Err(Error::AccountInput);
    }
    let target =
        coral_outbound::EndpointUrl::<coral_outbound::BrowserRedirect>::parse(redirect_uri)
            .map_err(|_error| Error::AccountInput)?;
    if target.private_use_scheme().is_some() {
        return Err(Error::AccountInput);
    }
    Ok(())
}

pub(super) struct Flow {
    pub(super) state: String,
    pub(super) verifier: String,
    pub(super) client_id: String,
    pub(super) redirect_uri: String,
}

impl Flow {
    /// Mints a fresh state and PKCE verifier for one client.
    pub(super) fn new(client_id: String, redirect_uri: String) -> Result<Self, Error> {
        Ok(Self {
            state: random()?,
            verifier: random()?,
            client_id,
            redirect_uri,
        })
    }

    /// Builds the navigation URL with S256 PKCE and the optional bound resource.
    pub(super) fn authorization_url(
        &self,
        authorization_endpoint: &str,
        scopes: &[String],
        scope_format: coral_catalog::OAuthScopeFormat,
        resource: Option<&str>,
        policy: Option<&coral_catalog::OAuthClientPolicy>,
    ) -> Result<String, Error> {
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(self.verifier.as_bytes()));
        let mut url =
            url::Url::parse(authorization_endpoint).map_err(|_error| Error::AccountInput)?;
        let default_policy = coral_catalog::OAuthClientPolicy::public(
            coral_catalog::OAuthClientBootstrap::Manual,
            self.client_id.clone(),
        );
        let policy = policy.unwrap_or(&default_policy);
        policy
            .validate(false, authorization_endpoint)
            .map_err(|_error| Error::AccountInput)?;
        {
            let mut query = url.query_pairs_mut();
            query.extend_pairs([
                ("response_type", "code"),
                ("client_id", &self.client_id),
                ("redirect_uri", &self.redirect_uri),
                ("state", &self.state),
            ]);
            if policy.pkce == coral_catalog::OAuthPkcePolicy::S256 {
                query.extend_pairs([
                    ("code_challenge_method", "S256"),
                    ("code_challenge", &challenge),
                ]);
            }
            query.extend_pairs(&policy.authorization_parameters);
            if !scopes.is_empty() {
                query.append_pair("scope", &scope_format.encode(scopes));
            }
            if let Some(resource) = resource {
                query.append_pair("resource", resource);
            }
        }
        Ok(url.into())
    }

    /// Verifies a callback state in constant time against the sealed flow.
    pub(super) fn verify_state(&self, state: &str) -> Result<(), Error> {
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, self.verifier.as_bytes());
        let expected = ring::hmac::sign(&key, self.state.as_bytes());
        ring::hmac::verify(&key, state.as_bytes(), expected.as_ref())
            .map_err(|_error| Error::AccountInput)
    }
}

pub(super) fn random() -> Result<String, Error> {
    let mut bytes = [0_u8; 32];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_error| Error::Internal(crate::InternalFault::Random))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

impl AccountModule {
    pub(super) fn prepare_oauth(
        &self,
        id: AuthorizationId,
        owner: &WorkspaceId,
        contract: &ProviderCredentialContract,
        client: Option<OAuthClient>,
    ) -> Result<super::state::PendingAuthorizationFlow, Error> {
        use super::state::PendingAuthorizationFlow;
        match (contract.authentication(), client) {
            // Coral offers no Connect for a sign-in that names no application.
            (method, client)
                if super::oauth_client::oauth_application_missing(method)
                    && client
                        .as_ref()
                        .is_none_or(|client| client.client_id.is_none()) =>
            {
                Err(Error::OAuthClientConfiguration)
            }
            (
                AuthenticationConfiguration::OAuthDeviceCode {
                    client: Some(policy),
                    ..
                },
                _,
            ) => {
                policy
                    .validate_device()
                    .map_err(|_error| Error::AccountInput)?;
                Ok(PendingAuthorizationFlow::DeviceAwaitingCode)
            }
            // Every method a person types values into, whatever its shape, needs no
            // OAuth flow; listing them would leave the next such method behind.
            (method, client)
                if !method.credential_fields().is_empty()
                    && client
                        .as_ref()
                        .is_none_or(|client| client.client_id.is_none()) =>
            {
                Ok(PendingAuthorizationFlow::CredentialSubmission)
            }
            (
                AuthenticationConfiguration::OAuthAuthorizationCode {
                    authorization_url,
                    scopes,
                    scope_format,
                    resource,
                    client: policy,
                    ..
                },
                Some(client),
            ) => {
                // A contract that carries its own client ownership fixes the client;
                // a manually supplied identifier only serves contracts without one.
                let client_id = policy
                    .as_ref()
                    .map(|policy| policy.client_id.clone())
                    .or(client.client_id)
                    .ok_or(Error::AccountInput)?;
                let mut flow = Flow::new(client_id, client.redirect_uri)?;
                // Opaque, sealed callback routing survives browser-cookie loss without
                // exposing Workspace or authorization identifiers to the upstream service.
                let scope = owner.to_string();
                flow.state = format!(
                    "account.{}",
                    self.vault.seal(
                        "account-oauth-state",
                        &format!("{scope}.{id}.{}", flow.state)
                    )?
                );
                let url = flow.authorization_url(
                    authorization_url,
                    scopes,
                    *scope_format,
                    resource.as_deref(),
                    policy.as_ref(),
                )?;
                let json = repository::encode_flow(&flow)?;
                Ok(PendingAuthorizationFlow::OAuthCode {
                    authorization_url: url,
                    sealed_flow: self.vault.seal(&id.to_string(), &json)?,
                })
            }
            _ => Err(Error::AccountInput),
        }
    }

    /// Starts a shared Account authorization from explicit host connection configuration.
    /// The domain pins secret entry or OAuth with mandatory S256 PKCE after exact replay.
    /// # Errors
    /// Requires a matching Provider contract and current Owner authority.
    pub async fn start_authorization(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        provider: &ProviderId,
        client: OAuthClient,
        request_id: crate::ManagementRequestId,
    ) -> Result<Authorization, Error> {
        self.start(
            context,
            owner,
            provider,
            request_id,
            Some(client),
            &super::AuthorizationTarget::Shared,
        )
        .await
    }

    /// Resolves host-issued callback state without a browser cookie or account selector.
    /// # Errors
    /// Rejects malformed or foreign workflows before exchanging a code.
    pub(super) async fn complete_account_callback(
        &self,
        context: &ChangeContext,
        state: &str,
        response: CallbackResponse,
    ) -> Result<(WorkspaceId, Authorization), Error> {
        if state.len() > 1024 {
            return Err(Error::AccountInput);
        }
        let routing = self
            .vault
            .open_sealed(
                "account-oauth-state",
                state.strip_prefix("account.").ok_or(Error::AccountInput)?,
            )
            .map_err(|_invalid| Error::AccountInput)?;
        let mut parts = routing.split('.');
        let scope = parts.next().ok_or(Error::AccountInput)?;
        let id = AuthorizationId::parse(parts.next().ok_or(Error::AccountInput)?)?;
        if parts.next().is_none() || parts.next().is_some() {
            return Err(Error::AccountInput);
        }
        let owner = coral_workspace::WorkspaceId::parse(scope)?;
        let authorization = self
            .complete_oauth_response(context, &owner, id, state, response)
            .await?;
        Ok((owner, authorization))
    }

    async fn complete_oauth_response(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        id: AuthorizationId,
        state: &str,
        response: CallbackResponse,
    ) -> Result<Authorization, Error> {
        if state.len() > 1024 {
            return Err(Error::AccountInput);
        }
        let module = self.clone();
        let context = context.clone();
        let owner = owner.clone();
        let state = state.to_string();
        // Detach before the first await, including the acceptance transaction:
        // losing its commit response cannot strand an accepted exchange.
        tokio::spawn(async move {
            module
                .process_callback(&context, &owner, id, &state, response)
                .await
        })
        .await
        .map_err(|_error| Error::Internal(crate::InternalFault::TaskStopped))?
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one callback owns the dispatch claim and completion fences"
    )]
    async fn process_callback(
        &self,
        context: &ChangeContext,
        owner: &WorkspaceId,
        id: AuthorizationId,
        state: &str,
        response: CallbackResponse,
    ) -> Result<Authorization, Error> {
        let started = self.started();
        let actor = context.actor();
        let mut tx = self.providers.database.begin().await?;
        let authority = self.scope_authority(&mut tx, actor, owner).await?;
        let mut row = load_authorization(&mut tx, owner, id).await?;
        self.check_authorization_actor(&mut tx, actor, owner, &row)
            .await?;
        expire(&mut tx, context, owner, authority, &mut row).await?;
        if row.state() != AuthorizationState::Pending {
            tx.commit().await?;
            return Ok(row.view());
        }
        let super::state::AuthorizationPhase::Pending(
            super::state::PendingAuthorizationFlow::OAuthCode { sealed_flow, .. },
        ) = &row.phase
        else {
            return Err(Error::AccountInput);
        };
        let private = self.vault.open_sealed(&id.to_string(), sealed_flow)?;
        let flow = repository::decode_flow(&private)?;
        flow.verify_state(state)?;
        let code = match response {
            CallbackResponse::Code(code) => code,
            CallbackResponse::Error(failure) => {
                super::finish_authorization(
                    &mut tx,
                    context,
                    owner,
                    authority,
                    &mut row,
                    super::TerminatedAuthorization::Failed,
                    Some(failure),
                )
                .await?;
                tx.commit().await?;
                return Ok(row.view());
            }
        };
        let client_secret = self
            .provider_client_secret(
                &mut tx,
                owner,
                &row.provider_id,
                row.contract.oauth_client(),
            )
            .await?;
        let AuthenticationConfiguration::OAuthAuthorizationCode {
            token_url,
            scopes,
            resource,
            ..
        } = row.contract.authentication()
        else {
            return Err(Error::AccountInput);
        };
        repository::start_exchange(&mut tx, owner, id).await?;
        event(
            &mut tx,
            context,
            owner,
            authority,
            LifecycleAction::AccountAuthorizationExchanging,
            row.is_user_caller(),
            &id.to_string(),
            LifecycleOutcome::Accepted,
        )
        .await?;
        tx.commit().await?;
        #[cfg(test)]
        if let Some(gate) = &self.exchange_gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let result = exchange(
            TokenEndpoint {
                url: token_url,
                destination_policy: self.providers.outbound_policy,
            },
            &flow,
            &code,
            scopes,
            context.occurred_at(),
            resource.as_deref(),
            &TokenAuthentication {
                policy: row.contract.oauth_client(),
                secret: client_secret.as_ref(),
            },
        )
        .await;
        let record_status =
            result.is_ok() || matches!(result, Err(Error::OAuthClientConfiguration));
        let client_failed = result.is_err();
        let context = super::setup_oauth::advanced(context, started);
        let completion = match result {
            Ok(token) => {
                self.complete(&context, owner, id, CredentialMaterial::OAuth(token))
                    .await
            }
            Err(error) => {
                self.end_authorization(
                    &context,
                    owner,
                    id,
                    super::TerminatedAuthorization::Failed,
                    Some(authorization_failure_code(&error)),
                )
                .await
            }
        };
        if record_status {
            // Application diagnostics must never discard a one-use token or prevent
            // the authorization from reaching its durable terminal state.
            self.record_client_result_or_log(
                owner,
                &row.provider_id,
                &row.contract,
                client_secret.as_ref(),
                client_failed,
            )
            .await;
        }
        completion
    }
}

/// Stable safe code for an authorization failure; never an upstream description.
///
/// Every variant is named, so a new [`Error`] does not compile until someone
/// decides whether the person who signs in is told its cause.
pub(super) const fn authorization_failure_code(error: &Error) -> &'static str {
    match error {
        Error::OutboundDestinationRejected => "outbound_destination_rejected",
        Error::OAuthClientConfiguration => "oauth_client_configuration",
        // The device poll consumes these answers. Anywhere else the service
        // gave one to a request that is not a poll, which is one more refusal.
        // The database accepts neither as a failure code.
        Error::OAuthTokenExchange(
            TokenExchangeFailure::AuthorizationPending | TokenExchangeFailure::SlowDown,
        ) => TokenExchangeFailure::RequestRejected.code(),
        Error::OAuthTokenExchange(failure) => failure.code(),
        // Discovery and client bootstrap end before an Authorization opens,
        // so their failures never reach an exchange or a device poll.
        Error::AuthorizationDiscovery(_)
        | Error::ClientBootstrapUnavailable
        | Error::ClientMetadataNotPublic
        | Error::ClientMetadataUnresolved
        | Error::ConsentDestinationRejected
        // Coral's own faults, lost authority, and requests that belong to
        // other work. The person who signs in cannot act on any of them.
        | Error::InputUnavailable
        | Error::SetupPreparationUnavailable
        | Error::ProviderSetupNotApplicable
        | Error::ProviderSetupNotReady
        | Error::AccountInput
        | Error::DeviceLeaseLost
        | Error::Internal(_)
        | Error::SecretReferenceNotAllowed
        | Error::SecretStoreNotGranted
        | Error::SecretStoreRead(_)
        | Error::CredentialRefreshFailed
        | Error::AccountNotFound
        | Error::AccountRequired
        | Error::AccountAuthorizationChanged
        | Error::AccountConnectionDeclined
        | Error::AccountConnectionExpired
        | Error::CredentialRouteChanged
        | Error::Credentials(_)
        | Error::InvalidInput(_)
        | Error::ProviderSetupNotFound
        | Error::ProviderSetupConsumed
        | Error::ProviderPublicationNotFound
        | Error::ProviderNotFound
        | Error::ProviderAlreadyDisabled
        | Error::ProviderAlreadyActive
        | Error::ProviderCallRootConflict
        | Error::BuiltinProviderManaged
        | Error::ProviderAccountSettingVersionOverflow
        | Error::ToolNotFound
        | Error::RequestIdConflict
        | Error::PendingAuthorizationLimit
        | Error::EtagMismatch
        | Error::IncompatibleConfigurationConfirmationRequired
        | Error::ProviderChangedDuringPublication
        | Error::OperationalPublication(_)
        | Error::CorruptData(_)
        | Error::Catalog(_)
        | Error::Workspace(_)
        | Error::Database(_)
        | Error::EventFields(_) => "authorization_failed",
    }
}

// Deserialize is the upstream OAuth protocol projection, not persistence encoding.
#[derive(Deserialize)]
pub(super) struct TokenResponse {
    pub(super) access_token: String,
    pub(super) token_type: String,
    pub(super) scope: Option<String>,
    pub(super) refresh_token: Option<String>,
    pub(super) expires_in: Option<u64>,
    // Token endpoint responses omit host metadata; stamp supplies it before sealing.
    #[serde(skip_deserializing)]
    pub(super) client_id: String,
    #[serde(skip_deserializing)]
    pub(super) expires_at: Option<UnixNanos>,
}
pub(super) struct TokenEndpoint<'a> {
    pub(super) url: &'a str,
    pub(super) destination_policy: coral_outbound::DestinationPolicy,
}

pub(super) async fn exchange(
    endpoint: TokenEndpoint<'_>,
    flow: &Flow,
    code: &Secret,
    scopes: &[String],
    now: UnixNanos,
    resource: Option<&str>,
    authentication: &TokenAuthentication<'_>,
) -> Result<TokenResponse, Error> {
    let mut form = vec![
        ("grant_type", "authorization_code"),
        ("code", code.expose()),
        ("client_id", &flow.client_id),
        ("redirect_uri", &flow.redirect_uri),
    ];
    if authentication
        .policy
        .is_none_or(|policy| policy.pkce == coral_catalog::OAuthPkcePolicy::S256)
    {
        form.push(("code_verifier", &flow.verifier));
    }
    if let Some(resource) = resource {
        form.push(("resource", resource));
    }
    token_request(endpoint, &form, authentication)
        .await?
        .usable(scopes, &flow.client_id, now)
}

pub(super) struct TokenAuthentication<'a> {
    pub(super) policy: Option<&'a coral_catalog::OAuthClientPolicy>,
    pub(super) secret: Option<&'a Secret>,
}

pub(super) async fn token_request(
    endpoint: TokenEndpoint<'_>,
    form: &[(&str, &str)],
    authentication: &TokenAuthentication<'_>,
) -> Result<TokenResponse, Error> {
    let (status, body) = form_request(endpoint, form, authentication).await?;
    parse_token_response(status, &body)
}

/// How long a request to a token or device-authorization endpoint runs
/// before Coral gives up on its answer. The device poll schedule counts on
/// it: a poll that got no answer took this long at most.
pub(super) const TOKEN_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The largest token or device-authorization response Coral reads.
const TOKEN_RESPONSE_LIMIT: usize = 64 * 1024;

pub(super) async fn form_request(
    endpoint: TokenEndpoint<'_>,
    form: &[(&str, &str)],
    authentication: &TokenAuthentication<'_>,
) -> Result<(reqwest::StatusCode, zeroize::Zeroizing<Vec<u8>>), Error> {
    let client = coral_outbound::Client::new(endpoint.destination_policy, TOKEN_REQUEST_TIMEOUT)
        .map_err(token_transport_error)?;
    let mut request = client
        .post(endpoint.url)
        .map_err(|_error| Error::OutboundDestinationRejected)?
        .header(reqwest::header::ACCEPT, "application/json");
    let mut form = form.to_vec();
    match authentication
        .policy
        .map_or(Method::None, |policy| policy.authentication)
    {
        Method::None => {}
        Method::ClientSecretBasic => {
            let id = form
                .iter()
                .find(|(key, _)| *key == "client_id")
                .map(|(_, value)| *value)
                .ok_or(Error::AccountInput)?;
            let secret = authentication
                .secret
                .ok_or(Error::OAuthClientConfiguration)?;
            let encoded_id: String = url::form_urlencoded::byte_serialize(id.as_bytes()).collect();
            let encoded_secret = zeroize::Zeroizing::new(
                url::form_urlencoded::byte_serialize(secret.expose().as_bytes())
                    .collect::<String>(),
            );
            request = request.basic_auth(encoded_id, Some(encoded_secret.as_str()));
            form.retain(|(key, _)| *key != "client_id");
        }
        Method::ClientSecretPost => {
            form.push((
                "client_secret",
                authentication
                    .secret
                    .ok_or(Error::OAuthClientConfiguration)?
                    .expose(),
            ));
        }
    }
    let response = request
        .form(&form)
        .send()
        .await
        .map_err(token_transport_error)?;
    let status = response.status();
    // The body carries tokens. The shared reader reserves its whole limit up
    // front, so no copy of them is left in a freed allocation as it fills.
    let body = coral_outbound::read_bounded_body(response, TOKEN_RESPONSE_LIMIT)
        .await
        .map_err(|error| match error {
            coral_outbound::OutboundUrlPolicyError::BodyRead(error) => token_transport_error(error),
            _ => Error::OAuthTokenExchange(TokenExchangeFailure::ResponseInvalid),
        })?;
    Ok((status, zeroize::Zeroizing::new(body)))
}

fn token_transport_error(error: reqwest::Error) -> Error {
    match coral_outbound::FetchError::from(error) {
        coral_outbound::FetchError::DestinationRejected => Error::OutboundDestinationRejected,
        coral_outbound::FetchError::Http(error) => {
            Error::OAuthTokenExchange(if error.is_timeout() {
                TokenExchangeFailure::Timeout
            } else {
                TokenExchangeFailure::Unavailable
            })
        }
    }
}

fn parse_token_response(status: reqwest::StatusCode, body: &[u8]) -> Result<TokenResponse, Error> {
    check_response(status, body)?;
    serde_json::from_slice(body)
        .map_err(|_error| Error::OAuthTokenExchange(TokenExchangeFailure::ResponseInvalid))
}

pub(super) fn check_response(status: reqwest::StatusCode, body: &[u8]) -> Result<(), Error> {
    #[derive(Deserialize)]
    struct OAuthError<'a> {
        error: &'a str,
    }
    if status.is_server_error() || status.is_redirection() {
        return Err(Error::OAuthTokenExchange(TokenExchangeFailure::Unavailable));
    }
    // Some services report OAuth errors with HTTP 200. Only known codes cross
    // this boundary; descriptions, URLs, and response bodies can contain secrets.
    if let Ok(response) = serde_json::from_slice::<OAuthError>(body) {
        return Err(match response.error {
            "invalid_client" | "unauthorized_client" | "incorrect_client_credentials" => {
                Error::OAuthClientConfiguration
            }
            "invalid_grant" | "bad_verification_code" | "bad_refresh_token" => {
                Error::OAuthTokenExchange(TokenExchangeFailure::CodeRejected)
            }
            "redirect_uri_mismatch" => {
                Error::OAuthTokenExchange(TokenExchangeFailure::RedirectMismatch)
            }
            "authorization_pending" => {
                Error::OAuthTokenExchange(TokenExchangeFailure::AuthorizationPending)
            }
            "slow_down" => Error::OAuthTokenExchange(TokenExchangeFailure::SlowDown),
            "access_denied" => Error::OAuthTokenExchange(TokenExchangeFailure::AccessDenied),
            "expired_token" => Error::OAuthTokenExchange(TokenExchangeFailure::DeviceExpired),
            "invalid_scope" => Error::OAuthTokenExchange(TokenExchangeFailure::ScopeRejected),
            _ => Error::OAuthTokenExchange(TokenExchangeFailure::RequestRejected),
        });
    }
    if !status.is_success() {
        return Err(Error::OAuthTokenExchange(
            TokenExchangeFailure::RequestRejected,
        ));
    }
    Ok(())
}

pub(super) async fn refresh_token(
    endpoint: TokenEndpoint<'_>,
    previous: &TokenResponse,
    scopes: &[String],
    now: UnixNanos,
    resource: Option<&str>,
    authentication: &TokenAuthentication<'_>,
) -> Result<TokenResponse, Error> {
    let refresh = previous
        .refresh_token
        .as_deref()
        .filter(|value| !value.is_empty())
        .ok_or(Error::AccountRequired)?;
    if previous.client_id.is_empty() {
        return Err(Error::AccountRequired);
    }
    let mut form = vec![
        ("grant_type", "refresh_token"),
        ("refresh_token", refresh),
        ("client_id", &previous.client_id),
    ];
    if let Some(resource) = resource {
        form.push(("resource", resource));
    }
    let mut token = token_request(endpoint, &form, authentication)
        .await
        .map_err(|error| match error {
            Error::OAuthTokenExchange(
                TokenExchangeFailure::CodeRejected | TokenExchangeFailure::ScopeRejected,
            ) => Error::AccountRequired,
            Error::OAuthClientConfiguration | Error::OutboundDestinationRejected => error,
            _ => Error::CredentialRefreshFailed,
        })?;
    token
        .accept(scopes)
        .map_err(|_error| Error::CredentialRefreshFailed)?;
    token
        .stamp(&previous.client_id, now)
        .map_err(|_error| Error::CredentialRefreshFailed)?;
    if token.refresh_token.is_none() {
        token.refresh_token.clone_from(&previous.refresh_token);
    }
    Ok(token)
}

impl TokenResponse {
    /// The token a sign-in keeps: accepted for the requested scopes and
    /// stamped with host metadata. An answer that holds no usable token is an
    /// invalid response from the service, never Coral's own fault.
    pub(super) fn usable(
        mut self,
        requested: &[String],
        client_id: &str,
        now: UnixNanos,
    ) -> Result<Self, Error> {
        self.accept(requested)?;
        self.stamp(client_id, now)?;
        Ok(self)
    }

    pub(super) fn stamp(&mut self, client_id: &str, now: UnixNanos) -> Result<(), Error> {
        // Never trust host-only fields supplied by the upstream response.
        self.client_id = client_id.to_string();
        self.expires_at = self
            .expires_in
            .map(|seconds| {
                now.checked_add(std::time::Duration::from_secs(seconds))
                    // The service named a lifetime that no clock can hold.
                    .ok_or(Error::OAuthTokenExchange(
                        TokenExchangeFailure::ResponseInvalid,
                    ))
            })
            .transpose()?;
        Ok(())
    }

    /// The grant exactly as the token endpoint reported it.
    ///
    /// Services delimit and name scopes differently (GitHub and Slack use
    /// commas), and only the upstream service can say what a token may do.
    /// Coral therefore keeps the reported value for people to read and never
    /// compares it with the requested scopes. A grant the service later finds
    /// insufficient shows up as that Tool's upstream failure, which a
    /// person resolves by reconnecting the Account.
    pub(super) fn granted_scope(&self) -> String {
        self.scope.clone().unwrap_or_default()
    }

    /// Checks the response shape without judging the grant. A response of
    /// another shape is the service's fault, not the caller's.
    ///
    /// An omitted `scope` means the grant equals the request (RFC 6749 §5.1),
    /// so the requested scopes are recorded in its place.
    pub(super) fn accept(&mut self, requested: &[String]) -> Result<(), Error> {
        if !self.token_type.eq_ignore_ascii_case("bearer") {
            return Err(Error::OAuthTokenExchange(
                TokenExchangeFailure::ResponseInvalid,
            ));
        }
        // RFC 6749 scope uses printable ASCII; anything else is not a grant.
        if self.scope.as_ref().is_some_and(|reported| {
            reported.bytes().any(|byte| {
                !(byte == b' '
                    || byte == b'!'
                    || (b'#'..=b'[').contains(&byte)
                    || (b']'..=b'~').contains(&byte))
            })
        }) {
            return Err(Error::OAuthTokenExchange(
                TokenExchangeFailure::ResponseInvalid,
            ));
        }
        if self.scope.is_none() {
            self.scope = Some(requested.join(" "));
        }
        // An empty, oversized or control-bearing token is no token.
        Secret::new(self.access_token.clone())
            .map_err(|_invalid| Error::OAuthTokenExchange(TokenExchangeFailure::ResponseInvalid))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{Error, TokenExchangeFailure, TokenResponse, UnixNanos, validate_redirect_uri};

    // Catches: redirect URI loopback checking drifting from `coral-outbound` on
    // IPv4-mapped IPv6 loopback or trailing-dot `localhost.`, or admitting
    // private-network plain HTTP.
    #[test]
    fn redirect_uri_allows_https_and_explicit_loopback_http_only() {
        for allowed in [
            "https://reef.example.test/callback",
            "https://10.0.0.8/callback",
            "http://localhost:14554/callback",
            "http://localhost.:14554/callback",
            "http://LOCALHOST.:14554/callback",
            "http://127.0.0.1:14554/callback",
            "http://127.42.0.1:14554/callback",
            "http://[::1]:14554/callback",
            "http://[::ffff:127.0.0.1]:14554/callback",
        ] {
            validate_redirect_uri(allowed).expect(allowed);
        }

        for rejected in [
            "http://reef.example.test/callback",
            "http://10.0.0.8:14554/callback",
            "http://192.168.1.1:14554/callback",
            "http://[::ffff:192.0.2.1]:14554/callback",
            "http://[::ffff:10.0.0.1]:14554/callback",
            "http://sub.localhost:14554/callback",
            "http://.:14554/callback",
            "https://user:secret@reef.example.test/callback",
            "https://reef.example.test/callback#fragment",
            "ftp://localhost/callback",
            "com.example.app:/callback",
        ] {
            assert!(
                matches!(validate_redirect_uri(rejected), Err(Error::AccountInput)),
                "{rejected}"
            );
        }
    }

    fn response(token_type: &str, scope: Option<&str>, expires_in: Option<u64>) -> TokenResponse {
        TokenResponse {
            access_token: "token".into(),
            token_type: token_type.into(),
            scope: scope.map(str::to_owned),
            refresh_token: None,
            expires_in,
            client_id: String::new(),
            expires_at: None,
        }
    }

    // Catches: a token response of the wrong shape blamed on the person who
    // signs in, when the service sent it.
    #[test]
    fn a_token_response_of_the_wrong_shape_is_the_services_fault() {
        let invalid = |result: Result<(), Error>| {
            matches!(
                result,
                Err(Error::OAuthTokenExchange(
                    TokenExchangeFailure::ResponseInvalid
                ))
            )
        };
        let requested = ["read".to_owned()];
        for (case, token_type, scope) in [
            ("a token that is not a bearer token", "mac", None),
            (
                "a scope with a control character",
                "Bearer",
                Some("read\u{7}"),
            ),
        ] {
            assert!(
                invalid(response(token_type, scope, None).accept(&requested)),
                "{case}"
            );
        }
        let mut empty = response("Bearer", None, None);
        empty.access_token = String::new();
        assert!(invalid(empty.accept(&requested)), "an empty token");
        let mut accepted = response("bearer", None, Some(60));
        accepted.accept(&requested).expect("a bearer token");
        assert_eq!(accepted.scope.as_deref(), Some("read"));

        // A lifetime that no clock can hold.
        assert!(invalid(
            response("Bearer", None, Some(u64::MAX)).stamp("client", UnixNanos::new(0))
        ));
        let mut stamped = response("Bearer", None, Some(60));
        stamped
            .stamp("client", UnixNanos::new(5))
            .expect("a lifetime in range");
        assert_eq!(stamped.expires_at, Some(UnixNanos::new(60_000_000_005)));
    }
}

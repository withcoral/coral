use std::collections::BTreeSet;

use axum::body::to_bytes;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use super::client_authentication::{HeaderCredential, authenticate};
use super::query::{MAX_PARAMETER_NAME_BYTES, MAX_PARAMETER_VALUE_BYTES, MAX_PARAMETERS};
use super::response::security_headers;
use super::{AuthorizationResource, AuthorizationServerHttpState};
use coral_auth::PrivateAudience;
use coral_auth::authorization_codes::CodeRedemption;
use coral_auth::oauth_clients::AuthenticatedClient;
use coral_auth::user_tokens::{AccessTarget, IssuedTokens, RefreshRequest, TokenRefusal};
use coral_db::UnixNanos;
use coral_mcp::McpEndpoint;
use coral_telemetry::safe;

/// The largest form body this endpoint reads.
///
/// This is the endpoint's own limit rather than one of the shared parameter
/// limits: it bounds a request body, which the parameter limits do not, and it
/// is enforced while reading rather than while parsing.
pub(super) const MAX_BODY_BYTES: usize = 8 * 1024;

pub(super) async fn oauth_token(
    State(state): State<AuthorizationServerHttpState>,
    request: Request,
) -> Response {
    let header = match HeaderCredential::parse(request.headers()) {
        Ok(header) => header,
        Err(response) => return *response,
    };
    if !valid_content_type(request.headers()) {
        return token_error(TokenError::InvalidRequest);
    }
    let body = match to_bytes(request.into_body(), MAX_BODY_BYTES).await {
        Ok(body) => body,
        Err(_error) => return token_error(TokenError::InvalidRequest),
    };
    let body = Zeroizing::new(Vec::from(body));
    let mut form = match parse_form(&body) {
        Ok(form) => form,
        Err(FormError::InvalidScope) => return token_error(TokenError::InvalidScope),
        Err(FormError::Malformed) => return token_error(TokenError::InvalidRequest),
    };
    // A confidential client authenticates before either grant spends its
    // code or refresh token, so a refusal spends nothing.
    let client = match authenticate(&state, header, &mut form, |_error| {
        token_error(TokenError::ServerError)
    })
    .await
    {
        Ok(client) => client,
        Err(response) => return *response,
    };
    // The request's one reading of the clock: it dates the grant's spending,
    // the tokens issued and the lifetime the response reports.
    let now = state.clock.now();
    let issued = match form.grant_type.as_ref().map(|value| value.as_str()) {
        Some("authorization_code") => redeem_code(&state, &form, &client, now).await,
        Some("refresh_token") => refresh(&state, &form, &client, now).await,
        None => Err(TokenError::InvalidRequest),
        Some(_) => Err(TokenError::UnsupportedGrantType),
    };
    match issued {
        Ok(issued) => token_response(&issued, now),
        Err(error) => token_error(error),
    }
}

/// Spends the authorization code `form` presents for the target it names,
/// at `now`.
async fn redeem_code(
    state: &AuthorizationServerHttpState,
    form: &TokenForm,
    client: &AuthenticatedClient,
    now: UnixNanos,
) -> Result<IssuedTokens, TokenError> {
    let (Some(code), Some(redirect_uri), Some(verifier)) = (
        form.code.as_deref(),
        form.redirect_uri.as_deref(),
        form.code_verifier.as_deref(),
    ) else {
        return Err(TokenError::InvalidRequest);
    };
    let Some(resource) = form
        .resource
        .as_deref()
        .filter(|resource| !resource.is_empty())
    else {
        return Err(TokenError::InvalidTarget);
    };
    let resource = super::canonical_authorization_resource(resource)
        .map_err(|_error| TokenError::InvalidTarget)?;
    if code.is_empty() || redirect_uri.is_empty() || !valid_code_verifier(verifier) {
        return Err(TokenError::InvalidRequest);
    }
    let target = access_target(
        state,
        &resource,
        form.coral_audience.as_deref().map(String::as_str),
    )
    .ok_or(TokenError::InvalidTarget)?;
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    let redemption = CodeRedemption {
        client,
        redirect_uri,
        code_challenge: &challenge,
        resource: &resource,
    };
    // This endpoint completes an interactive login, which only a person can
    // perform: the code being redeemed was issued to a browser that carried
    // someone through their identity provider. An agent obtains its own
    // credential elsewhere, and whatever mints one declares it there.
    state
        .tokens
        .redeem_code(code, redemption, target, now)
        .await
        .map_err(refused)
}

/// Exchanges the refresh token `form` presents, at `now`. An omitted resource
/// or audience keeps the grant's own; a supplied one must match it.
async fn refresh(
    state: &AuthorizationServerHttpState,
    form: &TokenForm,
    client: &AuthenticatedClient,
    now: UnixNanos,
) -> Result<IssuedTokens, TokenError> {
    let Some(refresh_token) = form
        .refresh_token
        .as_deref()
        .filter(|token| !token.is_empty())
    else {
        return Err(TokenError::InvalidRequest);
    };
    let resource = form
        .resource
        .as_deref()
        .map(|resource| super::canonical_authorization_resource(resource))
        .transpose()
        .map_err(|_error| TokenError::InvalidTarget)?;
    let audience = form
        .coral_audience
        .as_deref()
        .map(|audience| PrivateAudience::parse(audience).ok_or(TokenError::InvalidTarget))
        .transpose()?;
    let request = RefreshRequest {
        client,
        resource: resource.as_deref(),
        audience,
    };
    state
        .tokens
        .refresh(refresh_token, request, now)
        .await
        .map_err(refused)
}

fn refused(refusal: TokenRefusal) -> TokenError {
    if refusal == TokenRefusal::InvalidGrant {
        return TokenError::InvalidGrant;
    }
    tracing::warn!(
        error.type = safe::kind(refusal.code()),
        "token endpoint could not issue tokens"
    );
    TokenError::ServerError
}

/// The response for tokens issued at `now`.
fn token_response(issued: &IssuedTokens, now: UnixNanos) -> Response {
    let mut body = serde_json::Map::new();
    body.insert(
        "access_token".into(),
        issued.access_token.access_token.as_str().into(),
    );
    body.insert("token_type".into(), "Bearer".into());
    body.insert(
        "expires_in".into(),
        expires_in(&issued.access_token, now).into(),
    );
    if let Some(refresh_token) = &issued.refresh_token {
        body.insert("refresh_token".into(), refresh_token.expose().into());
    }
    json_response(StatusCode::OK, &serde_json::Value::Object(body))
}

/// The whole seconds an access token issued at `now` lasts, as a token
/// response reports them.
///
/// The token expires after `now` by construction, so its lifetime needs no
/// second clock reading, and nothing here can fail once the code or refresh
/// token is spent. One second is the least a client can schedule its next
/// request against.
pub(super) fn expires_in(access_token: &coral_auth::IssuedAccessToken, now: UnixNanos) -> u64 {
    access_token
        .expires_at
        .saturating_sub(now.whole_seconds())
        .max(1)
}

/// What the token for `resource` is for. First-party selection narrows the
/// resource approved at login; it never changes the User, creates a workload
/// credential, or upgrades MCP to Reef.
fn access_target(
    state: &AuthorizationServerHttpState,
    resource: &str,
    audience: Option<&str>,
) -> Option<AccessTarget> {
    let target = state.authorization_resource(resource);
    let Some(audience) = audience else {
        return Some(match target {
            // The Organization MCP Endpoint: its public URL audience, plus
            // the Workspace the User picked when they signed in.
            Some(AuthorizationResource::Mcp(McpEndpoint::Organization)) => {
                AccessTarget::PickedWorkspace
            }
            // A Workspace's public MCP URL: the grant answers to that
            // Workspace's authority, though the URL alone scopes its tokens.
            Some(AuthorizationResource::Mcp(McpEndpoint::Workspace(workspace))) => {
                AccessTarget::WorkspaceResource(workspace)
            }
            _ => AccessTarget::Resource,
        });
    };
    // An Organization MCP Endpoint token must carry the picked Workspace,
    // which only the public audience does; a private audience would drop
    // or replace it.
    match (PrivateAudience::parse(audience)?, target?) {
        (PrivateAudience::Mcp, AuthorizationResource::Mcp(McpEndpoint::Workspace(workspace))) => {
            Some(AccessTarget::PrivateMcp(workspace))
        }
        (PrivateAudience::Reef, AuthorizationResource::Registered) => Some(AccessTarget::Reef),
        _ => None,
    }
}

pub(super) fn valid_content_type(headers: &axum::http::HeaderMap) -> bool {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    value.to_str().is_ok_and(|value| {
        value.split(';').next().is_some_and(|media_type| {
            media_type
                .trim()
                .eq_ignore_ascii_case("application/x-www-form-urlencoded")
        })
    })
}

#[derive(Default)]
pub(super) struct TokenForm {
    grant_type: Option<Zeroizing<String>>,
    code: Option<Zeroizing<String>>,
    redirect_uri: Option<Zeroizing<String>>,
    pub(super) client_id: Option<Zeroizing<String>>,
    /// The secret a `client_secret_post` client presents.
    pub(super) client_secret: Option<Zeroizing<String>>,
    code_verifier: Option<Zeroizing<String>>,
    pub(super) refresh_token: Option<Zeroizing<String>>,
    /// The token a revocation request names.
    pub(super) token: Option<Zeroizing<String>>,
    /// The web session handle a session request names.
    pub(super) session: Option<Zeroizing<String>>,
    /// The longest a new web session may last, in seconds.
    pub(super) max_age: Option<Zeroizing<String>>,
    resource: Option<Zeroizing<String>>,
    coral_audience: Option<Zeroizing<String>>,
}

pub(super) enum FormError {
    Malformed,
    InvalidScope,
}

pub(super) fn parse_form(raw: &[u8]) -> Result<TokenForm, FormError> {
    let mut form = TokenForm::default();
    let mut seen = BTreeSet::new();
    if raw.is_empty() {
        return Ok(form);
    }
    for (index, field) in raw.split(|byte| *byte == b'&').enumerate() {
        if index >= MAX_PARAMETERS {
            return Err(FormError::Malformed);
        }
        let mut parts = field.splitn(2, |byte| *byte == b'=');
        let name = decode_component(parts.next().unwrap_or_default())?;
        let value = Zeroizing::new(decode_component(parts.next().unwrap_or_default())?);
        if name.len() > MAX_PARAMETER_NAME_BYTES || value.len() > MAX_PARAMETER_VALUE_BYTES {
            return Err(FormError::Malformed);
        }
        if name == "scope" {
            return Err(FormError::InvalidScope);
        }
        if !seen.insert(name.clone()) {
            return Err(FormError::Malformed);
        }
        let target = match name.as_str() {
            "grant_type" => &mut form.grant_type,
            "code" => &mut form.code,
            "redirect_uri" => &mut form.redirect_uri,
            "client_id" => &mut form.client_id,
            "client_secret" => &mut form.client_secret,
            "code_verifier" => &mut form.code_verifier,
            "refresh_token" => &mut form.refresh_token,
            "token" => &mut form.token,
            "session" => &mut form.session,
            "max_age" => &mut form.max_age,
            "resource" => &mut form.resource,
            "coral_audience" => &mut form.coral_audience,
            _ => continue,
        };
        *target = Some(value);
    }
    Ok(form)
}

fn decode_component(raw: &[u8]) -> Result<String, FormError> {
    let mut decoded = Vec::with_capacity(raw.len());
    let mut bytes = raw.iter().copied();
    while let Some(byte) = bytes.next() {
        match byte {
            b'+' => decoded.push(b' '),
            b'%' => {
                let high = bytes
                    .next()
                    .and_then(hex_value)
                    .ok_or(FormError::Malformed)?;
                let low = bytes
                    .next()
                    .and_then(hex_value)
                    .ok_or(FormError::Malformed)?;
                decoded.push((high << 4) | low);
            }
            byte => decoded.push(byte),
        }
    }
    String::from_utf8(decoded).map_err(|_error| FormError::Malformed)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn valid_code_verifier(value: &str) -> bool {
    (43..=128).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~'))
}

#[derive(Clone, Copy)]
pub(super) enum TokenError {
    InvalidRequest,
    InvalidClient,
    InvalidGrant,
    InvalidScope,
    InvalidTarget,
    UnsupportedGrantType,
    ServerError,
}

pub(super) fn token_error(error: TokenError) -> Response {
    let status = match error {
        TokenError::ServerError => StatusCode::INTERNAL_SERVER_ERROR,
        _ => StatusCode::BAD_REQUEST,
    };
    let (error, description) = match error {
        TokenError::InvalidRequest => ("invalid_request", "token request is malformed"),
        TokenError::InvalidClient => ("invalid_client", "client authentication failed"),
        TokenError::InvalidGrant => ("invalid_grant", "grant is invalid or expired"),
        TokenError::InvalidScope => ("invalid_scope", "scope is not supported"),
        TokenError::InvalidTarget => (
            "invalid_target",
            "resource or coral_audience is missing, invalid, or not this grant's",
        ),
        TokenError::UnsupportedGrantType => ("unsupported_grant_type", "grant type is unsupported"),
        TokenError::ServerError => ("server_error", "token issuance failed"),
    };
    json_response(
        status,
        &serde_json::json!({"error": error, "error_description": description}),
    )
}

pub(super) fn json_response(status: StatusCode, body: &serde_json::Value) -> Response {
    (
        status,
        security_headers(),
        [(header::CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}

#[cfg(test)]
#[expect(
    clippy::indexing_slicing,
    reason = "tests index the token responses they just received"
)]
pub(super) mod tests {
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::{HeaderMap, HeaderValue};

    use serde_json::Value;
    use url::form_urlencoded;

    use super::super::query;
    use super::super::test_state::{database, http_state};
    use super::*;
    use coral_auth::SessionTokenIssuer;
    use coral_auth::authorization_codes::{AuthorizationCodes, AuthorizationGrant, CodeIssue};
    use coral_test_support::TestDatabase;

    pub(in crate::auth::authorization_server) const CLIENT: &str =
        "https://client.example.test/oauth/client.json";
    pub(in crate::auth::authorization_server) const REDIRECT: &str =
        "http://127.0.0.1:14554/oauth/callback";
    pub(in crate::auth::authorization_server) const VERIFIER: &str =
        "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQ";
    const RESOURCE: &str = "https://api.example.test/mcp";

    /// The token route's state over a fresh database of authorization codes.
    pub(in crate::auth::authorization_server) async fn state() -> (
        AuthorizationServerHttpState,
        AuthorizationCodes,
        SessionTokenIssuer,
        TestDatabase,
    ) {
        let database = database().await;
        let state = http_state(&database, "https://accounts.example.test", "", &[RESOURCE]);
        let codes = state.codes.clone();
        let (_settings, session_tokens) =
            crate::auth::test_config::resolved_settings("https://accounts.example.test", "");
        (state, codes, session_tokens, database)
    }

    /// Signs a test User in by OIDC with `subject` and returns the User's ID.
    /// A token carries the issuer and the Subject of its User's `users` row, so
    /// a code names a User who has one.
    pub(in crate::auth::authorization_server) async fn provisioned_user(
        workflow: &coral_administration::LoginWorkflow,
        subject: &str,
    ) -> String {
        let coral_auth::LoginProvisioning::Provisioned(user_id) = workflow
            .provision_login(coral_auth::VerifiedLogin::oidc(
                "https://accounts.example.test",
                subject,
                None,
                UnixNanos::new(1),
            ))
            .await
            .expect("provision test User")
        else {
            panic!("expected provisioned test User");
        };
        user_id.to_string()
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "one table follows each resource and audience to the token it issues"
    )]
    async fn first_party_tokens_keep_the_authorized_surface_and_workspace() {
        let workspace =
            coral_workspace::WorkspaceId::parse(&uuid::Uuid::new_v4().to_string()).unwrap();
        let workspace_resource = format!("https://mcp.example.test/workspaces/{workspace}/mcp");
        let organization = "https://mcp.example.test/mcp";
        let picked = Some(workspace.clone());
        // (resource, coral_audience, Workspace the sign-in picked, refusal)
        for (resource, requested, chosen, refusal) in [
            (workspace_resource.as_str(), Some("mcp"), None, None),
            (
                workspace_resource.as_str(),
                Some("reef"),
                None,
                Some("invalid_target"),
            ),
            (
                workspace_resource.as_str(),
                Some("unknown"),
                None,
                Some("invalid_target"),
            ),
            (RESOURCE, Some("reef"), None, None),
            (RESOURCE, Some("mcp"), None, Some("invalid_target")),
            (organization, None, picked.clone(), None),
            (organization, None, None, Some("invalid_grant")),
            (
                organization,
                Some("mcp"),
                picked.clone(),
                Some("invalid_target"),
            ),
            (
                organization,
                Some("reef"),
                picked.clone(),
                Some("invalid_target"),
            ),
        ] {
            let (mut state, codes, _, _database) = state().await;
            let user_id = provisioned_user(&state.login_workflow, "user").await;
            state.workspace_resource_family = Some(Arc::new(
                crate::WorkspaceMcpUrls::new(
                    crate::CanonicalOauthUrl::parse("https://mcp.example.test").unwrap(),
                )
                .unwrap(),
            ));
            codes
                .issue(
                    "code",
                    "sign-in",
                    &AuthorizationGrant {
                        user_id: user_id.clone(),
                        client_id: CLIENT.into(),
                        redirect_uri: REDIRECT.into(),
                        code_challenge: URL_SAFE_NO_PAD.encode(Sha256::digest(VERIFIER.as_bytes())),
                        resource: resource.to_owned(),
                        workspace_id: chosen.clone(),
                        refresh_eligible: false,
                    },
                    UnixNanos::new(coral_test_support::now_unix_nanos()),
                )
                .await
                .unwrap();
            let server = super::super::test_state::serve(state).await;
            let body = set_field(
                &set_field(
                    &form("code", CLIENT, REDIRECT, VERIFIER),
                    "resource",
                    Some(resource),
                ),
                "coral_audience",
                requested,
            );
            let response = reqwest::Client::new()
                .post(format!("{}/oauth/token", server.endpoint_uri()))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .body(body)
                .send()
                .await
                .unwrap();
            let case = format!("{resource} as {requested:?} for {chosen:?}");
            let expected_status = refusal.map_or(StatusCode::OK, |_| StatusCode::BAD_REQUEST);
            assert_eq!(response.status(), expected_status, "{case}");
            let json: Value = response.json().await.unwrap();
            if let Some(refusal) = refusal {
                assert_eq!(json.get("error").unwrap(), refusal, "{case}");
            } else {
                let token = json.get("access_token").unwrap().as_str().unwrap();
                let claims: Value = serde_json::from_slice(
                    &URL_SAFE_NO_PAD
                        .decode(token.split('.').nth(1).unwrap())
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(
                    claims.get("aud").unwrap(),
                    requested.unwrap_or(resource),
                    "{case}"
                );
                assert_eq!(claims.get("sub").unwrap(), &user_id);
                if requested == Some("mcp") || resource == organization {
                    assert_eq!(
                        claims.get("workspace_id").unwrap(),
                        &workspace.to_string(),
                        "{case}"
                    );
                } else {
                    assert!(claims.get("workspace_id").is_none(), "{case}");
                }
            }
            server.shutdown().await.unwrap();
        }
    }

    /// Issues `code` from a sign-in of its own, for a client proving `verifier`.
    async fn seed(state: &AuthorizationServerHttpState, code: &str, verifier: &str) -> String {
        let user_id = provisioned_user(&state.login_workflow, "raw/provider/subject").await;
        let issued = state
            .codes
            .issue(
                code,
                &format!("sign-in-for-{code}"),
                &AuthorizationGrant {
                    user_id: user_id.clone(),
                    client_id: CLIENT.into(),
                    redirect_uri: REDIRECT.into(),
                    code_challenge: URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes())),
                    resource: RESOURCE.into(),
                    workspace_id: None,
                    refresh_eligible: false,
                },
                UnixNanos::new(coral_test_support::now_unix_nanos()),
            )
            .await
            .expect("seed code");
        assert_eq!(issued, CodeIssue::Issued, "each seeded code is distinct");
        user_id
    }

    fn form(code: &str, client: &str, redirect: &str, verifier: &str) -> String {
        form_urlencoded::Serializer::new(String::new())
            .extend_pairs([
                ("grant_type", "authorization_code"),
                ("code", code),
                ("client_id", client),
                ("redirect_uri", redirect),
                ("code_verifier", verifier),
                ("resource", RESOURCE),
            ])
            .finish()
    }

    fn set_field(raw: &str, name: &str, value: Option<&str>) -> String {
        let mut output = form_urlencoded::Serializer::new(String::new());
        for (key, old) in form_urlencoded::parse(raw.as_bytes()) {
            if key != name {
                output.append_pair(&key, &old);
            }
        }
        if let Some(value) = value {
            output.append_pair(name, value);
        }
        output.finish()
    }

    pub(in crate::auth::authorization_server) fn request(body: impl Into<Body>) -> Request {
        Request::builder()
            .method("POST")
            .header(
                header::CONTENT_TYPE,
                "Application/X-WWW-Form-Urlencoded; charset=UTF-8",
            )
            .body(body.into())
            .expect("request")
    }

    pub(in crate::auth::authorization_server) async fn send(
        state: AuthorizationServerHttpState,
        request: Request,
    ) -> (StatusCode, HeaderMap, String) {
        let response = oauth_token(State(state), request).await;
        let status = response.status();
        let headers = response.headers().clone();
        let body = to_bytes(response.into_body(), 64 * 1024)
            .await
            .expect("response body");
        let body = String::from_utf8(body.to_vec()).expect("UTF-8");
        (status, headers, body)
    }

    pub(in crate::auth::authorization_server) fn assert_security(headers: &HeaderMap) {
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(headers[header::PRAGMA], "no-cache");
        assert_eq!(headers[header::REFERRER_POLICY], "no-referrer");
    }

    pub(in crate::auth::authorization_server) async fn expect_error(
        state: AuthorizationServerHttpState,
        request: Request,
        expected: &str,
    ) -> String {
        let (status, headers, body) = send(state, request).await;
        assert_security(&headers);
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(!headers.contains_key(header::WWW_AUTHENTICATE));
        let value: Value = serde_json::from_str(&body).expect("error JSON");
        assert_eq!(value.get("error").and_then(Value::as_str), Some(expected));
        body
    }

    async fn redeem(
        state: AuthorizationServerHttpState,
        code: &str,
        verifier: &str,
    ) -> (StatusCode, String) {
        let (status, headers, body) =
            send(state, request(form(code, CLIENT, REDIRECT, verifier))).await;
        assert_security(&headers);
        (status, body)
    }

    async fn assert_redeems(state: AuthorizationServerHttpState, code: &str, verifier: &str) {
        assert_eq!(redeem(state, code, verifier).await.0, StatusCode::OK);
    }

    async fn invalid_grant(state: AuthorizationServerHttpState, code: &str) -> String {
        let request = request(form(code, CLIENT, REDIRECT, VERIFIER));
        expect_error(state, request, "invalid_grant").await
    }

    #[tokio::test]
    async fn rejects_content_type_body_and_malformed_or_unbounded_forms() {
        let (state, _codes, _session, _database) = state().await;
        let mut duplicate_type = request(Body::empty());
        let content_type = HeaderValue::from_static("application/x-www-form-urlencoded");
        duplicate_type
            .headers_mut()
            .append(header::CONTENT_TYPE, content_type);
        let requests = [
            Request::builder()
                .method("POST")
                .body(Body::empty())
                .unwrap(),
            Request::builder()
                .method("POST")
                .header(header::CONTENT_TYPE, "text/plain")
                .body(Body::empty())
                .unwrap(),
            duplicate_type,
            request(vec![b'x'; MAX_BODY_BYTES + 1]),
            request("code=%"),
            request("code=secret&%63ode=second"),
            request(format!(
                "{}&resource=duplicate",
                form("code", CLIENT, REDIRECT, VERIFIER)
            )),
        ];
        let requests = requests
            .into_iter()
            .chain(query::rejected_parameter_lists().into_iter().map(request));
        for invalid in requests {
            let body = expect_error(state.clone(), invalid, "invalid_request").await;
            assert!(!body.contains("secret"));
        }
    }

    #[tokio::test]
    async fn client_auth_grant_and_verifier_failures_do_not_consume_codes() {
        let (state, _codes, _session, _database) = state().await;
        for (index, client_secret) in [None, Some(""), Some("client-secret-must-not-leak")]
            .into_iter()
            .enumerate()
        {
            let code = format!("client-auth-{index}");
            seed(&state, &code, VERIFIER).await;
            let mut body = form(&code, CLIENT, REDIRECT, VERIFIER);
            let mut invalid = request(body.clone());
            if let Some(secret) = client_secret {
                body = set_field(&body, "client_secret", Some(secret));
                invalid = request(body);
            } else {
                let headers = invalid.headers_mut();
                headers.append(header::AUTHORIZATION, HeaderValue::from_static("malformed"));
                headers.append(header::AUTHORIZATION, HeaderValue::from_static("duplicate"));
            }
            let body = expect_error(state.clone(), invalid, "invalid_client").await;
            assert!(!body.contains("secret"));
            assert_redeems(state.clone(), &code, VERIFIER).await;
        }
        seed(&state, "basic-auth", VERIFIER).await;
        let mut basic = request(form("basic-auth", CLIENT, REDIRECT, VERIFIER));
        let authorization = HeaderValue::from_static("Basic ");
        let headers = basic.headers_mut();
        headers.insert(header::AUTHORIZATION, authorization);
        let (status, headers, body) = send(state.clone(), basic).await;
        assert_security(&headers);
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let challenge = headers.get(header::WWW_AUTHENTICATE).expect("challenge");
        assert_eq!(challenge, "Basic realm=\"Coral OAuth\"");
        assert!(body.contains("invalid_client"));
        assert_redeems(state.clone(), "basic-auth", VERIFIER).await;

        let edits = [
            ("grant_type", None, "invalid_request"),
            (
                "grant_type",
                Some("client_credentials"),
                "unsupported_grant_type",
            ),
            ("code", None, "invalid_request"),
            ("client_id", None, "invalid_request"),
            ("redirect_uri", None, "invalid_request"),
            ("code_verifier", None, "invalid_request"),
            ("resource", None, "invalid_target"),
            ("code", Some(""), "invalid_request"),
            ("client_id", Some(""), "invalid_request"),
            ("redirect_uri", Some(""), "invalid_request"),
            ("resource", Some(""), "invalid_target"),
            ("scope", Some("coral:access"), "invalid_scope"),
        ];
        for (index, (field, value, error)) in edits.into_iter().enumerate() {
            let code = format!("required-{index}");
            seed(&state, &code, VERIFIER).await;
            let body = set_field(&form(&code, CLIENT, REDIRECT, VERIFIER), field, value);
            expect_error(state.clone(), request(body), error).await;
            assert_redeems(state.clone(), &code, VERIFIER).await;
        }

        for (index, verifier) in [
            "a".repeat(42),
            "a".repeat(129),
            format!("{} ", "a".repeat(42)),
            "é".repeat(43),
            format!("{}!", "a".repeat(42)),
        ]
        .into_iter()
        .enumerate()
        {
            let code = format!("verifier-{index}");
            seed(&state, &code, VERIFIER).await;
            let invalid = request(form(&code, CLIENT, REDIRECT, &verifier));
            expect_error(state.clone(), invalid, "invalid_request").await;
            assert_redeems(state.clone(), &code, VERIFIER).await;
        }
    }

    #[tokio::test]
    async fn bindings_are_indistinguishable_and_valid_boundary_verifiers_redeem() {
        let (state, _codes, _session, _database) = state().await;
        let wrong_verifier = format!("{}B", "a".repeat(42));
        let mut canonical = None;
        for (index, (client, redirect, verifier)) in [
            ("https://other.example.test/client.json", REDIRECT, VERIFIER),
            (CLIENT, "http://127.0.0.1/wrong", VERIFIER),
            (CLIENT, REDIRECT, wrong_verifier.as_str()),
        ]
        .into_iter()
        .enumerate()
        {
            let code = format!("binding-{index}");
            seed(&state, &code, VERIFIER).await;
            let invalid = request(form(&code, client, redirect, verifier));
            let body = expect_error(state.clone(), invalid, "invalid_grant").await;
            canonical.get_or_insert(body.clone());
            assert_eq!(canonical.as_ref(), Some(&body));
            assert_redeems(state.clone(), &code, VERIFIER).await;
        }
        let replay = invalid_grant(state.clone(), "binding-0").await;
        let unknown = invalid_grant(state.clone(), "unknown-code").await;
        assert_eq!(canonical, Some(replay));
        assert_eq!(canonical, Some(unknown));

        seed(&state, "wrong-resource", VERIFIER).await;
        let body = set_field(
            &form("wrong-resource", CLIENT, REDIRECT, VERIFIER),
            "resource",
            Some("https://other.example.test/mcp"),
        );
        expect_error(state.clone(), request(body), "invalid_grant").await;
        assert_redeems(state.clone(), "wrong-resource", VERIFIER).await;

        seed(&state, "invalid-resource", VERIFIER).await;
        let body = set_field(
            &form("invalid-resource", CLIENT, REDIRECT, VERIFIER),
            "resource",
            Some("not a resource URI"),
        );
        expect_error(state.clone(), request(body), "invalid_target").await;
        assert_redeems(state.clone(), "invalid-resource", VERIFIER).await;

        seed(&state, "canonical-resource", VERIFIER).await;
        let body = set_field(
            &form("canonical-resource", CLIENT, REDIRECT, VERIFIER),
            "resource",
            Some("https://API.EXAMPLE.TEST/mcp"),
        );
        assert_eq!(send(state.clone(), request(body)).await.0, StatusCode::OK);

        for (index, verifier) in [
            format!("{}.~", "a".repeat(41)),
            format!("{}.~", "a".repeat(126)),
        ]
        .into_iter()
        .enumerate()
        {
            let code = format!("boundary-{index}");
            seed(&state, &code, &verifier).await;
            assert_redeems(state.clone(), &code, &verifier).await;
        }
    }

    #[tokio::test]
    async fn success_returns_valid_raw_identity_token_and_is_single_use() {
        let (state, _codes, session, _database) = state().await;
        let user_id = seed(&state, "success-code", VERIFIER).await;
        let (_status, body) = redeem(state.clone(), "success-code", VERIFIER).await;
        let value: Value = serde_json::from_str(&body).expect("token JSON");
        let get = |key| value.get(key).expect("response field");
        assert_eq!(get("token_type"), "Bearer");
        assert!(value.get("scope").is_none());
        assert_eq!(
            get("expires_in").as_u64(),
            Some(session.access_token_ttl().as_secs())
        );
        let authentication = coral_auth::PrincipalAuthentication::new(
            &session,
            state.organization.clone(),
            state.workspaces.clone(),
            state.clock.clone(),
        );
        let token = get("access_token").as_str().expect("access token");
        let workspace =
            coral_workspace::WorkspaceId::parse("01234567-89ab-4cde-8fab-0123456789ab").unwrap();
        let (principal, _workspace, _now) = authentication
            .authenticate(
                coral_auth::WorkspaceFixedBy::Url(&workspace),
                Some(token),
                RESOURCE,
            )
            .await
            .expect("redeemed token authenticates through the domain Interface");
        assert_eq!(principal.principal().id().as_str(), user_id.as_str());
        // Wire-format assertions only; authentication above verifies the credential.
        let claims = jsonwebtoken::dangerous::insecure_decode::<Value>(token)
            .unwrap()
            .claims;
        assert_eq!(claims.get("aud").and_then(Value::as_str), Some(RESOURCE));
        assert_eq!(
            claims.get("client_id").and_then(Value::as_str),
            Some(CLIENT)
        );
        // Single use is the code store's guarantee rather than this handler's:
        // a redemption spends the code in one conditional update, so two
        // redemptions cannot both see it unspent. This handler only turns the
        // resulting `None` into `invalid_grant`, which is what the replay below
        // asserts. The atomicity itself is covered by `coral_auth`'s
        // `a_code_issued_by_one_process_is_redeemed_once_by_any`.
        invalid_grant(state, "success-code").await;
    }

    /// A canonical Coral User ID for pure response-shaping tests.
    const MEMBER: &str = "0199f7a2-6a6e-7c3d-9a51-2f4e8b7d1c05";

    /// `expires_in` is the access token's lifetime from the instant that
    /// issued it: the handler's one reading of the clock. The response reads
    /// no clock, so nothing can fail a request whose code is already spent.
    #[tokio::test]
    async fn expires_in_counts_from_the_instant_that_issued_the_token() {
        let (_settings, session) =
            crate::auth::test_config::resolved_settings("https://accounts.example.test", "");
        // 2001 and 2100: one long past, one far ahead of any real clock.
        for now_secs in [1_000_000_000_i64, 4_102_444_800] {
            // A token carries whole seconds: the last nanosecond of a second
            // is still that second.
            let now = UnixNanos::new(now_secs * 1_000_000_000 + 999_999_999);
            let access_token = session
                .issue_access_token(MEMBER, CLIENT, RESOURCE, now)
                .expect("issued token");
            let issued = IssuedTokens {
                access_token,
                refresh_token: None,
            };
            let response = token_response(&issued, now);
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), 64 * 1024)
                .await
                .expect("response body");
            let value: Value = serde_json::from_slice(&body).expect("token JSON");
            assert_eq!(
                value["expires_in"].as_u64(),
                Some(session.access_token_ttl().as_secs()),
                "issued at {now_secs}"
            );
        }
    }

    /// Signs a test Member in through a refresh-eligible code for `RESOURCE`
    /// and returns the token response.
    pub(in crate::auth::authorization_server) async fn signed_in(
        state: &AuthorizationServerHttpState,
        audience: Option<&str>,
    ) -> Value {
        let member = provisioned_user(&state.login_workflow, "member").await;
        state
            .codes
            .issue(
                "refreshable",
                "refreshable-sign-in",
                &AuthorizationGrant {
                    user_id: member,
                    client_id: CLIENT.into(),
                    redirect_uri: REDIRECT.into(),
                    code_challenge: URL_SAFE_NO_PAD.encode(Sha256::digest(VERIFIER.as_bytes())),
                    resource: RESOURCE.into(),
                    workspace_id: None,
                    refresh_eligible: true,
                },
                UnixNanos::new(coral_test_support::now_unix_nanos()),
            )
            .await
            .unwrap();
        let body = set_field(
            &form("refreshable", CLIENT, REDIRECT, VERIFIER),
            "coral_audience",
            audience,
        );
        let (status, headers, body) = send(state.clone(), request(body)).await;
        assert_security(&headers);
        assert_eq!(status, StatusCode::OK, "{body}");
        serde_json::from_str(&body).unwrap()
    }

    pub(in crate::auth::authorization_server) fn refresh_form(token: &str) -> String {
        form_urlencoded::Serializer::new(String::new())
            .extend_pairs([
                ("grant_type", "refresh_token"),
                ("refresh_token", token),
                ("client_id", CLIENT),
            ])
            .finish()
    }

    /// The refresh grant needs only the token and client. Malformed input maps
    /// to its OAuth error without echoing the token; the grant's own rules
    /// are `UserTokens`'.
    #[tokio::test]
    async fn refresh_maps_its_form_and_returns_a_rotated_token_pair() {
        let (state, _codes, _session, _database) = state().await;
        let issued = signed_in(&state, Some("reef")).await;
        let member = provisioned_user(&state.login_workflow, "member").await;
        let mut token = issued["refresh_token"].as_str().unwrap().to_owned();
        assert!(token.starts_with("coral_rt_"));
        for (field, value, error) in [
            ("refresh_token", None, "invalid_request"),
            ("client_id", None, "invalid_request"),
            (
                "client_id",
                Some("https://other.example.test/client.json"),
                "invalid_grant",
            ),
            ("resource", Some("not a resource URI"), "invalid_target"),
            ("coral_audience", Some("unknown"), "invalid_target"),
            ("scope", Some("coral:access"), "invalid_scope"),
            ("client_secret", Some("secret"), "invalid_client"),
        ] {
            let body = set_field(&refresh_form(&token), field, value);
            let refused = expect_error(state.clone(), request(body), error).await;
            assert!(!refused.contains(&token), "{field}");
        }
        let duplicate = format!("{}&refresh_token=again", refresh_form(&token));
        expect_error(state.clone(), request(duplicate), "invalid_request").await;

        // A supplied resource is canonicalized before the grant compares it.
        for (resource, audience) in [
            (None, None),
            (Some("https://API.EXAMPLE.TEST/mcp"), Some("reef")),
        ] {
            let body = set_field(
                &set_field(&refresh_form(&token), "resource", resource),
                "coral_audience",
                audience,
            );
            let (status, headers, body) = send(state.clone(), request(body)).await;
            assert_security(&headers);
            assert_eq!(status, StatusCode::OK, "{body}");
            let value: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(value["token_type"], "Bearer");
            let claims = jsonwebtoken::dangerous::insecure_decode::<Value>(
                value["access_token"].as_str().unwrap(),
            )
            .unwrap()
            .claims;
            assert_eq!(
                value["expires_in"].as_u64().unwrap(),
                claims["exp"].as_u64().unwrap() - claims["iat"].as_u64().unwrap()
            );
            assert_eq!(claims["aud"], "reef");
            assert_eq!(claims["sub"], member);
            let next = value["refresh_token"].as_str().unwrap().to_owned();
            assert_ne!(next, token);
            token = next;
        }
    }

    /// A `client_secret_post` client and one unspent, refresh-eligible code
    /// it holds for a test Member.
    pub(in crate::auth::authorization_server) struct ConfidentialSignIn {
        pub(in crate::auth::authorization_server) client: String,
        secret: String,
        /// The code's redemption form, which carries no secret.
        pub(in crate::auth::authorization_server) redeem: String,
    }

    impl ConfidentialSignIn {
        /// `body` with the client's secret added.
        pub(in crate::auth::authorization_server) fn with_secret(&self, body: &str) -> String {
            set_field(body, "client_secret", Some(&self.secret))
        }

        /// Redeems the code with the secret and returns the refresh token.
        pub(in crate::auth::authorization_server) async fn refresh_token(
            &self,
            state: &AuthorizationServerHttpState,
        ) -> String {
            let redeem = request(self.with_secret(&self.redeem));
            let (status, _headers, body) = send(state.clone(), redeem).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let issued: Value = serde_json::from_str(&body).unwrap();
            issued["refresh_token"].as_str().unwrap().to_owned()
        }
    }

    /// Registers a `client_secret_post` client and issues it a code that
    /// signs a test Member in.
    pub(in crate::auth::authorization_server) async fn confidential_sign_in(
        state: &AuthorizationServerHttpState,
    ) -> ConfidentialSignIn {
        let registration = serde_json::from_value(serde_json::json!({
            "redirect_uris": [REDIRECT],
            "grant_types": ["authorization_code", "refresh_token"],
            "token_endpoint_auth_method": "client_secret_post",
        }))
        .unwrap();
        let registered = serde_json::to_value(
            state
                .clients
                .register(registration, UnixNanos::new(1000 * 1_000_000_000))
                .await
                .unwrap(),
        )
        .unwrap();
        let client = registered["client_id"].as_str().unwrap().to_owned();
        let secret = registered["client_secret"].as_str().unwrap().to_owned();
        let member = provisioned_user(&state.login_workflow, "member").await;
        let grant = AuthorizationGrant {
            user_id: member,
            client_id: client.clone(),
            redirect_uri: REDIRECT.into(),
            code_challenge: URL_SAFE_NO_PAD.encode(Sha256::digest(VERIFIER.as_bytes())),
            resource: RESOURCE.into(),
            workspace_id: None,
            refresh_eligible: true,
        };
        let code = format!("confidential-{client}");
        state
            .codes
            .issue(
                &code,
                &code,
                &grant,
                UnixNanos::new(coral_test_support::now_unix_nanos()),
            )
            .await
            .unwrap();
        let redeem = form(&code, &client, REDIRECT, VERIFIER);
        ConfidentialSignIn {
            client,
            secret,
            redeem,
        }
    }

    /// Both grants authenticate the client before they spend anything. A
    /// refusal is `invalid_client`: 401 with a challenge when the request
    /// used an `Authorization` header, which no client may, alone or beside
    /// a form secret. Which form credentials authenticate is `OAuthClients`'
    /// rule.
    #[tokio::test]
    async fn the_grants_authenticate_a_confidential_client_first() {
        let (state, _codes, _session, _database) = state().await;
        let sign_in = confidential_sign_in(&state).await;
        let basic = Some("Basic Y2xpZW50OnNlY3JldA==");
        let refused = [
            (sign_in.redeem.clone(), None),
            (sign_in.redeem.clone(), basic),
            (sign_in.with_secret(&sign_in.redeem), basic),
            (set_field(&sign_in.redeem, "client_id", None), basic),
        ];
        for (body, authorization) in refused {
            let mut request = request(body);
            if let Some(authorization) = authorization {
                request.headers_mut().insert(
                    header::AUTHORIZATION,
                    HeaderValue::from_static(authorization),
                );
            }
            let (status, headers, body) = send(state.clone(), request).await;
            assert_security(&headers);
            let expected =
                authorization.map_or(StatusCode::BAD_REQUEST, |_| StatusCode::UNAUTHORIZED);
            assert_eq!(status, expected, "{authorization:?}");
            assert_eq!(
                headers
                    .get(header::WWW_AUTHENTICATE)
                    .map(|value| value.to_str().unwrap()),
                authorization.map(|_| "Basic realm=\"Coral OAuth\""),
            );
            let value: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(value["error"], "invalid_client", "{authorization:?}");
            assert!(!body.contains(&sign_in.secret));
        }
        // The refusals left the code unspent.
        let refresh_token = sign_in.refresh_token(&state).await;
        let refresh = set_field(
            &refresh_form(&refresh_token),
            "client_id",
            Some(&sign_in.client),
        );
        expect_error(state.clone(), request(refresh.clone()), "invalid_client").await;
        let (status, _headers, body) =
            send(state.clone(), request(sign_in.with_secret(&refresh))).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    #[tokio::test]
    async fn a_client_that_did_not_declare_refresh_gets_no_refresh_token() {
        let (state, _codes, _session, _database) = state().await;
        seed(&state, "access-only", VERIFIER).await;
        let (status, body) = redeem(state, "access-only", VERIFIER).await;
        assert_eq!(status, StatusCode::OK);
        let value: Value = serde_json::from_str(&body).unwrap();
        assert!(value.get("refresh_token").is_none());
    }
}

use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::rand::{SecureRandom as _, SystemRandom};
use zeroize::Zeroizing;

use super::super::sealed_handshake::{PendingPasswordJoin, SignInSession};
use super::approval_page;
use super::response::{TrustedRedirect, body_too_large, direct_error, direct_refusal, see_other};
use super::{AuthorizationServerHttpState, sign_in_cookie};
use coral_administration::LoginWorkflow;
use coral_auth::authorization_codes::{AuthorizationGrant, CodeIssue};
use coral_auth::{DirectoryJoinConflict, LoginProvisioning, LoginResolution, VerifiedLogin};
use coral_db::UnixNanos;
use coral_sign_in::{
    Checked, ModeRequest, Named, PersonIdentifier, ProvenPerson, Refusal, RefusalCode,
    RequestMethod, SignInValue, refusal_code,
};
use coral_telemetry::safe;
use coral_workspace::UserId;

/// A GET at one of the sign-in mode's URLs.
pub(super) async fn mode_get(
    State(state): State<AuthorizationServerHttpState>,
    segment: &'static str,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let request = ModeRequest {
        segment,
        method: RequestMethod::Get,
        query: raw_query.as_deref().unwrap_or_default(),
        body: b"",
    };
    finish(&state, &request, &headers).await
}

/// A POST at one of the sign-in mode's URLs. The route limits its body to
/// the mode's limit.
pub(super) async fn mode_post(
    State(state): State<AuthorizationServerHttpState>,
    segment: &'static str,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    // A body that cannot be read is refused before any cookie is found, so
    // the sign-in stays.
    let body = match body {
        Ok(body) => body,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return body_too_large();
        }
        Err(_) => return direct_error("invalid_request", "request body could not be read"),
    };
    let request = ModeRequest {
        segment,
        method: RequestMethod::Post,
        query: raw_query.as_deref().unwrap_or_default(),
        body: &body,
    };
    finish(&state, &request, &headers).await
}

/// Finishes the sign-in that `request`, at one of the sign-in mode's URLs,
/// names.
async fn finish(
    state: &AuthorizationServerHttpState,
    request: &ModeRequest<'_>,
    headers: &HeaderMap,
) -> Response {
    // The sign-in is live if it has not expired when its answer arrives.
    let arrived = state.clock.now();
    let sign_in = match state.sign_in_mode.names(request, arrived) {
        Named::SignIn(sign_in) => sign_in,
        // The web interface begins a sign-in for the person the browser
        // brings; with none, the mode's refusal is the answer.
        Named::NoSignIn(refusal) => {
            return match state.settings.authorization_server().fresh_sign_in_url() {
                Some(page) => see_other(page),
                None => direct_refusal(&refusal),
            };
        }
        Named::Refused(refusal) => return direct_refusal(&refusal),
    };
    // A browser that did not start this sign-in has no cookie for it.
    let attributes = state.sign_in_cookie_attributes();
    let Some((cookie_name, sealed)) = sign_in_cookie::find(headers, sign_in.as_str(), attributes)
    else {
        return direct_refusal(&state.sign_in_mode.no_sign_in_cookie(arrived));
    };
    let session = SignInSession::open(
        state.settings.handshake_keys(),
        sign_in.as_str(),
        &sealed,
        arrived.whole_seconds(),
    );
    let outcome = match session {
        Some(session) => complete(state, request, &sign_in, session, headers).await,
        None => Completion::Ended(direct_refusal(
            &state.sign_in_mode.no_sign_in_cookie(arrived),
        )),
    };
    match outcome {
        Completion::Page(response) => response,
        Completion::Ended(mut response) => {
            if let Some(clear) = sign_in_cookie::clear_header(&cookie_name, attributes) {
                response.headers_mut().append(header::SET_COOKIE, clear);
            }
            response
        }
    }
}

/// Whether `complete` finished the sign-in or returned a page for the person
/// to try again.
enum Completion {
    /// The sign-in ended (with a code, a Workspace picker, or an error), so
    /// core clears its cookie.
    Ended(Response),
    /// The mode answered with an HTML page, so the sign-in and its cookie
    /// stay open.
    Page(Response),
}

/// Finishes the sign-in `session` describes with the mode's answer in
/// `request`, or renders the HTML page the mode returns while keeping the
/// sign-in open.
async fn complete(
    state: &AuthorizationServerHttpState,
    request: &ModeRequest<'_>,
    sign_in: &SignInValue,
    session: SignInSession,
    headers: &HeaderMap,
) -> Completion {
    let Some(trusted) = state.sealed_redirect(&session.request) else {
        return Completion::Ended(direct_error("server_error", "authorization failed"));
    };
    let client = state.sign_in_client(&session);
    let person = match state
        .sign_in_mode
        .check(request, sign_in, &client, state.clock.as_ref())
        .await
    {
        Ok(Checked::Person(person)) => person,
        Ok(Checked::Page(page)) => {
            return Completion::Page(approval_page::html_page(page.into_html()));
        }
        Err(refusal) => return Completion::Ended(trusted.refused(&refusal)),
    };
    // Read after the mode's last answer, `now` dates everything the sign-in
    // decides from here: the login, the Workspace choice and the code.
    let now = state.clock.now();
    let user_id = match resolve(&state.login_workflow, &person, now).await {
        Ok(ResolvedPerson::Provisioned(user_id)) => user_id,
        Ok(ResolvedPerson::OfferPasswordJoin) => {
            let pending = PendingPasswordJoin {
                sign_in: sign_in.as_str().to_owned(),
                session,
                person,
            };
            return Completion::Ended(super::password_join_page::offer(
                state, headers, &trusted, &pending, now,
            ));
        }
        Err(outcome) => return Completion::Ended(outcome.into_error(&trusted)),
    };
    let signed_in_as = person
        .email()
        .or_else(|| person.display_name())
        .map(str::to_owned);
    let completed = CompletedSignIn {
        sign_in: sign_in.as_str(),
        session,
        signed_in_as: signed_in_as.as_deref(),
    };
    Completion::Ended(finish_for_user(state, headers, &trusted, completed, user_id, now).await)
}

/// A sign-in that has resolved to a Coral `UserId` and is ready to either offer
/// the Workspace picker or issue its single authorization code.
pub(super) struct CompletedSignIn<'a> {
    pub(super) sign_in: &'a str,
    pub(super) session: SignInSession,
    pub(super) signed_in_as: Option<&'a str>,
}

/// Completes a provisioned sign-in for `user_id`: offers the Workspace picker
/// at the Organization MCP Endpoint, or issues the authorization code directly.
pub(super) async fn finish_for_user(
    state: &AuthorizationServerHttpState,
    headers: &HeaderMap,
    trusted: &TrustedRedirect<'_>,
    completed: CompletedSignIn<'_>,
    user_id: UserId,
    now: UnixNanos,
) -> Response {
    // At the Organization MCP Endpoint the User picks the Workspace first;
    // the picker's submission issues the code.
    if state
        .authorization_resource(&completed.session.request.resource)
        .is_some_and(|target| target.picks_workspace())
    {
        return super::workspace_choice::offer(
            state,
            headers,
            trusted,
            completed.sign_in,
            user_id,
            completed.signed_in_as,
            completed.session,
            now,
        )
        .await;
    }
    issue_code(
        state,
        trusted,
        completed.sign_in,
        &completed.session.request.grant(&user_id, None),
        now,
    )
    .await
}

/// Stores a new code for `grant`, issued at `now` by the sign-in named
/// `sign_in`, and returns the client redirect that carries it. A sign-in
/// that already issued its code, or a code that cannot be stored, is refused
/// with the client's error redirect.
pub(super) async fn issue_code(
    state: &AuthorizationServerHttpState,
    trusted: &TrustedRedirect<'_>,
    sign_in: &str,
    grant: &AuthorizationGrant,
    now: UnixNanos,
) -> Response {
    let Ok(authorization_code) = random_token() else {
        tracing::warn!("Sign-in could not generate an authorization code");
        return trusted.error("server_error", "authorization failed");
    };
    match state
        .codes
        .issue(&authorization_code, sign_in, grant, now)
        .await
    {
        Ok(CodeIssue::Issued) => trusted.success(&authorization_code),
        Ok(CodeIssue::SignInAlreadyUsed) => {
            trusted.error("invalid_request", "authorization was already completed")
        }
        Err(error) => {
            tracing::warn!(
                error.type = safe::kind(error.code()),
                "Sign-in could not store the authorization code"
            );
            trusted.error("server_error", "authorization failed")
        }
    }
}

/// Guidance for the operator whose directory already binds this subject.
///
/// A subject arriving under a second issuer is a directory question, not
/// something the client or the person signing in can retry their way out of, so
/// the description names the one action that resolves it.
const ISSUER_MISMATCH_DESCRIPTION: &str = "this account is already registered under a different \
     identity provider; ask your Coral operator to reconcile the user directory";

const DIRECTORY_JOIN_CONFLICT_DESCRIPTION: &str = "this sign-in could not be matched cleanly \
     to a provisioned directory user; ask your Coral operator to reconcile the directory mapping";

const NOT_INVITED: RefusalCode = refusal_code!("not_invited");

/// Why a verified login could not be turned into an internal `user_id`.
pub(super) enum ProvisioningFailure {
    /// The subject is already bound to a different issuer.
    IssuerMismatch,
    /// Directory-first sign-in matching stopped on a case mismatch or identifier conflict.
    DirectoryJoinConflict,
    /// Coral-side disablement cannot be undone by upstream sign-in.
    Disabled,
    /// Invite-only admission refused an uninvited first sign-in.
    NotInvited(UnixNanos),
    /// Coral could not record the login at all.
    Unavailable,
}

impl ProvisioningFailure {
    pub(super) fn into_error(self, trusted: &TrustedRedirect<'_>) -> Response {
        match self {
            Self::IssuerMismatch => trusted.error("access_denied", ISSUER_MISMATCH_DESCRIPTION),
            Self::DirectoryJoinConflict => {
                trusted.error("access_denied", DIRECTORY_JOIN_CONFLICT_DESCRIPTION)
            }
            Self::Unavailable => trusted.error("server_error", "authorization failed"),
            Self::Disabled => trusted.error("access_denied", "access is disabled"),
            Self::NotInvited(now) => trusted.refused(&Refusal::new(NOT_INVITED, now)),
        }
    }
}

enum ResolvedPerson {
    Provisioned(UserId),
    OfferPasswordJoin,
}

/// Resolves the verified login, returning the internal `user_id` an
/// authorization code may name or pausing when an unjoined Sign-in Credential
/// remains.
///
/// The authorization code and every Principal identity carry only Coral's own
/// `user_id`; `display_name` goes no further than the directory. User access
/// tokens minted later carry `idp_iss` and `idp_sub` for upstream attribution,
/// and Coral never authenticates on an upstream identifier. A login that cannot
/// be recorded issues no code. The login is recorded at `now`.
async fn resolve(
    login_workflow: &LoginWorkflow,
    person: &ProvenPerson,
    now: UnixNanos,
) -> Result<ResolvedPerson, ProvisioningFailure> {
    let login = verified_login(person, now);
    match login_workflow.resolve_login(login).await {
        Ok(LoginResolution::Completed(provisioning)) => {
            map_provisioning(Ok(provisioning), now).map(ResolvedPerson::Provisioned)
        }
        Ok(LoginResolution::UnjoinedSignInCredentialRemains) => {
            Ok(ResolvedPerson::OfferPasswordJoin)
        }
        Err(error) => map_provisioning(Err(error), now).map(ResolvedPerson::Provisioned),
    }
}

pub(super) fn verified_login(person: &ProvenPerson, now: UnixNanos) -> VerifiedLogin<'_> {
    match person.identifier() {
        PersonIdentifier::UserId(user_id) => VerifiedLogin::user_id(user_id, now),
        PersonIdentifier::Subject { issuer, subject } => with_person_profile(
            VerifiedLogin::oidc(issuer, subject, person.display_name(), now),
            person,
        ),
        PersonIdentifier::NameId(value) => with_person_profile(
            VerifiedLogin::name_id(value, person.display_name(), now),
            person,
        ),
    }
}

pub(super) fn map_provisioning(
    provisioning: Result<LoginProvisioning, coral_administration::Error>,
    now: UnixNanos,
) -> Result<UserId, ProvisioningFailure> {
    match provisioning {
        Ok(LoginProvisioning::Provisioned(user_id)) => Ok(user_id),
        Ok(LoginProvisioning::Disabled | LoginProvisioning::NoOrganizationMembership) => {
            Err(ProvisioningFailure::Disabled)
        }
        Ok(LoginProvisioning::NotInvited) => Err(ProvisioningFailure::NotInvited(now)),
        Ok(LoginProvisioning::IssuerMismatch) => {
            tracing::warn!(
                "Sign-in refused a login whose subject is already bound to a different \
                 provider issuer; reconcile that user directory row before this login can succeed"
            );
            Err(ProvisioningFailure::IssuerMismatch)
        }
        Ok(LoginProvisioning::DirectoryJoinConflict(conflict)) => {
            log_directory_join_conflict(&conflict);
            Err(ProvisioningFailure::DirectoryJoinConflict)
        }
        Err(error) => {
            tracing::warn!(
                error.type = safe::kind(provisioning_error_code(&error)),
                "Sign-in could not provision the verified login"
            );
            Err(ProvisioningFailure::Unavailable)
        }
    }
}

fn log_directory_join_conflict(conflict: &DirectoryJoinConflict) {
    match conflict {
        DirectoryJoinConflict::UserNameCaseMismatch(user_id) => tracing::warn!(
            error.type = safe::kind(conflict.code()),
            coral.local.user_id = %user_id,
            "Sign-in refused a login whose identifier differed only in case from a \
             Directory-managed user's directory_user_name; reconcile the Directory \
             identifier mapping before this login can succeed"
        ),
        DirectoryJoinConflict::ExternalIdCaseMismatch(user_id) => tracing::warn!(
            error.type = safe::kind(conflict.code()),
            coral.local.user_id = %user_id,
            "Sign-in refused a login whose identifier differed only in case from a \
             Directory-managed user's directory_external_id; reconcile the Directory \
             identifier mapping before this login can succeed"
        ),
        DirectoryJoinConflict::AmbiguousExternalId => tracing::warn!(
            error.type = safe::kind(conflict.code()),
            "Sign-in refused a login because multiple Directory-managed users hold \
             case-equivalent directory_external_id values; reconcile the Directory \
             identifier mapping before this login can succeed"
        ),
        DirectoryJoinConflict::ExistingSignInIdentifier(user_id) => tracing::warn!(
            error.type = safe::kind(conflict.code()),
            coral.local.user_id = %user_id,
            "Sign-in refused a login because the matched Directory-managed user \
             already holds another sign-in identifier of this kind; reconcile the \
             Directory identifier mapping before this login can succeed"
        ),
        DirectoryJoinConflict::ConflictingUpstreamSubject(user_id) => tracing::warn!(
            error.type = safe::kind(conflict.code()),
            coral.local.user_id = %user_id,
            "Sign-in refused a login because the matched Directory-managed user \
             already holds a different upstream subject; reconcile the Directory \
             identifier mapping before this login can succeed"
        ),
    }
}

fn with_person_profile<'a>(
    login: VerifiedLogin<'a>,
    person: &'a ProvenPerson,
) -> VerifiedLogin<'a> {
    let login = login.with_profile(coral_workspace::VerifiedUserProfile::new(
        person.name(),
        person.email(),
        person.email_verified(),
        person.hosted_domain(),
    ));
    match person.observed_at() {
        Some(observed_at) => login.with_profile_observed_at(observed_at),
        None => login,
    }
}

/// The kind of a login that could not be recorded, for an event's
/// `error.type`. A database failure keeps the database's own code, so an
/// outage does not read as a corrupt directory row. The error's text can
/// quote stored data and is never read.
pub(super) fn provisioning_error_code(error: &coral_administration::Error) -> &'static str {
    if let Some(error) = error.database_error() {
        return error.code();
    }
    match error {
        coral_administration::Error::Database(error) => error.code(),
        coral_administration::Error::Workspace(_) => "workspace",
        coral_administration::Error::Provider(error) => error.code(),
        coral_administration::Error::Auth(coral_auth::Error::CorruptData(_)) => "corrupt_data",
        coral_administration::Error::Auth(
            coral_auth::Error::Database(_) | coral_auth::Error::Organization(_),
        ) => "organization",
        coral_administration::Error::Tools(_) => "tools",
        coral_administration::Error::Policy(_) => "policy",
        coral_administration::Error::UndefinedSecretStore => "undefined_secret_store",
    }
}

/// A fresh URL-safe 256-bit token: a sign-in's value, or an
/// authorization code.
pub(super) fn random_token() -> Result<String, ()> {
    let mut bytes = Zeroizing::new([0_u8; 32]);
    SystemRandom::new().fill(&mut *bytes).map_err(|_error| ())?;
    Ok(URL_SAFE_NO_PAD.encode(bytes.as_slice()))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use axum::body::{Bytes, to_bytes};
    use axum::http::{HeaderValue, StatusCode, header};

    use serde_json::{Value, json};
    use tracing_subscriber::layer::SubscriberExt as _;
    use url::{Url, form_urlencoded};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::super::AuthorizationServerHttpState;
    use super::super::test_state::{
        authenticated, database, http_state, sign_in_rows, ticket_from_page as ticket,
    };
    use super::*;
    use crate::auth::id_token::tests::{
        claims_at as id_token_claims_at, rsa_key, set_claim, token as id_token,
    };
    use crate::auth::sealed_handshake::ClientRequest;
    use crate::auth::test_config::{PROVIDER_SECRET, resolved_settings};
    use coral_auth::UserDirectory;
    use coral_auth::authorization_codes::{
        AUTHORIZATION_CODE_TTL, AuthorizationCodes, CodeRedemption,
    };
    use coral_db::{Clock as _, Database};
    use coral_test_support::ManualClock;
    use coral_test_support::TestDatabase;
    use std::time::Duration;

    const OIDC_STATE: &str = "oidc-state";
    const CLIENT_STATE: &str = "client&error=injected";
    const REDIRECT_URI: &str = "https://client.example.test/callback?tenant=one";
    const PROVIDER_CODE: &str = "provider-code-secret";
    const RESOURCE: &str = "https://api.example.test/mcp";
    const UPSTREAM_SUBJECT: &str = "raw-principal";
    const BOUND_ISSUER: &str = "https://already.bound.example.test";

    fn state(database: &TestDatabase, issuer: &str) -> AuthorizationServerHttpState {
        http_state(database, issuer, "", &[RESOURCE])
    }

    /// A database with no schema, standing in for one Coral cannot write.
    async fn unmigrated_database() -> TestDatabase {
        TestDatabase::new(&coral_db::MigrationPlan::shared(&[]))
            .await
            .expect("test database")
    }

    /// Redeems the code a successful callback returned and reports the identity
    /// the authorization record binds it to.
    async fn stored_user_id(database: &Arc<Database>, response: &Response) -> String {
        let code = redirect_query(response)
            .into_iter()
            .find(|(key, _value)| key == "code")
            .expect("authorization code")
            .1;
        redeem(database, &code)
            .await
            .expect("authorization")
            .user_id
    }

    /// The claims of an ID token the provider issues on the system clock,
    /// which the state these tests build reads.
    fn id_token_claims() -> Value {
        id_token_claims_at(UnixNanos::new(coral_test_support::now_unix_nanos()))
    }

    /// Redeems `code` on the system clock with the bindings of the seeded
    /// sign-in.
    async fn redeem(database: &Arc<Database>, code: &str) -> Option<AuthorizationGrant> {
        redeem_at(
            database,
            code,
            UnixNanos::new(coral_test_support::now_unix_nanos()),
        )
        .await
    }

    /// Redeems `code` at `now` with the bindings of the seeded sign-in.
    async fn redeem_at(
        database: &Arc<Database>,
        code: &str,
        now: UnixNanos,
    ) -> Option<AuthorizationGrant> {
        let session = session();
        let client = authenticated(database.clone(), &session.request.client_id).await;
        AuthorizationCodes::new(database.clone())
            .redeem(
                code,
                CodeRedemption {
                    client: &client,
                    redirect_uri: REDIRECT_URI,
                    code_challenge: &session.request.code_challenge,
                    resource: RESOURCE,
                },
                now,
            )
            .await
            .expect("code storage")
    }

    fn session() -> SignInSession {
        SignInSession {
            request: ClientRequest {
                client_id: "https://client.example.test/oauth/client.json".into(),
                redirect_uri: REDIRECT_URI.into(),
                client_state: Some(CLIENT_STATE.into()),
                code_challenge: "client-code-challenge".into(),
                resource: RESOURCE.into(),
                refresh_eligible: false,
            },
            client_name: None,
        }
    }

    /// The nonce Coral expects in the ID token for the sign-in named `OIDC_STATE`.
    fn nonce() -> String {
        resolved_settings("https://unused.invalid", "")
            .0
            .handshake_keys()
            .nonce(OIDC_STATE)
    }

    /// The PKCE verifier Coral sends the provider for the sign-in named `OIDC_STATE`.
    fn pkce_verifier() -> Zeroizing<String> {
        resolved_settings("https://unused.invalid", "")
            .0
            .handshake_keys()
            .pkce_verifier(OIDC_STATE)
    }

    fn query(pairs: &[(&str, &str)]) -> String {
        let mut serializer = form_urlencoded::Serializer::new(String::new());
        for (key, value) in pairs {
            serializer.append_pair(key, value);
        }
        serializer.finish()
    }

    /// The `Cookie` a browser holds after starting the sign-in named by
    /// `sign_in` for `session`.
    fn browser_cookie(
        state: &AuthorizationServerHttpState,
        sign_in: &str,
        session: &SignInSession,
    ) -> HeaderValue {
        let now = state.clock.now().whole_seconds();
        let sealed = session
            .seal(state.settings.handshake_keys(), sign_in, now + 300)
            .expect("sealed session");
        let name = sign_in_cookie::name(sign_in, now, state.sign_in_cookie_attributes());
        HeaderValue::from_str(&format!("{name}={sealed}")).expect("cookie")
    }

    /// Runs the callback from the browser that started each sign-in `raw` names.
    async fn callback_raw(state: AuthorizationServerHttpState, raw: String) -> Response {
        let mut headers = HeaderMap::new();
        for (name, oidc_state) in form_urlencoded::parse(raw.as_bytes()) {
            if name == "state" {
                headers.append(
                    header::COOKIE,
                    browser_cookie(&state, &oidc_state, &session()),
                );
            }
        }
        mode_get(State(state), "callback", RawQuery(Some(raw)), headers).await
    }

    async fn callback(state: AuthorizationServerHttpState, pairs: &[(&str, &str)]) -> Response {
        callback_raw(state, query(pairs)).await
    }

    /// Whether `response` removes the sign-in cookie it answered.
    fn clears_sign_in_cookie(response: &Response) -> bool {
        response
            .headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .any(|cookie| {
                cookie.as_bytes().starts_with(b"__Host-coral_oauth_signin_")
                    && cookie
                        .to_str()
                        .is_ok_and(|cookie| cookie.contains("Max-Age=0"))
            })
    }

    fn error_code(body: &[u8]) -> String {
        serde_json::from_slice::<Value>(body)
            .expect("JSON error")
            .get("error")
            .and_then(Value::as_str)
            .expect("error code")
            .to_owned()
    }

    fn error_description(body: &[u8]) -> Option<String> {
        serde_json::from_slice::<Value>(body)
            .expect("JSON error")
            .get("error_description")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    /// The description `response` sends: in the client's redirect, or in
    /// the body of a direct answer.
    async fn sent_description(response: Response) -> Option<String> {
        if response.headers().contains_key(header::LOCATION) {
            return redirect_query(&response)
                .into_iter()
                .find(|(key, _)| key == "error_description")
                .map(|(_, value)| value);
        }
        error_description(
            &to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body"),
        )
    }

    fn assert_security(response: &Response) {
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(response.headers()[header::PRAGMA], "no-cache");
        assert_eq!(response.headers()[header::REFERRER_POLICY], "no-referrer");
    }

    fn redirect_query(response: &Response) -> Vec<(String, String)> {
        Url::parse(
            response.headers()[header::LOCATION]
                .to_str()
                .expect("location"),
        )
        .expect("redirect URL")
        .query_pairs()
        .into_owned()
        .collect()
    }

    /// Mounts a provider whose ID token is issued on the system clock.
    async fn mount_provider(server: &MockServer, token_status: u16, jwks_status: u16, nonce: &str) {
        mount_provider_with(server, token_status, jwks_status, nonce, id_token_claims()).await;
    }

    /// Mounts a provider that answers a code with an ID token of `claims`,
    /// for this server, sign-in and subject.
    async fn mount_provider_with(
        server: &MockServer,
        token_status: u16,
        jwks_status: u16,
        nonce: &str,
        mut claims: Value,
    ) {
        set_claim(&mut claims, "iss", Value::String(server.uri()));
        set_claim(&mut claims, "nonce", Value::String(nonce.into()));
        set_claim(&mut claims, "sub", Value::String(UPSTREAM_SUBJECT.into()));
        let discovery = json!({
            "issuer": server.uri(),
            "authorization_endpoint": format!("{}/authorize", server.uri()),
            "token_endpoint": format!("{}/token", server.uri()),
            "jwks_uri": format!("{}/jwks", server.uri()),
            "id_token_signing_alg_values_supported": ["RS256"],
        });
        Mock::given(method("GET"))
            .and(path("/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(discovery))
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(token_status).set_body_json(
                json!({"id_token": id_token(&claims), "detail": "internal-provider-body"}),
            ))
            .mount(server)
            .await;
        Mock::given(method("GET"))
            .and(path("/jwks"))
            .respond_with(
                ResponseTemplate::new(jwks_status).set_body_json(
                    json!({"keys": [rsa_key()], "detail": "internal-provider-body"}),
                ),
            )
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn a_malformed_callback_leaves_the_sign_in() {
        let database = database().await;
        let response = callback_raw(
            state(&database, "https://provider.invalid"),
            format!("state={OIDC_STATE}&%73tate=duplicate&code=x"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!response.headers().contains_key(header::LOCATION));
        assert_security(&response);
        assert!(
            !clears_sign_in_cookie(&response),
            "a malformed callback leaves the sign-in to finish"
        );
    }

    /// An identity provider link forwarded to another browser carries the
    /// sign-in's `state` but not its cookie. The callback stops before it
    /// contacts the identity provider, so nothing is exchanged or issued for the
    /// wrong browser. Whether a cookie that is present opens is
    /// `SignInSession`'s rule.
    #[tokio::test]
    async fn callback_needs_the_cookie_of_the_browser_that_started_sign_in() {
        let provider = MockServer::start().await;
        let database = database().await;
        let auth_state = state(&database, &provider.uri());
        let own = browser_cookie(&auth_state, OIDC_STATE, &session());
        let mut shadowed = HeaderMap::new();
        shadowed.append(header::COOKIE, own.clone());
        shadowed.append(header::COOKIE, own);
        for (case, headers) in [
            ("no cookie", HeaderMap::new()),
            ("a repeated cookie", shadowed),
        ] {
            let response = mode_get(
                State(auth_state.clone()),
                "callback",
                RawQuery(Some(query(&[
                    ("state", OIDC_STATE),
                    ("code", PROVIDER_CODE),
                ]))),
                headers,
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{case}");
            assert!(!response.headers().contains_key(header::LOCATION), "{case}");
            let body = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            assert_eq!(error_code(&body), "invalid_request", "{case}");
            // The OIDC mode's answer, which core sends as it is.
            assert_eq!(
                error_description(&body).as_deref(),
                Some("OIDC callback state is invalid or expired"),
                "{case}"
            );
        }
        assert!(
            provider
                .received_requests()
                .await
                .expect("requests")
                .is_empty(),
            "no provider exchange may start without the starting browser's cookie"
        );
    }

    /// The server's clock alone dates a sign-in: the five minutes its cookie
    /// lasts, the provider's tokens, and the five minutes its code lasts.
    /// The clock is in 2100, so a reading of the host's clock anywhere on the
    /// way fails here.
    #[tokio::test]
    async fn the_servers_clock_dates_a_sign_in_and_the_code_it_issues() {
        let server = MockServer::start().await;
        let fixture = database().await;
        let clock = ManualClock::starting_at(UnixNanos::new(4_102_444_800 * 1_000_000_000));
        let mut app = state(&fixture, &server.uri());
        app.clock = Arc::new(clock.clone());
        let mut headers = HeaderMap::new();
        headers.append(header::COOKIE, browser_cookie(&app, OIDC_STATE, &session()));
        let callback = || {
            mode_get(
                State(app.clone()),
                "callback",
                RawQuery(Some(query(&[
                    ("state", OIDC_STATE),
                    ("code", PROVIDER_CODE),
                ]))),
                headers.clone(),
            )
        };

        // The last second of the sign-in's five minutes. The provider issues
        // its token then.
        clock.advance(Duration::from_secs(sign_in_cookie::MAX_AGE_SECONDS - 1));
        let issued_at = clock.now();
        mount_provider_with(&server, 200, 200, &nonce(), id_token_claims_at(issued_at)).await;
        let finished = callback().await;
        let code = redirect_query(&finished)
            .into_iter()
            .find(|(key, _value)| key == "code")
            .expect("authorization code")
            .1;
        let expires_at = issued_at.saturating_add(AUTHORIZATION_CODE_TTL);
        assert!(
            redeem_at(&fixture.database(), &code, expires_at)
                .await
                .is_none(),
            "the code has expired five minutes after the callback"
        );
        let last_instant = expires_at
            .checked_sub(Duration::from_nanos(1))
            .expect("an earlier instant");
        assert!(
            redeem_at(&fixture.database(), &code, last_instant)
                .await
                .is_some(),
            "the code lasts until then"
        );

        // A second later the sign-in is over.
        clock.advance(Duration::from_secs(1));
        let expired = callback().await;
        assert_eq!(expired.status(), StatusCode::BAD_REQUEST);
        assert!(!expired.headers().contains_key(header::LOCATION));
        let body = to_bytes(expired.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(error_code(&body), "invalid_request");
    }

    #[tokio::test]
    async fn provider_errors_are_sanitized_and_end_the_sign_in() {
        let database = database().await;
        for (index, suffix, expected) in [
            (
                0,
                "error=access_denied&error_description=secret",
                "access_denied",
            ),
            (
                1,
                "error=provider_failure&error_description=secret",
                "server_error",
            ),
        ] {
            let state_key = format!("state-{index}");
            let response = callback_raw(
                state(&database, "https://provider.invalid"),
                format!("state={state_key}&{suffix}"),
            )
            .await;
            let values = redirect_query(&response);
            assert!(values.contains(&("error".into(), expected.into())));
            assert!(values.contains(&("state".into(), CLIENT_STATE.into())));
            assert!(!values.iter().any(|(_key, value)| value == "secret"));
            assert_security(&response);
            assert!(clears_sign_in_cookie(&response));
        }
        for (index, suffix) in [
            (2, "code=x&error=access_denied"),
            (3, "error="),
            (4, "error_description=orphan"),
            (5, ""),
        ] {
            let state_key = format!("state-{index}");
            let response = callback_raw(
                state(&database, "https://provider.invalid"),
                format!("state={state_key}&{suffix}"),
            )
            .await;
            assert!(
                redirect_query(&response).contains(&("error".into(), "invalid_request".into()))
            );
            assert!(clears_sign_in_cookie(&response));
        }
    }

    #[tokio::test]
    async fn upstream_organization_admission_gates_codes_without_importing_roles() {
        let server = MockServer::start().await;
        let fixture = database().await;
        let db = fixture.database();
        let app = http_state(
            &fixture,
            &server.uri(),
            "[auth.provider.access_token]\naudience = 'environment'\n\
             [auth.provider.access_token.required_claims]\norg_id = 'org_allowed'",
            &[RESOURCE],
        );
        for (organization, accepted) in [("org_other", false), ("org_allowed", true)] {
            server.reset().await;
            mount_provider(&server, 200, 200, &nonce()).await;
            let mut identity = id_token_claims();
            set_claim(&mut identity, "iss", json!(server.uri()));
            set_claim(&mut identity, "nonce", json!(nonce()));
            set_claim(&mut identity, "sub", json!(UPSTREAM_SUBJECT));
            let mut access = identity.clone();
            access.as_object_mut().expect("claims").remove("nonce");
            set_claim(&mut access, "aud", json!("environment"));
            set_claim(&mut access, "org_id", json!(organization));
            set_claim(&mut access, "role", json!("owner"));
            Mock::given(method("POST"))
                .and(path("/token"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "id_token": id_token(&identity), "access_token": id_token(&access),
                })))
                .with_priority(1)
                .mount(&server)
                .await;
            let (response, captured) = callback_with_logs(
                app.clone(),
                &[("state", OIDC_STATE), ("code", PROVIDER_CODE)],
            )
            .await;
            if accepted {
                let user_id = stored_user_id(&db, &response).await;
                let authority = coral_workspace::OrganizationModule::new(db.clone())
                    .resolve_user_authority(
                        &coral_workspace::UserId::parse(&user_id).expect("User ID"),
                    )
                    .await
                    .expect("authority");
                assert_eq!(
                    authority.organization_role(),
                    Some(coral_workspace::OrganizationRole::Member)
                );
            } else {
                let values = redirect_query(&response);
                assert!(values.contains(&("error".into(), "server_error".into())));
                assert!(!values.iter().any(|(key, _)| key == "code"));
                assert!(!values.iter().any(|(_, value)| value.contains(organization)));
                assert!(clears_sign_in_cookie(&response));
                assert_logged_only_the_code(
                    &captured,
                    "access_token_required_claim",
                    &[organization, UPSTREAM_SUBJECT, &server.uri()],
                );
            }
        }
    }

    #[tokio::test]
    async fn success_is_single_use_and_stores_the_internal_identity_with_bindings() {
        let server = MockServer::start().await;
        mount_provider(&server, 200, 200, &nonce()).await;
        let fixture = database().await;
        let db = fixture.database();
        let app = state(&fixture, &server.uri());
        let raw = query(&[("state", OIDC_STATE), ("code", PROVIDER_CODE)]);
        // The mock provider accepts its code twice, so only Coral's own
        // one-code-per-sign-in guard stops the replay.
        let (first, second) = tokio::join!(
            callback_raw(app.clone(), raw.clone()),
            callback_raw(app, raw)
        );
        let issued_code = |response: &Response| {
            redirect_query(response)
                .iter()
                .any(|(key, _value)| key == "code")
        };
        let (success, replay) = if issued_code(&first) {
            (first, second)
        } else {
            (second, first)
        };
        let replayed = redirect_query(&replay);
        assert!(replayed.contains(&("error".into(), "invalid_request".into())));
        assert!(!replayed.iter().any(|(key, _value)| key == "code"));
        assert_security(&success);
        assert!(
            clears_sign_in_cookie(&success),
            "a finished sign-in removes its cookie"
        );
        let values = redirect_query(&success);
        assert!(values.contains(&("tenant".into(), "one".into())));
        assert_eq!(values.iter().filter(|(key, _)| key == "state").count(), 1);
        assert!(values.contains(&("state".into(), CLIENT_STATE.into())));
        let code = values
            .iter()
            .find(|(key, _value)| key == "code")
            .expect("authorization code")
            .1
            .clone();
        assert_eq!(code.len(), 43);
        let authorization = redeem(&db, &code).await.expect("authorization");
        assert_ne!(
            authorization.user_id, UPSTREAM_SUBJECT,
            "the stored code must name Coral's opaque User id, never the upstream subject"
        );
        uuid::Uuid::parse_str(&authorization.user_id).expect("Coral User id is a UUID");
        let user = coral_workspace::OrganizationModule::new(db)
            .resolve_user_authority(
                &coral_workspace::UserId::parse(&authorization.user_id).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            user.organization_role(),
            Some(coral_workspace::OrganizationRole::Member)
        );
        assert_eq!(authorization.resource, RESOURCE);
        let verifier = pkce_verifier();
        let requests = server.received_requests().await.expect("requests");
        for token_request in requests
            .iter()
            .filter(|request| request.url.path() == "/token")
        {
            let form = form_urlencoded::parse(&token_request.body)
                .into_owned()
                .collect::<BTreeMap<_, _>>();
            assert_eq!(
                form.get("code_verifier").map(String::as_str),
                Some(verifier.as_str()),
                "the verifier is derived from the sign-in's state"
            );
        }
        let location = success.headers()[header::LOCATION]
            .to_str()
            .expect("location");
        for secret in [
            verifier.as_str(),
            PROVIDER_SECRET,
            PROVIDER_CODE,
            UPSTREAM_SUBJECT,
        ] {
            assert!(!location.contains(secret));
        }
    }

    /// The configured bootstrap owner reaches the User directory the callback
    /// provisions into, so its first sign-in makes it the Organization owner.
    #[tokio::test]
    async fn the_configured_bootstrap_owner_signs_in_as_the_organization_owner() {
        let server = MockServer::start().await;
        mount_provider(&server, 200, 200, &nonce()).await;
        let fixture = database().await;
        let app = http_state(
            &fixture,
            &server.uri(),
            &format!("bootstrap_owner_subject = '{UPSTREAM_SUBJECT}'"),
            &[RESOURCE],
        );

        let response = callback(app, &[("state", OIDC_STATE), ("code", PROVIDER_CODE)]).await;

        let user_id = stored_user_id(&fixture.database(), &response).await;
        let authority = coral_workspace::OrganizationModule::new(fixture.database())
            .resolve_user_authority(&coral_workspace::UserId::parse(&user_id).expect("User ID"))
            .await
            .expect("authority");
        assert_eq!(
            authority.organization_role(),
            Some(coral_workspace::OrganizationRole::Owner)
        );
    }

    #[tokio::test]
    async fn issuer_mismatch_fails_login_without_logging_the_upstream_identity() {
        let server = MockServer::start().await;
        mount_provider(&server, 200, 200, &nonce()).await;
        let fixture = database().await;
        UserDirectory::new(fixture.database())
            .provision_login(VerifiedLogin::oidc(
                BOUND_ISSUER,
                UPSTREAM_SUBJECT,
                None,
                UnixNanos::new(1),
            ))
            .await
            .expect("seed the directory");
        let app = state(&fixture, &server.uri());

        let (response, captured) =
            callback_with_logs(app, &[("state", OIDC_STATE), ("code", PROVIDER_CODE)]).await;

        let values = redirect_query(&response);
        assert!(values.contains(&("error".into(), "access_denied".into())));
        assert!(values.contains(&(
            "error_description".into(),
            ISSUER_MISMATCH_DESCRIPTION.into()
        )));
        assert!(!values.iter().any(|(key, _value)| key == "code"));
        assert_security(&response);

        assert!(
            captured.contains("reconcile"),
            "an operator must be told how to resolve the binding: {captured}"
        );
        for upstream in [BOUND_ISSUER, UPSTREAM_SUBJECT, server.uri().as_str()] {
            assert!(
                !captured.contains(upstream),
                "upstream identity must stay below info level: {captured}"
            );
        }
    }

    #[tokio::test]
    async fn directory_join_conflict_fails_login_without_logging_upstream_identity() {
        let server = MockServer::start().await;
        mount_provider(&server, 200, 200, &nonce()).await;
        let fixture = database().await;
        let db = fixture.database();
        let user_id = {
            let mut tx = db.begin().await.unwrap();
            let user_id = UserDirectory::create_preprovisioned_user_in_transaction(
                &mut tx,
                Some("Dir User"),
                UnixNanos::new(1),
            )
            .await
            .unwrap();
            UserDirectory::set_directory_identifier_in_transaction(
                &mut tx,
                &user_id,
                coral_auth::DirectoryIdentifierKind::UserName,
                &UPSTREAM_SUBJECT.to_ascii_uppercase(),
                UnixNanos::new(1),
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
            user_id
        };
        let mut app = state(&fixture, &server.uri());
        let dir = UserDirectory::new(db.clone()).with_directory_join(
            coral_auth::DirectoryIdentifierKind::UserName,
            Arc::new(|| true),
        );
        app.login_workflow = coral_administration::LoginWorkflow::new(
            db.clone(),
            dir,
            super::super::test_workspace_workflow(&db),
        );
        let rows_before = sign_in_rows(&fixture).await;

        let (response, captured) =
            callback_with_logs(app, &[("state", OIDC_STATE), ("code", PROVIDER_CODE)]).await;

        let values = redirect_query(&response);
        assert!(values.contains(&("error".into(), "access_denied".into())));
        assert!(values.contains(&(
            "error_description".into(),
            DIRECTORY_JOIN_CONFLICT_DESCRIPTION.into()
        )));
        assert!(!values.iter().any(|(key, _value)| key == "code"));
        assert_security(&response);
        assert_eq!(sign_in_rows(&fixture).await, rows_before);
        assert_logged_only_the_code(
            &captured,
            "directory_user_name_case_mismatch",
            &[UPSTREAM_SUBJECT, server.uri().as_str()],
        );
        assert!(
            captured.contains(&format!(" coral.local.user_id={user_id}")),
            "operator log must name the conflicting Coral User ID locally: {captured}"
        );
        assert!(
            captured.contains("reconcile"),
            "an operator must be told how to resolve the Directory mapping: {captured}"
        );
    }

    #[test]
    fn map_provisioning_logs_each_directory_join_conflict_scenario() {
        let uid = UserId::parse("11111111-1111-4111-8111-111111111111").unwrap();
        let cases = [
            (
                DirectoryJoinConflict::UserNameCaseMismatch(uid.clone()),
                "directory_user_name_case_mismatch",
                "directory_user_name",
                true,
            ),
            (
                DirectoryJoinConflict::ExternalIdCaseMismatch(uid.clone()),
                "directory_external_id_case_mismatch",
                "directory_external_id",
                true,
            ),
            (
                DirectoryJoinConflict::AmbiguousExternalId,
                "directory_external_id_ambiguous",
                "multiple Directory-managed users",
                false,
            ),
            (
                DirectoryJoinConflict::ExistingSignInIdentifier(uid.clone()),
                "directory_existing_sign_in_identifier",
                "another sign-in identifier",
                true,
            ),
            (
                DirectoryJoinConflict::ConflictingUpstreamSubject(uid.clone()),
                "directory_conflicting_upstream_subject",
                "different upstream subject",
                true,
            ),
        ];
        for (conflict, expected_code, expected_phrase, expects_user_id) in cases {
            let logs = CapturedLogs::default();
            let _guard = tracing::subscriber::set_default(
                tracing_subscriber::Registry::default().with(logs.clone()),
            );
            assert!(matches!(
                map_provisioning(
                    Ok(LoginProvisioning::DirectoryJoinConflict(conflict)),
                    UnixNanos::new(1)
                ),
                Err(ProvisioningFailure::DirectoryJoinConflict)
            ));
            let captured = logs.captured();
            assert_logged_only_the_code(&captured, expected_code, &[]);
            assert!(captured.contains(expected_phrase), "{captured}");
            assert_eq!(
                captured.contains(&format!(" coral.local.user_id={uid}")),
                expects_user_id,
                "{captured}"
            );
        }
    }

    #[tokio::test]
    async fn logins_that_cannot_be_provisioned_issue_no_code() {
        let server = MockServer::start().await;
        mount_provider(&server, 200, 200, &nonce()).await;
        let unmigrated = unmigrated_database().await;
        let fixture = database().await;
        let mut app = state(&fixture, &server.uri());
        app.login_workflow = super::super::test_state::login_workflow(&unmigrated);

        let (response, captured) =
            callback_with_logs(app, &[("state", OIDC_STATE), ("code", PROVIDER_CODE)]).await;

        let values = redirect_query(&response);
        assert!(values.contains(&("error".into(), "server_error".into())));
        assert!(!values.iter().any(|(key, _value)| key == "code"));
        assert_security(&response);
        // The database's own code tells an outage from a corrupt directory row.
        assert_logged_only_the_code(&captured, "sqlx", &[UPSTREAM_SUBJECT, &server.uri()]);
    }

    /// A corrupt directory row has its own code, a database failure keeps the
    /// database's code whichever module met it, and any other Organization
    /// failure is `organization`.
    #[test]
    fn a_login_that_cannot_be_recorded_is_logged_by_its_kind() {
        for (error, code) in [
            (
                coral_administration::Error::Auth(coral_auth::Error::CorruptData(
                    "row text".into(),
                )),
                "corrupt_data",
            ),
            (
                coral_administration::Error::Auth(coral_auth::Error::Database(
                    coral_db::Error::WriterBusy,
                )),
                "writer_busy",
            ),
            (
                coral_administration::Error::Auth(coral_auth::Error::Organization(
                    coral_db::Error::WriterBusy.into(),
                )),
                "writer_busy",
            ),
            (
                coral_administration::Error::Auth(coral_auth::Error::Organization(
                    coral_workspace::Error::WorkspaceNotFound,
                )),
                "organization",
            ),
            (
                coral_administration::Error::Database(coral_db::Error::WriterBusy),
                "writer_busy",
            ),
            (
                coral_administration::Error::Workspace(coral_db::Error::WriterBusy.into()),
                "writer_busy",
            ),
            (
                coral_administration::Error::Provider(coral_db::Error::WriterBusy.into()),
                "writer_busy",
            ),
        ] {
            assert_eq!(provisioning_error_code(&error), code);
        }
    }

    /// Records events at `info` and above, so a test can prove what a failing
    /// login did *not* put in an operator's logs.
    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<std::sync::Mutex<String>>);

    impl CapturedLogs {
        fn captured(&self) -> String {
            self.0.lock().expect("captured logs").clone()
        }
    }

    impl<S> tracing_subscriber::Layer<S> for CapturedLogs
    where
        S: tracing::Subscriber,
    {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _context: tracing_subscriber::layer::Context<'_, S>,
        ) {
            // `Level` orders by verbosity, so `info` and above compare as `<=`.
            if *event.metadata().level() > tracing::Level::INFO {
                return;
            }
            let mut captured = self.0.lock().expect("captured logs");
            event.record(&mut FieldRecorder(&mut captured));
        }
    }

    struct FieldRecorder<'a>(&'a mut String);

    impl tracing::field::Visit for FieldRecorder<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;
            let _result = write!(self.0, " {field}={value:?}");
        }
    }

    /// Runs the callback and returns its response beside what it logged at
    /// `info` and above.
    async fn callback_with_logs(
        state: AuthorizationServerHttpState,
        pairs: &[(&str, &str)],
    ) -> (Response, String) {
        with_logs(callback(state, pairs)).await
    }

    /// Awaits `response`, and returns it with what the operator's log got
    /// meanwhile.
    async fn with_logs(response: impl Future<Output = Response>) -> (Response, String) {
        let logs = CapturedLogs::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::Registry::default().with(logs.clone()),
        );
        let response = Box::pin(response).await;
        (response, logs.captured())
    }

    /// Asserts that `captured` names the failure as `error_type`, once, and
    /// holds none of `provider_data`.
    fn assert_logged_only_the_code(captured: &str, error_type: &str, provider_data: &[&str]) {
        assert_eq!(
            captured.matches(" error.type=").count(),
            1,
            "a failed sign-in is logged once: {captured}"
        );
        assert!(
            captured.contains(&format!(" error.type={error_type:?}")),
            "the operator's log must name the failure as {error_type}: {captured}"
        );
        for data in provider_data {
            assert!(
                !captured.contains(data),
                "provider data must stay out of the log: {captured}"
            );
        }
    }

    /// Fails the sign-in at the provider, asserts that the log names the
    /// failure as `error_type`, and returns the query of the redirect the
    /// browser gets.
    async fn assert_provider_failure(
        token_status: u16,
        jwks_status: u16,
        nonce: &str,
        error_type: &str,
    ) -> Vec<(String, String)> {
        let server = MockServer::start().await;
        mount_provider(&server, token_status, jwks_status, nonce).await;
        let database = database().await;
        let (response, captured) = callback_with_logs(
            state(&database, &server.uri()),
            &[("state", OIDC_STATE), ("code", PROVIDER_CODE)],
        )
        .await;
        let values = redirect_query(&response);
        assert!(values.contains(&("error".into(), "server_error".into())));
        assert!(!values.iter().any(|(key, _value)| key == "code"));
        assert_security(&response);
        let location = response.headers()[header::LOCATION]
            .to_str()
            .expect("location");
        let verifier = pkce_verifier();
        let secrets = [
            verifier.as_str(),
            PROVIDER_SECRET,
            PROVIDER_CODE,
            "internal-provider-body",
        ];
        for secret in secrets {
            assert!(!location.contains(secret));
        }
        let issuer = server.uri();
        assert_logged_only_the_code(
            &captured,
            error_type,
            &[&secrets[..], &[UPSTREAM_SUBJECT, &issuer, nonce][..]].concat(),
        );
        values
    }

    /// The operator's log tells the failures apart. The browser's redirect
    /// does not: it is the same fixed error for all of them.
    #[tokio::test]
    async fn exchange_jwks_and_nonce_failures_are_equally_sanitized() {
        let exchange = assert_provider_failure(500, 200, &nonce(), "token_exchange").await;
        let jwks = assert_provider_failure(200, 500, &nonce(), "jwks").await;
        let rejected = assert_provider_failure(200, 200, "wrong-nonce", "id_token_nonce").await;
        let fixed_error = [
            ("tenant", "one"),
            ("error", "server_error"),
            ("error_description", "authorization failed"),
            ("state", CLIENT_STATE),
            ("iss", crate::auth::test_config::AUTH_ISSUER),
        ]
        .map(|(key, value)| (key.to_owned(), value.to_owned()));
        for values in [exchange, jwks, rejected] {
            assert_eq!(values, fixed_error);
        }
    }

    #[tokio::test]
    async fn code_storage_failure_exposes_no_client_code() {
        let server = MockServer::start().await;
        mount_provider(&server, 200, 200, &nonce()).await;
        let fixture = database().await;
        let unwritable = unmigrated_database().await;
        let mut state = state(&fixture, &server.uri());
        state.codes = AuthorizationCodes::new(unwritable.database());
        let response = callback(state, &[("state", OIDC_STATE), ("code", PROVIDER_CODE)]).await;
        let values = redirect_query(&response);
        assert!(values.contains(&("error".into(), "server_error".into())));
        assert!(!values.iter().any(|(key, _value)| key == "code"));
        assert_security(&response);
    }

    const ORGANIZATION_RESOURCE: &str = "https://mcp.example.test/mcp";

    /// A sign-in at the Organization MCP Endpoint, by a client with markup in its name.
    fn organization_session() -> SignInSession {
        SignInSession {
            request: ClientRequest {
                resource: ORGANIZATION_RESOURCE.into(),
                refresh_eligible: false,
                ..session().request
            },
            client_name: Some("Claude <b>".into()),
        }
    }

    fn organization_state(database: &TestDatabase, issuer: &str) -> AuthorizationServerHttpState {
        let mut state = state(database, issuer);
        state.workspace_resource_family = Some(Arc::new(
            crate::WorkspaceMcpUrls::new(
                crate::CanonicalOauthUrl::parse("https://mcp.example.test").unwrap(),
            )
            .unwrap(),
        ));
        state
    }

    /// The User the mock provider's identity signs in as, provisioned ahead of
    /// the callback so the test can give them Workspaces.
    async fn signed_in_user(
        database: &Arc<Database>,
        issuer: &str,
    ) -> coral_workspace::AuthenticatedUser {
        let Ok(LoginProvisioning::Provisioned(user_id)) = UserDirectory::new(database.clone())
            .provision_login(VerifiedLogin::oidc(
                issuer,
                UPSTREAM_SUBJECT,
                None,
                UnixNanos::new(coral_test_support::now_unix_nanos()),
            ))
            .await
        else {
            panic!("provision the signed-in User");
        };
        coral_workspace::OrganizationModule::new(database.clone())
            .resolve_user_authority(&user_id)
            .await
            .unwrap()
    }

    async fn create_workspace(
        database: &Arc<Database>,
        user: &coral_workspace::AuthenticatedUser,
        name: &str,
    ) -> coral_workspace::WorkspaceId {
        coral_workspace::WorkspaceModule::new(database.clone())
            .create(
                &coral_workspace::ChangeContext::new(
                    user.clone(),
                    UnixNanos::new(coral_test_support::now_unix_nanos()),
                    coral_workspace::TraceId::current_or_new(),
                ),
                coral_workspace::WorkspaceDisplayName::parse(name).unwrap(),
            )
            .await
            .unwrap()
            .id()
            .clone()
    }

    /// Finishes the provider sign-in of an Organization MCP Endpoint request.
    async fn organization_callback(state: &AuthorizationServerHttpState) -> Response {
        let mut headers = HeaderMap::new();
        headers.append(
            header::COOKIE,
            browser_cookie(state, OIDC_STATE, &organization_session()),
        );
        mode_get(
            State(state.clone()),
            "callback",
            RawQuery(Some(query(&[
                ("state", OIDC_STATE),
                ("code", PROVIDER_CODE),
            ]))),
            headers,
        )
        .await
    }

    /// The page a picker response renders and the approval cookie it binds.
    async fn picker(response: Response) -> (String, String) {
        assert_eq!(response.status(), StatusCode::OK);
        assert!(!response.headers().contains_key(header::LOCATION));
        let cookie = response
            .headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .filter_map(|cookie| cookie.to_str().ok())
            .find(|cookie| cookie.starts_with("__Host-coral_oauth_approval="))
            .and_then(|cookie| cookie.split(';').next())
            .map_or_default(str::to_owned);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (String::from_utf8(body.to_vec()).unwrap(), cookie)
    }

    async fn choose(
        state: &AuthorizationServerHttpState,
        cookie: &str,
        fields: &[(&str, &str)],
    ) -> Response {
        let request = axum::http::Request::builder()
            .method("POST")
            .uri("/oauth/workspace")
            .header(
                header::ORIGIN,
                state.settings.authorization_server().issuer(),
            )
            .header(header::COOKIE, cookie)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(axum::body::Body::from(query(fields)))
            .unwrap();
        super::super::workspace_choice::oauth_workspace_post(State(state.clone()), request).await
    }

    async fn redeem_organization(
        database: &Arc<Database>,
        response: &Response,
    ) -> Option<AuthorizationGrant> {
        let code = redirect_query(response)
            .into_iter()
            .find(|(key, _value)| key == "code")?
            .1;
        let session = organization_session();
        let client = authenticated(database.clone(), &session.request.client_id).await;
        AuthorizationCodes::new(database.clone())
            .redeem(
                &code,
                CodeRedemption {
                    client: &client,
                    redirect_uri: REDIRECT_URI,
                    code_challenge: &session.request.code_challenge,
                    resource: ORGANIZATION_RESOURCE,
                },
                UnixNanos::new(coral_test_support::now_unix_nanos()),
            )
            .await
            .unwrap()
    }

    /// A sign-in at `/mcp` issues no code until its User picks one of their
    /// active Workspaces; the code then carries that choice.
    #[tokio::test]
    async fn an_organization_sign_in_issues_its_code_for_the_workspace_the_user_picks() {
        let server = MockServer::start().await;
        mount_provider(&server, 200, 200, &nonce()).await;
        let fixture = database().await;
        let db = fixture.database();
        let app = organization_state(&fixture, &server.uri());
        let user = signed_in_user(&db, &server.uri()).await;
        let beta = create_workspace(&db, &user, "Beta").await;
        let alpha = create_workspace(&db, &user, "Alpha").await;

        let (page, cookie) = picker(organization_callback(&app).await).await;
        assert!(
            page.contains("Connect <bdi>Claude &lt;b&gt;</bdi> to Coral"),
            "the person approves the client on the page where they pick"
        );
        assert!(
            page.contains("<p class=\"account\"><span>Signed in as <bdi>"),
            "the account is named"
        );
        assert!(page.contains("action=\"/oauth/workspace\""));
        assert!(page.contains("client.example.test:443"), "redirect shown");
        assert!(page.contains("Claude &lt;b&gt;"), "client text is escaped");
        assert!(!page.contains("Claude <b>"));
        assert!(
            page.contains(&format!("value=\"{alpha}\" required>")) && !page.contains(" checked"),
            "nothing is preselected, so the person must pick"
        );
        assert!(
            page.contains("<span class=\"choice-meta\"></span>"),
            "a role that every choice shares is not shown, and neither is an empty provider list"
        );
        assert!(
            page.contains("role=\"radiogroup\" aria-labelledby=\"decision-title\""),
            "the choices are one labelled group"
        );

        let ticket = ticket(&page);
        let chosen = choose(
            &app,
            &cookie,
            &[
                ("ticket", &ticket),
                ("decision", "continue"),
                ("workspace", &beta.to_string()),
            ],
        )
        .await;
        assert!(
            redirect_query(&chosen).contains(&("state".into(), CLIENT_STATE.into())),
            "the client's state comes back"
        );
        let grant = redeem_organization(&db, &chosen).await.expect("code");
        assert_eq!(grant.workspace_id, Some(beta.clone()));
        assert_eq!(grant.resource, ORGANIZATION_RESOURCE);

        let replayed = choose(
            &app,
            &cookie,
            &[
                ("ticket", &ticket),
                ("decision", "continue"),
                ("workspace", &alpha.to_string()),
            ],
        )
        .await;
        assert!(redirect_query(&replayed).contains(&("error".into(), "invalid_request".into())));
        assert_eq!(redeem_organization(&db, &replayed).await, None);
    }

    /// Another Organization member, who owns Workspaces the signed-in User
    /// may or may not belong to.
    async fn stranger(db: &Arc<Database>) -> coral_workspace::AuthenticatedUser {
        let stranger = coral_workspace::AuthenticatedUser::organization_member(
            coral_workspace::UserId::parse("stranger").unwrap(),
            coral_workspace::OrganizationRole::Member,
        );
        coral_workspace::OrganizationModule::new(db.clone())
            .provision_login(&coral_workspace::ChangeContext::new(
                stranger.clone(),
                UnixNanos::new(1),
                coral_workspace::TraceId::current_or_new(),
            ))
            .await
            .unwrap();
        stranger
    }

    /// A role tells the choices apart only when the User holds different
    /// roles; the happy-path test covers a User who owns every choice.
    #[tokio::test]
    async fn roles_show_when_they_tell_the_choices_apart() {
        let server = MockServer::start().await;
        mount_provider(&server, 200, 200, &nonce()).await;
        let fixture = database().await;
        let db = fixture.database();
        let app = organization_state(&fixture, &server.uri());
        let user = signed_in_user(&db, &server.uri()).await;
        create_workspace(&db, &user, "Owned").await;
        let stranger = stranger(&db).await;
        let shared = create_workspace(&db, &stranger, "Shared").await;
        coral_workspace::WorkspaceModule::new(db.clone())
            .set_membership(
                &coral_workspace::ChangeContext::new(
                    stranger,
                    UnixNanos::new(coral_test_support::now_unix_nanos()),
                    coral_workspace::TraceId::current_or_new(),
                ),
                &shared,
                &user,
                coral_workspace::WorkspaceRole::Member,
            )
            .await
            .unwrap();
        let (page, _cookie) = picker(organization_callback(&app).await).await;
        assert!(page.contains("<span class=\"choice-meta\">Member</span>"));
        assert!(page.contains("<span class=\"choice-meta\">Owner</span>"));
    }

    /// The choice is rechecked when it is submitted. A refused choice issues
    /// nothing, so the same page can still finish with an allowed one.
    #[tokio::test]
    async fn a_refused_workspace_choice_issues_no_code() {
        let server = MockServer::start().await;
        mount_provider(&server, 200, 200, &nonce()).await;
        let fixture = database().await;
        let db = fixture.database();
        let app = organization_state(&fixture, &server.uri());
        let user = signed_in_user(&db, &server.uri()).await;
        let kept = create_workspace(&db, &user, "Kept").await;
        let stranger = stranger(&db).await;
        let foreign = create_workspace(&db, &stranger, "Foreign").await;
        let (page, cookie) = picker(organization_callback(&app).await).await;
        let ticket = ticket(&page);

        for (case, decision, workspace) in [
            (
                "a Workspace without a Membership",
                "continue",
                foreign.to_string(),
            ),
            ("not a Workspace ID", "continue", "not-an-id".to_owned()),
            ("Cancel", "cancel", kept.to_string()),
        ] {
            let refused = choose(
                &app,
                &cookie,
                &[
                    ("ticket", &ticket),
                    ("decision", decision),
                    ("workspace", &workspace),
                ],
            )
            .await;
            assert!(
                redirect_query(&refused).contains(&("error".into(), "access_denied".into())),
                "{case}"
            );
            assert_eq!(redeem_organization(&db, &refused).await, None, "{case}");
        }
        let malformed = choose(
            &app,
            &cookie,
            &[("ticket", &ticket), ("decision", "continue")],
        )
        .await;
        assert_eq!(
            malformed.status(),
            StatusCode::BAD_REQUEST,
            "no Workspace named"
        );
        let chosen = choose(
            &app,
            &cookie,
            &[
                ("ticket", &ticket),
                ("decision", "continue"),
                ("workspace", &kept.to_string()),
            ],
        )
        .await;
        assert_eq!(
            redeem_organization(&db, &chosen)
                .await
                .and_then(|grant| grant.workspace_id),
            Some(kept.clone())
        );
    }

    /// With no active Workspace there is nothing to pick, so no code is issued
    /// and the page says how to get one.
    #[tokio::test]
    async fn a_user_without_workspaces_is_told_to_create_one() {
        let server = MockServer::start().await;
        mount_provider(&server, 200, 200, &nonce()).await;
        let fixture = database().await;
        let db = fixture.database();
        let app = organization_state(&fixture, &server.uri());
        let (page, cookie) = picker(organization_callback(&app).await).await;
        assert!(page.contains("No workspace to choose</span></h2>"));
        assert!(
            page.contains("<p class=\"account\"><span>Signed in as <bdi>"),
            "the account is named, since signing in with another may help"
        );
        assert!(!page.contains("name=\"workspace\""));
        assert!(
            page.contains("formnovalidate>Back to <bdi>Claude &lt;b&gt;</bdi></button>"),
            "the person can end the sign-in at the client"
        );
        let back = choose(
            &app,
            &cookie,
            &[("ticket", &ticket(&page)), ("decision", "cancel")],
        )
        .await;
        assert!(
            redirect_query(&back).contains(&("error".into(), "access_denied".into())),
            "the client stops waiting"
        );
        assert_eq!(redeem_organization(&db, &back).await, None);
    }

    /// The state over `database` with `mode` in place of the OIDC sign-in.
    fn mode_state(
        database: &TestDatabase,
        mode: Arc<dyn coral_sign_in::SignInMode>,
    ) -> AuthorizationServerHttpState {
        super::super::test_state::http_state_with_mode(
            database,
            "https://provider.invalid",
            "",
            &[RESOURCE],
            mode,
        )
    }

    /// Runs the mode's answer `raw` from the browser that started the
    /// sign-in `sign_in`, and returns what the operator's log got.
    async fn mode_answer(
        state: AuthorizationServerHttpState,
        sign_in: &str,
        raw: &str,
    ) -> (Response, String) {
        let mut headers = HeaderMap::new();
        headers.append(header::COOKIE, browser_cookie(&state, sign_in, &session()));
        with_logs(mode_get(
            State(state),
            "answer",
            RawQuery(Some(raw.to_owned())),
            headers,
        ))
        .await
    }

    /// Core finishes a sign-in that a mode other than OIDC proves: it finds
    /// the cookie the mode's answer names, and makes the User by the person
    /// the mode returns.
    #[tokio::test]
    async fn a_sign_in_finishes_through_the_configured_mode() {
        let database = database().await;
        // Each cookie is found and cleared with the mode's `SameSite`.
        for (settings, sign_in, person, same_site) in [
            ("", "value-1", "00u1", "SameSite=Lax"),
            ("same_site = 'none'", "value-2", "00u2", "SameSite=None"),
        ] {
            let app = mode_state(&database, super::super::test_state::test_mode(settings));
            let answer = format!("sign_in={sign_in}&person={person}");
            let (response, _logs) = mode_answer(app, sign_in, &answer).await;
            assert!(
                response
                    .headers()
                    .get_all(header::SET_COOKIE)
                    .iter()
                    .any(|cookie| cookie.to_str().is_ok_and(|cookie| {
                        cookie.contains("Max-Age=0;") && cookie.ends_with(same_site)
                    })),
                "{settings}: {response:?}"
            );
            let user_id = stored_user_id(&database.database(), &response).await;
            let again = UserDirectory::new(database.database())
                .provision_login(VerifiedLogin::name_id(
                    person,
                    None,
                    UnixNanos::new(coral_test_support::now_unix_nanos()),
                ))
                .await
                .expect("provision");
            assert_eq!(
                again,
                LoginProvisioning::Provisioned(UserId::parse(&user_id).expect("User ID")),
                "{settings}"
            );
        }
    }

    /// Core sends each refusal of a mode with its OAuth error and a text that
    /// is fixed or in the checked form, and logs one the mode described. A
    /// refusal of the check ends the sign-in. A request that the mode refuses
    /// before it names a sign-in, one that names none in a deployment with no
    /// web interface, and one whose sign-in has no cookie in this browser
    /// each get the mode's refusal directly, and leave the browser's sign-in.
    /// No refusal writes a User, a User Identifier or a code.
    #[tokio::test]
    async fn each_refusal_of_a_mode_gets_its_answer() {
        let database = database().await;
        let epoch = UnixNanos::new(0);
        let form = "sign_in_refused 1970-01-01T00:00:00Z";
        for (refusal, error, description, logged) in [
            (
                coral_sign_in::Refusal::new(coral_sign_in::refusal_code!("sign_in_refused"), epoch),
                "access_denied",
                form,
                Some("sign_in_refused"),
            ),
            (
                coral_sign_in::Refusal::failed(coral_sign_in::refusal_code!("mode_failed")),
                "server_error",
                "authorization failed",
                None,
            ),
        ] {
            let app = mode_state(
                &database,
                Arc::new(super::super::test_state::Refusing(refusal)),
            );
            let before = sign_in_rows(&database).await;
            let (response, logs) = mode_answer(app, "value-1", "value-1").await;
            assert_eq!(sign_in_rows(&database).await, before, "{description}");
            let values = redirect_query(&response);
            assert!(
                values.contains(&("error".into(), error.into())),
                "{values:?}"
            );
            assert!(
                values.contains(&("error_description".into(), description.into())),
                "{values:?}"
            );
            assert!(clears_sign_in_cookie(&response));
            match logged {
                Some(code) => assert_logged_only_the_code(&logs, code, &["value-1"]),
                None => assert!(!logs.contains(" error.type="), "{logs}"),
            }
            assert!(!values.iter().any(|(key, _)| key == "code"), "{values:?}");
        }

        let mut app = mode_state(&database, super::super::test_state::test_mode(""));
        app.clock = Arc::new(ManualClock::starting_at(epoch));
        for (raw, error, description, logged) in [
            (
                "sign_in=value-1&sign_in=value-2",
                "access_denied",
                "test_malformed 1970-01-01T00:00:00Z",
                Some("test_malformed"),
            ),
            (
                "person=00u1",
                "access_denied",
                "test_not_requested 1970-01-01T00:00:00Z",
                Some("test_not_requested"),
            ),
            (
                "sign_in=value-2&person=00u1",
                "access_denied",
                "test_no_sign_in 1970-01-01T00:00:00Z",
                Some("test_no_sign_in"),
            ),
        ] {
            let before = sign_in_rows(&database).await;
            let (response, logs) = mode_answer(app.clone(), "value-1", raw).await;
            assert_eq!(sign_in_rows(&database).await, before, "{raw}");
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{raw}");
            assert!(!response.headers().contains_key(header::LOCATION), "{raw}");
            assert!(!clears_sign_in_cookie(&response), "{raw}");
            let body: Value = serde_json::from_slice(
                &to_bytes(response.into_body(), usize::MAX)
                    .await
                    .expect("body"),
            )
            .expect("JSON error");
            assert_eq!(
                (
                    body.get("error").and_then(Value::as_str),
                    body.get("error_description").and_then(Value::as_str)
                ),
                (Some(error), Some(description)),
                "{raw}"
            );
            match logged {
                Some(code) => assert_logged_only_the_code(&logs, code, &["value-1"]),
                None => assert!(!logs.contains(" error.type="), "{raw}: {logs}"),
            }
        }
    }

    /// The first Owner is the person the mode's settings name: they sign in
    /// as the Organization's Owner, and another person does not.
    #[tokio::test]
    async fn the_first_owner_comes_from_the_mode() {
        let database = database().await;
        let app = mode_state(
            &database,
            super::super::test_state::test_mode("first_owner = 'owner-1'"),
        );
        for (sign_in, person, owner) in
            [("value-1", "member-1", false), ("value-2", "owner-1", true)]
        {
            let (response, _logs) = mode_answer(
                app.clone(),
                sign_in,
                &format!("sign_in={sign_in}&person={person}"),
            )
            .await;
            let user_id = stored_user_id(&database.database(), &response).await;
            let authority = coral_workspace::OrganizationModule::new(database.database())
                .resolve_user_authority(&UserId::parse(&user_id).expect("User ID"))
                .await
                .expect("authority");
            assert_eq!(
                authority.organization_role() == Some(coral_workspace::OrganizationRole::Owner),
                owner,
                "{person}"
            );
        }
    }

    /// The test mode's answer for `sign_in`, padded with a form field to
    /// exactly `len` bytes.
    fn posted_answer(sign_in: &str, len: usize) -> String {
        let answer = format!("sign_in={sign_in}&person=00u1&pad=");
        let pad = len.checked_sub(answer.len()).expect("room for the answer");
        format!("{answer}{}", "x".repeat(pad))
    }

    /// POSTs `body` to `path` chunked, so no `Content-Length` announces
    /// its size, and returns the whole response as text.
    async fn post_chunked(
        server: &super::super::RunningCoralAuthorizationServer,
        path: &str,
        cookie: &HeaderValue,
        body: &str,
    ) -> String {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let mut stream = tokio::net::TcpStream::connect(server.local_addr())
            .await
            .expect("connect");
        let request = format!(
            "POST {path} HTTP/1.1\r\nhost: {}\r\ncookie: {}\r\n\
             content-type: application/x-www-form-urlencoded\r\n\
             transfer-encoding: chunked\r\nconnection: close\r\n\r\n\
             {:x}\r\n{body}\r\n0\r\n\r\n",
            server.local_addr(),
            cookie.to_str().expect("ASCII"),
            body.len()
        );
        stream.write_all(request.as_bytes()).await.expect("request");
        let mut response = String::new();
        // A guard, not a wait: the server closes the connection at once.
        tokio::time::timeout(
            Duration::from_secs(10),
            stream.read_to_string(&mut response),
        )
        .await
        .expect("the server answers")
        .expect("response");
        response
    }

    /// The test mode's POST is read up to its limit. A longer body, with or
    /// without its length announced, gets core's answer before any cookie
    /// is found: the sign-in stays, so the answer of exactly the limit then
    /// finishes it.
    #[tokio::test]
    async fn a_modes_post_is_read_up_to_its_limit() {
        let database = database().await;
        let state = super::super::test_state::test_mode_state(&database, "", "", &[RESOURCE]);
        let cookie = browser_cookie(&state, "value-1", &session());
        let server = super::super::test_state::serve(state).await;
        let url = format!("{}/auth/test/answer", server.endpoint_uri());
        let browser = super::super::test_state::browser();
        let post = |body: String| {
            browser
                .post(&url)
                .header(header::COOKIE, cookie.clone())
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(body)
                .send()
        };
        let limit = coral_sign_in::testing::BODY_LIMIT;

        let over = post(posted_answer("value-1", limit + 1))
            .await
            .expect("post");
        assert_eq!(over.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert!(!over.headers().contains_key(header::SET_COOKIE));
        let body: Value = over.json().await.expect("JSON error");
        assert_eq!(
            (
                body.get("error").and_then(Value::as_str),
                body.get("error_description").and_then(Value::as_str)
            ),
            (Some("invalid_request"), Some("request body is too large"))
        );
        // Core's answer, not axum's own plain-text one.
        let chunked = post_chunked(
            &server,
            "/auth/test/answer",
            &cookie,
            &posted_answer("value-1", limit + 1),
        )
        .await;
        assert!(
            chunked.starts_with("HTTP/1.1 413 Payload Too Large\r\n")
                && chunked.contains("content-type: application/json\r\n")
                && chunked.contains(r#""error_description":"request body is too large""#),
            "{chunked}"
        );

        let at_limit = post(posted_answer("value-1", limit)).await.expect("post");
        assert_eq!(at_limit.status(), StatusCode::FOUND);
        let location = Url::parse(
            at_limit.headers()[header::LOCATION]
                .to_str()
                .expect("location"),
        )
        .expect("client redirect");
        assert!(
            location.query_pairs().any(|(key, _)| key == "code"),
            "{location}"
        );
        server.shutdown().await.expect("shutdown");
    }

    /// A deployment serves the URLs of its own sign-in mode, each with its
    /// methods, and no other mode's.
    #[tokio::test]
    async fn each_deployment_serves_only_its_modes_urls() {
        let database = database().await;
        let test_mode = super::super::test_state::test_mode_state(&database, "", "", &[RESOURCE]);
        let oidc = http_state(&database, "https://provider.invalid", "", &[RESOURCE]);
        for (state, served, unserved) in [
            (test_mode, "/auth/test/answer", "/auth/oidc/callback"),
            (oidc, "/auth/oidc/callback", "/auth/test/answer"),
        ] {
            let server = super::super::test_state::serve(state).await;
            let at = |path: &str| format!("{}{path}", server.endpoint_uri());
            let browser = super::super::test_state::browser();
            // The mode refuses an answer that names no sign-in, but the URL
            // is served.
            let get = browser.get(at(served)).send().await.expect("GET");
            assert_eq!(get.status(), StatusCode::BAD_REQUEST, "{served}");
            let put = browser.put(at(served)).send().await.expect("PUT");
            assert_eq!(put.status(), StatusCode::METHOD_NOT_ALLOWED, "{served}");
            for method in [reqwest::Method::GET, reqwest::Method::POST] {
                let response = browser
                    .request(method.clone(), at(unserved))
                    .send()
                    .await
                    .expect("request");
                assert_eq!(
                    response.status(),
                    StatusCode::NOT_FOUND,
                    "{method} {unserved}"
                );
            }
            server.shutdown().await.expect("shutdown");
        }
    }

    /// A request that names no sign-in, by GET or POST, sends the browser
    /// to the web interface's page that begins one, whatever its scheme. It
    /// carries nothing from the request, logs nothing, and leaves the
    /// browser's sign-in. The mode's other direct answers do not change.
    #[tokio::test]
    async fn a_request_that_names_no_sign_in_goes_to_the_web_interface() {
        let database = database().await;
        for web in ["https://reef.example.test", "http://localhost:5173"] {
            let state = super::super::test_state::test_mode_state(
                &database,
                "",
                &format!("[listeners.web]\npublic_url = '{web}'\n"),
                &[RESOURCE],
            );
            let mut headers = HeaderMap::new();
            headers.append(
                header::COOKIE,
                browser_cookie(&state, "value-1", &session()),
            );
            let unasked = "person=00u1&returnTo=%2Fsettings";
            for (method, response) in [
                (
                    "GET",
                    with_logs(mode_get(
                        State(state.clone()),
                        "answer",
                        RawQuery(Some(unasked.to_owned())),
                        headers.clone(),
                    ))
                    .await,
                ),
                (
                    "POST",
                    with_logs(mode_post(
                        State(state.clone()),
                        "answer",
                        RawQuery(None),
                        headers.clone(),
                        Ok(Bytes::from(unasked)),
                    ))
                    .await,
                ),
            ] {
                let (response, logs) = response;
                assert_eq!(response.status(), StatusCode::SEE_OTHER, "{web} {method}");
                assert_eq!(
                    response.headers()[header::LOCATION],
                    format!("{web}/login?fresh=1"),
                    "{web} {method}"
                );
                assert_security(&response);
                assert!(
                    !response.headers().contains_key(header::SET_COOKIE),
                    "{web} {method}"
                );
                assert!(logs.is_empty(), "{web} {method}: {logs}");
            }
            for (raw, code) in [
                ("sign_in=value-1&sign_in=value-2", "test_malformed "),
                ("sign_in=value-2&person=00u1", "test_no_sign_in "),
            ] {
                let (response, _logs) = mode_answer(state.clone(), "value-1", raw).await;
                assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{web} {raw}");
                let description = sent_description(response).await.unwrap_or_default();
                assert!(description.starts_with(code), "{web} {raw}: {description}");
            }
        }
    }

    /// How the browser holds the sign-in's cookie.
    #[derive(Clone, Copy, Debug)]
    enum Held {
        /// As the begin set it.
        Sealed,
        /// Past its five minutes.
        Expired,
        /// Under its name, with no sealed sign-in.
        Unsealed,
    }

    /// Once core finds the sign-in's cookie, every answer clears it: a
    /// refusal of the check, and a cookie that does not open because it
    /// expired or holds no sealed sign-in. None of them issues a code or
    /// writes a User or a User Identifier.
    #[tokio::test]
    async fn once_found_the_sign_in_cookie_is_cleared_with_every_answer() {
        let database = database().await;
        for (settings, sign_in, held, status, description) in [
            (
                "refuse = true",
                "value-1",
                Held::Sealed,
                StatusCode::FOUND,
                "test_refused 1970-01-01T00:00:00Z",
            ),
            (
                "",
                "value-2",
                Held::Expired,
                StatusCode::BAD_REQUEST,
                "test_no_sign_in 1970-01-01T00:05:01Z",
            ),
            (
                "",
                "value-3",
                Held::Unsealed,
                StatusCode::BAD_REQUEST,
                "test_no_sign_in 1970-01-01T00:00:00Z",
            ),
        ] {
            let clock = Arc::new(ManualClock::starting_at(UnixNanos::new(0)));
            let mut app = mode_state(&database, super::super::test_state::test_mode(settings));
            app.clock = clock.clone();
            let name = sign_in_cookie::name(sign_in, 0, app.sign_in_cookie_attributes());
            let cookie = match held {
                Held::Sealed | Held::Expired => browser_cookie(&app, sign_in, &session()),
                Held::Unsealed => {
                    HeaderValue::from_str(&format!("{name}=unsealed")).expect("cookie")
                }
            };
            if matches!(held, Held::Expired) {
                clock.advance(Duration::from_secs(sign_in_cookie::MAX_AGE_SECONDS + 1));
            }
            let mut headers = HeaderMap::new();
            headers.append(header::COOKIE, cookie);
            let answer = format!("sign_in={sign_in}&person=00u1");
            let before = sign_in_rows(&database).await;
            let response = mode_get(
                State(app),
                "answer",
                RawQuery(Some(answer.clone())),
                headers,
            )
            .await;
            assert_eq!(sign_in_rows(&database).await, before, "{held:?}");
            assert_eq!(response.status(), status, "{held:?}");
            assert!(
                response
                    .headers()
                    .get_all(header::SET_COOKIE)
                    .iter()
                    .any(|value| value.as_bytes().starts_with(format!("{name}=;").as_bytes())),
                "{held:?}: the cookie is cleared"
            );
            assert_eq!(
                sent_description(response).await.as_deref(),
                Some(description),
                "{held:?}"
            );

            // No answer issued a code: the same sign-in, begun again in this
            // browser, still issues its one code.
            let mut again = mode_state(&database, super::super::test_state::test_mode(""));
            again.clock = clock.clone();
            let (response, _logs) = mode_answer(again, sign_in, &answer).await;
            assert!(
                redirect_query(&response)
                    .iter()
                    .any(|(key, _)| key == "code"),
                "{held:?}: {response:?}"
            );
        }
    }

    async fn seed_invited_member(
        db: &Arc<coral_db::Database>,
        email: &str,
        epoch: UnixNanos,
    ) -> coral_workspace::OrganizationMembership {
        let owner = coral_test_support::provision_user(
            db.clone(),
            "owner-sub",
            coral_workspace::OrganizationRole::Owner,
        )
        .await;
        let invited = UserDirectory::new(db.clone())
            .create_from_email(
                &coral_test_support::change(owner.clone(), epoch.get(), '1'),
                &coral_workspace::RequestId::generate(),
                email,
                coral_workspace::EmailAdmission::On,
            )
            .await
            .unwrap()
            .membership;
        let workspaces = coral_workspace::WorkspaceModule::new(db.clone());
        let workspace = workspaces
            .create(
                &coral_test_support::change(owner.clone(), epoch.get(), '2'),
                coral_workspace::WorkspaceDisplayName::parse("General").unwrap(),
            )
            .await
            .unwrap();
        workspaces
            .grant_membership_by_email(
                &coral_test_support::change(owner, epoch.get(), '3'),
                &coral_workspace::RequestId::generate(),
                workspace.id(),
                email,
                coral_workspace::WorkspaceRole::Member,
            )
            .await
            .unwrap();
        invited
    }

    fn claims_with_email(
        epoch: UnixNanos,
        email: &str,
        verified_claim: Option<serde_json::Value>,
    ) -> serde_json::Value {
        let mut claims = id_token_claims_at(epoch);
        claims
            .as_object_mut()
            .expect("claims")
            .remove("email_verified");
        set_claim(&mut claims, "email", json!(email));
        if let Some(claim) = verified_claim {
            set_claim(&mut claims, "email_verified", claim);
        }
        claims
    }

    #[tokio::test]
    async fn invited_admission_refuses_uninvited_first_sign_in_with_not_invited_code_and_admits_invited_email()
     {
        let server = MockServer::start().await;
        let epoch = UnixNanos::new(1_700_000_000 * 1_000_000_000);
        let clock = Arc::new(ManualClock::starting_at(epoch));

        for (extra_provider, refused_cases, accepted_verified) in [
            (
                "admission = 'invited'\nbootstrap_owner_subject = 'owner-sub'\n",
                [
                    (
                        "uninvited verified email",
                        "stranger@example.test",
                        Some(json!(true)),
                    ),
                    (
                        "default trust_emails off, absent claim",
                        "ADA@example.test",
                        None,
                    ),
                ],
                Some(json!(true)),
            ),
            (
                "admission = 'invited'\nbootstrap_owner_subject = 'owner-sub'\ntrust_emails = true\n",
                [
                    (
                        "trust_emails on, explicit false",
                        "ADA@example.test",
                        Some(json!(false)),
                    ),
                    (
                        "trust_emails on, non-boolean string false",
                        "ADA@example.test",
                        Some(json!("false")),
                    ),
                ],
                None,
            ),
        ] {
            let fixture = database().await;
            let mut app = http_state(&fixture, &server.uri(), extra_provider, &[RESOURCE]);
            app.clock = clock.clone();
            let db = fixture.database();
            let invited = seed_invited_member(&db, "ada@example.test", epoch).await;

            for (label, email, verified_claim) in refused_cases {
                server.reset().await;
                let claims = claims_with_email(epoch, email, verified_claim);
                mount_provider_with(&server, 200, 200, &nonce(), claims).await;
                let before = sign_in_rows(&fixture).await;
                let (refused_resp, logs) = callback_with_logs(
                    app.clone(),
                    &[("state", OIDC_STATE), ("code", PROVIDER_CODE)],
                )
                .await;
                assert_eq!(sign_in_rows(&fixture).await, before, "{label}");
                let refused_query = redirect_query(&refused_resp);
                assert!(
                    refused_query.contains(&("error".into(), "access_denied".into())),
                    "{label}"
                );
                assert!(
                    refused_query.contains(&(
                        "error_description".into(),
                        "not_invited 2023-11-14T22:13:20Z".into(),
                    )),
                    "{label}"
                );
                assert_logged_only_the_code(&logs, "not_invited", &[email]);
            }

            server.reset().await;
            let invited_claims = claims_with_email(epoch, "ADA@example.test", accepted_verified);
            mount_provider_with(&server, 200, 200, &nonce(), invited_claims).await;
            let accepted = callback(app, &[("state", OIDC_STATE), ("code", PROVIDER_CODE)]).await;
            let code = redirect_query(&accepted)
                .into_iter()
                .find(|(key, _)| key == "code")
                .expect("authorization code")
                .1;
            let redeemed_user_id = redeem_at(&db, &code, epoch)
                .await
                .expect("authorization")
                .user_id;
            assert_eq!(redeemed_user_id, invited.user_id().as_str());
        }
    }

    /// Asserts that a mode's rendered HTML page carries every security header
    /// of the approval page and does not clear the sign-in cookie.
    fn assert_mode_page_headers(response: &reqwest::Response, case: &str) {
        assert_eq!(response.status(), StatusCode::OK, "{case}");
        assert!(!response.headers().contains_key(header::LOCATION), "{case}");
        assert!(
            !response.headers().contains_key(header::SET_COOKIE),
            "{case}: a page keeps the sign-in cookie open"
        );
        super::super::test_state::assert_approval_page_headers(response.headers(), case);
    }

    /// Asserts that `response` is a direct `test_no_sign_in` refusal that sets
    /// no cookie and redirects nowhere.
    async fn assert_refused_without_cookie(response: reqwest::Response, case: &str) {
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{case}");
        assert!(!response.headers().contains_key(header::LOCATION), "{case}");
        assert!(
            !response.headers().contains_key(header::SET_COOKIE),
            "{case}"
        );
        let body: Value = response.json().await.expect("JSON refusal");
        assert_eq!(
            body.get("error").and_then(Value::as_str),
            Some("access_denied"),
            "{case}"
        );
        assert!(
            body.get("error_description")
                .and_then(Value::as_str)
                .is_some_and(|text| text.starts_with("test_no_sign_in ")),
            "{case}: {body}"
        );
    }

    /// A sign-in mode's GET URL can answer with an HTML page naming the
    /// client, served with the approval page's security headers while keeping
    /// the sign-in and its cookie open. Without the cookie it is refused.
    #[tokio::test]
    async fn a_modes_get_page_names_the_client_with_approval_headers_and_needs_the_cookie() {
        const WEB: &str = "https://reef.example.test";
        let database = database().await;
        let state = super::super::test_state::test_mode_state(
            &database,
            "",
            &format!("[listeners.web]\npublic_url = '{WEB}'\n"),
            &[RESOURCE, WEB],
        );
        let oauth_cookie = browser_cookie(
            &state,
            "value-1",
            &SignInSession {
                client_name: Some("Claude <script>".into()),
                ..session()
            },
        );
        let web_cookie = browser_cookie(
            &state,
            "value-2",
            &SignInSession {
                request: ClientRequest {
                    client_id: format!("{WEB}/.well-known/oauth-client"),
                    redirect_uri: format!("{WEB}/auth/callback"),
                    client_state: Some("web-state".into()),
                    code_challenge: "client-code-challenge".into(),
                    resource: WEB.into(),
                    refresh_eligible: true,
                },
                client_name: None,
            },
        );
        let server = super::super::test_state::serve(state).await;
        let endpoint = server.endpoint_uri().to_owned();
        let browser = super::super::test_state::browser();
        let before = sign_in_rows(&database).await;

        for (case, sign_in, cookie, expected, forbidden) in [
            (
                "GET page (OAuth client)",
                "value-1",
                oauth_cookie,
                "Claude &lt;script&gt;",
                "<script>",
            ),
            (
                "GET page (web)",
                "value-2",
                web_cookie,
                "Sign in to Coral",
                "Client:",
            ),
        ] {
            let page = browser
                .get(format!("{endpoint}/auth/test/page?sign_in={sign_in}"))
                .header(header::COOKIE, cookie)
                .send()
                .await
                .expect(case);
            assert_mode_page_headers(&page, case);
            let html = page.text().await.expect("page HTML");
            assert!(html.contains(expected), "{case}: {html}");
            assert!(!html.contains(forbidden), "{case}: {html}");
            assert!(
                html.contains(&format!("value=\"{sign_in}\"")),
                "{case}: {html}"
            );
            assert_eq!(sign_in_rows(&database).await, before, "{case}");
        }

        assert_refused_without_cookie(
            browser
                .get(format!("{endpoint}/auth/test/page?sign_in=value-1"))
                .send()
                .await
                .expect("GET page without cookie"),
            "GET page without cookie",
        )
        .await;
        assert_eq!(sign_in_rows(&database).await, before);
        server.shutdown().await.expect("shutdown");
    }

    /// A check that answers with a page keeps the sign-in and its cookie open
    /// so a later check completes the sign-in; a POST without the sign-in's
    /// cookie is refused as today.
    #[tokio::test]
    async fn a_check_that_shows_a_page_keeps_the_sign_in_open_for_a_later_check() {
        let database = database().await;
        let clock = Arc::new(ManualClock::starting_now());
        let mut state = super::super::test_state::test_mode_state(&database, "", "", &[RESOURCE]);
        state.clock = clock.clone();
        let cookie = browser_cookie(
            &state,
            "value-1",
            &SignInSession {
                client_name: Some("Claude <script>".into()),
                ..session()
            },
        );
        let server = super::super::test_state::serve(state).await;
        let answer_url = format!("{}/auth/test/answer", server.endpoint_uri());
        let browser = super::super::test_state::browser();
        let before = sign_in_rows(&database).await;

        let retry = browser
            .post(&answer_url)
            .header(header::COOKIE, cookie.clone())
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body("sign_in=value-1&retry=Wrong+password")
            .send()
            .await
            .expect("POST retry");
        assert_mode_page_headers(&retry, "POST retry page");
        let retry_html = retry.text().await.expect("retry HTML");
        assert!(retry_html.contains("Claude &lt;script&gt;"), "{retry_html}");
        assert!(retry_html.contains("Wrong password"), "{retry_html}");
        assert_eq!(sign_in_rows(&database).await, before);

        assert_refused_without_cookie(
            browser
                .post(&answer_url)
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body("sign_in=value-1&person=00u1")
                .send()
                .await
                .expect("POST without cookie"),
            "POST without cookie",
        )
        .await;
        assert_eq!(sign_in_rows(&database).await, before);

        let completed = browser
            .post(&answer_url)
            .header(header::COOKIE, cookie)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body("sign_in=value-1&person=00u1")
            .send()
            .await
            .expect("POST complete");
        assert_eq!(completed.status(), StatusCode::FOUND);
        assert!(
            completed
                .headers()
                .get_all(header::SET_COOKIE)
                .iter()
                .any(|c| c.to_str().is_ok_and(|value| value.contains("Max-Age=0"))),
            "completing the sign-in clears the cookie"
        );
        let code = Url::parse(
            completed.headers()[header::LOCATION]
                .to_str()
                .expect("location"),
        )
        .expect("redirect URL")
        .query_pairs()
        .find(|(key, _)| key == "code")
        .expect("authorization code")
        .1
        .into_owned();
        assert!(
            redeem_at(&database.database(), &code, clock.now())
                .await
                .is_some(),
            "the completed sign-in issued a redeemable code"
        );
        server.shutdown().await.expect("shutdown");
    }

    async fn users_last_logins(database: &TestDatabase) -> Vec<(String, UnixNanos)> {
        let db = database.database();
        let mut snap = db.begin_read_snapshot().await.expect("snapshot");
        let rows = snap
            .fetch_all_sql(
                "SELECT user_id, last_login_at_unix_nanos FROM users ORDER BY user_id",
                sea_query::Values(Vec::new()),
            )
            .await
            .expect("users last logins");
        snap.rollback().await.expect("rollback");
        rows
    }

    async fn arrange_coral_user_members(db: &Arc<Database>) -> (UserId, UserId, UserId) {
        let directory = UserDirectory::new(db.clone());
        let workspaces = coral_workspace::WorkspaceModule::new(db.clone());
        let lifecycle = coral_administration::AccessLifecycleModule::new(db.clone(), workspaces);
        let owner = coral_test_support::provision_user(
            db.clone(),
            "owner-sub",
            coral_workspace::OrganizationRole::Owner,
        )
        .await;
        let invite = async |ch: char, email: &str| {
            directory
                .create_from_email(
                    &coral_test_support::change(owner.clone(), 10, ch),
                    &coral_workspace::RequestId::generate(),
                    email,
                    coral_workspace::EmailAdmission::On,
                )
                .await
                .unwrap()
                .membership
        };
        let known = invite('1', "ada@example.test").await;
        let disabled = invite('2', "disabled@example.test").await;
        coral_test_support::set_upstream_disabled(db, disabled.user_id(), true).await;
        let removed = invite('4', "removed@example.test").await;
        lifecycle
            .remove_organization_member(
                &coral_test_support::change(owner.clone(), 12, '5'),
                removed.user_id(),
                &coral_workspace::IfMatch::version(removed.version()),
                None,
            )
            .await
            .unwrap();
        (
            known.user_id().clone(),
            disabled.user_id().clone(),
            removed.user_id().clone(),
        )
    }

    /// A sign-in mode can prove a User by Coral's own User ID: a known enabled
    /// Member signs in and records the sign-in without creating a User or User
    /// Identifier, while a disabled Member, a removed Member, or a User ID
    /// naming no current Member is refused with `access is disabled` and writes
    /// nothing.
    #[tokio::test]
    async fn a_mode_signs_in_a_coral_user_and_refuses_disabled_removed_or_unknown_ones() {
        let fixture = database().await;
        let db = fixture.database();
        let epoch = UnixNanos::new(1_700_000_000 * 1_000_000_000);
        let clock = Arc::new(ManualClock::starting_at(epoch));
        let (known, disabled, removed) = arrange_coral_user_members(&db).await;

        let mut app = mode_state(&fixture, super::super::test_state::test_mode(""));
        app.clock = clock.clone();

        let before_known = sign_in_rows(&fixture).await;
        let (ok_response, ok_logs) = mode_answer(
            app.clone(),
            "value-known",
            &format!("sign_in=value-known&user_id={known}"),
        )
        .await;
        assert!(ok_logs.is_empty(), "{ok_logs}");
        assert!(clears_sign_in_cookie(&ok_response));
        let [
            users_before,
            ids_before,
            ("oauth_authorization_codes", codes_before),
        ] = before_known.as_slice()
        else {
            panic!("sign_in_rows counts three tables");
        };
        assert_eq!(
            sign_in_rows(&fixture).await,
            [
                *users_before,
                *ids_before,
                ("oauth_authorization_codes", codes_before + 1),
            ]
        );
        assert!(
            users_last_logins(&fixture)
                .await
                .contains(&(known.as_str().to_owned(), epoch))
        );
        let code = redirect_query(&ok_response)
            .into_iter()
            .find(|(key, _)| key == "code")
            .expect("authorization code")
            .1;
        let grant = redeem_at(&db, &code, epoch).await.expect("redeemed grant");
        assert_eq!(grant.user_id, known.as_str());

        clock.advance(Duration::from_secs(10));
        let expected_refusal = [
            ("tenant", "one"),
            ("error", "access_denied"),
            ("error_description", "access is disabled"),
            ("state", CLIENT_STATE),
            ("iss", crate::auth::test_config::AUTH_ISSUER),
        ]
        .map(|(key, value)| (key.to_owned(), value.to_owned()));
        let rows_before = sign_in_rows(&fixture).await;
        let logins_before = users_last_logins(&fixture).await;
        for (case, sign_in, target) in [
            ("disabled member", "value-disabled", disabled.as_str()),
            ("removed member", "value-removed", removed.as_str()),
            (
                "unknown User ID",
                "value-unknown",
                "00000000-0000-0000-0000-000000000099",
            ),
        ] {
            let (refused, logs) = mode_answer(
                app.clone(),
                sign_in,
                &format!("sign_in={sign_in}&user_id={target}"),
            )
            .await;
            assert!(logs.is_empty(), "{case}: {logs}");
            assert!(clears_sign_in_cookie(&refused), "{case}");
            assert_eq!(redirect_query(&refused), expected_refusal, "{case}");
            assert_eq!(sign_in_rows(&fixture).await, rows_before, "{case}");
            assert_eq!(users_last_logins(&fixture).await, logins_before, "{case}");
        }
    }
}

//! The page that joins an existing Built-in Sign-in User to their first
//! identity-provider sign-in (#3624, ADR 0045).

use std::borrow::Cow;
use std::time::Duration;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, header};
use axum::response::Response;
use coral_auth::SignInCredentialJoin;
use coral_auth::sign_in_credentials::{SignInCheck, SignInCredentialError};
use coral_db::UnixNanos;
use coral_telemetry::safe;
use url::form_urlencoded;
use zeroize::Zeroizing;

use super::super::sealed_handshake::PendingPasswordJoin;
use super::AuthorizationServerHttpState;
use super::approval_page::{self, BrowserBinding};
use super::callback;
use super::response::{TrustedRedirect, direct_error};

/// Where the password-join form posts the person's decision.
pub(super) const PASSWORD_JOIN_PATH: &str = "/oauth/join";
const JOIN_PAGE: &str = include_str!("password_join_page/join.html");

/// Offers the password-join page after an identity-provider sign-in finds no
/// User while some current member still holds a Sign-in Credential and no User
/// Identifier. No User or code is written here.
pub(super) fn offer(
    state: &AuthorizationServerHttpState,
    headers: &HeaderMap,
    trusted: &TrustedRedirect<'_>,
    pending: &PendingPasswordJoin,
    now: UnixNanos,
) -> Response {
    let initial_email = pending.person.email().unwrap_or_default();
    let Ok(browser_binding) =
        approval_page::browser_binding_for_page(headers, state.secure_cookies())
    else {
        return trusted.error("server_error", "authorization failed");
    };
    render_page(
        state,
        &browser_binding,
        pending,
        initial_email,
        PageNotice::None,
        now,
    )
    .unwrap_or_else(|| trusted.error("server_error", "authorization failed"))
}

struct JoinContext<'a> {
    state: &'a AuthorizationServerHttpState,
    headers: &'a HeaderMap,
    trusted: &'a TrustedRedirect<'a>,
    now: UnixNanos,
}

pub(super) async fn oauth_join_post(
    State(state): State<AuthorizationServerHttpState>,
    request: Request,
) -> Response {
    let headers = request.headers().clone();
    let Ok(submission) =
        parse_join_submission(request, state.issuer(), state.secure_cookies()).await
    else {
        return join_error();
    };
    // Read the clock once for the ticket expiry check, wait check, login, and code.
    let now = state.clock.now();
    let Some(pending) = PendingPasswordJoin::open(
        state.settings.handshake_keys(),
        submission.browser_binding.as_bytes(),
        submission.ticket.as_bytes(),
        now.whole_seconds(),
    ) else {
        return join_error();
    };
    let Some(trusted) = state.sealed_redirect(&pending.session.request) else {
        return direct_error("server_error", "authorization failed");
    };
    let ctx = JoinContext {
        state: &state,
        headers: &headers,
        trusted: &trusted,
        now,
    };
    match submission.decision {
        JoinDecision::Link { email, password } => {
            link_existing_user(
                &ctx,
                &submission.browser_binding,
                pending,
                &email,
                &password,
            )
            .await
        }
        JoinDecision::NewUser => provision_and_finish(&ctx, pending).await,
    }
}

async fn link_existing_user(
    ctx: &JoinContext<'_>,
    browser_binding: &BrowserBinding,
    pending: PendingPasswordJoin,
    email: &str,
    password: &str,
) -> Response {
    let verified_user = match ctx
        .state
        .user_directory
        .check_sign_in(email, password, ctx.now)
        .await
    {
        Ok(SignInCheck::Matched(user_id)) => user_id,
        Ok(SignInCheck::Invalid) => {
            return render_page(
                ctx.state,
                browser_binding,
                &pending,
                email,
                PageNotice::InvalidCredentials,
                ctx.now,
            )
            .unwrap_or_else(|| ctx.trusted.error("server_error", "authorization failed"));
        }
        Ok(SignInCheck::Wait(remaining)) => {
            return render_page(
                ctx.state,
                browser_binding,
                &pending,
                email,
                PageNotice::Wait(remaining),
                ctx.now,
            )
            .unwrap_or_else(|| ctx.trusted.error("server_error", "authorization failed"));
        }
        Err(error) => {
            tracing::warn!(
                error.type = safe::kind(sign_in_credential_error_code(&error)),
                "Sign-in could not check the Sign-in Credential for User join"
            );
            return ctx.trusted.error("server_error", "authorization failed");
        }
    };
    let login = callback::verified_login(&pending.person, ctx.now);
    match ctx
        .state
        .login_workflow
        .join_with_sign_in_credential(login, &verified_user, email)
        .await
    {
        Ok(SignInCredentialJoin::Joined(user_id)) => {
            finish_pending_join(ctx, pending, user_id).await
        }
        Ok(SignInCredentialJoin::Disabled) => {
            ctx.trusted.error("access_denied", "access is disabled")
        }
        Ok(SignInCredentialJoin::UserNotEligible) => render_page(
            ctx.state,
            browser_binding,
            &pending,
            email,
            PageNotice::InvalidCredentials,
            ctx.now,
        )
        .unwrap_or_else(|| ctx.trusted.error("server_error", "authorization failed")),
        Ok(SignInCredentialJoin::IdentifierAlreadyBound) => {
            provision_and_finish(ctx, pending).await
        }
        Err(error) => {
            tracing::warn!(
                error.type = safe::kind(callback::provisioning_error_code(&error)),
                "Sign-in could not join the verified login with a Sign-in Credential"
            );
            ctx.trusted.error("server_error", "authorization failed")
        }
    }
}

async fn provision_and_finish(ctx: &JoinContext<'_>, pending: PendingPasswordJoin) -> Response {
    let provisioning = ctx
        .state
        .login_workflow
        .provision_login(callback::verified_login(&pending.person, ctx.now))
        .await;
    match callback::map_provisioning(provisioning, ctx.now) {
        Ok(user_id) => finish_pending_join(ctx, pending, user_id).await,
        Err(failure) => failure.into_error(ctx.trusted),
    }
}

async fn finish_pending_join(
    ctx: &JoinContext<'_>,
    pending: PendingPasswordJoin,
    user_id: coral_auth::UserId,
) -> Response {
    let PendingPasswordJoin {
        sign_in,
        session,
        person,
    } = pending;
    let signed_in_as = person.email().or_else(|| person.display_name());
    callback::finish_for_user(
        ctx.state,
        ctx.headers,
        ctx.trusted,
        callback::CompletedSignIn {
            sign_in: &sign_in,
            session,
            signed_in_as,
        },
        user_id,
        ctx.now,
    )
    .await
}

fn sign_in_credential_error_code(error: &SignInCredentialError) -> &'static str {
    if let Some(database_error) = error.database_error() {
        return database_error.code();
    }
    match error {
        SignInCredentialError::Database(database_error) => database_error.code(),
        SignInCredentialError::Organization(_) => "organization",
        SignInCredentialError::CorruptData => "corrupt_data",
        SignInCredentialError::Hashing => "hashing",
    }
}

#[derive(Clone, Copy)]
enum PageNotice {
    None,
    InvalidCredentials,
    Wait(Duration),
}

impl PageNotice {
    fn render(self) -> String {
        match self {
            Self::None => String::new(),
            Self::InvalidCredentials => "\n      <p class=\"notice error\" role=\"alert\">\
                 The email or the password is not correct.</p>"
                .to_owned(),
            Self::Wait(remaining) => format!(
                "\n      <p class=\"notice error\" role=\"alert\">{}</p>",
                wait_message(remaining)
            ),
        }
    }
}

fn wait_seconds(remaining: Duration) -> u64 {
    let seconds = remaining.as_secs();
    if remaining.subsec_nanos() > 0 {
        seconds.saturating_add(1)
    } else {
        seconds.max(1)
    }
}

fn wait_message(remaining: Duration) -> String {
    let seconds = wait_seconds(remaining);
    if seconds == 1 {
        "Too many attempts. Wait 1 second, then try again.".to_owned()
    } else {
        format!("Too many attempts. Wait {seconds} seconds, then try again.")
    }
}

enum JoinDecision {
    Link {
        email: Zeroizing<String>,
        password: Zeroizing<String>,
    },
    NewUser,
}

struct JoinSubmission {
    ticket: Zeroizing<String>,
    browser_binding: BrowserBinding,
    decision: JoinDecision,
}

async fn parse_join_submission(
    request: Request,
    expected_origin: &str,
    secure_cookie: bool,
) -> Result<JoinSubmission, ()> {
    let form =
        approval_page::read_browser_bound_form(request, expected_origin, secure_cookie).await?;
    std::str::from_utf8(&form.body).map_err(|_error| ())?;
    let mut ticket = None;
    let mut decision = None;
    let mut email = None;
    let mut password = None;
    for (index, (name, value)) in form_urlencoded::parse(&form.body).enumerate() {
        let value = Zeroizing::new(value.into_owned());
        if index >= 4 {
            return Err(());
        }
        match name.as_ref() {
            "ticket" if ticket.is_none() => ticket = Some(value),
            "decision" if decision.is_none() => decision = Some(value),
            "email" if email.is_none() => email = Some(value),
            "password" if password.is_none() => password = Some(value),
            _ => return Err(()),
        }
    }
    let ticket = approval_page::parse_base64url_ticket(ticket)?;
    let decision = match decision.as_deref().map(String::as_str) {
        Some("link") => JoinDecision::Link {
            email: email.ok_or(())?,
            password: password.ok_or(())?,
        },
        Some("new_user") => JoinDecision::NewUser,
        _ => return Err(()),
    };
    Ok(JoinSubmission {
        ticket,
        browser_binding: form.browser_binding,
        decision,
    })
}

fn render_page(
    state: &AuthorizationServerHttpState,
    browser_binding: &BrowserBinding,
    pending: &PendingPasswordJoin,
    email: &str,
    notice: PageNotice,
    now: UnixNanos,
) -> Option<Response> {
    let secure = state.secure_cookies();
    let expires_at = now.whole_seconds() + approval_page::APPROVAL_MAX_AGE_SECONDS;
    let ticket = pending
        .seal(
            state.settings.handshake_keys(),
            browser_binding.as_bytes(),
            expires_at,
        )
        .ok()?;
    let notice_block = notice.render();
    let body = approval_page::render_template(JOIN_PAGE, |slot| {
        Some(match slot {
            "notice" => Cow::Borrowed(&notice_block),
            "form_action" => Cow::Borrowed(PASSWORD_JOIN_PATH),
            "ticket" => Cow::Owned(approval_page::escape_html(&ticket)),
            "email" => Cow::Owned(approval_page::escape_html(email)),
            _ => return None,
        })
    })?;
    let mut response = approval_page::html_page(body);
    response.headers_mut().insert(
        header::SET_COOKIE,
        approval_page::approval_cookie_header(browser_binding, secure)?,
    );
    Some(response)
}

fn join_error() -> Response {
    direct_error("invalid_request", "password join is invalid or expired")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use axum::Router;
    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode, header};
    use axum::response::Response;
    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use coral_auth::sign_in_credentials::{self, PasswordCheck};
    use coral_auth::{StoredUpstreamIdentifiers, UserDirectory};
    use coral_db::{Clock, UnixNanos};
    use coral_sign_in::{
        Admission, Checked, ModeRequest, ModeUrl, Named, ProvenPerson, Refusal, SignInClient,
        SignInMode, SignInValue, refusal_code,
    };
    use coral_test_support::{ManualClock, TestDatabase};
    use coral_workspace::{
        AuthenticatedUser, EmailAdmission, IfMatch, OrganizationModule, OrganizationRole,
        RequestId, TraceId, UserId, WorkspaceDisplayName, WorkspaceId, WorkspaceModule,
        WorkspaceRole,
    };
    use serde_json::{Value, json};
    use sha2::{Digest as _, Sha256};
    use tonic::codegen::Service as _;
    use url::{Url, form_urlencoded};

    use super::{PASSWORD_JOIN_PATH, wait_message};
    use crate::auth::authorization_server::approval_page::APPROVAL_MAX_AGE_SECONDS;
    use crate::auth::authorization_server::test_state::{
        assert_approval_page_headers, assert_script_free_styled_html, database,
        http_state_with_mode, router as test_router, sign_in_rows, test_mode_state,
        ticket_from_page,
    };
    use crate::auth::test_config::AUTH_ISSUER;
    use crate::oauth_resource::CanonicalOauthUrl;
    use crate::workspace_mcp_urls::WorkspaceMcpUrls;

    const NOW: UnixNanos = UnixNanos::new(1_700_000_000 * 1_000_000_000);
    const IDP_ISSUER: &str = "https://idp.example.test";
    const MCP_BASE: &str = "https://mcp.example.test";
    const ORG_MCP: &str = "https://mcp.example.test/mcp";
    const CALLBACK: &str = "http://127.0.0.1:55555/callback";
    const PKCE_VERIFIER: &str = "password-join-page-pkce-verifier-0123456789abcdef";
    const PASSWORD: &str = "correct horse battery";
    const FORM_CT: &str = "application/x-www-form-urlencoded";
    const COOKIE_PREFIX: &str = "__Host-coral_oauth_approval=";

    struct SubjectIdpMode(Admission);

    #[async_trait::async_trait]
    impl SignInMode for SubjectIdpMode {
        fn urls(&self) -> Vec<ModeUrl> {
            vec![ModeUrl::get("callback")]
        }
        async fn begin(&self, sign_in: &SignInValue, _now: UnixNanos) -> Result<Url, Refusal> {
            let s = sign_in.as_str();
            Ok(Url::parse(&format!("https://idp.example.test/auth?sign_in={s}")).expect("URL"))
        }
        fn names(&self, req: &ModeRequest<'_>, now: UnixNanos) -> Named {
            match qparam(req.query, "sign_in") {
                Some(v) if !v.is_empty() => Named::SignIn(SignInValue::new(v)),
                _ => Named::NoSignIn(Refusal::new(refusal_code!("subject_idp_missing"), now)),
            }
        }
        fn no_sign_in_cookie(&self, now: UnixNanos) -> Refusal {
            Refusal::new(refusal_code!("subject_idp_no_cookie"), now)
        }
        async fn check(
            &self,
            req: &ModeRequest<'_>,
            sign_in: &SignInValue,
            _client: &SignInClient<'_>,
            clock: &dyn Clock,
        ) -> Result<Checked, Refusal> {
            let now = clock.now();
            if qparam(req.query, "sign_in").as_deref() != Some(sign_in.as_str()) {
                return Err(Refusal::new(refusal_code!("subject_idp_mismatch"), now));
            }
            let sub = qparam(req.query, "sub")
                .ok_or_else(|| Refusal::new(refusal_code!("subject_idp_no_sub"), now))?;
            let verified = qparam(req.query, "verified").and_then(|v| v.parse().ok());
            Ok(Checked::Person(
                ProvenPerson::subject(IDP_ISSUER.to_owned(), sub)
                    .with_display_name(Some("IdP Person".to_owned()))
                    .with_profile(None, qparam(req.query, "email"), verified, None)
                    .with_observed_at(now),
            ))
        }
        fn admission(&self) -> Admission {
            self.0
        }
    }

    struct Env {
        fixture: TestDatabase,
        clock: Arc<ManualClock>,
        router: Router,
        client_id: String,
        owner_id: UserId,
        ws_id: WorkspaceId,
        ws_res: String,
    }

    impl Env {
        async fn new(owner_email: &str, owner_pw: &str) -> Self {
            let fixture = database().await;
            let clock = Arc::new(ManualClock::starting_at(NOW));
            let db = fixture.database();
            let owner_id = UserDirectory::new(db.clone())
                .create_first_owner(owner_email, "Ada", owner_pw, NOW, TraceId::current_or_new())
                .await
                .expect("owner")
                .user_id()
                .clone();
            let actor =
                AuthenticatedUser::organization_member(owner_id.clone(), OrganizationRole::Owner);
            let ws_id = WorkspaceModule::new(db)
                .create(
                    &coral_test_support::change(actor, NOW.get() + 1, '1'),
                    WorkspaceDisplayName::parse("General").expect("name"),
                )
                .await
                .expect("workspace")
                .id()
                .clone();
            let mut router = make_router(&fixture, Some(Admission::Open), clock.clone());
            let body = json!({ "client_name": "Claude", "redirect_uris": [CALLBACK] }).to_string();
            let req = Request::builder()
                .method("POST")
                .uri("/oauth/register")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .expect("reg");
            let reg: Value =
                serde_json::from_str(&body_text(send(&mut router, req).await).await).expect("json");
            let client_id = reg
                .get("client_id")
                .and_then(Value::as_str)
                .expect("id")
                .to_owned();
            let ws_res = format!("{MCP_BASE}/workspaces/{ws_id}/mcp");
            Self {
                fixture,
                clock,
                router,
                client_id,
                owner_id,
                ws_id,
                ws_res,
            }
        }

        async fn seed_member(
            &self,
            email: &str,
            pw: Option<&str>,
            grant_ws: bool,
            disabled: bool,
        ) -> UserId {
            let db = self.fixture.database();
            let owner = AuthenticatedUser::organization_member(
                self.owner_id.clone(),
                OrganizationRole::Owner,
            );
            let m = UserDirectory::new(db.clone())
                .create_from_email(
                    &coral_test_support::change(owner.clone(), NOW.get() + 2, '2'),
                    &RequestId::generate(),
                    email,
                    EmailAdmission::On,
                )
                .await
                .expect("member")
                .membership;
            let id = m.user_id().clone();
            if grant_ws {
                WorkspaceModule::new(db.clone())
                    .grant_membership_by_email(
                        &coral_test_support::change(owner.clone(), NOW.get() + 3, '3'),
                        &RequestId::generate(),
                        &self.ws_id,
                        email,
                        WorkspaceRole::Member,
                    )
                    .await
                    .expect("grant");
            }
            if let Some(pw) = pw {
                let hash = sign_in_credentials::NewPassword::parse(pw)
                    .expect("pw")
                    .hash()
                    .await
                    .expect("hash");
                let mut tx = db.begin().await.expect("begin");
                sign_in_credentials::set_in_transaction(&mut tx, &id, &hash, NOW)
                    .await
                    .expect("set");
                tx.commit().await.expect("commit");
            }
            if disabled {
                OrganizationModule::new(db)
                    .set_enabled(
                        &coral_test_support::change(owner, NOW.get() + 4, '4'),
                        &id,
                        &IfMatch::version(m.version()),
                        false,
                    )
                    .await
                    .expect("disable");
            }
            id
        }

        async fn cb(&mut self, sub: &str, email: Option<&str>, verified: bool) -> Response {
            cb_on(
                &mut self.router,
                &self.client_id,
                &self.ws_res,
                sub,
                email,
                verified,
            )
            .await
        }

        async fn open(
            &mut self,
            sub: &str,
            email: Option<&str>,
            verified: bool,
        ) -> (String, String, String) {
            extract_page(self.cb(sub, email, verified).await).await
        }

        async fn link(&mut self, c: &str, t: &str, email: &str, pw: &str) -> Response {
            let body = form_body(&[
                ("ticket", t),
                ("email", email),
                ("password", pw),
                ("decision", "link"),
            ]);
            send(&mut self.router, post_form(PASSWORD_JOIN_PATH, c, body)).await
        }

        async fn new_user(&mut self, c: &str, t: &str, email: &str) -> Response {
            let body = form_body(&[
                ("ticket", t),
                ("email", email),
                ("password", ""),
                ("decision", "new_user"),
            ]);
            send(&mut self.router, post_form(PASSWORD_JOIN_PATH, c, body)).await
        }

        async fn redeem_ws(&mut self, redirect: &Response) -> String {
            let res = self.ws_res.clone();
            self.redeem(redirect, &res).await
        }

        async fn redeem(&mut self, redirect: &Response, resource: &str) -> String {
            assert_eq!(redirect.status(), StatusCode::FOUND);
            let code = location_url(redirect)
                .query_pairs()
                .find(|(k, _)| k == "code")
                .expect("code")
                .1
                .into_owned();
            let body = form_body(&[
                ("grant_type", "authorization_code"),
                ("code", &code),
                ("client_id", &self.client_id),
                ("redirect_uri", CALLBACK),
                ("code_verifier", PKCE_VERIFIER),
                ("resource", resource),
            ]);
            let req = Request::builder()
                .method("POST")
                .uri("/oauth/token")
                .header(header::CONTENT_TYPE, FORM_CT)
                .body(Body::from(body))
                .expect("tok");
            let json: Value =
                serde_json::from_str(&body_text(send(&mut self.router, req).await).await)
                    .expect("json");
            let seg = json
                .get("access_token")
                .and_then(Value::as_str)
                .expect("tok")
                .split('.')
                .nth(1)
                .expect("jwt");
            let claims: Value =
                serde_json::from_slice(&URL_SAFE_NO_PAD.decode(seg).expect("b64")).expect("claims");
            claims
                .get("sub")
                .and_then(Value::as_str)
                .expect("sub")
                .to_owned()
        }
    }

    fn qparam(q: &str, key: &str) -> Option<String> {
        form_urlencoded::parse(q.as_bytes())
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.into_owned())
    }

    fn form_body(pairs: &[(&str, &str)]) -> String {
        let mut s = form_urlencoded::Serializer::new(String::new());
        for &(k, v) in pairs {
            s.append_pair(k, v);
        }
        s.finish()
    }

    fn make_router(
        fixture: &TestDatabase,
        admission: Option<Admission>,
        clock: Arc<ManualClock>,
    ) -> Router {
        let mut state = match admission {
            Some(a) => http_state_with_mode(
                fixture,
                "https://unused.invalid",
                "",
                &[],
                Arc::new(SubjectIdpMode(a)),
            ),
            None => test_mode_state(fixture, "", "", &[]),
        };
        let family =
            WorkspaceMcpUrls::new(CanonicalOauthUrl::parse(MCP_BASE).expect("base")).expect("urls");
        state.clock = clock;
        state.workspace_resource_family = Some(Arc::new(family));
        test_router(state)
    }

    fn get_req(uri: String, cookie: Option<&str>) -> Request<Body> {
        let mut b = Request::builder().uri(uri);
        if let Some(c) = cookie {
            b = b.header(header::COOKIE, c);
        }
        b.body(Body::empty()).expect("GET")
    }

    fn post_form(uri: &str, cookie: &str, body: String) -> Request<Body> {
        raw_post(
            uri,
            Some(AUTH_ISSUER),
            Some(cookie),
            FORM_CT,
            body.into_bytes(),
        )
    }

    fn raw_post(
        uri: &str,
        origin: Option<&str>,
        cookie: Option<&str>,
        ct: &str,
        body: Vec<u8>,
    ) -> Request<Body> {
        let mut b = Request::builder()
            .method("POST")
            .uri(uri)
            .header(header::CONTENT_TYPE, ct);
        if let Some(o) = origin {
            b = b.header(header::ORIGIN, o);
        }
        if let Some(c) = cookie {
            b = b.header(header::COOKIE, c);
        }
        b.body(Body::from(body)).expect("POST")
    }

    async fn send(router: &mut Router, req: Request<Body>) -> Response {
        router.call(req).await.expect("infallible router")
    }

    async fn body_text(resp: Response) -> String {
        String::from_utf8(
            to_bytes(resp.into_body(), usize::MAX)
                .await
                .expect("body")
                .to_vec(),
        )
        .expect("UTF-8")
    }

    fn cookie_from(resp: &Response, prefix: &str) -> String {
        resp.headers()
            .get_all(header::SET_COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok().and_then(|s| s.split(';').next()))
            .find(|p| p.starts_with(prefix))
            .expect("cookie")
            .to_owned()
    }

    fn location_url(resp: &Response) -> Url {
        Url::parse(
            resp.headers()
                .get(header::LOCATION)
                .expect("loc")
                .to_str()
                .expect("ASCII"),
        )
        .expect("URL")
    }

    fn alert_text(html: &str) -> Option<&str> {
        html.split("<p class=\"notice error\" role=\"alert\">")
            .nth(1)
            .and_then(|t| t.split("</p>").next())
    }

    async fn extract_page(resp: Response) -> (String, String, String) {
        assert_eq!(resp.status(), StatusCode::OK);
        let cookie = cookie_from(&resp, COOKIE_PREFIX);
        let html = body_text(resp).await;
        let ticket = ticket_from_page(&html);
        (cookie, ticket, html)
    }

    async fn begin_sign_in(
        router: &mut Router,
        client_id: &str,
        resource: &str,
    ) -> (String, String) {
        let ch = URL_SAFE_NO_PAD.encode(Sha256::digest(PKCE_VERIFIER.as_bytes()));
        let q = form_body(&[
            ("client_id", client_id),
            ("redirect_uri", CALLBACK),
            ("response_type", "code"),
            ("code_challenge_method", "S256"),
            ("code_challenge", &ch),
            ("resource", resource),
        ]);
        let resp = send(router, get_req(format!("/oauth/authorize?{q}"), None)).await;
        let redir = if resp.status() == StatusCode::OK {
            let (c, t, _) = extract_page(resp).await;
            send(
                router,
                post_form(
                    "/oauth/authorize",
                    &c,
                    format!("ticket={t}&decision=continue"),
                ),
            )
            .await
        } else {
            resp
        };
        assert_eq!(redir.status(), StatusCode::FOUND);
        let sign_in = location_url(&redir)
            .query_pairs()
            .find(|(k, _)| k == "sign_in")
            .expect("sign_in")
            .1
            .into_owned();
        (sign_in, cookie_from(&redir, "__Host-coral_oauth_signin_"))
    }

    async fn cb_on(
        router: &mut Router,
        client_id: &str,
        res: &str,
        sub: &str,
        email: Option<&str>,
        verified: bool,
    ) -> Response {
        let (sign_in, cookie) = begin_sign_in(router, client_id, res).await;
        let mut p = vec![
            ("sign_in", sign_in.as_str()),
            ("sub", sub),
            ("verified", if verified { "true" } else { "false" }),
        ];
        if let Some(e) = email {
            p.push(("email", e));
        }
        send(
            router,
            get_req(
                format!("/auth/test/callback?{}", form_body(&p)),
                Some(&cookie),
            ),
        )
        .await
    }

    fn assert_join_html(html: &str, expected_email: &str, case: &str) {
        assert_script_free_styled_html(html, case);
        let form = html
            .split("<form ")
            .nth(1)
            .and_then(|t| t.split("</form>").next())
            .expect("form");
        assert!(
            form.contains("method=\"post\"")
                && form.contains(&format!("action=\"{PASSWORD_JOIN_PATH}\"")),
            "{case}"
        );
        assert!(
            form.contains(&format!(
                "name=\"email\" type=\"email\" value=\"{expected_email}\""
            )),
            "{case}: {form}"
        );
        let pw = form
            .lines()
            .find(|l| l.contains("name=\"password\""))
            .expect("pw");
        assert!(
            !pw.contains("minlength") && !pw.contains("maxlength"),
            "{case}"
        );
        let link_pos = form
            .find("value=\"link\">Link your existing account</button>")
            .expect("link");
        let new_pos = form
            .find("value=\"new_user\" formnovalidate>Continue as a new user</button>")
            .expect("new_user");
        assert!(link_pos < new_pos, "{case}");
        assert!(
            html.contains("You cannot get an existing account back later.")
                && html.contains("Forgot your password? Ask an organization owner for a new link."),
            "{case}"
        );
    }

    // Catches: skipping `/oauth/join` under Subject or NameID modes, failing to
    // clear the sign-in cookie or HTML-escape the prefilled email, failing to
    // join on a differing Coral email, leaving the Sign-in Credential behind,
    // or breaking continuation into direct code issuance or `/mcp` picker.
    #[tokio::test]
    async fn correct_email_and_password_join_existing_user_across_modes_and_resources() {
        let mut env = Env::new("ada.coral@example.test", PASSWORD).await;
        let member_id = env
            .seed_member("grace.coral@example.test", Some(PASSWORD), true, false)
            .await;

        let cb = env
            .cb(
                "oidc-sub-ada",
                Some("ada+\"<script>@corp.example.test"),
                false,
            )
            .await;
        assert!(cb.headers().get_all(header::SET_COOKIE).iter().any(|v| {
            v.to_str().is_ok_and(|s| {
                s.starts_with("__Host-coral_oauth_signin_") && s.contains("Max-Age=0")
            })
        }));
        assert_approval_page_headers(cb.headers(), "Subject join");
        let (c, t, html) = extract_page(cb).await;
        assert_join_html(
            &html,
            "ada+&quot;&lt;script&gt;@corp.example.test",
            "Subject join",
        );
        let joined = env
            .link(&c, &t, "  ADA.CORAL@example.test ", PASSWORD)
            .await;
        assert_eq!(env.redeem_ws(&joined).await, env.owner_id.as_str());
        assert_eq!(
            sign_in_credentials::check(&env.fixture.database(), &env.owner_id, PASSWORD)
                .await
                .expect("check"),
            PasswordCheck::NoCredential
        );

        let mut name_id = make_router(&env.fixture, None, env.clock.clone());
        let (sign_in, sc) = begin_sign_in(&mut name_id, &env.client_id, ORG_MCP).await;
        let q = form_body(&[("sign_in", &sign_in), ("person", "grace-saml-nameid")]);
        let cb = send(
            &mut name_id,
            get_req(format!("/auth/test/answer?{q}"), Some(&sc)),
        )
        .await;
        assert_approval_page_headers(cb.headers(), "NameID join");
        let (c, t, html) = extract_page(cb).await;
        assert_join_html(&html, "", "NameID join");
        let body = form_body(&[
            ("ticket", &t),
            ("email", "grace.coral@example.test"),
            ("password", PASSWORD),
            ("decision", "link"),
        ]);
        let (pc, pt, phtml) =
            extract_page(send(&mut name_id, post_form(PASSWORD_JOIN_PATH, &c, body)).await).await;
        assert!(phtml.contains("action=\"/oauth/workspace\""));
        let chosen = send(
            &mut name_id,
            post_form(
                "/oauth/workspace",
                &pc,
                format!("ticket={pt}&decision=continue&workspace={}", env.ws_id),
            ),
        )
        .await;
        assert_eq!(env.redeem(&chosen, ORG_MCP).await, member_id.as_str());
        assert_eq!(
            sign_in_credentials::check(&env.fixture.database(), &member_id, PASSWORD)
                .await
                .expect("check"),
            PasswordCheck::NoCredential
        );
    }

    // Catches: distinguishing wrong email vs wrong password on `/oauth/join`,
    // breaking sealed retry continuation, misformatting/skipping the wait
    // notice, or granting an authorization code to a disabled Built-in User.
    #[tokio::test]
    async fn wrong_credentials_wait_notice_and_disabled_join_follow_http_contract() {
        assert_eq!(
            wait_message(Duration::from_millis(200)),
            "Too many attempts. Wait 1 second, then try again."
        );
        assert_eq!(
            wait_message(Duration::from_millis(1_500)),
            "Too many attempts. Wait 2 seconds, then try again."
        );

        let mut env = Env::new("ada.coral@example.test", PASSWORD).await;
        let disabled_id = env
            .seed_member("disabled@example.test", Some(PASSWORD), false, true)
            .await;

        let (mut c, mut t, html) = env.open("oidc-sub-ada", Some("ada@idp.test"), true).await;
        assert_eq!(alert_text(&html), None);
        let before = sign_in_rows(&env.fixture).await;
        for (email, pw, unchanged) in [
            ("nobody@example.test", PASSWORD, true),
            ("ada.coral@example.test", "wrong-pw", false),
        ] {
            let resp = env.link(&c, &t, email, pw).await;
            assert!(!resp.headers().contains_key(header::LOCATION));
            assert_approval_page_headers(resp.headers(), email);
            if unchanged {
                assert_eq!(sign_in_rows(&env.fixture).await, before);
            }
            let h;
            (c, t, h) = extract_page(resp).await;
            assert_join_html(&h, email, email);
            assert_eq!(
                alert_text(&h),
                Some("The email or the password is not correct.")
            );
        }

        let sql = format!(
            "UPDATE sign_in_credentials SET failed_attempts = 5, last_failed_at_unix_nanos = {} WHERE user_id = '{}'",
            NOW.get(),
            env.owner_id.as_str()
        );
        env.fixture
            .execute_fixture_sql(&sql)
            .await
            .expect("seed wait");
        env.clock.advance(Duration::from_millis(200));
        let before_wait = sign_in_rows(&env.fixture).await;
        let (c, t, wh) =
            extract_page(env.link(&c, &t, "ada.coral@example.test", PASSWORD).await).await;
        assert_eq!(sign_in_rows(&env.fixture).await, before_wait);
        assert_eq!(
            alert_text(&wh),
            Some("Too many attempts. Wait 1 second, then try again.")
        );
        env.clock.advance(Duration::from_secs(1));
        let ok = env.link(&c, &t, "ada.coral@example.test", PASSWORD).await;
        assert_eq!(env.redeem_ws(&ok).await, env.owner_id.as_str());

        let (dc, dt, _) = env
            .open("sub-disabled", Some("disabled@example.test"), true)
            .await;
        let denied = env.link(&dc, &dt, "disabled@example.test", PASSWORD).await;
        assert_eq!(denied.status(), StatusCode::FOUND);
        let pairs: Vec<(String, String)> =
            location_url(&denied).query_pairs().into_owned().collect();
        assert!(pairs.contains(&("error".into(), "access_denied".into())));
        assert!(pairs.contains(&("error_description".into(), "access is disabled".into())));
        assert!(!pairs.iter().any(|(k, _)| k == "code"));
        assert_eq!(
            sign_in_credentials::check(&env.fixture.database(), &disabled_id, PASSWORD)
                .await
                .expect("check"),
            PasswordCheck::NoCredential
        );
        let db = env.fixture.database();
        let mut snap = db.begin_read_snapshot().await.expect("snap");
        let ids = UserDirectory::upstream_identifiers_in_transaction(&mut snap, &disabled_id)
            .await
            .expect("ids");
        snap.rollback().await.expect("rollback");
        assert_ne!(ids, StoredUpstreamIdentifiers::default());
    }

    // Catches: showing the join page for passwordless email-only join, letting
    // `new_user` bypass `Invited` admission or mutate an unjoined Built-in User,
    // or showing `/oauth/join` after the last Sign-in Credential is gone.
    #[tokio::test]
    async fn continue_as_new_user_email_only_join_and_post_migration_skip_behave_as_specified() {
        let mut env = Env::new("ada.coral@example.test", PASSWORD).await;
        let invited_id = env
            .seed_member("invited@example.test", None, false, false)
            .await;

        let silent = env
            .cb("sub-invited", Some("INVITED@example.test"), true)
            .await;
        assert_eq!(env.redeem_ws(&silent).await, invited_id.as_str());

        let mut invited = make_router(&env.fixture, Some(Admission::Invited), env.clock.clone());
        let cb = cb_on(
            &mut invited,
            &env.client_id,
            &env.ws_res,
            "sub-stranger",
            Some("stranger@example.test"),
            true,
        )
        .await;
        let (sc, st, _) = extract_page(cb).await;
        let before = sign_in_rows(&env.fixture).await;
        let body = form_body(&[
            ("ticket", &st),
            ("email", "stranger@example.test"),
            ("password", ""),
            ("decision", "new_user"),
        ]);
        let refused = send(&mut invited, post_form(PASSWORD_JOIN_PATH, &sc, body)).await;
        assert_eq!(refused.status(), StatusCode::FOUND);
        assert_eq!(sign_in_rows(&env.fixture).await, before);
        let pairs: Vec<(String, String)> =
            location_url(&refused).query_pairs().into_owned().collect();
        assert!(pairs.contains(&("error".into(), "access_denied".into())));
        assert!(
            pairs
                .iter()
                .any(|(k, v)| k == "error_description" && v.starts_with("not_invited "))
        );

        let (nc, nt, _) = env
            .open("sub-newcomer", Some("ada.coral@example.test"), true)
            .await;
        let created = env.new_user(&nc, &nt, "ada.coral@example.test").await;
        let newcomer_sub = env.redeem_ws(&created).await;
        assert_ne!(newcomer_sub, env.owner_id.as_str());
        assert_eq!(
            sign_in_credentials::check(&env.fixture.database(), &env.owner_id, PASSWORD)
                .await
                .expect("intact"),
            PasswordCheck::Matches
        );

        let (oc, ot, _) = env
            .open("sub-owner", Some("ada.coral@example.test"), true)
            .await;
        let owner_joined = env.link(&oc, &ot, "ada.coral@example.test", PASSWORD).await;
        assert_eq!(env.redeem_ws(&owner_joined).await, env.owner_id.as_str());

        let after = env.cb("sub-after", Some("after@example.test"), true).await;
        let post_sub = env.redeem_ws(&after).await;
        assert_ne!(post_sub, env.owner_id.as_str());
        assert_ne!(post_sub, newcomer_sub);
    }

    // Catches: accepting forged, malformed, cross-purpose, or expired `POST /oauth/join`
    // submissions, or echoing the submitted password in an error response.
    #[tokio::test]
    async fn csrf_and_malformed_posts_fail_closed() {
        const RIGHT_PW: &str = "RightHorse!Battery#Staple99";
        let mut env = Env::new("ada.secret@example.test", RIGHT_PW).await;
        let ch = URL_SAFE_NO_PAD.encode(Sha256::digest(PKCE_VERIFIER.as_bytes()));
        let cq = form_body(&[
            ("client_id", &env.client_id),
            ("redirect_uri", CALLBACK),
            ("response_type", "code"),
            ("code_challenge_method", "S256"),
            ("code_challenge", &ch),
            ("resource", &env.ws_res),
        ]);
        let (cc, ct, _) = extract_page(
            send(
                &mut env.router,
                get_req(format!("/oauth/authorize?{cq}"), None),
            )
            .await,
        )
        .await;
        let (jc, jt, _) = env
            .open("sub-csrf", Some("ada.idp@example.test"), true)
            .await;
        let rows_before = sign_in_rows(&env.fixture).await;

        let mut tb = jt.as_bytes().to_vec();
        let mid = tb.len() / 2;
        if let Some(b) = tb.get_mut(mid) {
            *b = if *b == b'A' { b'B' } else { b'A' };
        }
        let tampered = String::from_utf8(tb).expect("ASCII");
        let other = format!("{COOKIE_PREFIX}{}", URL_SAFE_NO_PAD.encode([0x99_u8; 32]));
        let valid = form_body(&[
            ("ticket", &jt),
            ("email", "ada.secret@example.test"),
            ("password", RIGHT_PW),
            ("decision", "link"),
        ])
        .into_bytes();
        let p = |o, c, m, b| raw_post(PASSWORD_JOIN_PATH, o, c, m, b);
        let a = Some(AUTH_ISSUER);
        let j = Some(jc.as_str());
        let mut bad_cases = vec![
            ("missing Origin", p(None, j, FORM_CT, valid.clone())),
            ("other cookie", p(a, Some(&other), FORM_CT, valid.clone())),
            ("wrong Content-Type", p(a, j, "text/plain", valid)),
            (
                "approval replay",
                p(
                    a,
                    Some(&cc),
                    FORM_CT,
                    format!("ticket={ct}&decision=new_user").into_bytes(),
                ),
            ),
            ("non-UTF-8 body", p(a, j, FORM_CT, vec![0xff, 0xfe])),
        ];
        for (case, body) in [
            (
                "tampered ticket",
                format!("ticket={tampered}&decision=new_user"),
            ),
            (
                "duplicate field",
                format!("ticket={jt}&%74icket={jt}&decision=new_user"),
            ),
            (
                "unknown field",
                format!("ticket={jt}&decision=new_user&extra=1"),
            ),
            ("unknown decision", format!("ticket={jt}&decision=continue")),
            (
                "missing password",
                format!("ticket={jt}&email=a%40b.test&decision=link"),
            ),
        ] {
            bad_cases.push((case, p(a, j, FORM_CT, body.into_bytes())));
        }
        for (case, req) in bad_cases {
            let resp = send(&mut env.router, req).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{case}");
            assert!(!resp.headers().contains_key(header::LOCATION), "{case}");
            let text = body_text(resp).await;
            assert!(!text.contains(RIGHT_PW), "{case}");
            let parsed: Value = serde_json::from_str(&text).expect("JSON");
            assert_eq!(
                parsed.get("error").and_then(Value::as_str),
                Some("invalid_request"),
                "{case}"
            );
        }
        env.clock
            .advance(Duration::from_secs(APPROVAL_MAX_AGE_SECONDS));
        assert_eq!(
            env.link(&jc, &jt, "ada.secret@example.test", RIGHT_PW)
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(sign_in_rows(&env.fixture).await, rows_before);
    }

    // Catches: leaking passwords, emails, or tickets into rendered HTML,
    // redirect errors, raw spans, or exported telemetry across retries,
    // database faults, and successful joins.
    #[tokio::test]
    async fn passwords_and_tickets_never_reach_spans_logs_or_errors() {
        use coral_telemetry::testing::{ExportCapture, SpanCapture};
        use tracing_subscriber::layer::SubscriberExt as _;

        const RIGHT_PW: &str = "RightHorse!Battery#Staple99";
        const WRONG_PW: &str = "WrongGuess$NeverLogMe42";

        let export = ExportCapture::default();
        let spans = SpanCapture::exporting_to(&export);
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::Registry::default()
                .with(spans.layer())
                .with(export.log_layer()),
        );
        tracing::callsite::rebuild_interest_cache();

        let mut env = Env::new("ada.secret@example.test", RIGHT_PW).await;
        let (fc, ft, _) = env
            .open("sub-audit", Some("ada.idp@example.test"), true)
            .await;
        let (rc, rt, wrong_html) = extract_page(
            env.link(&fc, &ft, "ada.secret@example.test", WRONG_PW)
                .await,
        )
        .await;
        assert!(!wrong_html.contains(WRONG_PW));

        env.fixture
            .execute_fixture_sql(
                "ALTER TABLE sign_in_credentials RENAME TO sign_in_credentials_away",
            )
            .await
            .expect("rename");
        let fault = env
            .link(&rc, &rt, "ada.secret@example.test", RIGHT_PW)
            .await;
        env.fixture
            .execute_fixture_sql(
                "ALTER TABLE sign_in_credentials_away RENAME TO sign_in_credentials",
            )
            .await
            .expect("restore");
        assert_eq!(fault.status(), StatusCode::FOUND);
        let loc = location_url(&fault).to_string();
        assert!(loc.contains("error=server_error") && !loc.contains(RIGHT_PW));

        let ok = env
            .link(&rc, &rt, "ada.secret@example.test", RIGHT_PW)
            .await;
        assert_eq!(env.redeem_ws(&ok).await, env.owner_id.as_str());

        let raw = format!("{:?}", spans.finished());
        let exported = export.text();
        assert_ne!(spans.finished().len(), 0);
        assert_ne!(
            export
                .log_records_with("joined an existing User at first identity-provider sign-in")
                .len(),
            0
        );
        assert_ne!(
            export
                .log_records_with("Sign-in could not check the Sign-in Credential for User join")
                .len(),
            0
        );
        for forbidden in [
            RIGHT_PW,
            WRONG_PW,
            "ada.secret@example.test",
            "ada.idp@example.test",
            &ft,
            &rt,
        ] {
            assert!(!raw.contains(forbidden), "raw span leaked {forbidden}");
            assert!(
                !exported.contains(forbidden),
                "exported telemetry leaked {forbidden}"
            );
        }
    }
}

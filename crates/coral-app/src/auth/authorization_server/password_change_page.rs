//! The authorization-server page that changes a User's Sign-in Credential from
//! a live Reef Web Session (ADR 0045).
//!
//! `GET /change-password?ticket=<ticket>` opens the short-lived
//! [`PasswordChangeTicket`] issued by `POST /oauth/session/password-ticket`,
//! verifies in a read snapshot that the Web Session, enabled Organization
//! Membership, and Sign-in Credential are still live and unchanged, and renders
//! the script-free password-change form with a browser-bound
//! [`PendingPasswordChange`] ticket preserving the original deadline.
//!
//! `POST /change-password` checks `Origin`, the browser-binding cookie, and the
//! sealed [`PendingPasswordChange`] ticket, applies the shared failed-attempt
//! wait and password rules, and atomically replaces the Sign-in Credential
//! while ending every Refresh Grant of the User except the one backing that Web
//! Session.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::time::Duration;

use axum::extract::{RawQuery, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse as _, Response};
use coral_auth::sign_in_credentials::PasswordRefusal;
use coral_auth::user_tokens::{PasswordChangeError, PasswordChangeOutcome};
use coral_telemetry::safe;
use url::form_urlencoded;
use zeroize::Zeroizing;

use super::super::query;
use super::super::sealed_handshake::{
    OpenedPendingPasswordChange, PasswordChangeTicket, PendingPasswordChange,
};
use super::AuthorizationServerHttpState;
use super::approval_page::{self, BrowserBinding, escape_html, render_template};
use super::response::{direct_error, direct_server_error, direct_unavailable, security_headers};

/// Canonical path on the authorization server for changing a password.
pub(super) const PASSWORD_CHANGE_PATH: &str = "/change-password";

const PAGE_TEMPLATE: &str = include_str!("password_change_page/page.html");

pub(super) async fn get(
    State(state): State<AuthorizationServerHttpState>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    if !state.settings.is_built_in() {
        return (StatusCode::NOT_FOUND, security_headers()).into_response();
    }
    let Ok(Some(raw_ticket)) = parse_query(raw_query.as_deref().unwrap_or_default()) else {
        return invalid_ticket_response(&state);
    };
    let now = state.clock.now();
    let Some(opened) =
        PasswordChangeTicket::open(state.settings.handshake_keys(), raw_ticket.as_bytes(), now)
    else {
        return invalid_ticket_response(&state);
    };
    match state
        .tokens
        .inspect_web_session_password_change(&opened.binding, now)
        .await
    {
        Ok(true) => {}
        Ok(false) => return invalid_ticket_response(&state),
        Err(error) => return failed_inspection_response(&error),
    }
    let Ok(browser_binding) =
        approval_page::browser_binding_for_page(&headers, state.secure_cookies())
    else {
        return direct_server_error("password change page could not be loaded");
    };
    let pending = PendingPasswordChange {
        binding: opened.binding,
        expires_at: opened.expires_at,
    };
    render_form_response(
        &state,
        &pending,
        &browser_binding,
        StatusCode::OK,
        FormNotice::None,
    )
    .unwrap_or_else(|| direct_server_error("password change page could not be loaded"))
}

pub(super) async fn post(
    State(state): State<AuthorizationServerHttpState>,
    request: Request,
) -> Response {
    if !state.settings.is_built_in() {
        return (StatusCode::NOT_FOUND, security_headers()).into_response();
    }
    let Ok(submission) = parse_submission(request, state.issuer(), state.secure_cookies()).await
    else {
        return submission_error();
    };
    let now = state.clock.now();
    let pending = match PendingPasswordChange::open(
        state.settings.handshake_keys(),
        submission.browser_binding.as_bytes(),
        submission.ticket.as_bytes(),
        now,
    ) {
        Some(OpenedPendingPasswordChange::Live(pending)) => pending,
        Some(OpenedPendingPasswordChange::Expired) => return invalid_ticket_response(&state),
        None => return submission_error(),
    };
    let notice = match state
        .tokens
        .change_web_session_password(
            &pending.binding,
            &submission.current_password,
            &submission.new_password,
            now,
        )
        .await
    {
        Ok(PasswordChangeOutcome::Changed) => return completed_response(&state),
        Ok(PasswordChangeOutcome::SessionInactive) => return invalid_ticket_response(&state),
        Ok(PasswordChangeOutcome::Wait(remaining)) => FormNotice::Wait(remaining),
        Ok(PasswordChangeOutcome::WrongCurrentPassword) => FormNotice::WrongCurrentPassword,
        Ok(PasswordChangeOutcome::InvalidNewPassword(refusal)) => {
            FormNotice::InvalidNewPassword(refusal)
        }
        Err(error) => return failed_change_response(&error),
    };
    render_form_response(
        &state,
        &pending,
        &submission.browser_binding,
        StatusCode::BAD_REQUEST,
        notice,
    )
    .unwrap_or_else(|| direct_server_error("password change page could not be rendered"))
}

struct Submission {
    ticket: Zeroizing<String>,
    browser_binding: BrowserBinding,
    current_password: Zeroizing<String>,
    new_password: Zeroizing<String>,
}

#[derive(Clone, Copy)]
enum FormNotice {
    None,
    WrongCurrentPassword,
    Wait(Duration),
    InvalidNewPassword(PasswordRefusal),
}

impl FormNotice {
    fn render(self) -> String {
        let text = match self {
            Self::None => return String::new(),
            Self::WrongCurrentPassword => Cow::Borrowed("The current password is not correct."),
            Self::Wait(remaining) => Cow::Owned(wait_message(remaining)),
            Self::InvalidNewPassword(PasswordRefusal::TooShort) => {
                Cow::Borrowed("Use at least 8 characters for the new password.")
            }
            Self::InvalidNewPassword(PasswordRefusal::TooLong) => {
                Cow::Borrowed("Use at most 256 characters for the new password.")
            }
        };
        format!("\n      <p class=\"notice error\" role=\"alert\">{text}</p>")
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

fn parse_query(raw: &str) -> Result<Option<Zeroizing<String>>, ()> {
    let mut ticket = None;
    query::scan(raw, |name, value| {
        if name == "ticket" {
            ticket = Some(value.into_owned());
        }
    })?;
    match ticket {
        None => Ok(None),
        Some(ticket) => approval_page::parse_base64url_ticket(Some(ticket)).map(Some),
    }
}

async fn parse_submission(
    request: Request,
    expected_origin: &str,
    secure_cookie: bool,
) -> Result<Submission, ()> {
    let form =
        approval_page::read_browser_bound_form(request, expected_origin, secure_cookie).await?;
    let browser_binding = form.browser_binding;
    let body = Zeroizing::new(Vec::from(form.body));
    if std::str::from_utf8(&body).is_err() {
        return Err(());
    }
    let mut ticket = None;
    let mut current_password = None;
    let mut new_password = None;
    for (index, (field, value)) in form_urlencoded::parse(&body).enumerate() {
        if index >= 3 {
            return Err(());
        }
        match field.as_ref() {
            "ticket" if ticket.is_none() => ticket = Some(value.into_owned()),
            "current_password" if current_password.is_none() => {
                current_password = Some(Zeroizing::new(value.into_owned()));
            }
            "new_password" if new_password.is_none() => {
                new_password = Some(Zeroizing::new(value.into_owned()));
            }
            _ => return Err(()),
        }
    }
    let ticket = approval_page::parse_base64url_ticket(ticket)?;
    Ok(Submission {
        ticket,
        browser_binding,
        current_password: current_password.ok_or(())?,
        new_password: new_password.ok_or(())?,
    })
}

fn render_form_response(
    state: &AuthorizationServerHttpState,
    pending: &PendingPasswordChange,
    browser_binding: &BrowserBinding,
    status: StatusCode,
    notice: FormNotice,
) -> Option<Response> {
    let ticket = pending
        .seal(state.settings.handshake_keys(), browser_binding.as_bytes())
        .ok()?;
    let notice_html = notice.render();
    let mut form = String::new();
    // Omit HTML `minlength`/`maxlength` so browsers do not count UTF-16 code
    // units or silently truncate pasted Unicode passwords; `NewPassword::parse`
    // enforces 8..=256 NFC Unicode scalar values on the server.
    let _infallible = write!(
        form,
        "\n      <form class=\"sign-in-form\" method=\"post\" action=\"{PASSWORD_CHANGE_PATH}\">\
         \n        <input type=\"hidden\" name=\"ticket\" value=\"{}\">\
         \n        <div class=\"field\">\
         \n          <label for=\"current-password\">Current password</label>\
         \n          <input id=\"current-password\" name=\"current_password\" type=\"password\" autocomplete=\"current-password\" required>\
         \n        </div>\
         \n        <div class=\"field\">\
         \n          <label for=\"new-password\">New password</label>\
         \n          <input id=\"new-password\" name=\"new_password\" type=\"password\" autocomplete=\"new-password\" required>\
         \n        </div>\
         \n        <button class=\"primary\" type=\"submit\">Change password</button>\
         \n      </form>\
         \n      <p class=\"recovery\">Forgot your password? Ask an organization owner for a new link.</p>",
        escape_html(&ticket),
    );
    let body = render_page(
        "Change password",
        "Change your password",
        "\n        <p>Every other connected client signs in again.</p>",
        &notice_html,
        &form,
    )?;
    let mut response = approval_page::html_page_with_status(status, body);
    response.headers_mut().insert(
        header::SET_COOKIE,
        approval_page::approval_cookie_header(browser_binding, state.secure_cookies())?,
    );
    Some(response)
}

fn completed_response(state: &AuthorizationServerHttpState) -> Response {
    let action = back_to_coral_link(state);
    render_page(
        "Password changed",
        "Your password is changed",
        "\n        <p>Every other connected client signs in again.</p>",
        "",
        &action,
    )
    .map_or_else(
        || direct_server_error("password change page could not be rendered"),
        approval_page::html_page,
    )
}

fn invalid_ticket_response(state: &AuthorizationServerHttpState) -> Response {
    let action = back_to_coral_link(state);
    render_page(
        "Cannot change password",
        "This link cannot be used",
        "\n        <p>Open Coral to try again.</p>",
        "",
        &action,
    )
    .map_or_else(
        || direct_server_error("password change page could not be rendered"),
        |body| approval_page::html_page_with_status(StatusCode::BAD_REQUEST, body),
    )
}

fn back_to_coral_link(state: &AuthorizationServerHttpState) -> String {
    state
        .settings
        .authorization_server()
        .web_home_url()
        .map_or_else(String::new, |url| {
            format!(
                "\n      <a class=\"connect\" href=\"{}\">Back to Coral</a>",
                escape_html(url)
            )
        })
}

fn render_page(
    title: &str,
    heading: &str,
    intro: &str,
    notice: &str,
    body: &str,
) -> Option<String> {
    render_template(PAGE_TEMPLATE, |slot| {
        Some(match slot {
            "title" => Cow::Borrowed(title),
            "heading" => Cow::Borrowed(heading),
            "intro" => Cow::Borrowed(intro),
            "notice" => Cow::Borrowed(notice),
            "body" => Cow::Borrowed(body),
            _ => return None,
        })
    })
}

fn submission_error() -> Response {
    direct_error("invalid_request", "password change submission is invalid")
}

fn failed_inspection_response(error: &PasswordChangeError) -> Response {
    tracing::warn!(
        error.type = safe::kind(error.code()),
        "Password-change page could not inspect the Web Session"
    );
    password_change_error_response(error, "password change page could not be loaded")
}

fn failed_change_response(error: &PasswordChangeError) -> Response {
    tracing::warn!(
        error.type = safe::kind(error.code()),
        "Password-change page could not update the Sign-in Credential"
    );
    password_change_error_response(error, "password could not be changed")
}

fn password_change_error_response(
    error: &PasswordChangeError,
    failed_description: &'static str,
) -> Response {
    if error
        .database_error()
        .is_some_and(coral_db::Error::is_unanswered)
    {
        direct_unavailable("password change is temporarily unavailable")
    } else {
        direct_server_error(failed_description)
    }
}

#[cfg(test)]
#[expect(
    clippy::indexing_slicing,
    reason = "tests index the JSON responses they just received"
)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use coral_auth::UserDirectory;
    use coral_auth::authorization_codes::{AuthorizationGrant, CodeRedemption};
    use coral_auth::sign_in_credentials::{self, PasswordCheck};
    use coral_auth::user_tokens::AccessTarget;
    use coral_db::UnixNanos;
    use coral_test_support::{ManualClock, TestDatabase};
    use coral_workspace::{TraceId, UserId};
    use reqwest::StatusCode;
    use reqwest::header::{CONTENT_TYPE, COOKIE, ORIGIN};
    use serde_json::Value;
    use tracing_subscriber::layer::SubscriberExt as _;
    use url::form_urlencoded;

    use super::{AuthorizationServerHttpState, PASSWORD_CHANGE_PATH, parse_query};
    use crate::auth::authorization_server::RunningCoralAuthorizationServer;
    use crate::auth::authorization_server::test_state::{
        assert_approval_page_headers, assert_script_free_styled_html, authenticated, browser,
        built_in_http_state, cookie_pair, database, http_state, serve, ticket_from_page,
    };
    use crate::auth::authorization_server::web_session::PASSWORD_TICKET_LIFETIME;
    use crate::auth::query;
    use crate::auth::test_config::AUTH_ISSUER;

    const NOW: UnixNanos = UnixNanos::new(1_800_000_000_000_000_000);
    const WEB: &str = "https://reef.example.test";
    const REEF_CLIENT: &str = "https://reef.example.test/.well-known/oauth-client";
    const MCP_RESOURCE: &str = "https://mcp.example.test";
    const MCP_CLIENT: &str = "https://mcp-client.example.test/.well-known/oauth-client";
    const REDIRECT: &str = "https://reef.example.test/auth/callback";
    const INITIAL_PW: &str = "correct horse battery staple";
    const NEW_PW: &str = "new-horse-battery-staple";

    struct Harness {
        fixture: TestDatabase,
        clock: Arc<ManualClock>,
        state: AuthorizationServerHttpState,
        server: RunningCoralAuthorizationServer,
        http: reqwest::Client,
        user_id: UserId,
    }

    impl Harness {
        async fn start(extra: &str) -> Self {
            let fixture = database().await;
            let owner = UserDirectory::new(fixture.database())
                .create_first_owner(
                    "ada@example.test",
                    "Ada",
                    INITIAL_PW,
                    NOW,
                    TraceId::current_or_new(),
                )
                .await
                .unwrap();
            let clock = Arc::new(ManualClock::starting_at(NOW));
            let state = built_in_http_state(&fixture, clock.clone(), extra, &[WEB, MCP_RESOURCE]);
            let server = serve(state.clone()).await;
            Self {
                fixture,
                clock,
                state,
                server,
                http: browser(),
                user_id: owner.user_id().clone(),
            }
        }

        fn url(&self, path: &str) -> String {
            format!("{}{path}", self.server.endpoint_uri())
        }

        async fn issue_refresh(
            &self,
            tag: &str,
            client_id: &str,
            resource: &str,
            target: AccessTarget,
        ) -> String {
            let code = format!("code-{tag}");
            let grant = AuthorizationGrant {
                user_id: self.user_id.to_string(),
                client_id: client_id.into(),
                redirect_uri: REDIRECT.into(),
                code_challenge: "challenge".into(),
                resource: resource.into(),
                workspace_id: None,
                refresh_eligible: true,
            };
            self.state
                .codes
                .issue(&code, &format!("s-{tag}"), &grant, NOW)
                .await
                .unwrap();
            let client = authenticated(self.fixture.database(), client_id).await;
            let red = CodeRedemption {
                client: &client,
                redirect_uri: REDIRECT,
                code_challenge: "challenge",
                resource,
            };
            self.state
                .tokens
                .redeem_code(&code, red, target, NOW)
                .await
                .unwrap()
                .refresh_token
                .unwrap()
                .expose()
                .into()
        }

        async fn reef_session(&self, tag: &str) -> String {
            let rt = self
                .issue_refresh(tag, REEF_CLIENT, WEB, AccessTarget::Reef)
                .await;
            let client = authenticated(self.fixture.database(), REEF_CLIENT).await;
            self.state
                .tokens
                .start_web_session(&rt, &client, Duration::from_secs(3600), NOW)
                .await
                .unwrap()
                .handle
                .expose()
                .into()
        }

        async fn mcp_refresh(&self) -> String {
            self.issue_refresh("mcp", MCP_CLIENT, MCP_RESOURCE, AccessTarget::Resource)
                .await
        }

        async fn ticket(&self, session: &str) -> (String, String) {
            let body = format!("session={session}&client_id={REEF_CLIENT}");
            let res = self
                .http
                .post(self.url("/oauth/session/password-ticket"))
                .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            let json: Value = res.json().await.unwrap();
            (
                json["ticket"].as_str().unwrap().into(),
                json["url"].as_str().unwrap().into(),
            )
        }

        async fn get_page(&self, url_ticket: &str) -> reqwest::Response {
            self.http
                .get(self.url(&format!("{PASSWORD_CHANGE_PATH}?ticket={url_ticket}")))
                .send()
                .await
                .unwrap()
        }

        async fn load_form(&self, url_ticket: &str) -> (String, String) {
            let res = self.get_page(url_ticket).await;
            assert_eq!(res.status(), StatusCode::OK);
            assert_approval_page_headers(res.headers(), "GET /change-password");
            let cookie = cookie_pair(&res, "__Host-coral_oauth_approval");
            let html = res.text().await.unwrap();
            assert_form_html(&html, "GET /change-password");
            assert!(!html.contains("role=\"alert\""));
            (cookie, ticket_from_page(&html))
        }

        async fn submit(
            &self,
            cookie: &str,
            ticket: &str,
            current: &str,
            new_pw: &str,
        ) -> reqwest::Response {
            let body = form_urlencoded::Serializer::new(String::new())
                .extend_pairs([
                    ("ticket", ticket),
                    ("current_password", current),
                    ("new_password", new_pw),
                ])
                .finish();
            self.http
                .post(self.url(PASSWORD_CHANGE_PATH))
                .header(ORIGIN, AUTH_ISSUER)
                .header(COOKIE, cookie)
                .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(body)
                .send()
                .await
                .unwrap()
        }

        async fn form_status(&self, path: &str, body: String) -> StatusCode {
            self.http
                .post(self.url(path))
                .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(body)
                .send()
                .await
                .unwrap()
                .status()
        }

        async fn shutdown(self) {
            self.server.shutdown().await.unwrap();
        }
    }

    fn assert_form_html(html: &str, case: &str) {
        assert_script_free_styled_html(html, case);
        for banned in ["minlength", "maxlength"] {
            assert!(
                !html.to_ascii_lowercase().contains(banned),
                "{case}: {banned}"
            );
        }
        for expected in [
            "action=\"/change-password\"",
            "name=\"current_password\"",
            "autocomplete=\"current-password\"",
            "name=\"new_password\"",
            "autocomplete=\"new-password\"",
            "type=\"submit\">Change password</button>",
            "Forgot your password? Ask an organization owner for a new link.",
        ] {
            assert!(html.contains(expected), "{case}: missing {expected}");
        }
    }

    async fn assert_invalid_link(res: reqwest::Response, case: &str) {
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{case}");
        assert_approval_page_headers(res.headers(), case);
        let html = res.text().await.unwrap();
        assert_script_free_styled_html(&html, case);
        assert!(
            html.contains("This link cannot be used") && html.contains("Open Coral to try again."),
            "{case}: {html}"
        );
    }

    #[test]
    fn malformed_queries_are_bounded() {
        for raw in query::rejected_queries() {
            parse_query(&raw).expect_err("accepted malformed query");
        }
        for bad in ["ticket=abc&%74icket=def", "ticket=not base64!", "ticket="] {
            parse_query(bad).unwrap_err();
        }
        assert_eq!(parse_query("").unwrap(), None);
    }

    #[tokio::test]
    async fn full_flow_changes_password_ends_other_grants_and_keeps_initiating_reef_session() {
        let h = Harness::start(&format!("[listeners.web]\npublic_url = '{WEB}'\n")).await;
        let reef_session = h.reef_session("r1").await;
        let other_session = h.reef_session("r2").await;
        let mcp_refresh = h.mcp_refresh().await;

        let (url_ticket, ticket_url) = h.ticket(&reef_session).await;
        assert_eq!(
            ticket_url,
            format!("{AUTH_ISSUER}{PASSWORD_CHANGE_PATH}?ticket={url_ticket}")
        );
        let (cookie, form_ticket) = h.load_form(&url_ticket).await;

        let ok = h.submit(&cookie, &form_ticket, INITIAL_PW, NEW_PW).await;
        assert_eq!(ok.status(), StatusCode::OK);
        assert_approval_page_headers(ok.headers(), "POST success");
        let html = ok.text().await.unwrap();
        assert_script_free_styled_html(&html, "completion");
        assert!(html.contains("Your password is changed"));
        assert!(html.contains(&format!(
            "<a class=\"connect\" href=\"{WEB}\">Back to Coral</a>"
        )));
        assert!(!html.contains(INITIAL_PW) && !html.contains(NEW_PW));

        assert_eq!(
            h.form_status(
                "/oauth/token",
                format!(
                    "grant_type=refresh_token&refresh_token={mcp_refresh}&client_id={MCP_CLIENT}"
                )
            )
            .await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            h.form_status(
                "/oauth/session/token",
                format!("session={other_session}&client_id={REEF_CLIENT}")
            )
            .await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            h.form_status(
                "/oauth/session/token",
                format!("session={reef_session}&client_id={REEF_CLIENT}")
            )
            .await,
            StatusCode::OK
        );
        assert_eq!(
            sign_in_credentials::check(&h.fixture.database(), &h.user_id, NEW_PW)
                .await
                .unwrap(),
            PasswordCheck::Matches
        );

        assert_invalid_link(h.get_page(&url_ticket).await, "replay GET").await;
        assert_invalid_link(
            h.submit(&cookie, &form_ticket, NEW_PW, "third-password")
                .await,
            "replay POST",
        )
        .await;
        h.shutdown().await;
    }

    #[tokio::test]
    async fn form_notices_project_wrong_password_waits_and_new_password_length_rules() {
        let h = Harness::start("").await;
        let reef_session = h.reef_session("r1").await;
        let mcp_refresh = h.mcp_refresh().await;
        let (url_ticket, _) = h.ticket(&reef_session).await;
        let (cookie, mut form_ticket) = h.load_form(&url_ticket).await;

        let wrong = h
            .submit(&cookie, &form_ticket, "wrong-current-pw", NEW_PW)
            .await;
        assert_eq!(wrong.status(), StatusCode::BAD_REQUEST);
        let html = wrong.text().await.unwrap();
        assert_form_html(&html, "wrong password");
        assert!(html.contains("The current password is not correct."));
        assert!(!html.contains("wrong-current-pw") && !html.contains(NEW_PW));
        form_ticket = ticket_from_page(&html);

        let now_ns = NOW.get();
        for (attempts, expected) in [
            (5, "Too many attempts. Wait 1 second, then try again."),
            (6, "Too many attempts. Wait 2 seconds, then try again."),
        ] {
            let sql = format!(
                "UPDATE sign_in_credentials SET failed_attempts = {attempts}, last_failed_at_unix_nanos = {now_ns}"
            );
            h.fixture.execute_fixture_sql(&sql).await.unwrap();
            let waiting = h.submit(&cookie, &form_ticket, INITIAL_PW, NEW_PW).await;
            assert_eq!(waiting.status(), StatusCode::BAD_REQUEST);
            let html = waiting.text().await.unwrap();
            assert!(html.contains(expected), "{html}");
            form_ticket = ticket_from_page(&html);
        }
        h.fixture.execute_fixture_sql("UPDATE sign_in_credentials SET failed_attempts = 0, last_failed_at_unix_nanos = NULL").await.unwrap();

        let too_long = "a".repeat(257);
        for (bad_new, expected) in [
            ("short77", "Use at least 8 characters for the new password."),
            (
                &too_long,
                "Use at most 256 characters for the new password.",
            ),
        ] {
            let res = h.submit(&cookie, &form_ticket, INITIAL_PW, bad_new).await;
            assert_eq!(res.status(), StatusCode::BAD_REQUEST);
            let html = res.text().await.unwrap();
            assert_form_html(&html, expected);
            assert!(html.contains(expected) && !html.contains(bad_new));
            form_ticket = ticket_from_page(&html);
        }
        assert_eq!(
            h.form_status(
                "/oauth/token",
                format!(
                    "grant_type=refresh_token&refresh_token={mcp_refresh}&client_id={MCP_CLIENT}"
                )
            )
            .await,
            StatusCode::OK
        );
        h.shutdown().await;
    }

    #[tokio::test]
    async fn expired_ticket_ended_session_non_built_in_mode_and_csrf_refusals_change_nothing() {
        let h = Harness::start("").await;
        let reef_session = h.reef_session("r1").await;
        let (url_ticket, _) = h.ticket(&reef_session).await;
        let (cookie, form_ticket) = h.load_form(&url_ticket).await;
        let (other_cookie, _) = h.load_form(&url_ticket).await;

        assert_csrf_and_malformed_posts(&h, &url_ticket, &cookie, &other_cookie, &form_ticket)
            .await;

        h.clock.advance(Duration::from_mins(4));
        let retry = h.submit(&cookie, &form_ticket, INITIAL_PW, "short").await;
        let refreshed = ticket_from_page(&retry.text().await.unwrap());
        h.clock.advance(
            PASSWORD_TICKET_LIFETIME
                .checked_sub(Duration::from_mins(4))
                .unwrap(),
        );

        assert_invalid_link(h.get_page(&url_ticket).await, "expired GET").await;
        assert_invalid_link(
            h.submit(&cookie, &refreshed, INITIAL_PW, NEW_PW).await,
            "expired POST",
        )
        .await;

        let (live_url, _) = h.ticket(&reef_session).await;
        let (live_cookie, live_form) = h.load_form(&live_url).await;
        assert_oidc_mode_returns_not_found(&h, &live_url, &live_cookie).await;

        assert_eq!(
            h.form_status(
                "/oauth/session/end",
                format!("session={reef_session}&client_id={REEF_CLIENT}")
            )
            .await,
            StatusCode::OK
        );
        assert_invalid_link(
            h.submit(&live_cookie, &live_form, INITIAL_PW, NEW_PW).await,
            "ended session",
        )
        .await;
        assert_eq!(
            sign_in_credentials::check(&h.fixture.database(), &h.user_id, INITIAL_PW)
                .await
                .unwrap(),
            PasswordCheck::Matches
        );
        h.shutdown().await;
    }

    async fn assert_csrf_and_malformed_posts(
        h: &Harness,
        url_ticket: &str,
        cookie: &str,
        other_cookie: &str,
        form_ticket: &str,
    ) {
        let mut tampered = form_ticket.as_bytes().to_vec();
        let mid = tampered.len() / 2;
        tampered[mid] = if tampered[mid] == b'A' { b'B' } else { b'A' };
        let tampered = String::from_utf8(tampered).unwrap();
        let good =
            format!("ticket={form_ticket}&current_password={INITIAL_PW}&new_password={NEW_PW}");
        let url_as_form =
            format!("ticket={url_ticket}&current_password={INITIAL_PW}&new_password={NEW_PW}");
        let bad_ticket =
            format!("ticket={tampered}&current_password={INITIAL_PW}&new_password={NEW_PW}");
        let dup = format!(
            "ticket={form_ticket}&current_password=a&new_password={NEW_PW}&%6eew_password={NEW_PW}"
        );
        let missing = format!("ticket={form_ticket}&new_password={NEW_PW}");
        let ct = "application/x-www-form-urlencoded";

        for (case, origin, sent_cookie, content_type, body) in [
            ("missing Origin", None, Some(cookie), ct, good.as_str()),
            (
                "cross-origin",
                Some("https://evil.example.test"),
                Some(cookie),
                ct,
                &good,
            ),
            ("missing cookie", Some(AUTH_ISSUER), None, ct, &good),
            (
                "other cookie",
                Some(AUTH_ISSUER),
                Some(other_cookie),
                ct,
                &good,
            ),
            (
                "tampered ticket",
                Some(AUTH_ISSUER),
                Some(cookie),
                ct,
                &bad_ticket,
            ),
            (
                "URL ticket on POST",
                Some(AUTH_ISSUER),
                Some(cookie),
                ct,
                &url_as_form,
            ),
            (
                "wrong Content-Type",
                Some(AUTH_ISSUER),
                Some(cookie),
                "text/plain",
                &good,
            ),
            ("duplicate field", Some(AUTH_ISSUER), Some(cookie), ct, &dup),
            (
                "missing field",
                Some(AUTH_ISSUER),
                Some(cookie),
                ct,
                &missing,
            ),
        ] {
            let mut req = h
                .http
                .post(h.url(PASSWORD_CHANGE_PATH))
                .header(CONTENT_TYPE, content_type)
                .body(body.to_owned());
            if let Some(o) = origin {
                req = req.header(ORIGIN, o);
            }
            if let Some(c) = sent_cookie {
                req = req.header(COOKIE, c);
            }
            let res = req.send().await.unwrap();
            assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{case}");
            assert_eq!(
                res.json::<Value>().await.unwrap()["error"],
                "invalid_request",
                "{case}"
            );
        }
    }

    async fn assert_oidc_mode_returns_not_found(h: &Harness, url_ticket: &str, cookie: &str) {
        let mut oidc_state = http_state(&h.fixture, "https://idp.example.test", "", &[WEB]);
        oidc_state.clock = h.clock.clone();
        let oidc = serve(oidc_state).await;
        let base = oidc.endpoint_uri();
        assert_eq!(
            h.http
                .post(format!("{base}/oauth/session/password-ticket"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            h.http
                .get(format!("{base}{PASSWORD_CHANGE_PATH}?ticket={url_ticket}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            h.http
                .post(format!("{base}{PASSWORD_CHANGE_PATH}"))
                .header(ORIGIN, AUTH_ISSUER)
                .header(COOKIE, cookie)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
        oidc.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn omits_return_link_without_web_listener_and_leaks_no_secrets_to_telemetry() {
        let export = coral_telemetry::testing::ExportCapture::default();
        let spans = coral_telemetry::testing::SpanCapture::exporting_to(&export);
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(export.log_layer())
                .with(spans.layer()),
        );

        let h = Harness::start("").await;
        let reef_session = h.reef_session("r1").await;
        let (url_ticket, _) = h.ticket(&reef_session).await;
        let (cookie, form_ticket) = h.load_form(&url_ticket).await;
        let wrong_secret = "wrong-secret-42";
        let wrong = h.submit(&cookie, &form_ticket, wrong_secret, NEW_PW).await;
        let form_ticket = ticket_from_page(&wrong.text().await.unwrap());

        h.fixture
            .execute_fixture_sql("ALTER TABLE oauth_web_sessions RENAME TO web_sessions_away")
            .await
            .unwrap();
        assert!(h.get_page(&url_ticket).await.status().is_server_error());
        assert!(
            h.submit(&cookie, &form_ticket, INITIAL_PW, NEW_PW)
                .await
                .status()
                .is_server_error()
        );
        h.fixture
            .execute_fixture_sql("ALTER TABLE web_sessions_away RENAME TO oauth_web_sessions")
            .await
            .unwrap();

        let ok = h.submit(&cookie, &form_ticket, INITIAL_PW, NEW_PW).await;
        assert_eq!(ok.status(), StatusCode::OK);
        let done_html = ok.text().await.unwrap();
        assert!(
            done_html.contains("Your password is changed") && !done_html.contains("Back to Coral")
        );

        let telemetry = export.text();
        for secret in [
            INITIAL_PW,
            NEW_PW,
            wrong_secret,
            &reef_session,
            &url_ticket,
            &form_ticket,
        ] {
            assert!(!telemetry.contains(secret), "leaked {secret}: {telemetry}");
        }
        h.shutdown().await;
    }
}

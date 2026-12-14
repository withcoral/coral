//! The authorization-server page behind a Credential Link (ADR 0045).
//!
//! `GET /credential-link?value=<link>` inspects a Credential Link without
//! consuming it and renders the password-setting form when usable.
//! `POST /credential-link` validates `Origin`, the browser-binding cookie, and
//! a short-lived sealed ticket, validates the submitted name and password,
//! consumes the link atomically, and renders the completion page.

use std::borrow::Cow;
use std::fmt::{self, Write as _};

use axum::extract::{RawQuery, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use coral_auth::credential_links::{
    self, CredentialLinkEligibility, CredentialLinkError, InspectedCredentialLink,
};
use coral_auth::sign_in_credentials::{NewPassword, PasswordRefusal};
use coral_db::UnixNanos;
use coral_telemetry::safe;
use coral_workspace::ProfileName;
use url::{Url, form_urlencoded};
use zeroize::Zeroizing;

use super::super::query;
use super::super::sealed_handshake::PendingCredentialLink;
use super::AuthorizationServerHttpState;
use super::approval_page::{self, BrowserBinding, escape_html, render_template};
use super::response::{direct_error, direct_server_error};

/// Canonical path on the authorization server for the page behind a Credential Link.
pub const CREDENTIAL_LINK_PATH: &str = "/credential-link";

const PAGE_TEMPLATE: &str = include_str!("credential_link_page/page.html");

/// The full URL behind a Credential Link, carrying its secret value once.
pub struct CredentialLinkUrl(Zeroizing<String>);

impl CredentialLinkUrl {
    /// Exposes the complete URL string (`<auth_public_url>/credential-link?value=<value>`).
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for CredentialLinkUrl {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CredentialLinkUrl(<redacted>)")
    }
}

/// Builds the full URL behind a Credential Link for an authorization server at
/// `auth_public_url` (`<auth_public_url>/credential-link?value=<value>`).
#[must_use]
pub fn credential_link_url(auth_public_url: &Url, value: &str) -> CredentialLinkUrl {
    let mut url = auth_public_url.clone();
    url.set_path(CREDENTIAL_LINK_PATH);
    url.set_fragment(None);
    url.query_pairs_mut().clear().append_pair("value", value);
    CredentialLinkUrl(Zeroizing::new(url.into()))
}

/// Inspects a Credential Link without consuming it and renders the form when usable.
pub(super) async fn get(
    State(state): State<AuthorizationServerHttpState>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let Ok(Some(link_value)) = parse_query(raw_query.as_deref().unwrap_or_default()) else {
        return invalid_link_response();
    };
    let now = state.clock.now();
    let inspected = match inspect_for_page(&state, &link_value, now).await {
        Ok(inspected) => inspected,
        Err(response) => return response,
    };
    let Ok(browser_binding) =
        approval_page::browser_binding_for_page(&headers, state.secure_cookies())
    else {
        return direct_server_error("credential link could not be loaded");
    };
    render_form_response(
        &state,
        &PendingCredentialLink::new(link_value),
        &browser_binding,
        &inspected,
        FormView::Initial,
        now,
    )
    .unwrap_or_else(|| direct_server_error("credential link could not be loaded"))
}

/// Validates the browser-bound ticket and form inputs, consumes the Credential
/// Link atomically, and renders the completion page.
pub(super) async fn post(
    State(state): State<AuthorizationServerHttpState>,
    request: Request,
) -> Response {
    let Ok(submission) = parse_submission(request, state.issuer(), state.secure_cookies()).await
    else {
        return submission_error();
    };
    let now = state.clock.now();
    let Some(pending) = PendingCredentialLink::open(
        state.settings.handshake_keys(),
        submission.browser_binding.as_bytes(),
        submission.ticket.as_bytes(),
        now.whole_seconds(),
    ) else {
        return submission_error();
    };
    let (name, password) = match validate_inputs(&submission.name, &submission.password) {
        Ok(validated) => validated,
        Err(message) => {
            let inspected = match inspect_for_page(&state, pending.link_value(), now).await {
                Ok(inspected) => inspected,
                Err(response) => return response,
            };
            return render_form_response(
                &state,
                &pending,
                &submission.browser_binding,
                &inspected,
                FormView::ValidationError {
                    submitted_name: &submission.name,
                    message,
                },
                now,
            )
            .unwrap_or_else(|| direct_server_error("credential link could not be loaded"));
        }
    };
    let eligibility = state.credential_link_eligibility();
    match coral_administration::consume_credential_link(
        &state.database,
        pending.link_value(),
        &name,
        &password,
        eligibility,
        now,
    )
    .await
    {
        Ok(_user_id) => completed_response(
            eligibility,
            state.settings.authorization_server().fresh_sign_in_url(),
        ),
        Err(CredentialLinkError::InvalidLink) => invalid_link_response(),
        Err(error) => {
            tracing::warn!(
                error.type = safe::kind(store_error_code(&error)),
                "Credential Link consumption failed"
            );
            direct_server_error("password could not be set")
        }
    }
}

async fn inspect_for_page(
    state: &AuthorizationServerHttpState,
    link_value: &str,
    now: UnixNanos,
) -> Result<InspectedCredentialLink, Response> {
    credential_links::inspect(
        &state.database,
        link_value,
        state.credential_link_eligibility(),
        now,
    )
    .await
    .map_err(|error| match error {
        CredentialLinkError::InvalidLink => invalid_link_response(),
        other => {
            tracing::warn!(
                error.type = safe::kind(store_error_code(&other)),
                "Credential Link inspection failed"
            );
            direct_server_error("credential link could not be loaded")
        }
    })
}

#[derive(Clone, Copy)]
enum FormView<'a> {
    Initial,
    ValidationError {
        submitted_name: &'a str,
        message: &'static str,
    },
}

struct Submission {
    ticket: Zeroizing<String>,
    browser_binding: BrowserBinding,
    name: String,
    password: Zeroizing<String>,
}

fn parse_query(raw: &str) -> Result<Option<Zeroizing<String>>, ()> {
    let mut value = None;
    query::scan(raw, |name, raw_value| {
        if name == "value" && !raw_value.is_empty() {
            value = Some(Zeroizing::new(raw_value.into_owned()));
        }
    })?;
    Ok(value)
}

async fn parse_submission(
    request: Request,
    expected_origin: &str,
    secure_cookie: bool,
) -> Result<Submission, ()> {
    let form =
        approval_page::read_browser_bound_form(request, expected_origin, secure_cookie).await?;
    let mut ticket = None;
    let mut name = None;
    let mut password = None;
    for (index, (field, value)) in form_urlencoded::parse(&form.body).enumerate() {
        if index >= 3 {
            return Err(());
        }
        match field.as_ref() {
            "ticket" if ticket.is_none() => ticket = Some(value.into_owned()),
            "name" if name.is_none() => name = Some(value.into_owned()),
            "password" if password.is_none() => password = Some(Zeroizing::new(value.into_owned())),
            _ => return Err(()),
        }
    }
    let ticket = approval_page::parse_base64url_ticket(ticket)?;
    Ok(Submission {
        ticket,
        browser_binding: form.browser_binding,
        name: name.ok_or(())?,
        password: password.ok_or(())?,
    })
}

fn validate_inputs(name: &str, password: &str) -> Result<(ProfileName, NewPassword), &'static str> {
    let name = ProfileName::parse(name)
        .map_err(|_error| "Enter a name with up to 256 characters and no control characters.")?;
    let password = NewPassword::parse(password).map_err(password_validation_message)?;
    Ok((name, password))
}

const fn password_validation_message(refusal: PasswordRefusal) -> &'static str {
    match refusal {
        PasswordRefusal::TooShort => "Use at least 8 characters.",
        PasswordRefusal::TooLong => "Use at most 256 characters.",
    }
}

fn render_form_response(
    state: &AuthorizationServerHttpState,
    pending: &PendingCredentialLink,
    browser_binding: &BrowserBinding,
    inspected: &InspectedCredentialLink,
    view: FormView<'_>,
    now: UnixNanos,
) -> Option<Response> {
    let (status, name_value, error_message) = match view {
        FormView::Initial => (
            StatusCode::OK,
            inspected.name.as_deref().unwrap_or(""),
            None,
        ),
        FormView::ValidationError {
            submitted_name,
            message,
        } => (StatusCode::BAD_REQUEST, submitted_name, Some(message)),
    };
    let expires_at = now.whole_seconds() + approval_page::APPROVAL_MAX_AGE_SECONDS;
    let ticket = pending
        .seal(
            state.settings.handshake_keys(),
            browser_binding.as_bytes(),
            expires_at,
        )
        .ok()?;
    let (title, heading) = if inspected.has_sign_in_credential {
        ("Set a new password", "Set a new password")
    } else {
        ("Set your password", "Set your password")
    };
    let mut intro = String::new();
    if let Some(email) = inspected.email.as_deref() {
        let escaped = escape_html(email);
        let _infallible = match state.credential_link_eligibility() {
            CredentialLinkEligibility::AnyMember => {
                write!(
                    intro,
                    "\n        <p>Use <bdi>{escaped}</bdi> to sign in.</p>"
                )
            }
            CredentialLinkEligibility::UnjoinedCredentialHolder => write!(
                intro,
                "\n        <p>Your email is <bdi>{escaped}</bdi>. Use it with this password to join after you sign in.</p>"
            ),
        };
    }
    if inspected.has_sign_in_credential {
        intro.push_str("\n        <p>Every connected client signs in again.</p>");
    }
    let mut form = String::new();
    let _infallible = write!(
        form,
        "\n      <form class=\"sign-in-form\" method=\"post\" action=\"{CREDENTIAL_LINK_PATH}\">\
         \n        <input type=\"hidden\" name=\"ticket\" value=\"{}\">",
        escape_html(&ticket),
    );
    if let Some(message) = error_message {
        let _infallible = write!(form, "\n        <p role=\"alert\">{message}</p>");
    }
    // Omit HTML `minlength`/`maxlength` so browsers do not count UTF-16 code
    // units or silently truncate pasted Unicode passwords; server validation
    // enforces NFC Unicode scalar-value bounds.
    let _infallible = write!(
        form,
        "\n        <div class=\"field\">\
         \n          <label for=\"name\">Name</label>\
         \n          <input id=\"name\" name=\"name\" type=\"text\" value=\"{}\" autocomplete=\"name\" required>\
         \n        </div>\
         \n        <div class=\"field\">\
         \n          <label for=\"password\">Password</label>\
         \n          <input id=\"password\" name=\"password\" type=\"password\" autocomplete=\"new-password\" required>\
         \n        </div>\
         \n        <button class=\"primary\" type=\"submit\">Set password</button>\
         \n      </form>",
        escape_html(name_value),
    );
    let body = render_page(title, heading, &intro, &form)?;
    let mut response = approval_page::html_page_with_status(status, body);
    response.headers_mut().insert(
        header::SET_COOKIE,
        approval_page::approval_cookie_header(browser_binding, state.secure_cookies())?,
    );
    Some(response)
}

fn completed_response(
    eligibility: CredentialLinkEligibility,
    fresh_sign_in_url: Option<&str>,
) -> Response {
    let intro = match (eligibility, fresh_sign_in_url) {
        (CredentialLinkEligibility::AnyMember, Some(_)) => {
            "\n        <p>Sign in with your email and new password.</p>"
        }
        (CredentialLinkEligibility::AnyMember, None) => {
            "\n        <p>Sign in from your client with your email and new password.</p>"
        }
        (CredentialLinkEligibility::UnjoinedCredentialHolder, _) => {
            "\n        <p>Sign in with your identity provider. Then enter your email and new password to join.</p>"
        }
    };
    let body = fresh_sign_in_url.map_or_else(String::new, |url| {
        format!(
            "\n      <a class=\"connect\" href=\"{}\">Sign in</a>",
            escape_html(url)
        )
    });
    render_page("Password set", "Your password is set", intro, &body).map_or_else(
        || direct_server_error("password page could not be rendered"),
        approval_page::html_page,
    )
}

fn invalid_link_response() -> Response {
    render_page(
        "Link cannot be used",
        "This link cannot be used",
        "\n        <p>Ask an organization owner for a new link.</p>",
        "",
    )
    .map_or_else(
        || direct_server_error("credential link page could not be rendered"),
        |body| approval_page::html_page_with_status(StatusCode::BAD_REQUEST, body),
    )
}

fn render_page(title: &str, heading: &str, intro: &str, body: &str) -> Option<String> {
    render_template(PAGE_TEMPLATE, |slot| {
        Some(match slot {
            "title" => Cow::Borrowed(title),
            "heading" => Cow::Borrowed(heading),
            "intro" => Cow::Borrowed(intro),
            "body" => Cow::Borrowed(body),
            _ => return None,
        })
    })
}

fn submission_error() -> Response {
    direct_error(
        "invalid_request",
        "credential link submission is invalid or expired",
    )
}

fn store_error_code(error: &CredentialLinkError) -> &'static str {
    if let Some(database) = error.database_error() {
        return database.code();
    }
    if error.workspace_refusal().is_some() {
        return "workspace_refusal";
    }
    match error {
        CredentialLinkError::InvalidLink => "invalid_link",
        CredentialLinkError::NotAllowedBySignIn => "not_allowed_by_sign_in",
        CredentialLinkError::Database(database) => database.code(),
        CredentialLinkError::Organization(_) => "organization",
        CredentialLinkError::Hashing => "hashing",
        CredentialLinkError::ClockOutOfRange => "clock_out_of_range",
        CredentialLinkError::Generation => "generation",
        CredentialLinkError::CorruptData => "corrupt_data",
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use coral_auth::authorization_codes::{AuthorizationCodes, AuthorizationGrant, CodeRedemption};
    use coral_auth::credential_links::{self, CREDENTIAL_LINK_LIFETIME};
    use coral_auth::sign_in_credentials::{self, NewPassword, PasswordCheck};
    use coral_auth::user_tokens::{AccessTarget, RefreshRequest, TokenRefusal, UserTokens};
    use coral_auth::{SessionTokenIssuer, UpstreamIdentity, UserDirectory};
    use coral_db::{Clock as _, UnixNanos};
    use coral_test_support::{ManualClock, TestDatabase, change, provision_user};
    use coral_workspace::{
        AuthenticatedUser, EmailAdmission, OrganizationModule, OrganizationRole, ProfileName,
        RequestId, UserId,
    };
    use reqwest::StatusCode;
    use reqwest::header::{CONTENT_TYPE, COOKIE, ORIGIN, SET_COOKIE};
    use url::Url;

    use super::{CREDENTIAL_LINK_PATH, credential_link_url};
    use crate::auth::authorization_server::approval_page::APPROVAL_PAGE_STYLES;
    use crate::auth::authorization_server::test_state::{
        assert_approval_page_headers, authenticated, browser, cookie_pair, database, http_state,
        serve, serve_built_in_mode, test_mode_state, ticket_from_page,
    };
    use crate::auth::query;
    use crate::auth::test_config::AUTH_ISSUER;

    const NOW: UnixNanos = UnixNanos::new(1_800_000_000_000_000_000);
    const WEB: &str = "https://reef.example.test";
    const FIRST_PW: &str = "correct horse battery";
    const SECOND_PW: &str = "staple mountain river";
    const CLIENT_ID: &str = "https://client.example.test/oauth/client.json";
    const REDIRECT_URI: &str = "http://127.0.0.1:14554/callback";
    const RESOURCE: &str = "https://mcp.example.test/mcp";

    struct Harness {
        fixture: TestDatabase,
        clock: Arc<ManualClock>,
        owner: AuthenticatedUser,
        http: reqwest::Client,
    }

    impl Harness {
        async fn new() -> Self {
            let fixture = database().await;
            let owner =
                provision_user(fixture.database(), "user:owner", OrganizationRole::Owner).await;
            Self {
                fixture,
                clock: Arc::new(ManualClock::starting_at(NOW)),
                owner,
                http: browser(),
            }
        }

        async fn invite(&self, email: &str) -> UserId {
            UserDirectory::new(self.fixture.database())
                .create_from_email(
                    &change(self.owner.clone(), 5, '1'),
                    &RequestId::generate(),
                    email,
                    EmailAdmission::On,
                )
                .await
                .expect("invite user")
                .membership
                .user_id()
                .clone()
        }

        async fn create_link(&self, target: &UserId) -> credential_links::IssuedCredentialLink {
            credential_links::create(
                &self.fixture.database(),
                &self.owner,
                target,
                self.clock.now(),
            )
            .await
            .expect("create credential link")
        }

        async fn set_existing_password(&self, user: &UserId, name: &str, pw: &str) {
            let link = self.create_link(user).await;
            credential_links::consume(
                &self.fixture.database(),
                link.value.expose(),
                &ProfileName::parse(name).expect("name"),
                &NewPassword::parse(pw).expect("password"),
                self.clock.now(),
            )
            .await
            .expect("consume initial link");
        }

        async fn check_pw(&self, user: &UserId, pw: &str) -> PasswordCheck {
            sign_in_credentials::check(&self.fixture.database(), user, pw)
                .await
                .expect("check password")
        }

        async fn profile(&self, user: &UserId) -> coral_workspace::UserProfile {
            let db = self.fixture.database();
            let mut tx = db.begin_read_snapshot().await.unwrap();
            let profile =
                OrganizationModule::read_current_member_profile_in_transaction(&mut tx, user)
                    .await
                    .unwrap();
            tx.commit().await.unwrap();
            profile
        }

        async fn issue_refresh_grant(&self, user: &UserId, code: &str) -> (UserTokens, String) {
            let db = self.fixture.database();
            let issuer = SessionTokenIssuer::new(
                Some(AUTH_ISSUER),
                coral_test_support::p256_pkcs8(),
                Duration::from_mins(5),
            )
            .unwrap();
            let client = authenticated(db.clone(), CLIENT_ID).await;
            let grant = AuthorizationGrant {
                user_id: user.as_str().to_owned(),
                client_id: client.client_id().to_owned(),
                redirect_uri: REDIRECT_URI.to_owned(),
                code_challenge: "challenge-1".to_owned(),
                resource: RESOURCE.to_owned(),
                workspace_id: None,
                refresh_eligible: true,
            };
            AuthorizationCodes::new(db.clone())
                .issue(code, &format!("state-{code}"), &grant, self.clock.now())
                .await
                .unwrap();
            let tokens = UserTokens::new(db, issuer);
            let redemption = CodeRedemption {
                client: &client,
                redirect_uri: REDIRECT_URI,
                code_challenge: "challenge-1",
                resource: RESOURCE,
            };
            let redeemed = tokens
                .redeem_code(code, redemption, AccessTarget::Resource, self.clock.now())
                .await
                .unwrap();
            (tokens, redeemed.refresh_token.unwrap().expose().to_owned())
        }

        async fn refresh(
            &self,
            tokens: &UserTokens,
            refresh_token: &str,
        ) -> Result<String, TokenRefusal> {
            let client = authenticated(self.fixture.database(), CLIENT_ID).await;
            let req = RefreshRequest {
                client: &client,
                resource: Some(RESOURCE),
                audience: None,
            };
            tokens
                .refresh(refresh_token, req, self.clock.now())
                .await
                .map(|r| r.refresh_token.unwrap().expose().to_owned())
        }

        async fn serve_built_in(
            &self,
            extra: &str,
        ) -> crate::auth::RunningCoralAuthorizationServer {
            let resources: &[&str] = if extra.contains("[listeners.web]") {
                &[WEB]
            } else {
                &[]
            };
            serve_built_in_mode(&self.fixture, self.clock.clone(), extra, resources, None).await
        }

        async fn serve_oidc(&self) -> crate::auth::RunningCoralAuthorizationServer {
            let mut state = http_state(
                &self.fixture,
                "https://idp.example.test",
                &format!("[listeners.web]\npublic_url = '{WEB}'\n"),
                &[WEB],
            );
            state.clock = self.clock.clone();
            serve(state).await
        }

        async fn serve_test_idp(&self) -> crate::auth::RunningCoralAuthorizationServer {
            let mut state = test_mode_state(
                &self.fixture,
                "",
                &format!("[listeners.web]\npublic_url = '{WEB}'\n"),
                &[WEB],
            );
            state.clock = self.clock.clone();
            serve(state).await
        }

        async fn bind_identity(&self, user: &UserId, identity: UpstreamIdentity<'_>) {
            let db = self.fixture.database();
            let mut tx = db.begin().await.unwrap();
            OrganizationModule::hold_profile_updates_in_transaction(&mut tx)
                .await
                .unwrap();
            UserDirectory::bind_upstream_identity_in_transaction(
                &mut tx,
                user,
                identity,
                None,
                self.clock.now(),
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
        }

        async fn open_form(&self, endpoint: &str, link_value: &str) -> (String, String, String) {
            let get = self
                .get_page(endpoint, Some(&format!("value={link_value}")))
                .await;
            assert_eq!(get.status(), StatusCode::OK);
            assert_approval_page_headers(get.headers(), "open form");
            let cookie = cookie_pair(&get, "__Host-coral_oauth_approval=");
            let html = get.text().await.unwrap();
            assert_safe_html(&html, "open form");
            let ticket = ticket_from_page(&html);
            (cookie, ticket, html)
        }

        async fn get_page(&self, endpoint: &str, query_str: Option<&str>) -> reqwest::Response {
            let url = match query_str {
                Some(q) => format!("{endpoint}{CREDENTIAL_LINK_PATH}?{q}"),
                None => format!("{endpoint}{CREDENTIAL_LINK_PATH}"),
            };
            self.http
                .get(url)
                .send()
                .await
                .expect("GET credential-link")
        }

        async fn post_credential(
            &self,
            endpoint: &str,
            origin: Option<&str>,
            cookie: Option<&str>,
            ticket: &str,
            name: &str,
            pw: &str,
        ) -> reqwest::Response {
            self.post_form(
                endpoint,
                origin,
                cookie,
                &[("ticket", ticket), ("name", name), ("password", pw)],
            )
            .await
        }

        async fn post_form(
            &self,
            endpoint: &str,
            origin: Option<&str>,
            cookie: Option<&str>,
            form: &[(&str, &str)],
        ) -> reqwest::Response {
            let mut req = self.http.post(format!("{endpoint}{CREDENTIAL_LINK_PATH}"));
            if let Some(origin) = origin {
                req = req.header(ORIGIN, origin);
            }
            if let Some(cookie) = cookie {
                req = req.header(COOKIE, cookie);
            }
            req.form(form).send().await.expect("POST credential-link")
        }
    }

    fn assert_safe_html(html: &str, case: &str) {
        assert!(!html.to_ascii_lowercase().contains("<script"), "{case}");
        assert!(!html.contains(" style="), "{case}");
        let styles = html
            .split_once("<style>")
            .and_then(|(_, rest)| rest.split_once("</style>"))
            .expect("one embedded stylesheet")
            .0;
        assert_eq!(styles, APPROVAL_PAGE_STYLES, "{case}");
    }

    #[test]
    fn credential_link_url_uses_canonical_path_and_query_parameter_and_redacts_debug() {
        let base = Url::parse("https://auth.example.test/").unwrap();
        let secret = "coral_cl_abc+1/2=";
        let url = credential_link_url(&base, secret);
        assert_eq!(
            url.expose(),
            "https://auth.example.test/credential-link?value=coral_cl_abc%2B1%2F2%3D"
        );
        let debug = format!("{url:?}");
        assert!(!debug.contains(secret));
        assert!(!debug.contains("coral_cl_"));
    }

    #[test]
    fn store_error_code_unwraps_nested_database_errors() {
        let nested = super::CredentialLinkError::Organization(coral_workspace::Error::Database(
            coral_db::Error::WriterBusy,
        ));
        assert_eq!(
            super::store_error_code(&nested),
            coral_db::Error::WriterBusy.code()
        );
    }

    #[tokio::test]
    async fn first_credential_link_renders_form_sets_name_and_password_and_links_to_sign_in() {
        let h = Harness::new().await;
        let server = h
            .serve_built_in(&format!("[listeners.web]\npublic_url = '{WEB}'\n"))
            .await;
        let endpoint = server.endpoint_uri().to_owned();
        let ada = h.invite("ada+<tag>&\"@example.test").await;
        let issued = h.create_link(&ada).await;
        let raw_link = issued.value.expose().to_owned();

        let get = h
            .get_page(&endpoint, Some(&format!("value={raw_link}")))
            .await;
        assert_eq!(get.status(), StatusCode::OK);
        assert_approval_page_headers(get.headers(), "invite GET");
        let cookie = cookie_pair(&get, "__Host-coral_oauth_approval=");
        let html = get.text().await.unwrap();
        assert_safe_html(&html, "invite GET");
        assert!(
            html.contains("<bdi>ada+&lt;tag&gt;&amp;&quot;@example.test</bdi>"),
            "escaped email missing: {html}"
        );
        assert!(
            !html.contains("Every connected client signs in again"),
            "invite must not show reset warning: {html}"
        );
        assert!(
            !html.contains(&raw_link),
            "raw link value must not appear in HTML"
        );
        assert!(html.contains("action=\"/credential-link\""));
        assert!(html.contains("name=\"name\""));
        assert!(html.contains("name=\"password\""));
        assert!(html.contains("autocomplete=\"new-password\""));
        assert!(
            !html.contains("maxlength=") && !html.contains("minlength="),
            "HTML length attributes count UTF-16 code units and must not truncate Unicode inputs"
        );

        let ticket = ticket_from_page(&html);
        let post = h
            .post_form(
                &endpoint,
                Some(AUTH_ISSUER),
                Some(&cookie),
                &[
                    ("ticket", &ticket),
                    ("name", "  Ada Lovelace  "),
                    ("password", FIRST_PW),
                ],
            )
            .await;
        assert_eq!(post.status(), StatusCode::OK);
        assert_approval_page_headers(post.headers(), "invite POST");
        assert!(!post.headers().contains_key(SET_COOKIE));
        let done_html = post.text().await.unwrap();
        assert_safe_html(&done_html, "invite POST");
        assert!(done_html.contains("Your password is set"), "{done_html}");
        assert!(
            done_html.contains(&format!("href=\"{WEB}/login?fresh=1\"")),
            "{done_html}"
        );
        assert!(!done_html.contains(FIRST_PW));

        assert_eq!(h.check_pw(&ada, FIRST_PW).await, PasswordCheck::Matches);
        assert_eq!(h.profile(&ada).await.name.as_deref(), Some("Ada Lovelace"));

        // Without [listeners.web], completion still renders cleanly without a broken link.
        let no_web_server = h.serve_built_in("").await;
        let bea = h.invite("bea@example.test").await;
        let bea_link = h.create_link(&bea).await;
        let get = h
            .get_page(
                no_web_server.endpoint_uri(),
                Some(&format!("value={}", bea_link.value.expose())),
            )
            .await;
        assert_eq!(get.status(), StatusCode::OK);
        let cookie = cookie_pair(&get, "__Host-coral_oauth_approval=");
        let ticket = ticket_from_page(&get.text().await.unwrap());
        let post = h
            .post_form(
                no_web_server.endpoint_uri(),
                Some(AUTH_ISSUER),
                Some(&cookie),
                &[("ticket", &ticket), ("name", "Bea"), ("password", FIRST_PW)],
            )
            .await;
        assert_eq!(post.status(), StatusCode::OK);
        let done = post.text().await.unwrap();
        assert!(done.contains("Your password is set"));
        assert!(!done.contains("<a "));

        no_web_server.shutdown().await.unwrap();
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn replacement_credential_link_warns_connected_clients_sign_in_again_and_revokes_refresh_grants()
     {
        let h = Harness::new().await;
        let server = h
            .serve_built_in(&format!("[listeners.web]\npublic_url = '{WEB}'\n"))
            .await;
        let endpoint = server.endpoint_uri().to_owned();
        let ada = h.invite("ada@example.test").await;
        let bea = h.invite("bea@example.test").await;
        h.set_existing_password(&ada, "Ada <Old> @@styles@@", FIRST_PW)
            .await;

        let (tokens, ada_refresh) = h.issue_refresh_grant(&ada, "code-ada").await;
        let (_tokens2, bea_refresh) = h.issue_refresh_grant(&bea, "code-bea").await;
        let reset = h.create_link(&ada).await;

        let get = h
            .get_page(&endpoint, Some(&format!("value={}", reset.value.expose())))
            .await;
        assert_eq!(get.status(), StatusCode::OK);
        assert_approval_page_headers(get.headers(), "reset GET");
        let cookie = cookie_pair(&get, "__Host-coral_oauth_approval=");
        let html = get.text().await.unwrap();
        assert_safe_html(&html, "reset GET");
        assert!(
            html.contains("Every connected client signs in again"),
            "reset warning missing: {html}"
        );
        assert!(
            html.contains("value=\"Ada &lt;Old&gt; @@styles@@\""),
            "existing name not prefilled/escaped: {html}"
        );

        let ticket = ticket_from_page(&html);
        let post = h
            .post_form(
                &endpoint,
                Some(AUTH_ISSUER),
                Some(&cookie),
                &[
                    ("ticket", &ticket),
                    ("name", "Ada Byron"),
                    ("password", SECOND_PW),
                ],
            )
            .await;
        assert_eq!(post.status(), StatusCode::OK);
        assert!(post.text().await.unwrap().contains("Your password is set"));

        assert_eq!(
            h.check_pw(&ada, FIRST_PW).await,
            PasswordCheck::DoesNotMatch
        );
        assert_eq!(h.check_pw(&ada, SECOND_PW).await, PasswordCheck::Matches);
        assert_eq!(h.profile(&ada).await.name.as_deref(), Some("Ada Byron"));
        assert_eq!(
            h.refresh(&tokens, &ada_refresh).await.unwrap_err(),
            TokenRefusal::InvalidGrant
        );
        h.refresh(&tokens, &bea_refresh).await.unwrap();
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn used_replaced_expired_missing_malformed_and_unknown_links_render_one_identical_page() {
        let h = Harness::new().await;
        let server = h.serve_built_in("").await;
        let endpoint = server.endpoint_uri().to_owned();
        let ada = h.invite("ada@example.test").await;

        let used = h.create_link(&ada).await;
        let (used_cookie, used_ticket, _) = h.open_form(&endpoint, used.value.expose()).await;
        let first_post = h
            .post_form(
                &endpoint,
                Some(AUTH_ISSUER),
                Some(&used_cookie),
                &[
                    ("ticket", &used_ticket),
                    ("name", "Ada"),
                    ("password", FIRST_PW),
                ],
            )
            .await;
        assert_eq!(first_post.status(), StatusCode::OK);

        let replaced = h.create_link(&ada).await;
        let expiring = h.create_link(&ada).await;
        let used_q = format!("value={}", used.value.expose());
        let replaced_q = format!("value={}", replaced.value.expose());
        let expiring_q = format!("value={}", expiring.value.expose());

        let mut cases: Vec<(String, reqwest::Response)> = vec![
            (
                "used POST replay".into(),
                h.post_form(
                    &endpoint,
                    Some(AUTH_ISSUER),
                    Some(&used_cookie),
                    &[
                        ("ticket", &used_ticket),
                        ("name", "Ada"),
                        ("password", SECOND_PW),
                    ],
                )
                .await,
            ),
            ("missing query".into(), h.get_page(&endpoint, None).await),
        ];
        for (label, q) in [
            ("used GET", used_q.as_str()),
            ("replaced GET", replaced_q.as_str()),
            ("empty value", "value="),
            ("unknown value", "value=coral_cl_unknown"),
            ("duplicate decoded value", "value=a&%76alue=b"),
        ] {
            cases.push((label.into(), h.get_page(&endpoint, Some(q)).await));
        }
        for (idx, bad_query) in query::rejected_queries().into_iter().enumerate() {
            cases.push((
                format!("rejected query {idx}"),
                h.get_page(&endpoint, Some(&bad_query)).await,
            ));
        }
        h.clock.advance(CREDENTIAL_LINK_LIFETIME);
        cases.push((
            "expired GET".into(),
            h.get_page(&endpoint, Some(&expiring_q)).await,
        ));

        let mut canonical_body: Option<String> = None;
        for (case, response) in cases {
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{case}");
            assert_approval_page_headers(response.headers(), &case);
            assert!(!response.headers().contains_key(SET_COOKIE), "{case}");
            let body = response.text().await.unwrap();
            assert_safe_html(&body, &case);
            assert!(
                body.contains("Ask an organization owner for a new link."),
                "{case}: {body}"
            );
            if let Some(expected) = &canonical_body {
                assert_eq!(&body, expected, "{case} body drifted");
            } else {
                canonical_body = Some(body);
            }
        }
        assert_eq!(h.check_pw(&ada, FIRST_PW).await, PasswordCheck::Matches);
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn validation_failures_re_render_form_without_burning_link_and_followup_post_succeeds() {
        let h = Harness::new().await;
        let server = h.serve_built_in("").await;
        let endpoint = server.endpoint_uri().to_owned();
        let ada = h.invite("ada@example.test").await;
        let link = h.create_link(&ada).await;

        let get = h
            .get_page(&endpoint, Some(&format!("value={}", link.value.expose())))
            .await;
        assert_eq!(get.status(), StatusCode::OK);
        let mut cookie = cookie_pair(&get, "__Host-coral_oauth_approval=");
        let mut ticket = ticket_from_page(&get.text().await.unwrap());

        let long_pw = "a".repeat(257);
        let long_name = "n".repeat(257);
        let name_error = "Enter a name with up to 256 characters and no control characters.";
        for (case, name, pw, expected_error) in [
            (
                "short password",
                "Ada <L>",
                "short",
                "Use at least 8 characters.",
            ),
            (
                "too long password",
                "Ada",
                long_pw.as_str(),
                "Use at most 256 characters.",
            ),
            ("blank name", "   ", FIRST_PW, name_error),
            ("control char name", "Ada\nL", FIRST_PW, name_error),
            ("too long name", long_name.as_str(), FIRST_PW, name_error),
        ] {
            let resp = h
                .post_form(
                    &endpoint,
                    Some(AUTH_ISSUER),
                    Some(&cookie),
                    &[("ticket", &ticket), ("name", name), ("password", pw)],
                )
                .await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{case}");
            assert_approval_page_headers(resp.headers(), case);
            cookie = cookie_pair(&resp, "__Host-coral_oauth_approval=");
            let html = resp.text().await.unwrap();
            assert_safe_html(&html, case);
            assert!(html.contains(expected_error), "{case}: {html}");
            assert!(html.contains("role=\"alert\""), "{case}: {html}");
            assert!(!html.contains(pw), "{case}: password echoed in HTML");
            assert_eq!(
                h.check_pw(&ada, FIRST_PW).await,
                PasswordCheck::NoCredential,
                "{case}"
            );
            ticket = ticket_from_page(&html);
        }

        // Follow-up valid submission using the re-rendered ticket succeeds.
        let ok = h
            .post_form(
                &endpoint,
                Some(AUTH_ISSUER),
                Some(&cookie),
                &[
                    ("ticket", &ticket),
                    ("name", "Ada Lovelace"),
                    ("password", FIRST_PW),
                ],
            )
            .await;
        assert_eq!(ok.status(), StatusCode::OK);
        assert!(ok.text().await.unwrap().contains("Your password is set"));
        assert_eq!(h.check_pw(&ada, FIRST_PW).await, PasswordCheck::Matches);
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn csrf_and_ticket_checks_refuse_post_without_consuming_link() {
        let h = Harness::new().await;
        let server = h.serve_built_in("").await;
        let endpoint = server.endpoint_uri().to_owned();
        let ada = h.invite("ada@example.test").await;
        let link = h.create_link(&ada).await;

        let (cookie, ticket, _) = h.open_form(&endpoint, link.value.expose()).await;
        let (other_cookie, _, _) = h.open_form(&endpoint, link.value.expose()).await;

        let mut tampered = ticket.clone().into_bytes();
        let mid = tampered.len() / 2;
        if let Some(byte) = tampered.get_mut(mid) {
            *byte = if *byte == b'A' { b'B' } else { b'A' };
        }
        let tampered = String::from_utf8(tampered).unwrap();

        for (case, origin, ck, t) in [
            (
                "missing Origin",
                None,
                Some(cookie.as_str()),
                ticket.as_str(),
            ),
            (
                "wrong Origin",
                Some("https://evil.example.test"),
                Some(cookie.as_str()),
                ticket.as_str(),
            ),
            ("missing cookie", Some(AUTH_ISSUER), None, ticket.as_str()),
            (
                "other browser cookie",
                Some(AUTH_ISSUER),
                Some(other_cookie.as_str()),
                ticket.as_str(),
            ),
            (
                "tampered ticket",
                Some(AUTH_ISSUER),
                Some(cookie.as_str()),
                tampered.as_str(),
            ),
        ] {
            let resp = h
                .post_credential(&endpoint, origin, ck, t, "Ada", FIRST_PW)
                .await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{case}");
        }

        let wrong_ct = h
            .http
            .post(format!("{endpoint}{CREDENTIAL_LINK_PATH}"))
            .header(ORIGIN, AUTH_ISSUER)
            .header(COOKIE, &cookie)
            .header(CONTENT_TYPE, "application/json")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(wrong_ct.status(), StatusCode::BAD_REQUEST);

        let extra_field = h
            .post_form(
                &endpoint,
                Some(AUTH_ISSUER),
                Some(&cookie),
                &[
                    ("ticket", &ticket),
                    ("name", "Ada"),
                    ("password", FIRST_PW),
                    ("extra", "1"),
                ],
            )
            .await;
        assert_eq!(extra_field.status(), StatusCode::BAD_REQUEST);

        h.clock.advance(Duration::from_mins(5));
        let expired_ticket = h
            .post_credential(
                &endpoint,
                Some(AUTH_ISSUER),
                Some(&cookie),
                &ticket,
                "Ada",
                FIRST_PW,
            )
            .await;
        assert_eq!(expired_ticket.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            h.check_pw(&ada, FIRST_PW).await,
            PasswordCheck::NoCredential
        );

        let (fresh_cookie, fresh_ticket, _) = h.open_form(&endpoint, link.value.expose()).await;
        let ok = h
            .post_credential(
                &endpoint,
                Some(AUTH_ISSUER),
                Some(&fresh_cookie),
                &fresh_ticket,
                "Ada",
                FIRST_PW,
            )
            .await;
        assert_eq!(ok.status(), StatusCode::OK);
        assert_eq!(h.check_pw(&ada, FIRST_PW).await, PasswordCheck::Matches);
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn identity_provider_mode_allows_only_unjoined_credential_holders_and_rejects_others() {
        let h = Harness::new().await;
        let oidc = h.serve_oidc().await;
        let test_idp = h.serve_test_idp().await;

        let invited = h.invite("invited@example.test").await;
        let invited_link = h.create_link(&invited).await;

        let joined = h.invite("joined@example.test").await;
        h.set_existing_password(&joined, "Joined", FIRST_PW).await;
        h.bind_identity(
            &joined,
            UpstreamIdentity::Oidc {
                issuer: "https://idp.example.test",
                subject: "sub-joined",
            },
        )
        .await;
        let joined_link = h.create_link(&joined).await;

        let unjoined = h.invite("unjoined@example.test").await;
        h.set_existing_password(&unjoined, "Unjoined", FIRST_PW)
            .await;
        let unjoined_link = h.create_link(&unjoined).await;

        let racing = h.invite("racing@example.test").await;
        h.set_existing_password(&racing, "Racing", FIRST_PW).await;
        let racing_link = h.create_link(&racing).await;

        for (mode_name, endpoint) in [
            ("oidc", oidc.endpoint_uri()),
            ("test idp", test_idp.endpoint_uri()),
        ] {
            for (case, link) in [
                ("invited without credential", &invited_link),
                ("joined with user identifier", &joined_link),
            ] {
                let get = h
                    .get_page(endpoint, Some(&format!("value={}", link.value.expose())))
                    .await;
                assert_eq!(get.status(), StatusCode::BAD_REQUEST, "{mode_name} {case}");
                assert_approval_page_headers(get.headers(), &format!("{mode_name} {case}"));
                let body = get.text().await.unwrap();
                assert!(
                    body.contains("Ask an organization owner for a new link."),
                    "{mode_name} {case}: {body}"
                );
            }
        }

        let (race_cookie, race_ticket, _) = h
            .open_form(oidc.endpoint_uri(), racing_link.value.expose())
            .await;
        h.bind_identity(&racing, UpstreamIdentity::NameId("saml-raced"))
            .await;
        let post_race = h
            .post_form(
                oidc.endpoint_uri(),
                Some(AUTH_ISSUER),
                Some(&race_cookie),
                &[
                    ("ticket", &race_ticket),
                    ("name", "Hijacked"),
                    ("password", SECOND_PW),
                ],
            )
            .await;
        assert_eq!(post_race.status(), StatusCode::BAD_REQUEST);
        assert!(
            post_race
                .text()
                .await
                .unwrap()
                .contains("Ask an organization owner for a new link.")
        );
        assert_eq!(h.check_pw(&racing, FIRST_PW).await, PasswordCheck::Matches);
        assert_eq!(h.profile(&racing).await.name.as_deref(), Some("Racing"));

        let (ok_cookie, ok_ticket, ok_html) = h
            .open_form(oidc.endpoint_uri(), unjoined_link.value.expose())
            .await;
        assert!(ok_html.contains("Every connected client signs in again"));
        assert!(ok_html.contains("Use it with this password to join after you sign in."));
        let post_ok = h
            .post_form(
                oidc.endpoint_uri(),
                Some(AUTH_ISSUER),
                Some(&ok_cookie),
                &[
                    ("ticket", &ok_ticket),
                    ("name", "Unjoined Reset"),
                    ("password", SECOND_PW),
                ],
            )
            .await;
        assert_eq!(post_ok.status(), StatusCode::OK);
        let done_html = post_ok.text().await.unwrap();
        assert!(done_html.contains("Your password is set"));
        assert!(done_html.contains(
            "Sign in with your identity provider. Then enter your email and new password to join."
        ));
        assert_eq!(
            h.check_pw(&unjoined, SECOND_PW).await,
            PasswordCheck::Matches
        );

        oidc.shutdown().await.unwrap();
        test_idp.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn page_handlers_emit_no_secrets_in_logs_or_spans() {
        use tracing_subscriber::layer::SubscriberExt as _;

        let export = coral_telemetry::testing::ExportCapture::default();
        let spans = coral_telemetry::testing::SpanCapture::exporting_to(&export);
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(export.log_layer())
                .with(spans.layer()),
        );

        let h = Harness::new().await;
        let server = h.serve_built_in("").await;
        let endpoint = server.endpoint_uri().to_owned();
        let ada = h.invite("ada@example.test").await;
        let link = h.create_link(&ada).await;
        let raw = link.value.expose().to_owned();

        let get = h.get_page(&endpoint, Some(&format!("value={raw}"))).await;
        let cookie = cookie_pair(&get, "__Host-coral_oauth_approval=");
        let ticket = ticket_from_page(&get.text().await.unwrap());
        let _bad_pw = h
            .post_form(
                &endpoint,
                Some(AUTH_ISSUER),
                Some(&cookie),
                &[("ticket", &ticket), ("name", "Ada"), ("password", "tiny")],
            )
            .await;
        let _ok = h
            .post_form(
                &endpoint,
                Some(AUTH_ISSUER),
                Some(&cookie),
                &[("ticket", &ticket), ("name", "Ada"), ("password", FIRST_PW)],
            )
            .await;

        let telemetry = export.text();
        for secret in [raw.as_str(), FIRST_PW, "tiny", "coral_cl_", ticket.as_str()] {
            assert!(
                !telemetry.contains(secret),
                "secret {secret} leaked in telemetry: {telemetry}"
            );
        }
        server.shutdown().await.unwrap();
    }
}

//! The `built-in` sign-in mode: Coral checks a Sign-in Credential itself,
//! with no identity provider (ADR 0045).

use std::borrow::Cow;
use std::time::Duration;

use coral_auth::UserDirectory;
use coral_auth::sign_in_credentials::{SignInCheck, SignInCredentialError};
use coral_db::{Clock, UnixNanos};
use coral_sign_in::{
    Checked, ModeName, ModeRequest, ModeUrl, Named, Page, PersonIdentifier, ProvenPerson, Refusal,
    RefusalCode, RequestMethod, SignInClient, SignInMode, SignInValue, refusal_code,
};
use coral_telemetry::safe;
use serde::Deserialize;
use url::Url;
use zeroize::Zeroizing;

use super::authorization_server::approval_page::{escape_html, render_template};
use super::config::config_error;
use super::error::AuthServerError;
use super::query;

/// The name of the Built-in Sign-in mode: `mode = "built-in"`, and its URLs
/// below `/auth/built-in/`.
pub(super) const NAME: ModeName = match ModeName::new("built-in") {
    Ok(name) => name,
    Err(_) => panic!("`built-in` has the form of a mode's name"),
};

const SIGN_IN_SEGMENT: &str = "sign-in";
const BODY_LIMIT: usize = 8 * 1024;
const SIGN_IN_GET: ModeUrl = ModeUrl::get(SIGN_IN_SEGMENT);
const SIGN_IN_POST: ModeUrl = ModeUrl::post(SIGN_IN_SEGMENT, BODY_LIMIT);
const SIGN_IN_PAGE: &str = include_str!("built_in_mode/sign_in.html");

const SIGN_IN_REQUIRED: RefusalCode = refusal_code!("built_in_sign_in_required");
const SIGN_IN_INVALID: RefusalCode = refusal_code!("built_in_sign_in_invalid");
const SIGN_IN_MALFORMED: RefusalCode = refusal_code!("built_in_sign_in_malformed");
const SIGN_IN_UNAVAILABLE: RefusalCode = refusal_code!("built_in_sign_in_unavailable");

/// `[auth.provider]` settings for `mode = "built-in"`: no other key exists.
#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BuiltInProviderSettings {}

/// Builds the mode's GET sign-in URL below `coral_url`.
pub(super) fn sign_in_url(coral_url: &Url) -> Result<Url, AuthServerError> {
    Url::parse(&format!(
        "{}{}",
        coral_url.as_str().trim_end_matches('/'),
        SIGN_IN_GET.path(NAME)
    ))
    .map_err(|_error| config_error("listeners.auth.public_url is not a URL"))
}

/// Built-in Sign-in over the deployment's [`UserDirectory`].
pub(in crate::auth) struct BuiltInMode {
    sign_in_url: Url,
    user_directory: UserDirectory,
}

impl BuiltInMode {
    /// Builds the mode at `sign_in_url` over `user_directory`.
    pub(in crate::auth) const fn new(sign_in_url: Url, user_directory: UserDirectory) -> Self {
        Self {
            sign_in_url,
            user_directory,
        }
    }
}

#[async_trait::async_trait]
impl SignInMode for BuiltInMode {
    fn urls(&self) -> Vec<ModeUrl> {
        vec![SIGN_IN_GET, SIGN_IN_POST]
    }

    async fn begin(&self, sign_in: &SignInValue, _now: UnixNanos) -> Result<Url, Refusal> {
        let mut url = self.sign_in_url.clone();
        url.query_pairs_mut()
            .append_pair("sign_in", sign_in.as_str());
        Ok(url)
    }

    fn names(&self, request: &ModeRequest<'_>, _now: UnixNanos) -> Named {
        if request.segment != SIGN_IN_SEGMENT {
            return Named::Refused(malformed());
        }
        match request.method {
            RequestMethod::Get => match parse_sign_in(request.query) {
                Ok(Some(value)) if !value.is_empty() => Named::SignIn(SignInValue::new(value)),
                Ok(None) => Named::NoSignIn(Refusal::invalid(
                    SIGN_IN_REQUIRED,
                    "sign-in must start at the authorization endpoint",
                )),
                Ok(Some(_)) | Err(()) => Named::Refused(malformed()),
            },
            RequestMethod::Post => match parse_sign_in_form(request.body) {
                Ok(form) => Named::SignIn(form.sign_in),
                Err(()) => Named::Refused(malformed()),
            },
        }
    }

    fn no_sign_in_cookie(&self, _now: UnixNanos) -> Refusal {
        Refusal::invalid(SIGN_IN_INVALID, "sign-in is invalid or expired")
    }

    async fn check(
        &self,
        request: &ModeRequest<'_>,
        sign_in: &SignInValue,
        client: &SignInClient<'_>,
        clock: &dyn Clock,
    ) -> Result<Checked, Refusal> {
        if request.segment != SIGN_IN_SEGMENT {
            return Err(Refusal::failed(SIGN_IN_UNAVAILABLE));
        }
        match request.method {
            RequestMethod::Get => {
                let parsed = parse_sign_in(request.query).map_err(|()| malformed())?;
                if parsed.as_deref() != Some(sign_in.as_str()) {
                    return Err(malformed());
                }
                let notice = if self.has_organization_owner().await? {
                    PageNotice::None
                } else {
                    PageNotice::Unclaimed
                };
                self.page(sign_in, *client, notice)
            }
            RequestMethod::Post => self.check_post(request.body, sign_in, *client, clock).await,
        }
    }

    fn first_owner(&self) -> Option<PersonIdentifier<'_>> {
        None
    }
}

impl BuiltInMode {
    async fn check_post(
        &self,
        body: &[u8],
        sign_in: &SignInValue,
        client: SignInClient<'_>,
        clock: &dyn Clock,
    ) -> Result<Checked, Refusal> {
        let form = parse_sign_in_form(body).map_err(|()| malformed())?;
        if form.sign_in.as_str() != sign_in.as_str() {
            return Err(malformed());
        }
        if !self.has_organization_owner().await? {
            return self.page(sign_in, client, PageNotice::Unclaimed);
        }
        let now = clock.now();
        match self
            .user_directory
            .check_sign_in(&form.email, &form.password, now)
            .await
        {
            Ok(SignInCheck::Matched(user_id)) => {
                let email = form.email.trim();
                let person = ProvenPerson::user_id(user_id);
                let person = if email.is_empty() {
                    person
                } else {
                    person.with_profile(None, Some(email.to_owned()), None, None)
                };
                Ok(Checked::Person(person))
            }
            Ok(SignInCheck::Invalid) => self.page(sign_in, client, PageNotice::InvalidCredentials),
            Ok(SignInCheck::Wait(remaining)) => {
                self.page(sign_in, client, PageNotice::Wait(remaining))
            }
            Err(error) => {
                tracing::warn!(
                    error.type = safe::kind(sign_in_credential_error_code(&error)),
                    "Built-in sign-in could not check the Sign-in Credential"
                );
                Err(Refusal::failed(SIGN_IN_UNAVAILABLE))
            }
        }
    }

    fn page(
        &self,
        sign_in: &SignInValue,
        client: SignInClient<'_>,
        notice: PageNotice,
    ) -> Result<Checked, Refusal> {
        render_sign_in_page(self.sign_in_url.path(), sign_in, client, notice)
            .map(Checked::Page)
            .ok_or_else(|| Refusal::failed(SIGN_IN_UNAVAILABLE))
    }

    async fn has_organization_owner(&self) -> Result<bool, Refusal> {
        self.user_directory
            .has_organization_owner()
            .await
            .map_err(|error| {
                let code = error
                    .database_error()
                    .map_or("organization", coral_db::Error::code);
                tracing::warn!(
                    error.type = safe::kind(code),
                    "Built-in sign-in could not check whether the Organization has an Owner"
                );
                Refusal::failed(SIGN_IN_UNAVAILABLE)
            })
    }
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

struct SignInForm {
    sign_in: SignInValue,
    email: Zeroizing<String>,
    password: Zeroizing<String>,
}

#[derive(Clone, Copy)]
enum PageNotice {
    None,
    Unclaimed,
    InvalidCredentials,
    Wait(Duration),
}

impl PageNotice {
    fn render(self) -> String {
        match self {
            Self::None => String::new(),
            Self::Unclaimed => "\n      <p class=\"notice\" role=\"status\">\
                 This deployment is not claimed yet.</p>"
                .to_owned(),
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

fn malformed() -> Refusal {
    Refusal::invalid(SIGN_IN_MALFORMED, "sign-in request is malformed")
}

/// Scans `raw` within [`query`]'s parameter bounds and returns the value of
/// `sign_in`, if present.
fn parse_sign_in(raw: &str) -> Result<Option<String>, ()> {
    let mut sign_in = None;
    query::scan(raw, |name, value| {
        if name == "sign_in" {
            sign_in = Some(value.into_owned());
        }
    })?;
    Ok(sign_in)
}

/// Parses a URL-encoded sign-in form body within [`query`]'s parameter bounds.
fn parse_sign_in_form(body: &[u8]) -> Result<SignInForm, ()> {
    let raw = std::str::from_utf8(body).map_err(|_error| ())?;
    let mut sign_in = None;
    let mut email = None;
    let mut password = None;
    query::scan(raw, |name, value| match name {
        "sign_in" => sign_in = Some(value.into_owned()),
        "email" => email = Some(Zeroizing::new(value.into_owned())),
        "password" => password = Some(Zeroizing::new(value.into_owned())),
        _ => {}
    })?;
    let sign_in = sign_in.filter(|value| !value.is_empty()).ok_or(())?;
    Ok(SignInForm {
        sign_in: SignInValue::new(sign_in),
        email: email.ok_or(())?,
        password: password.ok_or(())?,
    })
}

fn render_sign_in_page(
    form_action: &str,
    sign_in: &SignInValue,
    client: SignInClient<'_>,
    notice: PageNotice,
) -> Option<Page> {
    let client_line = client.name().map_or_else(String::new, |name| {
        format!(
            "\n        <p>Sign in to continue to <bdi>{}</bdi>.</p>",
            escape_html(name)
        )
    });
    let notice_block = notice.render();
    render_template(SIGN_IN_PAGE, |slot| {
        Some(match slot {
            "client" => Cow::Borrowed(&client_line),
            "notice" => Cow::Borrowed(&notice_block),
            "form_action" => Cow::Borrowed(form_action),
            "sign_in" => Cow::Owned(escape_html(sign_in.as_str())),
            _ => return None,
        })
    })
    .map(Page::new)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use coral_auth::UserDirectory;
    use coral_auth::sign_in_credentials::{NewPassword, set_in_transaction};
    use coral_db::{Clock as _, UnixNanos};
    use coral_sign_in::{
        Checked, ModeRequest, Named, RefusalError, RequestMethod, SignInClient, SignInMode as _,
        SignInValue,
    };
    use coral_test_support::{ManualClock, TestDatabase};
    use coral_workspace::{
        AuthenticatedUser, ChangeContext, EmailAdmission, OrganizationModule, OrganizationRole,
        RequestId, TraceId, WorkspaceDisplayName, WorkspaceModule,
    };
    use reqwest::StatusCode;
    use reqwest::header::{COOKIE, LOCATION, ORIGIN, SET_COOKIE};
    use serde_json::{Value, json};
    use sha2::{Digest as _, Sha256};
    use tracing_subscriber::layer::SubscriberExt as _;
    use url::{Url, form_urlencoded};

    use super::{
        BuiltInMode, SIGN_IN_INVALID, SIGN_IN_MALFORMED, SIGN_IN_REQUIRED, SIGN_IN_UNAVAILABLE,
        parse_sign_in, parse_sign_in_form, sign_in_url, wait_message,
    };
    use crate::auth::authorization_server::approval_page::APPROVAL_PAGE_STYLES;
    use crate::auth::authorization_server::test_state::{
        assert_approval_page_headers, browser, cookie_pair, database, serve_built_in_mode,
        sign_in_rows, ticket_from_page,
    };
    use crate::auth::query;
    use crate::auth::test_config::AUTH_ISSUER;
    use crate::oauth_resource::CanonicalOauthUrl;
    use crate::workspace_mcp_urls::WorkspaceMcpUrls;

    const NOW: UnixNanos = UnixNanos::new(1_700_000_000 * 1_000_000_000);
    const WEB: &str = "https://reef.example.test";
    const MCP_BASE: &str = "https://mcp.example.test";
    const ORGANIZATION_MCP: &str = "https://mcp.example.test/mcp";
    const CALLBACK: &str = "http://127.0.0.1:55555/callback";
    const PKCE_VERIFIER: &str = "built-in-sign-in-pkce-verifier-0123456789abcdef";

    fn pkce_challenge() -> String {
        URL_SAFE_NO_PAD.encode(Sha256::digest(PKCE_VERIFIER.as_bytes()))
    }

    fn req(
        segment: &'static str,
        method: RequestMethod,
        query: &'static str,
    ) -> ModeRequest<'static> {
        ModeRequest {
            segment,
            method,
            query,
            body: b"",
        }
    }

    #[tokio::test]
    async fn mode_contract_names_renders_and_refuses_without_mutating_state() {
        let fixture = database().await;
        let before = sign_in_rows(&fixture).await;
        let clock = ManualClock::starting_at(NOW);
        let mode = BuiltInMode::new(
            sign_in_url(&Url::parse(AUTH_ISSUER).expect("issuer URL")).expect("sign-in URL"),
            UserDirectory::new(fixture.database()),
        );
        assert_eq!(mode.first_owner(), None);
        assert_eq!(mode.no_sign_in_cookie(clock.now()).code(), SIGN_IN_INVALID);

        let sign_in = SignInValue::new("token-1".to_owned());
        let begin = mode.begin(&sign_in, clock.now()).await.expect("begin URL");
        assert_eq!(
            begin.as_str(),
            "https://auth.example.test/auth/built-in/sign-in?sign_in=token-1"
        );
        let get_ok = req("sign-in", RequestMethod::Get, "sign_in=token-1");
        let post_ok = post_req(b"sign_in=token-1&email=ada%40example.test&password=secret");
        assert!(matches!(mode.names(&get_ok, clock.now()), Named::SignIn(v) if v == sign_in));
        assert!(matches!(mode.names(&post_ok, clock.now()), Named::SignIn(v) if v == sign_in));
        let unasked = mode.names(&req("sign-in", RequestMethod::Get, ""), clock.now());
        assert!(matches!(unasked, Named::NoSignIn(r) if r.code() == SIGN_IN_REQUIRED));

        let Checked::Page(page) = mode
            .check(
                &get_ok,
                &sign_in,
                &SignInClient::OAuth { name: Some("MCP") },
                &clock,
            )
            .await
            .expect("sign-in page")
        else {
            panic!("expected Checked::Page");
        };
        assert_sign_in_page_html(page.html(), "token-1", "direct check");
        assert!(page.html().contains("<bdi>MCP</bdi>"));
        assert_malformed_requests_refused(&mode, &sign_in, &clock).await;
        assert_eq!(sign_in_rows(&fixture).await, before);
    }

    async fn assert_malformed_requests_refused(
        mode: &BuiltInMode,
        sign_in: &SignInValue,
        clock: &ManualClock,
    ) {
        for bad_names in [
            req("other", RequestMethod::Get, "sign_in=token-1"),
            req("sign-in", RequestMethod::Get, "sign_in="),
            req("sign-in", RequestMethod::Get, "sign_in=token-1&%73ign_in=2"),
            post_req(b""),
            post_req(b"email=a%40b.test&password=pw"),
            post_req(b"sign_in=&email=a%40b.test&password=pw"),
            post_req(b"sign_in=token-1&%73ign_in=2&email=a&password=b"),
            post_req(b"sign_in=token-1&password=pw"),
            post_req(b"sign_in=token-1&email=ada%40example.test"),
            post_req(&[0xff, 0xfe]),
        ] {
            let Named::Refused(refusal) = mode.names(&bad_names, clock.now()) else {
                panic!("expected Named::Refused");
            };
            assert_eq!(
                (refusal.code(), refusal.error()),
                (SIGN_IN_MALFORMED, RefusalError::InvalidRequest)
            );
        }
        for (bad_check, expected_code) in [
            (
                req("other", RequestMethod::Get, "sign_in=token-1"),
                SIGN_IN_UNAVAILABLE,
            ),
            (
                req("sign-in", RequestMethod::Get, "sign_in=other"),
                SIGN_IN_MALFORMED,
            ),
            (post_req(b""), SIGN_IN_MALFORMED),
            (
                post_req(b"sign_in=other&email=ada%40example.test&password=pw"),
                SIGN_IN_MALFORMED,
            ),
            (post_req(b"sign_in=token-1&password=pw"), SIGN_IN_MALFORMED),
            (
                post_req(b"sign_in=token-1&email=ada%40example.test"),
                SIGN_IN_MALFORMED,
            ),
        ] {
            let refusal = mode
                .check(&bad_check, sign_in, &SignInClient::Web, clock)
                .await
                .expect_err("refused check");
            assert_eq!(refusal.code(), expected_code);
        }
    }

    fn assert_sign_in_page_html(html: &str, sign_in: &str, case: &str) {
        assert!(!html.to_ascii_lowercase().contains("<script"), "{case}");
        assert!(!html.contains(" style="), "{case}");
        let styles = html
            .split_once("<style>")
            .and_then(|(_, rest)| rest.split_once("</style>"))
            .expect("one embedded stylesheet")
            .0;
        assert_eq!(styles, APPROVAL_PAGE_STYLES, "{case}");

        let form = html
            .split("<form ")
            .nth(1)
            .and_then(|tail| tail.split("</form>").next())
            .expect("sign-in form");
        let form_attrs = form.split('>').next().expect("form attributes");
        for attr in ["method=\"post\"", "action=\"/auth/built-in/sign-in\""] {
            assert!(form_attrs.contains(attr), "{case}: {form_attrs}");
        }
        for field in [
            &format!("<input type=\"hidden\" name=\"sign_in\" value=\"{sign_in}\">"),
            "type=\"email\"",
            "name=\"email\"",
            "autocomplete=\"username\"",
            "type=\"password\"",
            "name=\"password\"",
            "autocomplete=\"current-password\"",
            "type=\"submit\">Sign in</button>",
        ] {
            assert!(form.contains(field), "{case}: {form}");
        }
        assert!(
            html.contains("Forgot your password? Ask an organization owner for a new link."),
            "{case}: {html}"
        );
    }

    async fn begin_sign_in(
        http: &reqwest::Client,
        endpoint: &str,
        client_id: &str,
        redirect_uri: &str,
        resource: &str,
        case: &str,
    ) -> (String, String) {
        let challenge = pkce_challenge();
        let begin = http
            .get(format!("{endpoint}/oauth/authorize"))
            .query(&[
                ("client_id", client_id),
                ("redirect_uri", redirect_uri),
                ("response_type", "code"),
                ("code_challenge_method", "S256"),
                ("code_challenge", challenge.as_str()),
                ("resource", resource),
                ("state", "client-state"),
            ])
            .send()
            .await
            .expect("GET /oauth/authorize");
        assert_eq!(begin.status(), StatusCode::FOUND, "{case}");
        let location = Url::parse(
            begin
                .headers()
                .get(LOCATION)
                .expect("location")
                .to_str()
                .expect("ASCII"),
        )
        .expect("sign-in URL");
        assert_eq!(
            location.origin().ascii_serialization(),
            AUTH_ISSUER,
            "{case}"
        );
        assert_eq!(location.path(), "/auth/built-in/sign-in", "{case}");
        let sign_in = location
            .query_pairs()
            .find(|(key, _)| key == "sign_in")
            .expect("sign_in query parameter")
            .1
            .into_owned();
        (sign_in, cookie_pair(&begin, "__Host-coral_oauth_signin_"))
    }

    #[tokio::test]
    async fn sign_in_reaches_the_built_in_page_with_no_script_and_names_mcp_clients() {
        let fixture = database().await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let family = WorkspaceMcpUrls::new(CanonicalOauthUrl::parse(MCP_BASE).expect("MCP base"))
            .expect("Workspace MCP URLs");
        let server = serve_built_in_mode(
            &fixture,
            clock,
            &format!("[listeners.web]\npublic_url = '{WEB}'\n"),
            &[WEB],
            Some(family),
        )
        .await;
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();
        let mcp_client_id =
            register_mcp_client(&http, &endpoint, "Claude <script> @@sign_in@@").await;
        let before = sign_in_rows(&fixture).await;

        for (case, client_id, redirect_uri, resource, expected_client, forbidden_client) in [
            (
                "MCP client",
                mcp_client_id.as_str(),
                CALLBACK,
                ORGANIZATION_MCP,
                Some("Sign in to continue to <bdi>Claude &lt;script&gt; @@sign_in@@</bdi>."),
                None,
            ),
            (
                "Reef web login",
                &format!("{WEB}/.well-known/oauth-client"),
                &format!("{WEB}/auth/callback"),
                WEB,
                None,
                Some("continue to"),
            ),
        ] {
            let (sign_in, cookie) =
                begin_sign_in(&http, &endpoint, client_id, redirect_uri, resource, case).await;
            let page = http
                .get(format!(
                    "{endpoint}/auth/built-in/sign-in?sign_in={sign_in}"
                ))
                .header(COOKIE, &cookie)
                .send()
                .await
                .expect("GET sign-in page");
            assert_eq!(page.status(), StatusCode::OK, "{case}");
            assert!(!page.headers().contains_key(LOCATION), "{case}");
            assert!(!page.headers().contains_key(SET_COOKIE), "{case}");
            assert_approval_page_headers(page.headers(), case);
            assert_eq!(sign_in_rows(&fixture).await, before, "{case}");

            let html = page.text().await.expect("page HTML");
            assert_sign_in_page_html(&html, &sign_in, case);
            assert!(
                html.contains("This deployment is not claimed yet."),
                "{case}: unclaimed GET must state deployment is not claimed yet"
            );
            if let Some(expected) = expected_client {
                assert!(html.contains(expected), "{case}: {html}");
            }
            if let Some(forbidden) = forbidden_client {
                assert!(!html.contains(forbidden), "{case}: {html}");
            }

            // While unclaimed, a POST with a valid cookie also shows the unclaimed notice
            // and keeps the sign-in cookie open.
            let unclaimed_post = post_sign_in(
                &http,
                &endpoint,
                Some(&cookie),
                &sign_in,
                "ada@example.test",
                "any-password",
            )
            .await;
            assert_eq!(unclaimed_post.status(), StatusCode::OK, "{case} POST");
            assert!(!unclaimed_post.headers().contains_key(LOCATION), "{case}");
            assert!(!unclaimed_post.headers().contains_key(SET_COOKIE), "{case}");
            assert_approval_page_headers(unclaimed_post.headers(), case);
            let post_html = unclaimed_post.text().await.expect("unclaimed POST HTML");
            assert_sign_in_page_html(&post_html, &sign_in, case);
            assert!(
                post_html.contains("This deployment is not claimed yet."),
                "{case}: unclaimed POST notice missing"
            );
        }

        // A POST with no sign-in cookie is refused via `no_sign_in_cookie`.
        let post = post_sign_in(
            &http,
            &endpoint,
            None,
            "token",
            "ada@example.test",
            "secret",
        )
        .await;
        assert_eq!(post.status(), StatusCode::BAD_REQUEST);
        assert_invalid_sign_in_cookie_error(post).await;
        assert_eq!(sign_in_rows(&fixture).await, before);
        server.shutdown().await.expect("shutdown");
    }

    async fn assert_invalid_sign_in_cookie_error(response: reqwest::Response) {
        let body: Value = response.json().await.expect("JSON error");
        assert_eq!(
            body.get("error").and_then(Value::as_str),
            Some("invalid_request")
        );
        assert_eq!(
            body.get("error_description").and_then(Value::as_str),
            Some("sign-in is invalid or expired")
        );
    }

    #[test]
    fn malformed_queries_are_bounded() {
        for raw in query::rejected_queries() {
            assert!(parse_sign_in(&raw).is_err(), "accepted malformed query");
            assert!(
                parse_sign_in_form(raw.as_bytes()).is_err(),
                "accepted malformed POST form"
            );
        }
    }

    #[test]
    fn wait_message_rounds_up_partial_seconds_and_handles_singular_plural() {
        for (remaining, expected) in [
            (
                Duration::ZERO,
                "Too many attempts. Wait 1 second, then try again.",
            ),
            (
                Duration::from_nanos(1),
                "Too many attempts. Wait 1 second, then try again.",
            ),
            (
                Duration::from_millis(999),
                "Too many attempts. Wait 1 second, then try again.",
            ),
            (
                Duration::from_secs(1),
                "Too many attempts. Wait 1 second, then try again.",
            ),
            (
                Duration::from_millis(1_001),
                "Too many attempts. Wait 2 seconds, then try again.",
            ),
            (
                Duration::from_secs(2),
                "Too many attempts. Wait 2 seconds, then try again.",
            ),
            (
                Duration::from_secs(60),
                "Too many attempts. Wait 60 seconds, then try again.",
            ),
        ] {
            assert_eq!(wait_message(remaining), expected, "{remaining:?}");
        }
    }

    fn post_req(body: &[u8]) -> ModeRequest<'_> {
        ModeRequest {
            segment: "sign-in",
            method: RequestMethod::Post,
            query: "",
            body,
        }
    }

    async fn post_sign_in(
        http: &reqwest::Client,
        endpoint: &str,
        cookie: Option<&str>,
        sign_in: &str,
        email: &str,
        password: &str,
    ) -> reqwest::Response {
        let body = form_urlencoded::Serializer::new(String::new())
            .append_pair("sign_in", sign_in)
            .append_pair("email", email)
            .append_pair("password", password)
            .finish();
        let mut request = http
            .post(format!("{endpoint}/auth/built-in/sign-in"))
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(body);
        if let Some(cookie) = cookie {
            request = request.header(COOKIE, cookie);
        }
        request.send().await.expect("POST /auth/built-in/sign-in")
    }

    fn clears_sign_in_cookie(response: &reqwest::Response) -> bool {
        response
            .headers()
            .get_all(SET_COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .any(|cookie| {
                cookie.starts_with("__Host-coral_oauth_signin_") && cookie.contains("Max-Age=0")
            })
    }

    fn redirect_query_map(response: &reqwest::Response) -> Vec<(String, String)> {
        Url::parse(
            response
                .headers()
                .get(LOCATION)
                .expect("location header")
                .to_str()
                .expect("ASCII location"),
        )
        .expect("redirect URL")
        .query_pairs()
        .into_owned()
        .collect()
    }

    async fn register_mcp_client(
        http: &reqwest::Client,
        endpoint: &str,
        client_name: &str,
    ) -> String {
        let registered: Value = http
            .post(format!("{endpoint}/oauth/register"))
            .json(&json!({
                "client_name": client_name,
                "redirect_uris": [CALLBACK],
            }))
            .send()
            .await
            .expect("register MCP client")
            .json()
            .await
            .expect("registered JSON");
        registered
            .get("client_id")
            .and_then(Value::as_str)
            .expect("client_id")
            .to_owned()
    }

    async fn exchange_code(
        http: &reqwest::Client,
        endpoint: &str,
        client_id: &str,
        redirect_uri: &str,
        resource: &str,
        coral_audience: Option<&str>,
        code: &str,
    ) -> Value {
        let mut form = form_urlencoded::Serializer::new(String::new());
        form.append_pair("grant_type", "authorization_code")
            .append_pair("code", code)
            .append_pair("redirect_uri", redirect_uri)
            .append_pair("code_verifier", PKCE_VERIFIER)
            .append_pair("client_id", client_id)
            .append_pair("resource", resource);
        if let Some(audience) = coral_audience {
            form.append_pair("coral_audience", audience);
        }
        let response = http
            .post(format!("{endpoint}/oauth/token"))
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(form.finish())
            .send()
            .await
            .expect("POST /oauth/token");
        assert_eq!(response.status(), StatusCode::OK, "token exchange");
        response.json().await.expect("token JSON")
    }

    async fn start_reef_web_session(
        http: &reqwest::Client,
        endpoint: &str,
        client_id: &str,
        refresh_token: &str,
    ) {
        let start_body = form_urlencoded::Serializer::new(String::new())
            .append_pair("refresh_token", refresh_token)
            .append_pair("client_id", client_id)
            .append_pair("max_age", "3600")
            .finish();
        let started = http
            .post(format!("{endpoint}/oauth/session"))
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(start_body)
            .send()
            .await
            .expect("POST /oauth/session");
        assert_eq!(started.status(), StatusCode::CREATED, "start web session");
        let started_json: Value = started.json().await.expect("session JSON");
        let session = started_json
            .get("session")
            .and_then(Value::as_str)
            .filter(|handle| !handle.is_empty())
            .expect("session handle");

        let token_body = form_urlencoded::Serializer::new(String::new())
            .append_pair("session", session)
            .append_pair("client_id", client_id)
            .finish();
        let minted = http
            .post(format!("{endpoint}/oauth/session/token"))
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(token_body)
            .send()
            .await
            .expect("POST /oauth/session/token");
        assert_eq!(minted.status(), StatusCode::OK, "mint session token");
        let minted_json: Value = minted.json().await.expect("session token JSON");
        assert!(has_non_empty_field(&minted_json, "access_token"));
    }

    fn has_non_empty_field(json: &Value, field: &str) -> bool {
        json.get(field)
            .and_then(Value::as_str)
            .is_some_and(|value| !value.is_empty())
    }

    async fn claim_owner(fixture: &TestDatabase, now: UnixNanos) -> ChangeContext {
        let owner = UserDirectory::new(fixture.database())
            .create_first_owner(
                "ada@example.test",
                "Ada",
                "correct horse battery staple",
                now,
                TraceId::current_or_new(),
            )
            .await
            .expect("claim first owner");
        ChangeContext::new(
            AuthenticatedUser::organization_member(
                owner.user_id().clone(),
                OrganizationRole::Owner,
            ),
            now,
            TraceId::current_or_new(),
        )
    }

    async fn seed_owner_and_workspace(
        fixture: &TestDatabase,
        now: UnixNanos,
    ) -> coral_workspace::WorkspaceId {
        let context = claim_owner(fixture, now).await;
        UserDirectory::new(fixture.database())
            .create_from_email(
                &context,
                &RequestId::parse("00000000-0000-4000-8000-000000000010").expect("request id"),
                "invited@example.test",
                EmailAdmission::On,
            )
            .await
            .expect("invite member");
        WorkspaceModule::new(fixture.database())
            .create(
                &context,
                WorkspaceDisplayName::parse("Engineering").expect("workspace name"),
            )
            .await
            .expect("create workspace")
            .id()
            .clone()
    }

    async fn complete_reef_sign_in_after_failures(http: &reqwest::Client, endpoint: &str) {
        let reef_client = format!("{WEB}/.well-known/oauth-client");
        let reef_callback = format!("{WEB}/auth/callback");
        let (sign_in, cookie) =
            begin_sign_in(http, endpoint, &reef_client, &reef_callback, WEB, "Reef").await;
        let get = http
            .get(format!(
                "{endpoint}/auth/built-in/sign-in?sign_in={sign_in}"
            ))
            .header(COOKIE, &cookie)
            .send()
            .await
            .expect("GET sign-in");
        assert_eq!(get.status(), StatusCode::OK);
        assert!(
            !get.text()
                .await
                .expect("GET HTML")
                .contains("This deployment is not claimed yet.")
        );

        // A malformed POST omitting `password` is refused directly without clearing the cookie.
        let malformed_post = http
            .post(format!("{endpoint}/auth/built-in/sign-in"))
            .header(COOKIE, &cookie)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(format!("sign_in={sign_in}&email=ada%40example.test"))
            .send()
            .await
            .expect("malformed POST");
        assert_eq!(malformed_post.status(), StatusCode::BAD_REQUEST);
        assert!(!malformed_post.headers().contains_key(LOCATION));
        assert!(!clears_sign_in_cookie(&malformed_post));

        for (case, email, password) in [
            ("wrong password", "ada@example.test", "wrong-password"),
            ("unknown email", "nobody@example.test", "any-password"),
            ("invited without password", "invited@example.test", "any-pw"),
        ] {
            let failed =
                post_sign_in(http, endpoint, Some(&cookie), &sign_in, email, password).await;
            assert_eq!(failed.status(), StatusCode::OK, "{case}");
            assert!(!failed.headers().contains_key(LOCATION), "{case}");
            assert!(!failed.headers().contains_key(SET_COOKIE), "{case}");
            assert_approval_page_headers(failed.headers(), case);
            let html = failed.text().await.expect("failed HTML");
            assert_sign_in_page_html(&html, &sign_in, case);
            assert!(
                html.contains("The email or the password is not correct."),
                "{case}"
            );
            assert!(!html.contains(email), "{case}: typed email echoed");
            assert!(!html.contains(password), "{case}: typed password echoed");
        }

        let done = post_sign_in(
            http,
            endpoint,
            Some(&cookie),
            &sign_in,
            "  ADA@example.test ",
            "correct horse battery staple",
        )
        .await;
        assert_eq!(done.status(), StatusCode::FOUND);
        assert!(clears_sign_in_cookie(&done));
        let query = redirect_query_map(&done);
        let code = query
            .iter()
            .find(|(key, _)| key == "code")
            .expect("Reef code")
            .1
            .clone();
        assert!(query.contains(&("state".into(), "client-state".into())));
        assert!(query.contains(&("iss".into(), AUTH_ISSUER.into())));
        let tokens = exchange_code(
            http,
            endpoint,
            &reef_client,
            &reef_callback,
            WEB,
            Some("reef"),
            &code,
        )
        .await;
        assert!(has_non_empty_field(&tokens, "access_token"));
        let refresh_token = tokens
            .get("refresh_token")
            .and_then(Value::as_str)
            .filter(|token| !token.is_empty())
            .expect("Reef refresh token");
        start_reef_web_session(http, endpoint, &reef_client, refresh_token).await;
    }

    async fn complete_mcp_sign_in_with_workspace_picker(
        http: &reqwest::Client,
        endpoint: &str,
        workspace_id: &coral_workspace::WorkspaceId,
    ) {
        let mcp_client = register_mcp_client(http, endpoint, "Claude Code").await;
        let (sign_in, cookie) = begin_sign_in(
            http,
            endpoint,
            &mcp_client,
            CALLBACK,
            ORGANIZATION_MCP,
            "MCP",
        )
        .await;
        let picker = post_sign_in(
            http,
            endpoint,
            Some(&cookie),
            &sign_in,
            "ada@example.test",
            "correct horse battery staple",
        )
        .await;
        assert_eq!(picker.status(), StatusCode::OK);
        assert!(clears_sign_in_cookie(&picker));
        assert_approval_page_headers(picker.headers(), "MCP Workspace picker");
        let approval_cookie = cookie_pair(&picker, "__Host-coral_oauth_approval=");
        let html = picker.text().await.expect("picker HTML");
        assert!(html.contains("Choose a workspace"));
        assert!(html.contains("Signed in as <bdi>ada@example.test</bdi>"));
        assert!(html.contains("<bdi>Engineering</bdi>"));
        let ticket = ticket_from_page(&html);

        let choice_body = form_urlencoded::Serializer::new(String::new())
            .append_pair("ticket", &ticket)
            .append_pair("decision", "continue")
            .append_pair("workspace", &workspace_id.to_string())
            .finish();
        let done = http
            .post(format!("{endpoint}/oauth/workspace"))
            .header(ORIGIN, AUTH_ISSUER)
            .header(COOKIE, &approval_cookie)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(choice_body)
            .send()
            .await
            .expect("POST /oauth/workspace");
        assert_eq!(done.status(), StatusCode::FOUND);
        let code = redirect_query_map(&done)
            .into_iter()
            .find(|(key, _)| key == "code")
            .expect("MCP code")
            .1;
        let tokens = exchange_code(
            http,
            endpoint,
            &mcp_client,
            CALLBACK,
            ORGANIZATION_MCP,
            None,
            &code,
        )
        .await;
        assert!(has_non_empty_field(&tokens, "access_token"));
    }

    #[tokio::test]
    async fn reef_and_mcp_client_complete_sign_in_with_password_and_workspace_picker() {
        let fixture = database().await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let workspace_id = seed_owner_and_workspace(&fixture, clock.now()).await;
        let family = WorkspaceMcpUrls::new(CanonicalOauthUrl::parse(MCP_BASE).expect("MCP base"))
            .expect("Workspace MCP URLs");
        let server = serve_built_in_mode(
            &fixture,
            clock,
            &format!("[listeners.web]\npublic_url = '{WEB}'\n"),
            &[WEB],
            Some(family),
        )
        .await;
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();

        complete_reef_sign_in_after_failures(&http, &endpoint).await;
        complete_mcp_sign_in_with_workspace_picker(&http, &endpoint, &workspace_id).await;
        server.shutdown().await.expect("shutdown");
    }

    async fn seed_owner_and_disabled_member(fixture: &TestDatabase, now: UnixNanos) {
        let context = claim_owner(fixture, now).await;
        let disabled = UserDirectory::new(fixture.database())
            .create_from_email(
                &context,
                &RequestId::parse("00000000-0000-4000-8000-000000000020").expect("request id"),
                "disabled@example.test",
                EmailAdmission::On,
            )
            .await
            .expect("create member to disable");
        let hash = NewPassword::parse("disabled user password")
            .expect("valid password")
            .hash()
            .await
            .expect("password hash");
        let db = fixture.database();
        let mut tx = db.begin().await.expect("tx");
        set_in_transaction(&mut tx, disabled.membership.user_id(), &hash, now)
            .await
            .expect("set password");
        OrganizationModule::set_upstream_disabled_in_transaction(
            &mut tx,
            disabled.membership.user_id(),
            true,
            now,
            &TraceId::current_or_new(),
        )
        .await
        .expect("disable user");
        tx.commit().await.expect("commit");
    }

    async fn assert_wait_then_succeed(http: &reqwest::Client, endpoint: &str, clock: &ManualClock) {
        let reef_client = format!("{WEB}/.well-known/oauth-client");
        let reef_callback = format!("{WEB}/auth/callback");
        let (sign_in, cookie) =
            begin_sign_in(http, endpoint, &reef_client, &reef_callback, WEB, "wait").await;
        for _ in 0..5 {
            let attempt = post_sign_in(
                http,
                endpoint,
                Some(&cookie),
                &sign_in,
                "ada@example.test",
                "wrong-password",
            )
            .await;
            assert_eq!(attempt.status(), StatusCode::OK);
            assert!(!attempt.headers().contains_key(SET_COOKIE));
        }
        for (case, advance_ms) in [
            ("full 1s remaining", 0_u64),
            ("1ms remaining rounds up", 999_u64),
        ] {
            if advance_ms > 0 {
                clock.advance(Duration::from_millis(advance_ms));
            }
            let waiting = post_sign_in(
                http,
                endpoint,
                Some(&cookie),
                &sign_in,
                "ada@example.test",
                "correct horse battery staple",
            )
            .await;
            assert_eq!(waiting.status(), StatusCode::OK, "{case}");
            assert!(!waiting.headers().contains_key(SET_COOKIE), "{case}");
            assert_approval_page_headers(waiting.headers(), case);
            let html = waiting.text().await.expect("wait HTML");
            assert!(
                html.contains("Too many attempts. Wait 1 second, then try again."),
                "{case}"
            );
            assert!(!html.contains("0 seconds"), "{case}");
        }
        clock.advance(Duration::from_millis(1));
        let done = post_sign_in(
            http,
            endpoint,
            Some(&cookie),
            &sign_in,
            "ada@example.test",
            "correct horse battery staple",
        )
        .await;
        assert_eq!(done.status(), StatusCode::FOUND);
        assert!(clears_sign_in_cookie(&done));
        assert!(
            redirect_query_map(&done)
                .iter()
                .any(|(key, _)| key == "code")
        );
    }

    #[tokio::test]
    async fn http_sign_in_enforces_wait_refuses_disabled_user_and_expired_cookie() {
        let fixture = database().await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        seed_owner_and_disabled_member(&fixture, clock.now()).await;

        let server = serve_built_in_mode(
            &fixture,
            Arc::clone(&clock) as Arc<dyn coral_db::Clock>,
            &format!("[listeners.web]\npublic_url = '{WEB}'\n"),
            &[WEB],
            None,
        )
        .await;
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();
        let reef_client = format!("{WEB}/.well-known/oauth-client");
        let reef_callback = format!("{WEB}/auth/callback");

        assert_wait_then_succeed(&http, &endpoint, &clock).await;

        // Disabled User: wrong password stays generic; right password returns access_denied.
        let before = sign_in_rows(&fixture).await;
        let (sign_in, cookie) = begin_sign_in(
            &http,
            &endpoint,
            &reef_client,
            &reef_callback,
            WEB,
            "disabled",
        )
        .await;
        let wrong = post_sign_in(
            &http,
            &endpoint,
            Some(&cookie),
            &sign_in,
            "disabled@example.test",
            "wrong-password",
        )
        .await;
        assert_eq!(wrong.status(), StatusCode::OK);
        assert!(
            wrong
                .text()
                .await
                .expect("HTML")
                .contains("The email or the password is not correct.")
        );

        let right = post_sign_in(
            &http,
            &endpoint,
            Some(&cookie),
            &sign_in,
            "disabled@example.test",
            "disabled user password",
        )
        .await;
        assert_eq!(right.status(), StatusCode::FOUND);
        assert!(clears_sign_in_cookie(&right));
        let query = redirect_query_map(&right);
        assert!(query.contains(&("error".into(), "access_denied".into())));
        assert!(query.contains(&("error_description".into(), "access is disabled".into())));
        assert_eq!(sign_in_rows(&fixture).await, before);

        // Expired sign-in cookie: advancing past 5 minutes refuses POST via `no_sign_in_cookie`.
        let (expired_sign_in, expired_cookie) = begin_sign_in(
            &http,
            &endpoint,
            &reef_client,
            &reef_callback,
            WEB,
            "expired",
        )
        .await;
        clock.advance(Duration::from_secs(301));
        let expired = post_sign_in(
            &http,
            &endpoint,
            Some(&expired_cookie),
            &expired_sign_in,
            "ada@example.test",
            "correct horse battery staple",
        )
        .await;
        assert_eq!(expired.status(), StatusCode::BAD_REQUEST);
        assert!(clears_sign_in_cookie(&expired));
        assert_invalid_sign_in_cookie_error(expired).await;
        server.shutdown().await.expect("shutdown");
    }

    #[derive(Clone, Default)]
    struct AllLevelCapturedLogs(Arc<Mutex<String>>);

    impl AllLevelCapturedLogs {
        fn captured(&self) -> String {
            self.0.lock().expect("captured logs").clone()
        }
    }

    impl<S> tracing_subscriber::Layer<S> for AllLevelCapturedLogs
    where
        S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            _id: &tracing::span::Id,
            _context: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut captured = self.0.lock().expect("captured logs");
            attrs.record(&mut AllFieldRecorder(&mut captured));
            captured.push('\n');
        }

        fn on_record(
            &self,
            _id: &tracing::span::Id,
            values: &tracing::span::Record<'_>,
            _context: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut captured = self.0.lock().expect("captured logs");
            values.record(&mut AllFieldRecorder(&mut captured));
            captured.push('\n');
        }

        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _context: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut captured = self.0.lock().expect("captured logs");
            event.record(&mut AllFieldRecorder(&mut captured));
            captured.push('\n');
        }
    }

    struct AllFieldRecorder<'a>(&'a mut String);

    impl tracing::field::Visit for AllFieldRecorder<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;
            let _result = write!(self.0, " {field}={value:?}");
        }
    }

    async fn exercise_http_sign_in_for_log_capture(
        fixture: &TestDatabase,
        clock: &Arc<ManualClock>,
        email: &str,
        unknown: &str,
        right_pw: &str,
        wrong_pw: &str,
    ) -> String {
        let server = serve_built_in_mode(
            fixture,
            Arc::clone(clock) as Arc<dyn coral_db::Clock>,
            &format!("[listeners.web]\npublic_url = '{WEB}'\n"),
            &[WEB],
            None,
        )
        .await;
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();
        let reef_client = format!("{WEB}/.well-known/oauth-client");
        let reef_callback = format!("{WEB}/auth/callback");
        let (sign_in, cookie) = begin_sign_in(
            &http,
            &endpoint,
            &reef_client,
            &reef_callback,
            WEB,
            "log capture",
        )
        .await;
        let _ = http
            .get(format!(
                "{endpoint}/auth/built-in/sign-in?sign_in={sign_in}"
            ))
            .header(COOKIE, &cookie)
            .send()
            .await
            .expect("unclaimed GET");
        let _ = post_sign_in(&http, &endpoint, Some(&cookie), &sign_in, email, wrong_pw).await;

        UserDirectory::new(fixture.database())
            .create_first_owner(
                email,
                "Canary Owner",
                right_pw,
                clock.now(),
                TraceId::current_or_new(),
            )
            .await
            .expect("claim owner");
        let _ = post_sign_in(&http, &endpoint, Some(&cookie), &sign_in, unknown, wrong_pw).await;
        for _ in 0..6 {
            let _ = post_sign_in(&http, &endpoint, Some(&cookie), &sign_in, email, wrong_pw).await;
        }
        clock.advance(Duration::from_secs(2));
        let done = post_sign_in(&http, &endpoint, Some(&cookie), &sign_in, email, right_pw).await;
        assert_eq!(done.status(), StatusCode::FOUND);
        server.shutdown().await.expect("shutdown");
        sign_in
    }

    #[tokio::test]
    async fn typed_inputs_never_reach_logs_or_debug_output() {
        const CANARY_EMAIL: &str = "canary-secret-email@example.test";
        const CANARY_UNKNOWN: &str = "canary-unknown-email@example.test";
        const CANARY_RIGHT_PW: &str = "canary-right-password-secret-42";
        const CANARY_WRONG_PW: &str = "canary-wrong-password-secret-99";
        const CANARY_SIGN_IN: &str = "canary-signin-token-secret-77";

        let fixture = database().await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let logs = AllLevelCapturedLogs::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::Registry::default().with(logs.clone()),
        );

        let http_sign_in = exercise_http_sign_in_for_log_capture(
            &fixture,
            &clock,
            CANARY_EMAIL,
            CANARY_UNKNOWN,
            CANARY_RIGHT_PW,
            CANARY_WRONG_PW,
        )
        .await;

        let mode = BuiltInMode::new(
            sign_in_url(&Url::parse(AUTH_ISSUER).expect("issuer URL")).expect("sign-in URL"),
            UserDirectory::new(fixture.database()),
        );
        let sign_in = SignInValue::new(CANARY_SIGN_IN.to_owned());
        let right_body = form_urlencoded::Serializer::new(String::new())
            .append_pair("sign_in", CANARY_SIGN_IN)
            .append_pair("email", CANARY_EMAIL)
            .append_pair("password", CANARY_RIGHT_PW)
            .finish();
        let right_req = post_req(right_body.as_bytes());
        let proved = mode
            .check(&right_req, &sign_in, &SignInClient::Web, clock.as_ref())
            .await
            .expect("right password");

        // Exercise both error-logging paths: corrupt Sign-in Credential hash (`check_sign_in`)
        // and unmigrated DB (`has_organization_owner`).
        fixture
            .execute_fixture_sql("UPDATE sign_in_credentials SET password_hash = 'not-a-phc-hash'")
            .await
            .expect("corrupt stored hash");
        let corrupt_refusal = mode
            .check(&right_req, &sign_in, &SignInClient::Web, clock.as_ref())
            .await
            .expect_err("corrupt hash refused");
        assert_eq!(corrupt_refusal.code(), SIGN_IN_UNAVAILABLE);

        let unmigrated = TestDatabase::new(&coral_db::MigrationPlan::shared(&[]))
            .await
            .expect("unmigrated db");
        let broken_mode = BuiltInMode::new(
            sign_in_url(&Url::parse(AUTH_ISSUER).expect("issuer URL")).expect("sign-in URL"),
            UserDirectory::new(unmigrated.database()),
        );
        let broken_refusal = broken_mode
            .check(&right_req, &sign_in, &SignInClient::Web, clock.as_ref())
            .await
            .expect_err("unmigrated DB refused");
        assert_eq!(broken_refusal.code(), SIGN_IN_UNAVAILABLE);

        let captured = logs.captured();
        assert!(
            captured.contains(" error.type=\"corrupt_data\""),
            "expected safe corrupt_data error.type on check_sign_in failure: {captured}"
        );
        assert!(
            captured.matches(" error.type=").count() >= 2,
            "expected safe error.type on both error paths: {captured}"
        );
        let debug_dump =
            format!("{right_req:?} {sign_in:?} {proved:?} {corrupt_refusal:?} {broken_refusal:?}");
        for canary in [
            CANARY_EMAIL,
            CANARY_UNKNOWN,
            CANARY_RIGHT_PW,
            CANARY_WRONG_PW,
            CANARY_SIGN_IN,
            http_sign_in.as_str(),
        ] {
            assert!(
                !captured.contains(canary),
                "canary `{canary}` leaked: {captured}"
            );
            assert!(
                !debug_dump.contains(canary),
                "canary `{canary}` in Debug: {debug_dump}"
            );
        }
    }
}

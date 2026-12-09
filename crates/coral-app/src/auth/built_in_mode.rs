//! The `built-in` sign-in mode: Coral checks a Sign-in Credential itself,
//! with no identity provider (ADR 0045).

use std::borrow::Cow;

use coral_auth::UserDirectory;
use coral_db::{Clock, UnixNanos};
use coral_sign_in::{
    Checked, ModeName, ModeRequest, ModeUrl, Named, Page, PersonIdentifier, Refusal, RefusalCode,
    RequestMethod, SignInClient, SignInMode, SignInValue, refusal_code,
};
use serde::Deserialize;
use url::Url;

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
    #[expect(
        dead_code,
        reason = "Slice 11 (#3597) checks submitted Sign-in Credentials against the User directory"
    )]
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
            RequestMethod::Post => Named::Refused(Refusal::failed(SIGN_IN_UNAVAILABLE)),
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
        _clock: &dyn Clock,
    ) -> Result<Checked, Refusal> {
        if request.segment != SIGN_IN_SEGMENT || request.method != RequestMethod::Get {
            return Err(Refusal::failed(SIGN_IN_UNAVAILABLE));
        }
        let parsed = parse_sign_in(request.query).map_err(|()| malformed())?;
        if parsed.as_deref() != Some(sign_in.as_str()) {
            return Err(malformed());
        }
        render_sign_in_page(self.sign_in_url.path(), sign_in, *client)
            .map(Checked::Page)
            .ok_or_else(|| Refusal::failed(SIGN_IN_UNAVAILABLE))
    }

    fn first_owner(&self) -> Option<PersonIdentifier<'_>> {
        None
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

fn render_sign_in_page(
    form_action: &str,
    sign_in: &SignInValue,
    client: SignInClient<'_>,
) -> Option<Page> {
    let client_line = client.name().map_or_else(String::new, |name| {
        format!(
            "\n        <p>Sign in to continue to <bdi>{}</bdi>.</p>",
            escape_html(name)
        )
    });
    render_template(SIGN_IN_PAGE, |slot| {
        Some(match slot {
            "client" => Cow::Borrowed(&client_line),
            "form_action" => Cow::Borrowed(form_action),
            "sign_in" => Cow::Owned(escape_html(sign_in.as_str())),
            _ => return None,
        })
    })
    .map(Page::new)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coral_auth::UserDirectory;
    use coral_db::{Clock as _, UnixNanos};
    use coral_sign_in::{
        Checked, ModeRequest, Named, RefusalError, RequestMethod, SignInClient, SignInMode as _,
        SignInValue,
    };
    use coral_test_support::ManualClock;
    use reqwest::StatusCode;
    use reqwest::header::{COOKIE, LOCATION, SET_COOKIE};
    use serde_json::{Value, json};
    use url::Url;

    use super::{
        BuiltInMode, SIGN_IN_INVALID, SIGN_IN_MALFORMED, SIGN_IN_REQUIRED, SIGN_IN_UNAVAILABLE,
        parse_sign_in, sign_in_url,
    };
    use crate::auth::authorization_server::approval_page::APPROVAL_PAGE_STYLES;
    use crate::auth::authorization_server::test_state::{
        assert_approval_page_headers, browser, cookie_pair, database, serve_built_in_mode,
        sign_in_rows,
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
    const CHALLENGE: &str = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQ";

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
        assert!(matches!(mode.names(&get_ok, clock.now()), Named::SignIn(v) if v == sign_in));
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

        for (bad_names, expected_code, expected_error) in [
            (
                req("other", RequestMethod::Get, "sign_in=token-1"),
                SIGN_IN_MALFORMED,
                RefusalError::InvalidRequest,
            ),
            (
                req("sign-in", RequestMethod::Get, "sign_in="),
                SIGN_IN_MALFORMED,
                RefusalError::InvalidRequest,
            ),
            (
                req("sign-in", RequestMethod::Get, "sign_in=token-1&%73ign_in=2"),
                SIGN_IN_MALFORMED,
                RefusalError::InvalidRequest,
            ),
            (
                req("sign-in", RequestMethod::Post, ""),
                SIGN_IN_UNAVAILABLE,
                RefusalError::ServerError,
            ),
        ] {
            let Named::Refused(refusal) = mode.names(&bad_names, clock.now()) else {
                panic!("expected Named::Refused");
            };
            assert_eq!(
                (refusal.code(), refusal.error()),
                (expected_code, expected_error)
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
            (req("sign-in", RequestMethod::Post, ""), SIGN_IN_UNAVAILABLE),
        ] {
            let refusal = mode
                .check(&bad_check, &sign_in, &SignInClient::Web, &clock)
                .await
                .expect_err("refused check");
            assert_eq!(refusal.code(), expected_code);
        }
        assert_eq!(sign_in_rows(&fixture).await, before);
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
        let begin = http
            .get(format!("{endpoint}/oauth/authorize"))
            .query(&[
                ("client_id", client_id),
                ("redirect_uri", redirect_uri),
                ("response_type", "code"),
                ("code_challenge_method", "S256"),
                ("code_challenge", CHALLENGE),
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
        let registered: Value = http
            .post(format!("{endpoint}/oauth/register"))
            .json(&json!({
                "client_name": "Claude <script> @@sign_in@@",
                "redirect_uris": [CALLBACK],
            }))
            .send()
            .await
            .expect("register MCP client")
            .json()
            .await
            .expect("registered JSON");
        let mcp_client_id = registered
            .get("client_id")
            .and_then(Value::as_str)
            .expect("client_id");
        let before = sign_in_rows(&fixture).await;

        for (case, client_id, redirect_uri, resource, expected_client, forbidden_client) in [
            (
                "MCP client",
                mcp_client_id,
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
            if let Some(expected) = expected_client {
                assert!(html.contains(expected), "{case}: {html}");
            }
            if let Some(forbidden) = forbidden_client {
                assert!(!html.contains(forbidden), "{case}: {html}");
            }
        }

        let post = http
            .post(format!("{endpoint}/auth/built-in/sign-in"))
            .body("sign_in=token&email=ada%40example.test&password=secret")
            .send()
            .await
            .expect("POST sign-in");
        assert_eq!(post.status(), StatusCode::BAD_REQUEST);
        assert_eq!(sign_in_rows(&fixture).await, before);
        server.shutdown().await.expect("shutdown");
    }

    #[test]
    fn malformed_queries_are_bounded() {
        for raw in query::rejected_queries() {
            assert!(parse_sign_in(&raw).is_err(), "accepted malformed query");
        }
    }
}

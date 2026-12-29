//! The first Organization Owner claim page and its in-memory claim value
//! (ADR 0045).
//!
//! When Built-in Sign-in starts while the Organization has no current Owner,
//! this Coral Instance generates one 256-bit claim value in memory and exposes
//! `<listeners.auth.public_url>/claim?value=<value>` for the launcher to print
//! to stdout. Nothing about a claim is stored in the database: a restart
//! generates a new value, each Coral Instance checks only its own, and once an
//! Owner exists the value is retired and zeroized from memory and every claim
//! request is refused.

use std::borrow::Cow;
use std::fmt;
use std::sync::{Arc, Mutex};

use axum::extract::{RawQuery, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use coral_auth::FirstOwnerError;
use coral_auth::sign_in_credentials::{MAX_PASSWORD_CHARS, MIN_PASSWORD_CHARS, PasswordRefusal};
use coral_telemetry::safe;
use coral_workspace::{
    DirectoryProvisioning, FirstOwnerClaimInput, MAX_PROFILE_NAME_CHARS, OrganizationModule,
    TraceId,
};
use subtle::ConstantTimeEq as _;
use url::{Url, form_urlencoded};
use zeroize::Zeroizing;

use super::super::config::ResolvedAuthSettings;
use super::super::error::AuthServerError;
use super::super::query;
use super::super::sealed_handshake::PendingFirstOwnerClaim;
use super::AuthorizationServerHttpState;
use super::approval_page::{self, BrowserBinding, SealedTicket, escape_html, render_template};
use super::callback;

/// Route where Built-in Sign-in serves the first Organization Owner claim.
pub(super) const CLAIM_PATH: &str = "/claim";

const CLAIM_FORM_PAGE: &str = include_str!("claim_page/claim.html");
const CLAIM_MESSAGE_PAGE: &str = include_str!("claim_page/message.html");

/// This Coral Instance's in-memory first-owner claim value.
///
/// One copy of the secret lives in process memory only, wrapped in
/// [`Zeroizing`], compared in constant time, and zeroized when retired once an
/// Owner exists.
#[derive(Clone)]
pub(super) struct FirstOwnerClaim {
    issuer: Url,
    value: Arc<Mutex<Option<Zeroizing<String>>>>,
}

impl fmt::Debug for FirstOwnerClaim {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("FirstOwnerClaim(<redacted>)")
    }
}

impl FirstOwnerClaim {
    /// Prepares the in-memory claim state for this Coral Instance's startup.
    ///
    /// Returns `None` when the configured sign-in mode is not `built-in`.
    /// Under `built-in`, returns a retired claim once an Organization Owner
    /// already exists, or an active claim with a fresh 256-bit random value
    /// when no Owner exists yet.
    ///
    /// # Errors
    ///
    /// Returns [`AuthServerError::OwnerCheck`] when the database cannot report
    /// whether an Owner exists, [`AuthServerError::ClaimValue`] when randomness
    /// is unavailable, or [`AuthServerError::Config`] if the configured issuer
    /// cannot be parsed as a URL.
    pub(super) async fn prepare(
        settings: &ResolvedAuthSettings,
        organization: &OrganizationModule,
    ) -> Result<Option<Self>, AuthServerError> {
        if !settings.is_built_in() {
            return Ok(None);
        }
        let issuer = Url::parse(settings.authorization_server().issuer()).map_err(|_error| {
            AuthServerError::Config("listeners.auth.public_url is not a URL".into())
        })?;
        if organization
            .has_owner()
            .await
            .map_err(AuthServerError::OwnerCheck)?
        {
            return Ok(Some(Self::retired(issuer)));
        }
        let value = generate_claim_value()?;
        Ok(Some(Self::active(issuer, value)))
    }

    fn active(issuer: Url, value: Zeroizing<String>) -> Self {
        Self {
            issuer,
            value: Arc::new(Mutex::new(Some(value))),
        }
    }

    fn retired(issuer: Url) -> Self {
        Self {
            issuer,
            value: Arc::new(Mutex::new(None)),
        }
    }

    /// Builds `<listeners.auth.public_url>/claim?value=<value>` while this
    /// instance's claim value is still unconsumed; returns `None` once retired.
    pub(super) fn claim_url(&self) -> Option<Zeroizing<String>> {
        let guard = self.value.lock().expect("first-owner claim mutex poisoned");
        let value = guard.as_ref()?;
        let mut url = self.issuer.clone();
        url.set_path(CLAIM_PATH);
        url.query_pairs_mut().append_pair("value", value.as_str());
        Some(Zeroizing::new(url.into()))
    }

    fn matches(&self, candidate: &str) -> bool {
        let guard = self.value.lock().expect("first-owner claim mutex poisoned");
        let Some(stored) = guard.as_ref() else {
            return false;
        };
        stored.as_bytes().ct_eq(candidate.as_bytes()).into()
    }

    fn retire(&self) {
        let mut guard = self.value.lock().expect("first-owner claim mutex poisoned");
        drop(guard.take());
    }
}

fn generate_claim_value() -> Result<Zeroizing<String>, AuthServerError> {
    callback::random_token()
        .map(Zeroizing::new)
        .map_err(|()| AuthServerError::ClaimValue)
}

/// Renders the first-owner claim form when `value` matches this Coral
/// Instance's unconsumed in-memory claim value and the Organization still has
/// no Owner.
pub(super) async fn claim_get(
    State(state): State<AuthorizationServerHttpState>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let Some(claim) = state.first_owner_claim.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Ok(Some(value)) = parse_claim_value(raw_query.as_deref().unwrap_or_default()) else {
        return refused_page();
    };
    if !claim.matches(&value) {
        return refused_page();
    }
    match state.organization.has_owner().await {
        Ok(true) => {
            claim.retire();
            return refused_page();
        }
        Ok(false) => {}
        Err(error) => {
            tracing::warn!(
                error.type = safe::kind(
                    error
                        .database_error()
                        .map_or("organization", coral_db::Error::code)
                ),
                "First-owner claim could not check whether an Organization Owner exists"
            );
            return unavailable_page(StatusCode::SERVICE_UNAVAILABLE);
        }
    }
    let secure = state.secure_cookies();
    let Ok(browser_binding) = approval_page::browser_binding_for_page(&headers, secure) else {
        return unavailable_page(StatusCode::INTERNAL_SERVER_ERROR);
    };
    let now = state.clock.now();
    render_sealed_claim_form(
        &state,
        &PendingFirstOwnerClaim { claim_value: value },
        &browser_binding,
        now.whole_seconds(),
        ClaimFormView {
            status: StatusCode::OK,
            email: "",
            name: "",
            error: None,
        },
    )
}

/// Validates CSRF protection, checks the in-memory claim value, and atomically
/// creates the first Organization Owner with their profile and Sign-in
/// Credential.
pub(super) async fn claim_post(
    State(state): State<AuthorizationServerHttpState>,
    request: Request,
) -> Response {
    let Some(claim) = state.first_owner_claim.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let secure = state.secure_cookies();
    let Ok(submission) = parse_claim_submission(request, state.issuer(), secure).await else {
        return invalid_submission_page();
    };
    let now = state.clock.now();
    let Some(pending) = PendingFirstOwnerClaim::open(
        state.settings.handshake_keys(),
        submission.sealed.browser_binding.as_bytes(),
        submission.sealed.ticket.as_bytes(),
        now.whole_seconds(),
    ) else {
        return invalid_submission_page();
    };
    if !claim.matches(&pending.claim_value) {
        return refused_page();
    }
    match state
        .user_directory
        .create_first_owner(
            &submission.email,
            &submission.name,
            &submission.password,
            now,
            TraceId::current_or_new(),
        )
        .await
    {
        Ok(_membership) => {
            claim.retire();
            success_page(state.settings.authorization_server().fresh_sign_in_url())
        }
        Err(FirstOwnerError::Organization(
            coral_workspace::Error::OrganizationOwnerAlreadyExists,
        )) => {
            claim.retire();
            refused_page()
        }
        Err(error) => {
            handle_claim_error(&state, &pending, &submission, now.whole_seconds(), &error)
        }
    }
}

fn handle_claim_error(
    state: &AuthorizationServerHttpState,
    pending: &PendingFirstOwnerClaim,
    submission: &ClaimSubmission,
    now_unix_secs: u64,
    error: &FirstOwnerError,
) -> Response {
    let validation_message: Option<Cow<'static, str>> = match error {
        FirstOwnerError::Password(PasswordRefusal::TooShort) => Some(Cow::Owned(format!(
            "Password must be at least {MIN_PASSWORD_CHARS} characters."
        ))),
        FirstOwnerError::Password(PasswordRefusal::TooLong) => Some(Cow::Owned(format!(
            "Password must be {MAX_PASSWORD_CHARS} characters or fewer."
        ))),
        FirstOwnerError::Organization(coral_workspace::Error::InvalidInput(_)) => {
            if FirstOwnerClaimInput::parse(&submission.email, "", DirectoryProvisioning::Configured)
                .is_err()
            {
                Some(Cow::Borrowed("Enter a valid email address with no spaces."))
            } else {
                Some(Cow::Owned(format!(
                    "Enter a valid name (up to {MAX_PROFILE_NAME_CHARS} characters)."
                )))
            }
        }
        FirstOwnerError::Organization(coral_workspace::Error::MemberTargetNotEnabled) => {
            Some(Cow::Borrowed(
                "This account is disabled. To claim ownership, enable it in your directory.",
            ))
        }
        FirstOwnerError::Organization(coral_workspace::Error::EmailHeld(_)) => {
            Some(Cow::Borrowed("That email address is already in use."))
        }
        _ => None,
    };
    if let Some(message) = validation_message {
        return render_sealed_claim_form(
            state,
            pending,
            &submission.sealed.browser_binding,
            now_unix_secs,
            ClaimFormView {
                status: StatusCode::BAD_REQUEST,
                email: &submission.email,
                name: &submission.name,
                error: Some(message.as_ref()),
            },
        );
    }
    tracing::warn!(
        error.type = safe::kind(claim_error_code(error)),
        "First-owner claim could not create the first Organization Owner"
    );
    let status = if error.database_error().is_some() {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    unavailable_page(status)
}

fn claim_error_code(error: &FirstOwnerError) -> &'static str {
    if let Some(db_error) = error.database_error() {
        return db_error.code();
    }
    match error {
        FirstOwnerError::Password(_) => "password",
        FirstOwnerError::Hashing => "hashing",
        FirstOwnerError::CorruptData(_) => "corrupt_data",
        FirstOwnerError::Database(db_error) => db_error.code(),
        FirstOwnerError::Organization(_) => "organization",
    }
}

/// Scans `raw` within [`query`]'s parameter bounds and returns the non-empty
/// `value` query parameter, if present.
fn parse_claim_value(raw: &str) -> Result<Option<Zeroizing<String>>, ()> {
    let mut value = None;
    query::scan(raw, |name, raw_value| {
        if name == "value" {
            value = Some(Zeroizing::new(raw_value.into_owned()));
        }
    })?;
    match value {
        Some(v) if !v.is_empty() => Ok(Some(v)),
        Some(_) => Err(()),
        None => Ok(None),
    }
}

struct ClaimSubmission {
    sealed: SealedTicket,
    email: String,
    name: String,
    password: Zeroizing<String>,
}

async fn parse_claim_submission(
    request: Request,
    expected_origin: &str,
    secure_cookie: bool,
) -> Result<ClaimSubmission, ()> {
    let form =
        approval_page::read_browser_bound_form(request, expected_origin, secure_cookie).await?;
    let mut ticket = None;
    let mut email = None;
    let mut name = None;
    let mut password = None;
    for (index, (field, value)) in form_urlencoded::parse(&form.body).enumerate() {
        if index >= 4 {
            return Err(());
        }
        match field.as_ref() {
            "ticket" if ticket.is_none() => ticket = Some(value.into_owned()),
            "email" if email.is_none() => email = Some(value.into_owned()),
            "name" if name.is_none() => name = Some(value.into_owned()),
            "password" if password.is_none() => password = Some(Zeroizing::new(value.into_owned())),
            _ => return Err(()),
        }
    }
    Ok(ClaimSubmission {
        sealed: SealedTicket::parse(ticket, form.browser_binding)?,
        email: email.ok_or(())?,
        name: name.ok_or(())?,
        password: password.ok_or(())?,
    })
}

#[derive(Clone, Copy)]
struct ClaimFormView<'a> {
    status: StatusCode,
    email: &'a str,
    name: &'a str,
    error: Option<&'a str>,
}

fn render_sealed_claim_form(
    state: &AuthorizationServerHttpState,
    pending: &PendingFirstOwnerClaim,
    browser_binding: &BrowserBinding,
    now_unix_secs: u64,
    view: ClaimFormView<'_>,
) -> Response {
    let expires_at = now_unix_secs + approval_page::APPROVAL_MAX_AGE_SECONDS;
    let Ok(ticket) = pending.seal(
        state.settings.handshake_keys(),
        browser_binding.as_bytes(),
        expires_at,
    ) else {
        return unavailable_page(StatusCode::INTERNAL_SERVER_ERROR);
    };
    let error_block = view.error.map_or_else(String::new, |message| {
        format!(
            "\n      <p class=\"notice error\" role=\"alert\">{}</p>",
            escape_html(message)
        )
    });
    let directory_active = state.user_directory.is_directory_provisioning_active();
    let intro = if directory_active {
        "To claim ownership, enter your email and password. Your name is optional if your directory already added you."
    } else {
        "Create your owner account to get started with Coral."
    };
    let name_required = if directory_active { "" } else { " required" };
    let Some(body) = render_template(CLAIM_FORM_PAGE, |slot| {
        Some(match slot {
            "intro" => Cow::Borrowed(intro),
            "ticket" => Cow::Owned(escape_html(&ticket)),
            "email" => Cow::Owned(escape_html(view.email)),
            "name" => Cow::Owned(escape_html(view.name)),
            "name_required" => Cow::Borrowed(name_required),
            "error" => Cow::Borrowed(&error_block),
            _ => return None,
        })
    }) else {
        return unavailable_page(StatusCode::INTERNAL_SERVER_ERROR);
    };
    let Some(cookie) =
        approval_page::approval_cookie_header(browser_binding, state.secure_cookies())
    else {
        return unavailable_page(StatusCode::INTERNAL_SERVER_ERROR);
    };
    let mut response = approval_page::html_page_with_status(view.status, body);
    response.headers_mut().insert(header::SET_COOKIE, cookie);
    response
}

fn success_page(fresh_sign_in_url: Option<&str>) -> Response {
    let action = fresh_sign_in_url.map_or_else(String::new, |url| {
        format!(
            "\n      <a class=\"connect\" href=\"{}\">Sign in</a>",
            escape_html(url)
        )
    });
    message_page(
        StatusCode::OK,
        "Account created",
        "Your owner account is ready",
        "Sign in with your email and password to get started.",
        &action,
    )
}

fn refused_page() -> Response {
    message_page(
        StatusCode::BAD_REQUEST,
        "Setup link invalid",
        "This setup link isn't valid",
        "Use the latest setup link from Coral's startup output. If an owner already exists, sign in instead.",
        "",
    )
}

fn invalid_submission_page() -> Response {
    message_page(
        StatusCode::BAD_REQUEST,
        "Invalid request",
        "This setup request isn't valid",
        "Open your setup link again to finish creating your owner account.",
        "",
    )
}

fn unavailable_page(status: StatusCode) -> Response {
    message_page(
        status,
        "Setup unavailable",
        "Setup is temporarily unavailable",
        "We couldn't finish creating your account. Try again in a moment.",
        "",
    )
}

fn message_page(
    status: StatusCode,
    page_title: &str,
    heading: &str,
    message: &str,
    action: &str,
) -> Response {
    let Some(body) = render_template(CLAIM_MESSAGE_PAGE, |slot| {
        Some(match slot {
            "page_title" => Cow::Owned(escape_html(page_title)),
            "heading" => Cow::Owned(escape_html(heading)),
            "message" => Cow::Owned(escape_html(message)),
            "action" => Cow::Borrowed(action),
            _ => return None,
        })
    }) else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    approval_page::html_page_with_status(status, body)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use coral_auth::UserDirectory;
    use coral_auth::sign_in_credentials::{self, SignInCheck};
    use coral_db::UnixNanos;
    use coral_test_support::{ManualClock, trace};
    use coral_workspace::{OrganizationModule, OrganizationRole};
    use reqwest::StatusCode;
    use reqwest::header::{CONTENT_TYPE, COOKIE, ORIGIN, SET_COOKIE};
    use tracing_subscriber::layer::SubscriberExt as _;
    use url::Url;

    use super::{FirstOwnerClaim, parse_claim_value};
    use crate::auth::authorization_server::approval_page::APPROVAL_MAX_AGE_SECONDS;
    use crate::auth::authorization_server::test_state::{
        assert_approval_page_headers, assert_script_free_styled_html, browser, claim_rows,
        cookie_pair, database, http_state, serve, serve_built_in_mode, ticket_from_page,
    };
    use crate::auth::query;
    use crate::auth::sealed_handshake::{ClientRequest, PendingApproval};
    use crate::auth::test_config::{AUTH_ISSUER, resolved_built_in_settings};

    const NOW: UnixNanos = UnixNanos::new(1_800_000_000 * 1_000_000_000);
    const WEB: &str = "https://reef.example.test";
    const PASSWORD: &str = "correct horse battery";
    const CLAIM_LINK_REFUSED: &str = "This setup link isn&#39;t valid";
    const SUBMISSION_INVALID: &str = "This setup request isn&#39;t valid";

    fn claim_value_from_url(claim_url: &str) -> String {
        let parsed = Url::parse(claim_url).expect("claim URL");
        assert_eq!(parsed.origin().ascii_serialization(), AUTH_ISSUER);
        assert_eq!(parsed.path(), "/claim");
        let value = parsed
            .query_pairs()
            .find(|(key, _)| key == "value")
            .expect("value query parameter")
            .1
            .into_owned();
        assert_eq!(value.len(), 43, "32 random bytes base64url no-pad");
        assert!(
            value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        );
        value
    }

    async fn open_claim_form(
        http: &reqwest::Client,
        endpoint: &str,
        value: &str,
    ) -> (String, String, String) {
        let get = http
            .get(format!("{endpoint}/claim?value={value}"))
            .send()
            .await
            .expect("GET /claim");
        assert_eq!(get.status(), StatusCode::OK);
        assert_approval_page_headers(get.headers(), "GET /claim");
        let cookie = cookie_pair(&get, "__Host-coral_oauth_approval=");
        let html = get.text().await.expect("form HTML");
        assert_script_free_styled_html(&html, "claim form");
        assert!(
            !html.contains("minlength=") && !html.contains("maxlength="),
            "password bounds must be enforced server-side on NFC scalar values, not UTF-16 code units"
        );
        assert!(
            !html.contains(value),
            "raw claim secret stays sealed inside the ticket"
        );
        let ticket = ticket_from_page(&html);
        (cookie, ticket, html)
    }

    async fn assert_refusal_page(response: reqwest::Response, expected_heading: &str, case: &str) {
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{case}");
        assert_approval_page_headers(response.headers(), case);
        let html = response.text().await.expect("refused HTML");
        assert_script_free_styled_html(&html, case);
        assert!(!html.contains("<form"), "{case}: {html}");
        assert!(html.contains(expected_heading), "{case}: {html}");
    }

    fn expected_claim_delta(before: &[(&'static str, i64)]) -> Vec<(&'static str, i64)> {
        before
            .iter()
            .map(|&(table, count)| {
                let delta = i64::from(table != "oauth_authorization_codes");
                (table, count + delta)
            })
            .collect()
    }

    async fn submit_claim(
        http: &reqwest::Client,
        endpoint: &str,
        cookie: &str,
        ticket: &str,
        email: &str,
        name: &str,
        password: &str,
    ) -> reqwest::Response {
        http.post(format!("{endpoint}/claim"))
            .header(ORIGIN, AUTH_ISSUER)
            .header(COOKIE, cookie)
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .form(&[
                ("ticket", ticket),
                ("email", email),
                ("name", name),
                ("password", password),
            ])
            .send()
            .await
            .expect("POST /claim")
    }

    async fn assert_owner_record(
        database: &Arc<coral_db::Database>,
        lookup_email: &str,
        expected_email: &str,
        expected_name: &str,
        password: &str,
    ) -> (
        coral_workspace::UserId,
        coral_workspace::OrganizationMembership,
        coral_workspace::UserProfile,
    ) {
        let organization = OrganizationModule::new(Arc::clone(database));
        assert!(organization.has_owner().await.expect("has_owner"));
        let SignInCheck::Matched(user_id) =
            sign_in_credentials::check_sign_in(database, lookup_email, password, NOW)
                .await
                .expect("check_sign_in")
        else {
            panic!("expected Sign-in Credential to match");
        };
        let actor = organization
            .resolve_user_authority(&user_id)
            .await
            .expect("resolve authority");
        assert_eq!(actor.organization_role(), Some(OrganizationRole::Owner));
        let (membership, profile) = organization
            .inspect_current_membership(&actor)
            .await
            .expect("inspect membership");
        assert_eq!(profile.name.as_deref(), Some(expected_name));
        assert_eq!(profile.email.as_deref(), Some(expected_email));
        (user_id, membership, profile)
    }

    /// Catches: claim URL omitted when no Owner exists, claim form leaking
    /// raw secret or scripts, successful POST failing to create the Owner with
    /// profile and Sign-in Credential, signing someone in, omitting "Your
    /// password is set" / sign-in link, retaining the secret after retirement,
    /// or allowing a second claim.
    #[tokio::test]
    async fn claim_creates_first_owner_and_refuses_second_claim() {
        let fixture = database().await;
        let before = claim_rows(&fixture).await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let server = serve_built_in_mode(
            &fixture,
            clock,
            &format!("[listeners.web]\npublic_url = '{WEB}'\n"),
            &[WEB],
            None,
        )
        .await;
        let claim_url = server
            .first_owner_claim_url()
            .expect("unclaimed built-in start mints a claim URL");
        let value = claim_value_from_url(&claim_url);
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();

        let (cookie, ticket, _form_html) = open_claim_form(&http, &endpoint, &value).await;
        assert_eq!(claim_rows(&fixture).await, before);

        let post = submit_claim(
            &http,
            &endpoint,
            &cookie,
            &ticket,
            "Ada@Example.test",
            "Ada Lovelace",
            PASSWORD,
        )
        .await;
        assert_eq!(post.status(), StatusCode::OK);
        assert_approval_page_headers(post.headers(), "POST /claim success");
        assert!(
            !post.headers().contains_key(SET_COOKIE),
            "claim sets a password and signs nobody in"
        );
        assert_eq!(
            server.first_owner_claim_url(),
            None,
            "in-memory claim URL is cleared once retired"
        );
        let done_html = post.text().await.expect("done HTML");
        assert_script_free_styled_html(&done_html, "done page");
        assert!(
            done_html.contains("Your owner account is ready"),
            "{done_html}"
        );
        assert!(
            done_html.contains(&format!("href=\"{WEB}/login?fresh=1\"")),
            "{done_html}"
        );
        let after_owner = claim_rows(&fixture).await;
        assert_eq!(after_owner, expected_claim_delta(&before));
        let owner_record = assert_owner_record(
            &fixture.database(),
            "ada@example.test",
            "Ada@Example.test",
            "Ada Lovelace",
            PASSWORD,
        )
        .await;

        // Second claim attempt (same value, wrong value, and replayed POST) is refused.
        for candidate in [value.as_str(), "wrong-claim-value", ""] {
            let second_get = http
                .get(format!("{endpoint}/claim?value={candidate}"))
                .send()
                .await
                .expect("second GET /claim");
            assert_refusal_page(second_get, CLAIM_LINK_REFUSED, "second GET /claim").await;
        }
        let second_post = submit_claim(
            &http,
            &endpoint,
            &cookie,
            &ticket,
            "bea@example.test",
            "Bea",
            "another valid password",
        )
        .await;
        assert_refusal_page(second_post, CLAIM_LINK_REFUSED, "second POST /claim").await;
        assert_eq!(claim_rows(&fixture).await, after_owner);
        assert_eq!(
            assert_owner_record(
                &fixture.database(),
                "ada@example.test",
                "Ada@Example.test",
                "Ada Lovelace",
                PASSWORD,
            )
            .await,
            owner_record
        );

        server.shutdown().await.expect("shutdown");
    }

    /// Catches: success page breaking or rendering a dead link when
    /// `[listeners.web]` is not configured, or non-BMP Unicode passwords
    /// (512 UTF-16 code units, 256 NFC scalar values) being rejected.
    #[tokio::test]
    async fn claim_without_web_listener_omits_sign_in_link_and_accepts_256_unicode_scalars() {
        let fixture = database().await;
        let before = claim_rows(&fixture).await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let server = serve_built_in_mode(&fixture, clock, "", &[], None).await;
        let value = claim_value_from_url(
            &server
                .first_owner_claim_url()
                .expect("unclaimed built-in start mints a claim URL"),
        );
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();

        let unicode_password = "🔑".repeat(256);
        let (cookie, ticket, _) = open_claim_form(&http, &endpoint, &value).await;
        let post = submit_claim(
            &http,
            &endpoint,
            &cookie,
            &ticket,
            "ada@example.test",
            "Ada",
            &unicode_password,
        )
        .await;
        assert_eq!(post.status(), StatusCode::OK);
        let done_html = post.text().await.expect("done HTML");
        assert_script_free_styled_html(&done_html, "done page without web");
        assert!(
            done_html.contains("Your owner account is ready"),
            "{done_html}"
        );
        assert!(!done_html.contains("<a "), "{done_html}");
        assert_eq!(claim_rows(&fixture).await, expected_claim_delta(&before));
        assert!(matches!(
            sign_in_credentials::check_sign_in(
                &fixture.database(),
                "ada@example.test",
                &unicode_password,
                NOW
            )
            .await
            .expect("check unicode password"),
            SignInCheck::Matched(_)
        ));

        server.shutdown().await.expect("shutdown");
    }

    /// Catches: a value or sealed ticket from before a restart being accepted
    /// after restart, or a restart failing to mint a new working claim value.
    #[tokio::test]
    async fn restart_replaces_claim_value_and_refuses_previous_instances_value_and_ticket() {
        let fixture = database().await;
        let before = claim_rows(&fixture).await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let http = browser();

        // First Coral Instance starts while unclaimed and renders a form.
        let first = serve_built_in_mode(&fixture, clock.clone(), "", &[], None).await;
        let old_value = claim_value_from_url(
            &first
                .first_owner_claim_url()
                .expect("first instance claim URL"),
        );
        let (old_cookie, old_ticket, _) =
            open_claim_form(&http, first.endpoint_uri(), &old_value).await;
        first.shutdown().await.expect("shutdown first");

        // Restart: fresh Coral Instance against the same database gets a new value.
        let second = serve_built_in_mode(&fixture, clock, "", &[], None).await;
        let new_value = claim_value_from_url(
            &second
                .first_owner_claim_url()
                .expect("second instance claim URL"),
        );
        assert_ne!(old_value, new_value);
        let endpoint = second.endpoint_uri().to_owned();

        // Both the old query value and the old sealed ticket are refused without mutating state.
        let old_get = http
            .get(format!("{endpoint}/claim?value={old_value}"))
            .send()
            .await
            .expect("GET with old value");
        assert_refusal_page(old_get, CLAIM_LINK_REFUSED, "GET with pre-restart value").await;

        let old_post = submit_claim(
            &http,
            &endpoint,
            &old_cookie,
            &old_ticket,
            "ada@example.test",
            "Ada",
            PASSWORD,
        )
        .await;
        assert_refusal_page(old_post, CLAIM_LINK_REFUSED, "POST with pre-restart ticket").await;
        assert_eq!(claim_rows(&fixture).await, before);

        // The new instance's value still succeeds.
        let (cookie, ticket, _) = open_claim_form(&http, &endpoint, &new_value).await;
        let ok = submit_claim(
            &http,
            &endpoint,
            &cookie,
            &ticket,
            "ada@example.test",
            "Ada",
            PASSWORD,
        )
        .await;
        assert_eq!(ok.status(), StatusCode::OK);
        assert!(
            ok.text()
                .await
                .expect("done")
                .contains("Your owner account is ready")
        );
        assert_eq!(claim_rows(&fixture).await, expected_claim_delta(&before));

        second.shutdown().await.expect("shutdown second");
    }

    /// Catches: two concurrent POST /claim submissions creating two Owners,
    /// returning a 500, or leaving extra rows behind.
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_claim_submissions_create_one_owner_and_refuse_the_other() {
        let fixture = database().await;
        let before = claim_rows(&fixture).await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let server = serve_built_in_mode(&fixture, clock, "", &[], None).await;
        let value = claim_value_from_url(
            &server
                .first_owner_claim_url()
                .expect("unclaimed built-in start mints a claim URL"),
        );
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();

        let (cookie_a, ticket_a, _) = open_claim_form(&http, &endpoint, &value).await;
        let (cookie_b, ticket_b, _) = open_claim_form(&http, &endpoint, &value).await;

        let (resp_a, resp_b) = tokio::join!(
            submit_claim(
                &http,
                &endpoint,
                &cookie_a,
                &ticket_a,
                "ada@example.test",
                "Ada",
                PASSWORD,
            ),
            submit_claim(
                &http,
                &endpoint,
                &cookie_b,
                &ticket_b,
                "bea@example.test",
                "Bea",
                "purple monkey dishwasher",
            ),
        );

        let (winner, loser) = match (resp_a.status(), resp_b.status()) {
            (StatusCode::OK, StatusCode::BAD_REQUEST) => (resp_a, resp_b),
            (StatusCode::BAD_REQUEST, StatusCode::OK) => (resp_b, resp_a),
            other => panic!("expected one 200 OK and one 400 Bad Request, got {other:?}"),
        };
        assert!(
            winner
                .text()
                .await
                .expect("winner HTML")
                .contains("Your owner account is ready")
        );
        assert_refusal_page(loser, CLAIM_LINK_REFUSED, "concurrent loser").await;
        assert_eq!(server.first_owner_claim_url(), None);
        assert_eq!(claim_rows(&fixture).await, expected_claim_delta(&before));

        server.shutdown().await.expect("shutdown");
    }

    /// Catches: a second Coral Instance still serving or accepting its
    /// in-memory claim value after another instance already created an Owner.
    #[tokio::test]
    async fn claim_retires_when_owner_created_externally() {
        let fixture = database().await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let server = serve_built_in_mode(&fixture, clock, "", &[], None).await;
        let value = claim_value_from_url(
            &server
                .first_owner_claim_url()
                .expect("unclaimed built-in start mints a claim URL"),
        );
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();

        let (cookie, ticket, _) = open_claim_form(&http, &endpoint, &value).await;

        // Another Coral Instance claims the deployment first.
        let external = UserDirectory::new(fixture.database())
            .create_first_owner("first@example.test", "First", PASSWORD, NOW, trace('f'))
            .await
            .expect("external first owner");
        let after_external = claim_rows(&fixture).await;

        let post = submit_claim(
            &http,
            &endpoint,
            &cookie,
            &ticket,
            "second@example.test",
            "Second",
            PASSWORD,
        )
        .await;
        assert_refusal_page(post, CLAIM_LINK_REFUSED, "POST after external claim").await;
        assert_eq!(server.first_owner_claim_url(), None);
        let get = http
            .get(format!("{endpoint}/claim?value={value}"))
            .send()
            .await
            .expect("GET after external claim");
        assert_refusal_page(get, CLAIM_LINK_REFUSED, "GET after external claim").await;
        assert_eq!(claim_rows(&fixture).await, after_external);
        assert_eq!(
            sign_in_credentials::check_sign_in(
                &fixture.database(),
                "first@example.test",
                PASSWORD,
                NOW
            )
            .await
            .expect("external owner credential intact"),
            SignInCheck::Matched(external.user_id().clone())
        );

        server.shutdown().await.expect("shutdown");
    }

    /// Catches: validation errors burning the in-memory claim value, failing
    /// to escape user input, echoing passwords back, or blocking a subsequent
    /// valid submission.
    #[tokio::test]
    async fn validation_errors_rerender_escaped_form_without_burning_claim_value() {
        let fixture = database().await;
        let before = claim_rows(&fixture).await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let server = serve_built_in_mode(&fixture, clock, "", &[], None).await;
        let value = claim_value_from_url(
            &server
                .first_owner_claim_url()
                .expect("unclaimed built-in start mints a claim URL"),
        );
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();

        let (mut cookie, mut ticket, _) = open_claim_form(&http, &endpoint, &value).await;
        let too_long_password = "p".repeat(257);

        for (case, email, name, password, expected_error, escaped_fragment) in [
            (
                "short password",
                "ada@example.test",
                "Ada",
                "short7!",
                "at least 8 characters",
                "ada@example.test",
            ),
            (
                "too long password",
                "ada@example.test",
                "Ada",
                too_long_password.as_str(),
                "256 characters or fewer",
                "ada@example.test",
            ),
            (
                "invalid email with XSS",
                "bad<script>@@ticket@@",
                "Ada \"O'Connor\" <bdi>",
                PASSWORD,
                "valid email address",
                "bad&lt;script&gt;@@ticket@@",
            ),
            (
                "blank name",
                "ada@example.test",
                "   ",
                PASSWORD,
                "up to 256 characters",
                "ada@example.test",
            ),
        ] {
            let response =
                submit_claim(&http, &endpoint, &cookie, &ticket, email, name, password).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{case}");
            assert_approval_page_headers(response.headers(), case);
            cookie = cookie_pair(&response, "__Host-coral_oauth_approval=");
            let html = response.text().await.expect("re-rendered HTML");
            assert!(!html.to_ascii_lowercase().contains("<script"), "{case}");
            assert!(!html.contains(" style="), "{case}");
            assert!(html.contains("role=\"alert\""), "{case}: {html}");
            assert!(html.contains(expected_error), "{case}: {html}");
            assert!(html.contains(escaped_fragment), "{case}: {html}");
            assert!(
                !html.contains(password),
                "{case}: password must never be echoed"
            );
            assert!(
                !html.contains(&value),
                "{case}: raw claim value must stay hidden"
            );
            ticket = ticket_from_page(&html);
            assert_eq!(claim_rows(&fixture).await, before, "{case}");
        }

        // Subsequent valid submission using the re-rendered ticket succeeds.
        let ok = submit_claim(
            &http,
            &endpoint,
            &cookie,
            &ticket,
            "ada@example.test",
            "Ada Lovelace",
            PASSWORD,
        )
        .await;
        assert_eq!(ok.status(), StatusCode::OK);
        assert!(
            ok.text()
                .await
                .expect("done")
                .contains("Your owner account is ready")
        );
        assert_eq!(claim_rows(&fixture).await, expected_claim_delta(&before));

        server.shutdown().await.expect("shutdown");
    }

    fn wrong_purpose_approval_ticket() -> String {
        let (settings, _) = resolved_built_in_settings("");
        PendingApproval {
            request: ClientRequest {
                client_id: "https://client.example.test/oauth/client.json".into(),
                redirect_uri: "https://client.example.test/callback".into(),
                client_state: None,
                code_challenge: "challenge".into(),
                resource: "https://mcp.example.test/mcp".into(),
                refresh_eligible: false,
            },
            client_name: "Client".into(),
        }
        .seal(
            settings.handshake_keys(),
            &[0_u8; 32],
            NOW.whole_seconds() + APPROVAL_MAX_AGE_SECONDS,
        )
        .expect("approval ticket")
    }

    fn tamper_ascii(value: &str) -> String {
        let mut bytes = value.as_bytes().to_vec();
        let mid = bytes.len() / 2;
        if let Some(byte) = bytes.get_mut(mid) {
            *byte = if *byte == b'A' { b'B' } else { b'A' };
        }
        String::from_utf8(bytes).expect("ASCII")
    }

    struct CsrfCase {
        name: &'static str,
        origin: Option<&'static str>,
        cookie: Option<String>,
        content_type: &'static str,
        body: String,
    }

    fn csrf_rejection_cases(cookie: &str, ticket: &str) -> Vec<CsrfCase> {
        let wrong_cookie =
            "__Host-coral_oauth_approval=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".to_owned();
        let approval_ticket = wrong_purpose_approval_ticket();
        let tampered = tamper_ascii(ticket);
        let form = format!("ticket={ticket}&email=ada%40example.test&name=Ada&password={PASSWORD}");
        let case = |name, origin, cookie, content_type, body| CsrfCase {
            name,
            origin,
            cookie,
            content_type,
            body,
        };
        vec![
            case(
                "missing Origin",
                None,
                Some(cookie.to_owned()),
                "application/x-www-form-urlencoded",
                form.clone(),
            ),
            case(
                "wrong Origin",
                Some("https://evil.example.test"),
                Some(cookie.to_owned()),
                "application/x-www-form-urlencoded",
                form.clone(),
            ),
            case(
                "missing cookie",
                Some(AUTH_ISSUER),
                None,
                "application/x-www-form-urlencoded",
                form.clone(),
            ),
            case(
                "wrong browser cookie",
                Some(AUTH_ISSUER),
                Some(wrong_cookie.clone()),
                "application/x-www-form-urlencoded",
                form.clone(),
            ),
            case(
                "tampered ticket",
                Some(AUTH_ISSUER),
                Some(cookie.to_owned()),
                "application/x-www-form-urlencoded",
                format!("ticket={tampered}&email=ada%40example.test&name=Ada&password={PASSWORD}"),
            ),
            case(
                "wrong-purpose approval ticket",
                Some(AUTH_ISSUER),
                Some(wrong_cookie),
                "application/x-www-form-urlencoded",
                format!(
                    "ticket={approval_ticket}&email=ada%40example.test&name=Ada&password={PASSWORD}"
                ),
            ),
            case(
                "wrong content type",
                Some(AUTH_ISSUER),
                Some(cookie.to_owned()),
                "application/json",
                r#"{"ticket":"x","email":"ada@example.test","name":"Ada","password":"correct horse battery"}"#.into(),
            ),
            case(
                "extra unexpected form field",
                Some(AUTH_ISSUER),
                Some(cookie.to_owned()),
                "application/x-www-form-urlencoded",
                format!("{form}&extra=1"),
            ),
        ]
    }

    /// Catches: CSRF checks (Origin, cookie, sealed ticket expiry/tampering/purpose,
    /// content type, extra fields) letting a POST through or burning the claim value.
    #[tokio::test]
    async fn csrf_and_malformed_requests_refuse_without_burning_claim_value() {
        let fixture = database().await;
        let before = claim_rows(&fixture).await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let server = serve_built_in_mode(&fixture, clock.clone(), "", &[], None).await;
        let value = claim_value_from_url(
            &server
                .first_owner_claim_url()
                .expect("unclaimed built-in start mints a claim URL"),
        );
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();

        let (cookie, ticket, _) = open_claim_form(&http, &endpoint, &value).await;
        for case in csrf_rejection_cases(&cookie, &ticket) {
            let mut req = http
                .post(format!("{endpoint}/claim"))
                .header(CONTENT_TYPE, case.content_type)
                .body(case.body);
            if let Some(origin) = case.origin {
                req = req.header(ORIGIN, origin);
            }
            if let Some(cookie_hdr) = case.cookie {
                req = req.header(COOKIE, cookie_hdr);
            }
            let response = req.send().await.expect("POST /claim");
            assert_refusal_page(response, SUBMISSION_INVALID, case.name).await;
            assert_eq!(claim_rows(&fixture).await, before, "{}", case.name);
        }

        // Expired ticket (past 5-minute TTL) is refused without burning the claim value.
        clock.advance(Duration::from_secs(APPROVAL_MAX_AGE_SECONDS));
        let expired = submit_claim(
            &http,
            &endpoint,
            &cookie,
            &ticket,
            "ada@example.test",
            "Ada",
            PASSWORD,
        )
        .await;
        assert_refusal_page(expired, SUBMISSION_INVALID, "expired ticket").await;
        assert_eq!(claim_rows(&fixture).await, before);

        // Reopening the claim link after all refusals still succeeds.
        let (fresh_cookie, fresh_ticket, _) = open_claim_form(&http, &endpoint, &value).await;
        let ok = submit_claim(
            &http,
            &endpoint,
            &fresh_cookie,
            &fresh_ticket,
            "ada@example.test",
            "Ada",
            PASSWORD,
        )
        .await;
        assert_eq!(ok.status(), StatusCode::OK);
        assert_eq!(claim_rows(&fixture).await, expected_claim_delta(&before));

        server.shutdown().await.expect("shutdown");
    }

    /// Catches: startup minting a claim URL when an Owner already exists or
    /// under non-built-in modes, or non-built-in modes serving `/claim`.
    #[tokio::test]
    async fn startup_mints_no_claim_when_owner_exists_or_mode_is_not_built_in() {
        let fixture = database().await;
        let before = claim_rows(&fixture).await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let http = browser();

        // Non-built-in mode (OIDC) mints no claim URL and returns 404 on /claim.
        let oidc = serve(http_state(&fixture, "https://provider.invalid", "", &[])).await;
        assert_eq!(oidc.first_owner_claim_url(), None);
        let oidc_get = http
            .get(format!("{}/claim?value=anything", oidc.endpoint_uri()))
            .send()
            .await
            .expect("GET /claim on OIDC");
        assert_eq!(oidc_get.status(), StatusCode::NOT_FOUND);
        let oidc_post = http
            .post(format!("{}/claim", oidc.endpoint_uri()))
            .send()
            .await
            .expect("POST /claim on OIDC");
        assert_eq!(oidc_post.status(), StatusCode::NOT_FOUND);
        assert_eq!(claim_rows(&fixture).await, before);
        oidc.shutdown().await.expect("shutdown OIDC");

        // Built-in mode when an Owner already exists mints no claim URL and refuses /claim.
        UserDirectory::new(fixture.database())
            .create_first_owner("ada@example.test", "Ada", PASSWORD, NOW, trace('1'))
            .await
            .expect("seed owner");
        let after_seed = claim_rows(&fixture).await;
        let owned = serve_built_in_mode(&fixture, clock, "", &[], None).await;
        assert_eq!(owned.first_owner_claim_url(), None);
        let owned_get = http
            .get(format!("{}/claim?value=anything", owned.endpoint_uri()))
            .send()
            .await
            .expect("GET /claim when owned");
        assert_refusal_page(owned_get, CLAIM_LINK_REFUSED, "owned GET /claim").await;
        let owned_post = http
            .post(format!("{}/claim", owned.endpoint_uri()))
            .header(ORIGIN, AUTH_ISSUER)
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(
                "ticket=anything&email=bea%40example.test&name=Bea&password=correct+horse+battery",
            )
            .send()
            .await
            .expect("POST /claim when owned");
        assert_refusal_page(owned_post, SUBMISSION_INVALID, "owned POST /claim").await;
        assert_eq!(claim_rows(&fixture).await, after_seed);
        owned.shutdown().await.expect("shutdown owned");
    }

    /// Catches: claim secret, password, email, or name leaking into tracing
    /// logs, spans, or Debug output.
    #[tokio::test]
    async fn claim_secret_and_user_inputs_never_enter_logs_spans_or_debug() {
        let export = coral_telemetry::testing::ExportCapture::default();
        let spans = coral_telemetry::testing::SpanCapture::exporting_to(&export);
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(export.log_layer())
                .with(spans.layer()),
        );

        let fixture = database().await;
        let clock = Arc::new(ManualClock::starting_at(NOW));
        let server = serve_built_in_mode(&fixture, clock, "", &[], None).await;
        let claim_url = server.first_owner_claim_url().expect("claim URL");
        let value = claim_value_from_url(&claim_url);
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();

        let debug_repr = format!(
            "{:?}",
            FirstOwnerClaim::active(
                Url::parse(AUTH_ISSUER).expect("issuer"),
                zeroize::Zeroizing::new(value.clone())
            )
        );
        assert!(!debug_repr.contains(&value), "{debug_repr}");

        let secret_email = "secret-owner-email@example.test";
        let secret_name = "Secret Owner Name";
        let secret_password = "super-secret-claim-password";

        let (cookie, ticket, _) = open_claim_form(&http, &endpoint, &value).await;
        let bad = submit_claim(
            &http,
            &endpoint,
            &cookie,
            &ticket,
            "not-an-email",
            secret_name,
            "short",
        )
        .await;
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
        let bad_cookie = cookie_pair(&bad, "__Host-coral_oauth_approval=");
        let bad_ticket = ticket_from_page(&bad.text().await.expect("bad html"));

        let ok = submit_claim(
            &http,
            &endpoint,
            &bad_cookie,
            &bad_ticket,
            secret_email,
            secret_name,
            secret_password,
        )
        .await;
        assert_eq!(ok.status(), StatusCode::OK);

        let telemetry = export.text();
        for secret in [
            value.as_str(),
            secret_email,
            secret_name,
            secret_password,
            "not-an-email",
            "short",
            "argon2",
        ] {
            assert!(
                !telemetry.contains(secret),
                "{secret} leaked in telemetry: {telemetry}"
            );
        }

        server.shutdown().await.expect("shutdown");
    }

    #[test]
    fn malformed_and_duplicate_claim_queries_are_rejected() {
        assert_eq!(parse_claim_value(""), Ok(None));
        assert_eq!(parse_claim_value("value="), Err(()));
        assert_eq!(parse_claim_value("value=abc&%76alue=def"), Err(()));
        for raw in query::rejected_queries() {
            assert_eq!(parse_claim_value(&raw), Err(()), "accepted malformed query");
        }
    }

    async fn seed_directory_member(
        db: &Arc<coral_db::Database>,
        email: &str,
        display_name: &str,
        active: bool,
    ) -> coral_workspace::UserId {
        let workflow = coral_administration::DirectoryProvisioningWorkflow::new(db.clone());
        let trace_id = trace('d');
        workflow
            .create_user(
                coral_administration::DirectoryUserInput {
                    user_name: &email.to_ascii_lowercase(),
                    external_id: Some(email),
                    display_name: Some(display_name),
                    given_name: None,
                    family_name: None,
                    email: Some(email),
                    active,
                },
                coral_administration::DirectoryRequestContext {
                    channel: "directory",
                    request_method: Some("POST"),
                    occurred_at: NOW,
                    trace_id: &trace_id,
                },
            )
            .await
            .expect("create directory user")
            .user_id
    }

    /// Catches: `/claim` requiring a name or failing to promote an enabled
    /// Directory-managed Member when Directory provisioning is configured,
    /// overwriting their Directory profile, or failing to report a disabled
    /// Directory Member without burning the claim link.
    #[tokio::test]
    async fn claim_promotes_directory_managed_member_and_refuses_disabled_member() {
        let fixture = database().await;
        let db = fixture.database();
        let mut state = crate::auth::authorization_server::test_state::built_in_http_state(
            &fixture,
            Arc::new(ManualClock::starting_at(NOW)),
            "",
            &[],
        );
        state.organization = state
            .organization
            .with_directory_provisioning(coral_workspace::DirectoryProvisioning::Configured);
        state.user_directory = state
            .user_directory
            .with_directory_provisioning(coral_workspace::DirectoryProvisioning::Configured);
        state.first_owner_claim = FirstOwnerClaim::prepare(&state.settings, &state.organization)
            .await
            .expect("prepare claim");
        let server = serve(state).await;
        let value = claim_value_from_url(
            &server
                .first_owner_claim_url()
                .expect("unclaimed built-in start mints a claim URL"),
        );
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();

        let _disabled =
            seed_directory_member(&db, "off@example.test", "Disabled Member", false).await;
        let enabled_id = seed_directory_member(&db, "Ada@Example.test", "Ada Lovelace", true).await;

        let (cookie, ticket, form_html) = open_claim_form(&http, &endpoint, &value).await;
        assert!(
            form_html.contains(
                "To claim ownership, enter your email and password. Your name is optional if your directory already added you."
            ),
            "{form_html}"
        );
        assert!(
            form_html.contains(
                r#"<input id="name" name="name" type="text" value="" autocomplete="name">"#
            ),
            "{form_html}"
        );

        let disabled_resp = submit_claim(
            &http,
            &endpoint,
            &cookie,
            &ticket,
            "off@example.test",
            "",
            PASSWORD,
        )
        .await;
        assert_eq!(disabled_resp.status(), StatusCode::BAD_REQUEST);
        let next_cookie = cookie_pair(&disabled_resp, "__Host-coral_oauth_approval=");
        let disabled_html = disabled_resp.text().await.expect("disabled HTML");
        assert!(
            disabled_html.contains(
                "This account is disabled. To claim ownership, enable it in your directory."
            ),
            "{disabled_html}"
        );
        let next_ticket = ticket_from_page(&disabled_html);

        let ok = submit_claim(
            &http,
            &endpoint,
            &next_cookie,
            &next_ticket,
            "ADA@example.test",
            "",
            PASSWORD,
        )
        .await;
        assert_eq!(ok.status(), StatusCode::OK);
        assert!(
            ok.text()
                .await
                .expect("done")
                .contains("Your owner account is ready")
        );
        assert_eq!(server.first_owner_claim_url(), None);

        let (claimed_id, membership, _) = assert_owner_record(
            &db,
            "ada@example.test",
            "Ada@Example.test",
            "Ada Lovelace",
            PASSWORD,
        )
        .await;
        assert_eq!(claimed_id, enabled_id);
        assert_eq!(membership.version().get(), 2);

        server.shutdown().await.expect("shutdown");
    }

    /// Catches: `/claim` still offering or performing Directory-member
    /// promotion when the Enterprise Feature gate for Directory provisioning
    /// is disabled at runtime.
    #[tokio::test]
    async fn claim_pauses_directory_promotion_when_provisioning_feature_is_disabled() {
        let fixture = database().await;
        let db = fixture.database();
        let mut state = crate::auth::authorization_server::test_state::built_in_http_state(
            &fixture,
            Arc::new(ManualClock::starting_at(NOW)),
            "",
            &[],
        );
        state.organization = state
            .organization
            .with_directory_provisioning(coral_workspace::DirectoryProvisioning::Configured);
        state.user_directory = state
            .user_directory
            .with_directory_provisioning_enabled(Arc::new(|| false));
        state.first_owner_claim = FirstOwnerClaim::prepare(&state.settings, &state.organization)
            .await
            .expect("prepare claim");
        let server = serve(state).await;
        let value = claim_value_from_url(
            &server
                .first_owner_claim_url()
                .expect("unclaimed built-in start mints a claim URL"),
        );
        let endpoint = server.endpoint_uri().to_owned();
        let http = browser();

        let _enabled_id =
            seed_directory_member(&db, "Ada@Example.test", "Ada Lovelace", true).await;

        let (cookie, ticket, form_html) = open_claim_form(&http, &endpoint, &value).await;
        assert!(
            form_html.contains("Create your owner account to get started with Coral."),
            "{form_html}"
        );
        assert!(
            form_html.contains(
                r#"<input id="name" name="name" type="text" value="" autocomplete="name" required>"#
            ),
            "{form_html}"
        );

        let refused = submit_claim(
            &http,
            &endpoint,
            &cookie,
            &ticket,
            "ada@example.test",
            "Ada Lovelace",
            PASSWORD,
        )
        .await;
        assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
        assert!(
            refused
                .text()
                .await
                .expect("refused HTML")
                .contains("That email address is already in use.")
        );
        assert!(server.first_owner_claim_url().is_some());
        assert!(
            !OrganizationModule::new(db)
                .has_owner()
                .await
                .expect("has_owner")
        );

        server.shutdown().await.expect("shutdown");
    }
}

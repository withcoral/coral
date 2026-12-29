//! Responses shared by the authorization-server handlers.
//!
//! Every response here carries an authorization code, an error a client acts
//! on, or a redirect to a browser, so all three share one set of security
//! headers and one way of building a redirect. Keeping them here means a
//! handler cannot ship with a weaker header set than its siblings — the state
//! this module was extracted to end, where one handler set `referrer-policy`
//! on its direct errors and the other did not.
//!
//! # Trust
//!
//! Only four kinds of value reach a response body or a `Location` here: a
//! `&'static str` chosen by the calling handler, a sign-in mode's
//! [`Refusal`], whose text is fixed or the compile-time-checked form
//! `<code> <time>`,
//! values the client itself supplied and Coral stored, and a URL the
//! operator configured. Nothing an upstream provider sends is passed in, so a
//! provider cannot steer a redirect or place text in an error.

use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use coral_sign_in::Refusal;
use coral_telemetry::safe;
use url::Url;

/// A redirect target already checked against a client's registration.
///
/// The URL is not re-validated here. It reaches this type having passed
/// [`BrowserRedirect`](coral_outbound::BrowserRedirect) at the
/// point it was matched against the registry, which is the only place with the
/// registration to match against. Client registration and metadata-document
/// resolution reject reserved OAuth response parameters (`code`, `state`,
/// `error`, `error_description`, `error_uri`, `iss`), so appending them here
/// yields at most one occurrence of each.
pub(super) struct TrustedRedirect<'a> {
    url: Url,
    client_state: Option<String>,
    issuer: &'a str,
}

impl<'a> TrustedRedirect<'a> {
    /// Binds a checked callback to the `state` its client sent, if any, and
    /// this authorization server's `issuer`.
    pub(super) fn new(url: Url, client_state: Option<String>, issuer: &'a str) -> Self {
        Self {
            url,
            client_state,
            issuer,
        }
    }

    /// Rebuilds a callback from a redirect URI a store handed back.
    ///
    /// The `None` arm is unreachable in practice: a stored `redirect_uri` was
    /// matched against a registration and parsed under
    /// [`BrowserRedirect`](coral_outbound::BrowserRedirect) before
    /// it was written, so it has already parsed once. It is checked rather than
    /// unwrapped because a store sits between the handler that wrote it and the
    /// one reading it, and a failed authorization beats a panicking handler.
    pub(super) fn parse(
        redirect_uri: &str,
        client_state: Option<String>,
        issuer: &'a str,
    ) -> Option<Self> {
        Some(Self::new(
            Url::parse(redirect_uri).ok()?,
            client_state,
            issuer,
        ))
    }

    /// Redirects the browser back to the client with an authorization code.
    pub(super) fn success(&self, code: &str) -> Response {
        self.redirect("code", code, None)
    }

    /// Redirects the browser back to the client with a fixed OAuth error.
    ///
    /// Both strings are `&'static str` so an error can only ever say what this
    /// crate wrote, never what a provider or a store reported.
    pub(super) fn error(&self, error: &'static str, description: &'static str) -> Response {
        self.redirect("error", error, Some(description))
    }

    /// Redirects the browser back to the client with a sign-in mode's
    /// refusal, and logs it as [`log_refusal`] does.
    pub(super) fn refused(&self, refusal: &Refusal) -> Response {
        log_refusal(refusal);
        self.redirect(
            "error",
            refusal.error().as_str(),
            Some(refusal.description()),
        )
    }

    fn redirect(&self, key: &str, value: &str, description: Option<&str>) -> Response {
        let mut url = self.url.clone();
        let mut query = url.query_pairs_mut();
        query.append_pair(key, value);
        if let Some(description) = description {
            query.append_pair("error_description", description);
        }
        if let Some(state) = &self.client_state {
            query.append_pair("state", state);
        }
        query.append_pair("iss", self.issuer);
        drop(query);
        redirect(url.as_str())
    }
}

/// Reports an OAuth error directly, for a request with no callback to trust.
///
/// A request that failed before its redirect URI was checked has nowhere safe
/// to be sent, so the error is rendered here rather than redirected — a
/// redirect to an unvalidated URI would make Coral the open redirector.
pub(super) fn direct_error(error: &'static str, description: &'static str) -> Response {
    direct(StatusCode::BAD_REQUEST, error, description)
}

/// Reports an internal authorization-server failure directly with
/// [`security_headers`].
pub(super) fn direct_server_error(description: &'static str) -> Response {
    direct(
        StatusCode::INTERNAL_SERVER_ERROR,
        "server_error",
        description,
    )
}

/// Reports a temporary storage outage directly with [`security_headers`].
pub(super) fn direct_unavailable(description: &'static str) -> Response {
    direct(StatusCode::SERVICE_UNAVAILABLE, "server_error", description)
}

/// Refuses a body longer than the sign-in mode reads at its URL. It logs
/// nothing, since anybody can send one.
pub(super) fn body_too_large() -> Response {
    direct(
        StatusCode::PAYLOAD_TOO_LARGE,
        "invalid_request",
        "request body is too large",
    )
}

/// Reports a sign-in mode's refusal directly, as [`direct_error`] does, and
/// logs it as [`log_refusal`] does.
pub(super) fn direct_refusal(refusal: &Refusal) -> Response {
    log_refusal(refusal);
    direct(
        StatusCode::BAD_REQUEST,
        refusal.error().as_str(),
        refusal.description(),
    )
}

/// Logs a refusal in the form `<code> <time>` by its code. A fixed
/// refusal's code is the mode's to log, where it knows what failed.
fn log_refusal(refusal: &Refusal) {
    if refusal.names_code() {
        tracing::warn!(
            error.type = safe::kind(refusal.code().as_str()),
            "The sign-in mode refused the sign-in"
        );
    }
}

fn direct(status: StatusCode, error: &str, description: &str) -> Response {
    let body = serde_json::json!({
        "error": error,
        "error_description": description,
    })
    .to_string();
    (
        status,
        security_headers(),
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

/// Sends the browser to `location` with a GET, also after a POST, with no
/// cached copy and no referrer.
pub(super) fn see_other(location: &str) -> Response {
    redirect_with(StatusCode::SEE_OTHER, location)
}

/// Sends the browser to `location` with no cached copy and no referrer.
pub(super) fn redirect(location: &str) -> Response {
    redirect_with(StatusCode::FOUND, location)
}

fn redirect_with(status: StatusCode, location: &str) -> Response {
    (
        status,
        security_headers(),
        [(header::LOCATION, location)],
        "",
    )
        .into_response()
}

/// Headers carried by every authorization-server response except the discovery
/// and JWKS documents.
///
/// Authorization codes travel in URLs, so `no-store`/`no-cache` keep one out of
/// a shared cache and `no-referrer` keeps one out of the `Referer` a client's
/// page sends onward. Every response carrying these headers also carries a
/// `content-type`, so `nosniff` belongs to the shared set rather than to
/// whichever handler happened to need it first. Handlers compose these with
/// that `content-type` rather than listing them again, so a header added here
/// reaches every response that carries a code, a token, an error, or the
/// approval page. The discovery metadata and JWKS documents are deliberately
/// not among them: they are public and meant to be cached.
///
/// The approval page uses [`approval_page_security_headers`] instead, because
/// `no-referrer` breaks the form it serves.
pub(super) fn security_headers() -> [(header::HeaderName, &'static str); 4] {
    [
        (header::CACHE_CONTROL, "no-store"),
        (header::PRAGMA, "no-cache"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ]
}

/// [`security_headers`] with the referrer policy the approval page needs.
///
/// The approval page is the one response whose own form posts back here, and
/// that submission is checked against an exact `Origin`. Chromium derives a
/// form submission's `Origin` from the document's referrer policy: under
/// `no-referrer` it sends `Origin: null`, which no exact-origin check can
/// accept, so every approval fails. `same-origin` restores a real `Origin` on
/// the same-origin POST while still sending nothing cross-origin — so the
/// redirect that carries the authorization code to the client still leaks no
/// `Referer`, which is the property `no-referrer` was protecting here.
pub(super) fn approval_page_security_headers() -> [(header::HeaderName, &'static str); 4] {
    security_headers().map(|(name, value)| {
        if name == header::REFERRER_POLICY {
            (name, "same-origin")
        } else {
            (name, value)
        }
    })
}

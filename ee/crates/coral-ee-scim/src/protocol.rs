// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! SCIM 2.0 HTTP media-type, body-limit, response, and RFC 7644 error primitives.

use std::borrow::Cow;

use axum::body::Bytes;
use axum::extract::{FromRequest, FromRequestParts, Path, Request};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde::de::DeserializeOwned;

/// RFC 7644 media type for SCIM 2.0 payloads.
pub const SCIM_MEDIA_TYPE: &str = "application/scim+json";

/// Maximum request body size accepted on `/scim/v2` routes (64 KiB).
pub const MAX_BODY_BYTES: usize = 64 * 1024;

/// RFC 7643 Section 4.1 core User schema URI.
pub const USER_SCHEMA: &str = "urn:ietf:params:scim:schemas:core:2.0:User";

/// RFC 7644 Section 3.12 error schema URI.
pub const ERROR_SCHEMA: &str = "urn:ietf:params:scim:api:messages:2.0:Error";

/// RFC 7644 Section 3.4.2 list-response schema URI.
pub const LIST_RESPONSE_SCHEMA: &str = "urn:ietf:params:scim:api:messages:2.0:ListResponse";

/// RFC 7644 Section 3.5.2 `PatchOp` message schema URI.
pub const PATCH_OP_SCHEMA: &str = "urn:ietf:params:scim:api:messages:2.0:PatchOp";

const INTERNAL_ERROR_BODY: &str = r#"{"schemas":["urn:ietf:params:scim:api:messages:2.0:Error"],"status":"500","detail":"Internal server error."}"#;

fn internal_error_response() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        [(header::CONTENT_TYPE, SCIM_MEDIA_TYPE)],
        INTERNAL_ERROR_BODY,
    )
        .into_response()
}

/// An RFC 7644 Section 3.12 SCIM error response.
#[derive(Debug, Clone)]
pub struct ScimError {
    status: StatusCode,
    scim_type: Option<&'static str>,
    detail: Cow<'static, str>,
    www_authenticate: Option<&'static str>,
}

impl ScimError {
    /// Returns a `403 Forbidden` SCIM error response.
    #[must_use]
    pub fn forbidden(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            scim_type: None,
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `401 Unauthorized` SCIM error response with
    /// `WWW-Authenticate: Bearer`.
    #[must_use]
    pub fn unauthorized(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            scim_type: None,
            detail: detail.into(),
            www_authenticate: Some("Bearer"),
        }
    }

    /// Returns a `404 Not Found` SCIM error response.
    #[must_use]
    pub fn not_found(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            scim_type: None,
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `405 Method Not Allowed` SCIM error response.
    #[must_use]
    pub fn method_not_allowed(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::METHOD_NOT_ALLOWED,
            scim_type: None,
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `400 Bad Request` SCIM error response with
    /// `scimType: "invalidSyntax"`.
    #[must_use]
    pub fn invalid_syntax(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            scim_type: Some("invalidSyntax"),
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `400 Bad Request` SCIM error response with
    /// `scimType: "invalidValue"`.
    #[must_use]
    pub fn invalid_value(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            scim_type: Some("invalidValue"),
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `400 Bad Request` SCIM error response with
    /// `scimType: "invalidFilter"`.
    #[must_use]
    pub fn invalid_filter(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            scim_type: Some("invalidFilter"),
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `400 Bad Request` SCIM error response with
    /// `scimType: "mutability"`.
    #[must_use]
    pub fn mutability(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            scim_type: Some("mutability"),
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `400 Bad Request` SCIM error response with
    /// `scimType: "noTarget"`.
    #[must_use]
    pub fn no_target(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            scim_type: Some("noTarget"),
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `400 Bad Request` SCIM error response with
    /// `scimType: "invalidPath"`.
    #[must_use]
    pub fn invalid_path(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            scim_type: Some("invalidPath"),
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `409 Conflict` SCIM error response with
    /// `scimType: "uniqueness"`.
    #[must_use]
    pub fn uniqueness(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            scim_type: Some("uniqueness"),
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `500 Internal Server Error` SCIM error response.
    #[must_use]
    pub fn internal(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            scim_type: None,
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `413 Payload Too Large` SCIM error response.
    #[must_use]
    pub fn payload_too_large(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            scim_type: None,
            detail: detail.into(),
            www_authenticate: None,
        }
    }

    /// Returns a `415 Unsupported Media Type` SCIM error response.
    #[must_use]
    pub fn unsupported_media_type(detail: impl Into<Cow<'static, str>>) -> Self {
        Self {
            status: StatusCode::UNSUPPORTED_MEDIA_TYPE,
            scim_type: None,
            detail: detail.into(),
            www_authenticate: None,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ErrorPayload<'a> {
    schemas: [&'static str; 1],
    #[serde(skip_serializing_if = "Option::is_none")]
    scim_type: Option<&'static str>,
    status: &'a str,
    detail: &'a str,
}

impl IntoResponse for ScimError {
    fn into_response(self) -> Response {
        let payload = ErrorPayload {
            schemas: [ERROR_SCHEMA],
            scim_type: self.scim_type,
            status: self.status.as_str(),
            detail: &self.detail,
        };
        let mut response = match serde_json::to_vec(&payload) {
            Ok(body) => {
                (self.status, [(header::CONTENT_TYPE, SCIM_MEDIA_TYPE)], body).into_response()
            }
            Err(_) => internal_error_response(),
        };
        if let Some(challenge) = self.www_authenticate {
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                HeaderValue::from_static(challenge),
            );
        }
        response
    }
}

/// SCIM JSON extractor and response wrapper.
///
/// As an extractor, accepts `application/scim+json` and `application/json`
/// (case-insensitive media type, optional `charset=utf-8` parameter), enforces
/// the route's `DefaultBodyLimit` (`64 KiB`), and maps media-type, size-limit,
/// and JSON syntax failures to RFC 7644 `Error` responses.
///
/// As a response, always responds with `Content-Type: application/scim+json`.
#[derive(Debug, Clone)]
pub struct ScimJson<T>(pub T);

impl<T: Serialize> IntoResponse for ScimJson<T> {
    fn into_response(self) -> Response {
        match serde_json::to_vec(&self.0) {
            Ok(body) => (
                StatusCode::OK,
                [(header::CONTENT_TYPE, SCIM_MEDIA_TYPE)],
                body,
            )
                .into_response(),
            Err(_) => internal_error_response(),
        }
    }
}

impl<S, T> FromRequest<S> for ScimJson<T>
where
    S: Send + Sync,
    T: DeserializeOwned,
{
    type Rejection = ScimError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        if !is_scim_json_content_type(req.headers()) {
            return Err(ScimError::unsupported_media_type(
                "Content-Type must be application/scim+json or application/json.",
            ));
        }
        let bytes = Bytes::from_request(req, state).await.map_err(|rejection| {
            if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
                ScimError::payload_too_large("SCIM request body exceeds the 64 KiB limit.")
            } else {
                ScimError::invalid_syntax("SCIM request body could not be read.")
            }
        })?;
        if bytes.len() > MAX_BODY_BYTES {
            return Err(ScimError::payload_too_large(
                "SCIM request body exceeds the 64 KiB limit.",
            ));
        }
        let Ok(value) = serde_json::from_slice(&bytes) else {
            return Err(ScimError::invalid_syntax(
                "SCIM request body must be valid JSON.",
            ));
        };
        Ok(Self(value))
    }
}

/// SCIM path parameter extractor that reports invalid UTF-8 or deserialization
/// failures in path parameters as an RFC 7644 `400 invalidSyntax` JSON error
/// instead of Axum's default plain-text rejection.
#[derive(Debug, Clone)]
pub struct ScimPath<T>(pub T);

impl<S, T> FromRequestParts<S> for ScimPath<T>
where
    S: Send + Sync,
    T: DeserializeOwned + Send,
{
    type Rejection = ScimError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let Ok(Path(value)) = Path::<T>::from_request_parts(parts, state).await else {
            return Err(ScimError::invalid_syntax(
                "SCIM resource path segment is invalid.",
            ));
        };
        Ok(Self(value))
    }
}

/// Checks that `headers` has exactly one `Content-Type` header naming
/// `application/scim+json` or `application/json`, with any `charset` parameter
/// restricted to UTF-8.
fn is_scim_json_content_type(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(header::CONTENT_TYPE).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    let Ok(raw) = value.to_str() else {
        return false;
    };
    let mut parts = raw.split(';');
    let Some(media_type) = parts.next().map(str::trim) else {
        return false;
    };
    if !media_type.eq_ignore_ascii_case(SCIM_MEDIA_TYPE)
        && !media_type.eq_ignore_ascii_case("application/json")
    {
        return false;
    }
    for param in parts {
        let Some((name, val)) = param.trim().split_once('=') else {
            return false;
        };
        let name = name.trim();
        let val = val.trim();
        let unquoted = val
            .strip_prefix('"')
            .and_then(|inner| inner.strip_suffix('"'))
            .unwrap_or(val);
        if name.is_empty()
            || unquoted.is_empty()
            || (name.eq_ignore_ascii_case("charset") && !unquoted.eq_ignore_ascii_case("utf-8"))
        {
            return false;
        }
    }
    true
}

/// A `201 Created` SCIM JSON response with a `Location` header.
#[derive(Debug, Clone)]
pub struct ScimCreated<T> {
    location: String,
    body: T,
}

impl<T> ScimCreated<T> {
    /// Builds a `201 Created` SCIM response carrying `Location: location`.
    #[must_use]
    pub const fn new(location: String, body: T) -> Self {
        Self { location, body }
    }
}

impl<T: Serialize> IntoResponse for ScimCreated<T> {
    fn into_response(self) -> Response {
        let Ok(location) = HeaderValue::from_str(&self.location) else {
            return internal_error_response();
        };
        match serde_json::to_vec(&self.body) {
            Ok(body) => (
                StatusCode::CREATED,
                [
                    (
                        header::CONTENT_TYPE,
                        HeaderValue::from_static(SCIM_MEDIA_TYPE),
                    ),
                    (header::LOCATION, location),
                ],
                body,
            )
                .into_response(),
            Err(_) => internal_error_response(),
        }
    }
}

/// RFC 7644 Section 3.4.2 list response envelope.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ListResponse<T> {
    schemas: [&'static str; 1],
    total_results: u64,
    start_index: u64,
    items_per_page: usize,
    #[serde(rename = "Resources")]
    resources: Vec<T>,
}

impl<T> ListResponse<T> {
    /// Builds a SCIM `ListResponse` envelope around `resources`.
    #[must_use]
    pub fn new(total_results: u64, start_index: u64, resources: Vec<T>) -> Self {
        let items_per_page = resources.len();
        Self {
            schemas: [LIST_RESPONSE_SCHEMA],
            total_results,
            start_index,
            items_per_page,
            resources,
        }
    }
}

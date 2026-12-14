//! Shared request-id helper for Provider test fixtures.

/// Unique request key for domain test fixtures.
#[must_use]
pub fn fixture_request_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

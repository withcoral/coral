//! Names this deployment's cookies and reads the cookies a browser sent back.
//!
//! Two deployments can set cookies on one host: two ports of one machine, or
//! two deployments behind a reverse proxy that share an issuer. Every cookie
//! name therefore carries a tag of the session signing key ([`KeyTag`]), and a
//! server counts, reads and removes only the cookies that carry its own. The
//! Coral Instances that share a signing key finish each other's sign-ins, so
//! they are the group that shares cookies, and the tag has no setting.
//!
//! The scan works in bytes rather than through `HeaderValue::to_str` because
//! that rejects every octet outside visible ASCII, and a browser sends a cookie
//! value however a script set it. Reading the header as text would therefore
//! let one unrelated cookie on this host decide the answer. Only the value a
//! caller looks up has to be well formed, and its decoding establishes that.

use std::fmt;

use axum::http::{HeaderMap, header};
use zeroize::Zeroizing;

/// The tag of a session signing key: the first six bytes of its RFC 7638
/// thumbprint, written as 12 lowercase hex characters.
///
/// The key ID is that thumbprint, so whoever holds the public key can compute
/// the tag. A reverse proxy can route a request by it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct KeyTag([u8; 6]);

impl KeyTag {
    /// The tag of the key whose RFC 7638 SHA-256 thumbprint is `thumbprint`.
    pub(super) const fn of(thumbprint: &[u8; 32]) -> Self {
        let [b0, b1, b2, b3, b4, b5, ..] = *thumbprint;
        Self([b0, b1, b2, b3, b4, b5])
    }
}

impl fmt::Display for KeyTag {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0
            .iter()
            .try_for_each(|byte| write!(formatter, "{byte:02x}"))
    }
}

/// The names of one deployment's cookies: the scheme of its issuer and the
/// tag of its signing key fix them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Names {
    https: bool,
    key: KeyTag,
}

impl Names {
    /// The names of a server whose issuer is `https` or not and whose signing
    /// key has the tag `key`.
    pub(super) const fn new(https: bool, key: KeyTag) -> Self {
        Self { https, key }
    }

    /// Whether the issuer is `https`, so that its cookies carry `Secure`.
    pub(super) const fn https(self) -> bool {
        self.https
    }

    /// The name of the approval cookie: `coral_oauth_approval_<tag>`.
    pub(super) fn approval(self) -> String {
        self.tagged("approval")
    }

    /// What the name of each sign-in cookie starts with:
    /// `coral_oauth_signin_<tag>`. A browser holds one for each sign-in.
    pub(super) fn sign_in_stem(self) -> String {
        self.tagged("signin")
    }

    /// The address a form on one of this server's pages posts to: `path`
    /// with the tag as its `key` query. No handler reads the query. With it,
    /// a request that carries no cookie name a reverse proxy can read still
    /// names its deployment.
    pub(super) fn form_action(self, path: &str) -> String {
        format!("{path}?key={}", self.key)
    }

    /// `coral_oauth_<kind>_<tag>`, after the `__Host-` prefix that only an
    /// HTTPS issuer can use.
    fn tagged(self, kind: &str) -> String {
        let prefix = if self.https { "__Host-" } else { "" };
        format!("{prefix}coral_oauth_{kind}_{}", self.key)
    }
}

/// Every `name=value` pair across the request's `Cookie` headers.
pub(super) fn pairs(headers: &HeaderMap) -> impl Iterator<Item = (&[u8], &[u8])> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .flat_map(|value| value.as_bytes().split(|byte| *byte == b';'))
        .filter_map(|pair| split_at_byte(pair.trim_ascii(), b'='))
}

/// Returns the value of the one cookie named `name`.
///
/// Returning `None` for a repeated name is what keeps a shadowing cookie from
/// choosing which value is read, so every occurrence must be seen, not just
/// the first.
pub(super) fn single_value(headers: &HeaderMap, name: &str) -> Option<Zeroizing<Vec<u8>>> {
    let mut found = None;
    for (candidate, value) in pairs(headers) {
        if candidate != name.as_bytes() {
            continue;
        }
        if found.is_some() {
            return None;
        }
        found = Some(Zeroizing::new(value.to_vec()));
    }
    found
}

/// Splits `value` at the first occurrence of `byte`, dropping the separator.
fn split_at_byte(value: &[u8], byte: u8) -> Option<(&[u8], &[u8])> {
    let mut parts = value.splitn(2, |candidate| *candidate == byte);
    Some((parts.next()?, parts.next()?))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use coral_auth::SessionTokenIssuer;

    use super::*;
    use crate::auth::test_config::SIGNING_KEY_TAG;

    /// The expected tag comes from `openssl` and `sha256sum` over the key's
    /// RFC 7638 JSON, as a holder of the published key computes it.
    #[test]
    fn the_key_tag_is_the_first_six_bytes_of_the_signing_keys_thumbprint() {
        let key = STANDARD
            .decode(coral_test_support::P256_TEST_PRIVATE_KEY_DER)
            .expect("base64");
        let tokens = SessionTokenIssuer::new(None, key, Duration::from_mins(1)).expect("issuer");
        assert_eq!(
            KeyTag::of(tokens.signing_key_thumbprint()).to_string(),
            SIGNING_KEY_TAG
        );
    }
}

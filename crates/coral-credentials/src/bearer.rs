//! Constant-time SHA-256 verification for configured bearer token sets.

use std::fmt;
use std::sync::{Arc, LazyLock};

use ring::hmac;
use zeroize::Zeroizing;

use crate::{BearerToken, BearerTokenError};

/// Fixed domain-separation key for constant-time digest verification via
/// `ring::hmac::verify` (which compares tags in constant time via
/// `CRYPTO_memcmp`).
static VERIFIER_KEY: LazyLock<hmac::Key> = LazyLock::new(|| {
    hmac::Key::new(
        hmac::HMAC_SHA256,
        b"coral-credentials:bearer-token-verifier:v1",
    )
});

/// Why a bearer token set supplied to [`BearerTokenVerifier`] was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BearerTokenVerifierError {
    /// No bearer tokens were supplied.
    #[error("requires at least one bearer token")]
    Missing,
    /// More than [`BearerTokenVerifier::MAX_TOKENS`] bearer tokens were supplied.
    #[error("accepts at most two bearer tokens")]
    TooMany,
    /// Invalid bearer token format or length.
    #[error("{0}")]
    Invalid(#[from] BearerTokenError),
}

/// SHA-256 verifiers for one or two configured bearer tokens.
///
/// Raw token values are zeroized immediately after hashing and never retained.
#[derive(Clone)]
pub struct BearerTokenVerifier {
    verifiers: Arc<[hmac::Tag]>,
}

impl fmt::Debug for BearerTokenVerifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BearerTokenVerifier")
            .field("tokens", &self.verifiers.len())
            .finish()
    }
}

impl BearerTokenVerifier {
    /// Maximum number of bearer tokens admitted concurrently (one active, or
    /// two during secret rotation).
    pub const MAX_TOKENS: usize = 2;

    /// Validates one or two raw bearer tokens and stores only their SHA-256
    /// verifiers. Raw token bytes are dropped and zeroized immediately.
    ///
    /// # Errors
    ///
    /// Returns `(index, reason)` when zero tokens, more than
    /// [`Self::MAX_TOKENS`] tokens, or an invalid token is supplied, without
    /// repeating any token characters.
    pub fn from_tokens(
        tokens: impl IntoIterator<Item = Zeroizing<String>>,
    ) -> Result<Self, (usize, BearerTokenVerifierError)> {
        let mut verifiers = Vec::new();
        for (index, raw) in tokens.into_iter().enumerate() {
            if index >= Self::MAX_TOKENS {
                return Err((index, BearerTokenVerifierError::TooMany));
            }
            let token = BearerToken::new(raw)
                .map_err(|error| (index, BearerTokenVerifierError::Invalid(error)))?;
            verifiers.push(verifier_tag(token.expose().as_bytes()));
        }
        if verifiers.is_empty() {
            return Err((0, BearerTokenVerifierError::Missing));
        }
        Ok(Self {
            verifiers: Arc::from(verifiers),
        })
    }

    /// Stores only the SHA-256 verifiers for one or two already-validated
    /// [`BearerToken`] values.
    ///
    /// # Errors
    ///
    /// Returns `(index, reason)` when zero tokens or more than
    /// [`Self::MAX_TOKENS`] tokens are supplied.
    pub fn from_bearer_tokens(
        tokens: impl IntoIterator<Item = BearerToken>,
    ) -> Result<Self, (usize, BearerTokenVerifierError)> {
        let mut verifiers = Vec::new();
        for (index, token) in tokens.into_iter().enumerate() {
            if index >= Self::MAX_TOKENS {
                return Err((index, BearerTokenVerifierError::TooMany));
            }
            verifiers.push(verifier_tag(token.expose().as_bytes()));
        }
        if verifiers.is_empty() {
            return Err((0, BearerTokenVerifierError::Missing));
        }
        Ok(Self {
            verifiers: Arc::from(verifiers),
        })
    }

    /// Number of configured bearer tokens (`1`, or `2` during secret rotation).
    #[must_use]
    pub fn len(&self) -> usize {
        self.verifiers.len()
    }

    /// Whether no bearer tokens are configured (always `false` for constructed
    /// verifiers).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.verifiers.is_empty()
    }

    /// Constant-time verification of an incoming `Authorization` header value
    /// against `"Bearer <token>"`.
    #[must_use]
    pub fn admits(&self, authorization: Option<&str>) -> bool {
        if self.verifiers.is_empty() {
            return false;
        }
        let Some((scheme, token)) = authorization.and_then(|value| value.split_once(' ')) else {
            return false;
        };
        if !scheme.eq_ignore_ascii_case("Bearer")
            || token.is_empty()
            || token.len() > BearerToken::MAX_LEN
        {
            return false;
        }
        let mut matched = false;
        for verifier in self.verifiers.iter() {
            matched |= hmac::verify(&VERIFIER_KEY, token.as_bytes(), verifier.as_ref()).is_ok();
        }
        matched
    }
}

fn verifier_tag(bytes: &[u8]) -> hmac::Tag {
    hmac::sign(&VERIFIER_KEY, bytes)
}

#[cfg(test)]
mod tests {
    use zeroize::Zeroizing;

    use super::{BearerTokenVerifier, BearerTokenVerifierError};
    use crate::{BearerToken, BearerTokenError};

    #[test]
    fn verifier_validates_hashes_rotates_admits_and_redacts_debug() {
        let token_a = "canary-bearer-verifier-alpha-0123456789";
        let token_b = "canary-bearer-verifier-bravo-0123456789";
        let wrong = "wrong-bearer-verifier-charlie-0123456789";

        let single =
            BearerTokenVerifier::from_tokens([Zeroizing::new(token_a.to_owned())]).unwrap();
        assert_eq!(single.len(), 1);
        assert!(!single.is_empty());

        assert!(single.admits(Some(&format!("Bearer {token_a}"))));
        assert!(single.admits(Some(&format!("bearer {token_a}"))));
        assert!(single.admits(Some(&format!("BEARER {token_a}"))));
        for rejected in [
            None,
            Some(""),
            Some("Bearer"),
            Some("Bearer "),
            Some(&format!("Basic {token_a}")),
            Some(&format!("Bearer  {token_a}")),
            Some(&format!("Bearer {token_a} ")),
            Some(&format!("Bearer {token_a}\n")),
            Some(&format!("Bearer {wrong}")),
            Some(&format!("Bearer {}", "x".repeat(BearerToken::MAX_LEN + 1))),
        ] {
            assert!(!single.admits(rejected), "must reject {rejected:?}");
        }

        let rotated = BearerTokenVerifier::from_tokens([
            Zeroizing::new(token_a.to_owned()),
            Zeroizing::new(token_b.to_owned()),
        ])
        .unwrap();
        assert_eq!(rotated.len(), 2);
        assert_eq!(format!("{rotated:?}"), "BearerTokenVerifier { tokens: 2 }");
        assert!(!format!("{rotated:?}").contains("canary"));
        assert!(rotated.admits(Some(&format!("Bearer {token_a}"))));
        assert!(rotated.admits(Some(&format!("Bearer {token_b}"))));
        assert!(!rotated.admits(Some(&format!("Bearer {wrong}"))));

        let cloned = rotated.clone();
        assert!(cloned.admits(Some(&format!("Bearer {token_a}"))));
        assert!(cloned.admits(Some(&format!("Bearer {token_b}"))));
    }

    #[test]
    fn verifier_accepts_prevalidated_bearer_tokens() {
        let token_a = "canary-prevalidated-token-alpha-0123456789";
        let token_b = "canary-prevalidated-token-bravo-0123456789";
        let verifier = BearerTokenVerifier::from_bearer_tokens([
            BearerToken::from_string(token_a.to_owned()).unwrap(),
            BearerToken::from_string(token_b.to_owned()).unwrap(),
        ])
        .unwrap();
        assert_eq!(verifier.len(), 2);
        assert!(verifier.admits(Some(&format!("Bearer {token_a}"))));
        assert!(verifier.admits(Some(&format!("Bearer {token_b}"))));

        assert_eq!(
            BearerTokenVerifier::from_bearer_tokens(std::iter::empty()).unwrap_err(),
            (0, BearerTokenVerifierError::Missing)
        );
        assert_eq!(
            BearerTokenVerifier::from_bearer_tokens([
                BearerToken::from_string(token_a.to_owned()).unwrap(),
                BearerToken::from_string(token_b.to_owned()).unwrap(),
                BearerToken::from_string("canary-third-token-charlie-0123456789".to_owned())
                    .unwrap(),
            ])
            .unwrap_err(),
            (2, BearerTokenVerifierError::TooMany)
        );
    }

    #[test]
    fn verifier_rejects_missing_excess_and_invalid_tokens_without_leaking_material() {
        let token_a = "canary-valid-token-alpha-0123456789";
        let token_b = "canary-valid-token-bravo-0123456789";
        let token_c = "canary-valid-token-charlie-0123456789";

        assert_eq!(
            BearerTokenVerifier::from_tokens(std::iter::empty()).unwrap_err(),
            (0, BearerTokenVerifierError::Missing)
        );
        assert_eq!(
            BearerTokenVerifier::from_tokens([
                Zeroizing::new(token_a.to_owned()),
                Zeroizing::new(token_b.to_owned()),
                Zeroizing::new(token_c.to_owned()),
            ])
            .unwrap_err(),
            (2, BearerTokenVerifierError::TooMany)
        );

        for (bad, expected) in [
            ("", BearerTokenError::TooShort),
            ("short-canary-secret", BearerTokenError::TooShort),
            (
                "canary-secret-with space-0123456789",
                BearerTokenError::InvalidFormat,
            ),
            (
                "canary-secret-with\nnewline-0123456789",
                BearerTokenError::InvalidFormat,
            ),
        ] {
            let err = BearerTokenVerifier::from_tokens([
                Zeroizing::new(token_a.to_owned()),
                Zeroizing::new(bad.to_owned()),
            ])
            .unwrap_err();
            assert_eq!(
                err,
                (1, BearerTokenVerifierError::Invalid(expected)),
                "{bad:.24}"
            );
            let rendered = format!("{} {:?}", err.1, err.1);
            assert!(!rendered.contains("canary"), "{rendered}");
        }
    }
}

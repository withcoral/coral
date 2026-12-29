use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use jsonwebtoken::jwk::{
    AlgorithmParameters, EllipticCurve, Jwk, JwkSet, KeyAlgorithm, PublicKeyUse, ThumbprintHash,
};
use jsonwebtoken::{
    Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, decode_header, encode,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::external_user_id;
use super::repository::UpstreamSubject;
use coral_db::UnixNanos;
use coral_workspace::PrincipalKind;

const DEFAULT_ISSUER: &str = "coral";
const CLOCK_SKEW: Duration = Duration::from_mins(1);
const SESSION_TOKEN_ALGORITHM: Algorithm = Algorithm::ES256;

/// A session-token configuration or issuance failure, never credential material.
pub type SessionTokenError = String;

/// Caps a minted access token's lifetime and absolute expiry, narrowed further
/// to the configured `access_token_ttl`.
#[derive(Clone, Copy)]
pub(crate) struct LifetimeBound {
    pub(crate) max_lifetime: Duration,
    pub(crate) latest_expires_at: UnixNanos,
}

/// Inputs for minting a User access token inside `coral-auth`.
#[derive(Clone, Copy)]
pub(crate) struct UserAccessTokenInput<'a> {
    pub(crate) user_id: &'a str,
    pub(crate) client_id: &'a str,
    pub(crate) audience: &'a str,
    pub(crate) workspace: Option<&'a coral_workspace::WorkspaceId>,
    pub(crate) upstream: Option<&'a UpstreamSubject>,
    pub(crate) bound: Option<LifetimeBound>,
}

/// Holds resolved signing and verification material for Coral User access
/// tokens. Production tokens are minted only through [`crate::user_tokens::UserTokens`],
/// which attaches the User's stored upstream identity; verification is private to
/// [`crate::PrincipalAuthentication`].
#[derive(Clone)]
pub struct SessionTokenIssuer {
    issuer: String,
    signing_key: Arc<EncodingKey>,
    signing_key_id: String,
    jwks_json: Arc<str>,
    verifier: SessionTokenVerifier,
    access_token_ttl: Duration,
}

impl fmt::Debug for SessionTokenIssuer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionTokenIssuer")
            .field("issuer", &self.issuer)
            .field("signing_key", &"<redacted>")
            .field("signing_key_id", &self.signing_key_id)
            .field(
                "verification_key_count",
                &self.verifier.verification_keys.len(),
            )
            .field("access_token_ttl", &self.access_token_ttl)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub(crate) struct SessionTokenVerifier {
    issuer: String,
    verification_keys: Arc<HashMap<String, DecodingKey>>,
    access_token_ttl: Duration,
}

impl SessionTokenVerifier {
    pub(crate) fn issuer(&self) -> &str {
        &self.issuer
    }
}

impl fmt::Debug for SessionTokenVerifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionTokenVerifier")
            .field("issuer", &self.issuer)
            .field("verification_key_count", &self.verification_keys.len())
            .field("access_token_ttl", &self.access_token_ttl)
            .finish_non_exhaustive()
    }
}

impl SessionTokenIssuer {
    /// Builds an issuer from a PKCS#8 P-256 signing key, without reading configuration.
    ///
    /// # Errors
    /// Returns an error for invalid signing material or token lifetime.
    pub fn new(
        issuer: Option<&str>,
        signing_key: impl AsRef<[u8]>,
        access_token_ttl: Duration,
    ) -> Result<Self, SessionTokenError> {
        let signing_key = EncodingKey::from_ec_der(signing_key.as_ref());
        let mut signing_jwk = Jwk::from_encoding_key(&signing_key, SESSION_TOKEN_ALGORITHM)
            .map_err(|_error| {
                config_error("signing key must be a PKCS#8 P-256 private key encoded as DER bytes")
            })?;
        signing_jwk.common.public_key_use = Some(PublicKeyUse::Signature);
        let signing_key_id = signing_jwk
            .thumbprint(ThumbprintHash::SHA256)
            .map_err(|_error| config_error("failed to calculate the session signing key ID"))?;
        signing_jwk.common.key_id = Some(signing_key_id.clone());

        let jwks = JwkSet {
            keys: vec![signing_jwk],
        };
        let verifier = SessionTokenVerifier::new(issuer, &jwks, access_token_ttl)?;
        let jwks_json = serde_json::to_string(&jwks)
            .map_err(|_error| config_error("failed to serialize the session verification JWKS"))?
            .into();

        Ok(Self {
            issuer: verifier.issuer.clone(),
            signing_key: Arc::new(signing_key),
            signing_key_id,
            jwks_json,
            verifier,
            access_token_ttl,
        })
    }

    /// Returns the normalized token issuer.
    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    /// The RFC 7517 JWK Set JSON containing the public part of the signing key.
    #[must_use]
    pub fn jwks_json(&self) -> &str {
        &self.jwks_json
    }

    /// Returns the configured access-token lifetime.
    #[must_use]
    pub const fn access_token_ttl(&self) -> Duration {
        self.access_token_ttl
    }

    /// Mints a test access token whose `sub` is Coral's internal `user_id`,
    /// issued at host time `now`, without reading a `users` row.
    ///
    /// Production tokens are minted through [`crate::user_tokens::UserTokens`],
    /// which reads the User's stored upstream identity. The id must already be a
    /// canonical [`coral_workspace::UserId`], because that is what authenticates the token
    /// back into a request principal — minting one that cannot parse would
    /// hand out a token no surface can ever accept.
    ///
    /// # Errors
    /// Rejects invalid or implicit-local identities, empty or padded client and
    /// audience identifiers, a host time before the Unix epoch, and signing
    /// failures.
    #[cfg(any(test, feature = "test-support"))]
    pub fn issue_access_token(
        &self,
        user_id: &str,
        client_id: &str,
        audience: &str,
        now: UnixNanos,
    ) -> Result<IssuedAccessToken, SessionTokenError> {
        self.issue_user_access_token(
            UserAccessTokenInput {
                user_id,
                client_id,
                audience,
                workspace: None,
                upstream: None,
                bound: None,
            },
            now,
        )
    }

    /// Mints a test User access token with a signed, immutable Workspace scope,
    /// at host time `now`, without reading a `users` row.
    ///
    /// # Errors
    /// Returns the same validation and signing failures as [`Self::issue_access_token`].
    #[cfg(any(test, feature = "test-support"))]
    pub fn issue_workspace_access_token(
        &self,
        user_id: &str,
        client_id: &str,
        audience: &str,
        workspace: &coral_workspace::WorkspaceId,
        now: UnixNanos,
    ) -> Result<IssuedAccessToken, SessionTokenError> {
        self.issue_user_access_token(
            UserAccessTokenInput {
                user_id,
                client_id,
                audience,
                workspace: Some(workspace),
                upstream: None,
                bound: None,
            },
            now,
        )
    }

    pub(crate) fn issue_user_access_token(
        &self,
        token: UserAccessTokenInput<'_>,
        now: UnixNanos,
    ) -> Result<IssuedAccessToken, SessionTokenError> {
        let UserAccessTokenInput {
            user_id,
            client_id,
            audience,
            workspace,
            upstream,
            bound,
        } = token;
        if external_user_id(user_id).is_err() {
            return Err(config_error(
                "access token subject must be a canonical Coral user id",
            ));
        }
        if client_id.trim().is_empty()
            || client_id.trim() != client_id
            || audience.trim().is_empty()
            || audience.trim() != audience
        {
            return Err(config_error(
                "client_id and audience must be non-empty and have no surrounding whitespace",
            ));
        }
        let issued_at = unix_seconds(now)?;
        let lifetime = bound.map_or(self.access_token_ttl, |bound| {
            bound.max_lifetime.min(self.access_token_ttl)
        });
        let expires_at = issued_at
            .checked_add(lifetime.as_secs())
            .ok_or_else(|| config_error("access token expiry overflowed"))?
            .min(bound.map_or(u64::MAX, |bound| bound.latest_expires_at.whole_seconds()));
        if expires_at <= issued_at {
            return Err(config_error("access token would expire as it is issued"));
        }
        let claims = SessionTokenClaims {
            core: VerifiedTokenClaims {
                iss: self.issuer.clone(),
                aud: audience.to_string(),
                sub: user_id.to_string(),
                jti: Uuid::new_v4().to_string(),
                client_id: client_id.to_string(),
                exp: expires_at,
                iat: issued_at,
                nbf: issued_at,
                principal_kind: PrincipalKind::User.into(),
                workspace_id: workspace.map(ToString::to_string),
            },
            idp_iss: upstream.map(|subject| subject.issuer.clone()),
            idp_sub: upstream.map(|subject| subject.subject.clone()),
        };
        let mut header = Header::new(SESSION_TOKEN_ALGORITHM);
        header.kid = Some(self.signing_key_id.clone());
        header.typ = Some("at+jwt".to_string());
        let access_token = encode(&header, &claims, &self.signing_key)
            .map_err(|error| format!("failed to sign Coral access token: {error}"))?;
        Ok(IssuedAccessToken {
            access_token,
            expires_at,
        })
    }

    pub(crate) fn verifier(&self) -> SessionTokenVerifier {
        self.verifier.clone()
    }
}

impl SessionTokenVerifier {
    pub(crate) fn new(
        issuer: Option<&str>,
        verification_jwks: &JwkSet,
        access_token_ttl: Duration,
    ) -> Result<Self, SessionTokenError> {
        let issuer = normalized_or_default(issuer, DEFAULT_ISSUER)
            .trim_end_matches('/')
            .to_string();
        if issuer.is_empty() {
            return Err(config_error("issuer must not be empty"));
        }
        if access_token_ttl.is_zero() {
            return Err(config_error(
                "access_token_ttl_seconds must be greater than 0",
            ));
        }
        if verification_jwks.keys.is_empty() {
            return Err(config_error(
                "at least one session-token verification key is required",
            ));
        }

        let mut verification_keys = HashMap::with_capacity(verification_jwks.keys.len());
        for jwk in &verification_jwks.keys {
            let (key_id, key) = verification_key(jwk)?;
            if verification_keys.insert(key_id.clone(), key).is_some() {
                return Err(config_error(format!(
                    "duplicate session-token verification key id `{key_id}`"
                )));
            }
        }

        Ok(Self {
            issuer,
            verification_keys: Arc::new(verification_keys),
            access_token_ttl,
        })
    }

    /// Validates an access token against exact, non-empty audience identifiers,
    /// at `now`, the caller's one reading of the clock.
    /// Audience selection belongs to the trusted caller, never unverified claims.
    pub(crate) fn validate_access_token(
        &self,
        token: &str,
        accepted_audiences: &[&str],
        now: UnixNanos,
    ) -> Result<ValidatedSession, SessionTokenError> {
        if accepted_audiences.is_empty()
            || accepted_audiences
                .iter()
                .any(|audience| audience.is_empty() || audience.trim() != *audience)
        {
            return Err(config_error(
                "accepted audiences must be non-empty and have no surrounding whitespace",
            ));
        }
        let header =
            decode_header(token).map_err(|error| format!("invalid Coral access token: {error}"))?;
        if header.alg != SESSION_TOKEN_ALGORITHM {
            return Err(invalid_token("unsupported signing algorithm"));
        }
        if header.typ.as_deref() != Some("at+jwt") {
            return Err(invalid_token("access token type must be `at+jwt`"));
        }
        let key_id = header
            .kid
            .as_deref()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| invalid_token("missing signing key id"))?;
        let verification_key = self
            .verification_keys
            .get(key_id)
            .ok_or_else(|| invalid_token("unknown signing key id"))?;

        let mut validation = Validation::new(SESSION_TOKEN_ALGORITHM);
        validation.validate_aud = false;
        validation.set_issuer(&[self.issuer.as_str()]);
        validation.set_required_spec_claims(&[
            "aud",
            "client_id",
            "exp",
            "iat",
            "iss",
            "jti",
            "nbf",
            "sub",
        ]);
        // `decode` would read the host's clock for `exp` and `nbf`.
        // `validate_claims` checks them against `now` instead.
        validation.validate_exp = false;
        validation.validate_nbf = false;
        let claims = decode::<VerifiedTokenClaims>(token, verification_key, &validation)
            .map_err(|error| format!("invalid Coral access token: {error}"))?
            .claims;
        if !accepted_audiences.contains(&claims.aud.as_str()) {
            return Err(invalid_token("audience is not accepted by this surface"));
        }
        self.validate_claims(&claims, now)?;
        Ok(ValidatedSession {
            token_id: claims.jti,
            audience: claims.aud,
            client_id: claims.client_id,
            user_id: claims.sub,
            principal_kind: claims.principal_kind.into(),
            workspace_id: claims.workspace_id,
        })
    }

    /// Checks the claims of a token whose signature is verified. A token
    /// carries whole seconds, so `now` counts as the second it falls in, and
    /// each time claim may be [`CLOCK_SKEW`] off.
    fn validate_claims(
        &self,
        claims: &VerifiedTokenClaims,
        now: UnixNanos,
    ) -> Result<(), SessionTokenError> {
        let invalid = |message: &str| format!("invalid Coral access token: {message}");
        if claims.client_id.trim().is_empty()
            || claims.client_id.trim() != claims.client_id
            || claims.jti.trim().is_empty()
            || claims.jti.trim() != claims.jti
        {
            return Err(invalid("subject, client_id, and jti must be valid"));
        }
        // Issuance refuses a subject that is not a canonical principal id, so
        // verification refuses one too. A token is only ever as good as what it
        // authenticates into, and admitting a subject the request principal
        // cannot be built from would hand the services an id no other part of
        // the deployment could have produced.
        if external_user_id(&claims.sub).is_err() {
            return Err(invalid("subject, client_id, and jti must be valid"));
        }
        let now = now.whole_seconds();
        let latest_start = now.saturating_add(CLOCK_SKEW.as_secs());
        if claims.exp.saturating_add(CLOCK_SKEW.as_secs()) < now {
            return Err(invalid("token has expired"));
        }
        if claims.nbf > latest_start {
            return Err(invalid("token is not valid yet"));
        }
        if claims.iat > latest_start {
            return Err(invalid("issued-at timestamp is in the future"));
        }
        let latest_exp = now
            .checked_add(self.access_token_ttl.as_secs())
            .and_then(|value| value.checked_add(CLOCK_SKEW.as_secs()))
            .ok_or_else(|| config_error("configured access token TTL is too large"))?;
        if claims.exp > latest_exp {
            return Err(invalid("expiration exceeds configured access token TTL"));
        }
        let lifetime = claims
            .exp
            .checked_sub(claims.iat)
            .ok_or_else(|| invalid("expiration is earlier than issued-at timestamp"))?;
        if lifetime > self.access_token_ttl.as_secs() {
            return Err(invalid(
                "token lifetime exceeds configured access token TTL",
            ));
        }
        Ok(())
    }
}

fn verification_key(jwk: &Jwk) -> Result<(String, DecodingKey), SessionTokenError> {
    let key_id = jwk
        .common
        .key_id
        .as_deref()
        .filter(|value| !value.is_empty() && value.trim() == *value)
        .ok_or_else(|| config_error("session-token verification keys must have a non-empty `kid`"))?
        .to_string();
    if jwk.common.key_algorithm != Some(KeyAlgorithm::ES256) {
        return Err(config_error(format!(
            "session-token verification key `{key_id}` must use ES256"
        )));
    }
    if jwk.common.public_key_use != Some(PublicKeyUse::Signature) {
        return Err(config_error(format!(
            "session-token verification key `{key_id}` must declare `use` as `sig`"
        )));
    }
    if jwk.common.key_operations.is_some() {
        return Err(config_error(format!(
            "session-token verification key `{key_id}` must not combine `use` with `key_ops`"
        )));
    }
    let AlgorithmParameters::EllipticCurve(parameters) = &jwk.algorithm else {
        return Err(config_error(format!(
            "session-token verification key `{key_id}` must be a P-256 EC key"
        )));
    };
    if parameters.curve != EllipticCurve::P256 {
        return Err(config_error(format!(
            "session-token verification key `{key_id}` must use the P-256 curve"
        )));
    }
    for coordinate in [&parameters.x, &parameters.y] {
        let coordinate = URL_SAFE_NO_PAD.decode(coordinate).map_err(|_error| {
            config_error(format!(
                "session-token verification key `{key_id}` has an invalid coordinate"
            ))
        })?;
        if coordinate.len() != 32 {
            return Err(config_error(format!(
                "session-token verification key `{key_id}` has an invalid coordinate length"
            )));
        }
    }
    let key = DecodingKey::from_jwk(jwk).map_err(|_error| {
        config_error(format!(
            "session-token verification key `{key_id}` is invalid"
        ))
    })?;
    Ok((key_id, key))
}

/// One newly issued credential. Deliberately does not implement `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct IssuedAccessToken {
    /// Secret bearer token for the requesting client.
    pub access_token: String,
    /// Expiration as Unix seconds: the token's `exp` claim.
    pub expires_at: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ValidatedSession {
    pub(crate) token_id: String,
    pub(crate) audience: String,
    pub(crate) client_id: String,
    /// Coral's internal `user_id`, carried in the token's `sub` claim.
    pub(crate) user_id: String,
    /// The kind of actor the token was minted for, from its own claim.
    ///
    /// The subject names who is calling; this names what they are. Neither is
    /// inferred from the audience, which records only the surface the request
    /// arrived through.
    pub(crate) principal_kind: PrincipalKind,
    pub(crate) workspace_id: Option<String>,
}

/// What kind of actor a token was minted for, in the token's own vocabulary.
///
/// This is deliberately not [`PrincipalKind`] itself. A claim is a wire format
/// that outlives the code that reads it: tokens already minted keep whatever
/// spelling they were signed with, so the names here cannot follow a rename of
/// the domain enum without invalidating them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum ActorKindClaim {
    /// A person, authenticated through their own login.
    #[default]
    User,
    /// An agent acting under its own identity.
    Agent,
}

impl From<ActorKindClaim> for PrincipalKind {
    fn from(kind: ActorKindClaim) -> Self {
        match kind {
            ActorKindClaim::User => Self::User,
            ActorKindClaim::Agent => Self::Agent,
        }
    }
}

impl From<PrincipalKind> for ActorKindClaim {
    fn from(kind: PrincipalKind) -> Self {
        match kind {
            PrincipalKind::User => Self::User,
            PrincipalKind::Agent => Self::Agent,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
struct SessionTokenClaims {
    #[serde(flatten)]
    core: VerifiedTokenClaims,
    #[serde(skip_serializing_if = "Option::is_none")]
    idp_iss: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    idp_sub: Option<String>,
}

/// The claims Coral reads when verifying an access token.
///
/// `idp_iss` and `idp_sub` are omitted here on purpose: Coral never
/// authenticates on an upstream identifier, so verification ignores both.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct VerifiedTokenClaims {
    iss: String,
    aud: String,
    sub: String,
    jti: String,
    client_id: String,
    exp: u64,
    iat: u64,
    nbf: u64,
    /// The actor kind the token was minted for.
    ///
    /// Absent on tokens minted before the claim existed, and those authenticate
    /// a user — which is the only kind the issuer minted at the time, so the
    /// default reproduces their behaviour exactly rather than widening it.
    #[serde(default)]
    principal_kind: ActorKindClaim,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workspace_id: Option<String>,
}

fn normalized_or_default<'a>(value: Option<&'a str>, default: &'a str) -> &'a str {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(default)
}

fn config_error(message: impl Into<String>) -> SessionTokenError {
    format!("invalid auth.session configuration: {}", message.into())
}

fn invalid_token(message: impl Into<String>) -> SessionTokenError {
    format!("invalid Coral access token: {}", message.into())
}

/// The whole Unix second `now` falls in: token claims carry seconds.
fn unix_seconds(now: UnixNanos) -> Result<u64, SessionTokenError> {
    if now < UnixNanos::new(0) {
        return Err("host time is before the Unix epoch".to_string());
    }
    Ok(now.whole_seconds())
}

/// Hand-signed tokens for tests of what the verifier refuses.
///
/// Production issues User tokens only. Agent authentication requires the exact
/// Registration bearer verifier, never an actor-kind JWT claim, so tests sign an
/// Agent-kind token here to prove that it grants no access.
#[cfg(test)]
pub(crate) mod test_tokens {
    use super::*;

    /// The claims the issuer gives a token it issues at `now`.
    pub(super) fn claims(
        issuer: &SessionTokenIssuer,
        user_id: &str,
        client_id: &str,
        audience: &str,
        now: UnixNanos,
    ) -> SessionTokenClaims {
        let now = now.whole_seconds();
        SessionTokenClaims {
            core: VerifiedTokenClaims {
                iss: issuer.issuer.clone(),
                aud: audience.to_string(),
                sub: user_id.to_string(),
                jti: Uuid::new_v4().to_string(),
                client_id: client_id.to_string(),
                exp: now + issuer.access_token_ttl.as_secs(),
                iat: now,
                nbf: now,
                principal_kind: ActorKindClaim::User,
                workspace_id: None,
            },
            idp_iss: None,
            idp_sub: None,
        }
    }

    pub(super) fn changed(
        mut claims: SessionTokenClaims,
        change: impl FnOnce(&mut SessionTokenClaims),
    ) -> SessionTokenClaims {
        change(&mut claims);
        claims
    }

    pub(super) fn sign(
        issuer: &SessionTokenIssuer,
        claims: &SessionTokenClaims,
        key_id: Option<&str>,
    ) -> String {
        let mut header = Header::new(SESSION_TOKEN_ALGORITHM);
        header.kid = key_id.map(str::to_string);
        header.typ = Some("at+jwt".to_string());
        encode(&header, claims, &issuer.signing_key).expect("signed token")
    }

    /// A correctly signed token, issued at `now`, that claims to authenticate
    /// an Agent.
    pub(crate) fn agent_kind_token(
        issuer: &SessionTokenIssuer,
        user_id: &str,
        client_id: &str,
        audience: &str,
        now: UnixNanos,
    ) -> String {
        let claims = changed(
            claims(issuer, user_id, client_id, audience, now),
            |claims| {
                claims.core.principal_kind = ActorKindClaim::Agent;
            },
        );
        sign(issuer, &claims, Some(&issuer.signing_key_id))
    }

    /// A correctly signed Workspace-scoped token, issued at `now`, that
    /// claims to authenticate an Agent.
    pub(crate) fn scoped_agent_kind_token(
        issuer: &SessionTokenIssuer,
        user_id: &str,
        client_id: &str,
        audience: &str,
        workspace_id: &str,
        now: UnixNanos,
    ) -> String {
        let claims = changed(
            claims(issuer, user_id, client_id, audience, now),
            |claims| {
                claims.core.principal_kind = ActorKindClaim::Agent;
                claims.core.workspace_id = Some(workspace_id.to_string());
            },
        );
        sign(issuer, &claims, Some(&issuer.signing_key_id))
    }
    /// A correctly signed User token, issued at `now`, with explicit `idp_iss`
    /// and `idp_sub` claims (or either omitted).
    pub(crate) fn user_token_with_upstream_claims(
        issuer: &SessionTokenIssuer,
        user_id: &str,
        audience: &str,
        workspace_id: Option<&str>,
        idp_iss: Option<&str>,
        idp_sub: Option<&str>,
        now: UnixNanos,
    ) -> String {
        let claims = changed(claims(issuer, user_id, "client", audience, now), |claims| {
            claims.core.workspace_id = workspace_id.map(str::to_string);
            claims.idp_iss = idp_iss.map(str::to_string);
            claims.idp_sub = idp_sub.map(str::to_string);
        });
        sign(issuer, &claims, Some(&issuer.signing_key_id))
    }
}

#[cfg(test)]
mod tests {
    use super::test_tokens::{agent_kind_token, changed, sign};
    use super::*;
    const LOCAL_PRINCIPAL_ID: &str = "coral:local";

    const ISSUER: &str = "https://coral.example.test/";
    const MCP_AUDIENCE: &str = "https://coral.example.test/mcp";
    const BFF_AUDIENCE: &str = "https://app.example.test";
    const CLIENT_ID: &str = "https://client.example.test/client.json";
    const USER_ID: &str = "4f1a0f2c-4c8a-4d21-9a9b-2b1f2f0a5c33";

    fn signing_key() -> Vec<u8> {
        coral_test_support::p256_pkcs8()
    }

    fn test_issuer_with_key(key: &[u8]) -> SessionTokenIssuer {
        SessionTokenIssuer::new(Some(ISSUER), key, Duration::from_hours(1)).unwrap()
    }

    fn test_issuer() -> SessionTokenIssuer {
        test_issuer_with_key(&signing_key())
    }

    /// The instant these tests issue and validate at, in 2100: neither reads
    /// a clock, and no real clock is near it. It is the last nanosecond of
    /// its second, and a token carries whole seconds.
    const NOW: UnixNanos = UnixNanos::new(4_102_444_800 * 1_000_000_000 + 999_999_999);

    /// The claims of a token issued at [`NOW`].
    fn claims(issuer: &SessionTokenIssuer) -> SessionTokenClaims {
        super::test_tokens::claims(issuer, "user-123", CLIENT_ID, MCP_AUDIENCE, NOW)
    }

    /// Validates a token with `claims` at [`NOW`].
    fn validate(
        issuer: &SessionTokenIssuer,
        claims: &SessionTokenClaims,
    ) -> Result<ValidatedSession, SessionTokenError> {
        let token = sign(issuer, claims, Some(&issuer.signing_key_id));
        issuer
            .verifier()
            .validate_access_token(&token, &[MCP_AUDIENCE], NOW)
    }

    fn assert_invalid(issuer: &SessionTokenIssuer, claims: &SessionTokenClaims) {
        validate(issuer, claims).expect_err("invalid token");
    }

    fn decode_unverified_claims(token: &str) -> serde_json::Value {
        jsonwebtoken::dangerous::insecure_decode::<serde_json::Value>(token)
            .expect("test-issued access token should decode")
            .claims
    }

    fn string_claim<'a>(claims: &'a serde_json::Value, name: &str) -> &'a str {
        claims
            .get(name)
            .and_then(serde_json::Value::as_str)
            .unwrap_or_else(|| panic!("`{name}` claim should be a string"))
    }
    fn only_jwk(jwks: &JwkSet) -> &Jwk {
        jwks.keys.first().expect("one verification key")
    }

    fn only_jwk_mut(jwks: &mut JwkSet) -> &mut Jwk {
        jwks.keys.first_mut().expect("one verification key")
    }

    #[test]
    fn token_configuration_rejects_invalid_inputs_and_redacts_secrets() {
        let issuer = test_issuer();
        let debug = format!("{issuer:?}");
        assert!(debug.contains("<redacted>"));
        SessionTokenIssuer::new(None, b"not a P-256 key", Duration::from_hours(1))
            .expect_err("invalid key");
        SessionTokenIssuer::new(None, signing_key(), Duration::ZERO).expect_err("zero TTL");
    }

    #[test]
    fn access_token_wire_format_and_validated_claims_match() {
        let issuer = test_issuer();
        let verifier = issuer.verifier();
        let access = issuer
            .issue_access_token(USER_ID, CLIENT_ID, MCP_AUDIENCE, NOW)
            .unwrap();
        let header = decode_header(&access.access_token).unwrap();
        assert_eq!(header.alg, Algorithm::ES256);
        assert_eq!(header.kid.as_deref(), Some(issuer.signing_key_id.as_str()));
        assert_eq!(header.typ.as_deref(), Some("at+jwt"));
        let claims = decode_unverified_claims(&access.access_token);
        assert_eq!(string_claim(&claims, "aud"), MCP_AUDIENCE);
        assert_eq!(string_claim(&claims, "client_id"), CLIENT_ID);
        let token_id = string_claim(&claims, "jti");
        assert_ne!(token_id, "");
        assert!(claims.get("scope").is_none());
        let session = verifier
            .validate_access_token(&access.access_token, &[MCP_AUDIENCE], NOW)
            .unwrap();
        assert_eq!(session.token_id, token_id);
        assert_eq!(session.audience, MCP_AUDIENCE);
        assert_eq!(session.client_id, CLIENT_ID);
        // `sub` is Coral's internal `user_id`; Coral never authenticates on an
        // upstream identifier.
        assert_eq!(session.user_id, USER_ID);
        assert_eq!(string_claim(&claims, "sub"), USER_ID);
        // The spelling on the wire is part of the format: tokens already signed
        // keep it, so a rename here would silently stop matching them.
        assert_eq!(string_claim(&claims, "principal_kind"), "user");
        assert_eq!(session.principal_kind, PrincipalKind::User);
    }

    /// The issuer decides what a token authenticates, and the verifier reports
    /// back exactly that. Nothing between them re-derives the kind from the
    /// audience, the client, or the subject's spelling.
    #[test]
    fn the_actor_kind_a_token_was_minted_for_survives_validation() {
        let issuer = test_issuer();
        let verifier = issuer.verifier();
        for (kind, wire, token) in [
            (
                PrincipalKind::User,
                "user",
                issuer
                    .issue_access_token(USER_ID, CLIENT_ID, MCP_AUDIENCE, NOW)
                    .expect("session token")
                    .access_token,
            ),
            (
                PrincipalKind::Agent,
                "agent",
                agent_kind_token(&issuer, USER_ID, CLIENT_ID, MCP_AUDIENCE, NOW),
            ),
        ] {
            assert_eq!(
                string_claim(&decode_unverified_claims(&token), "principal_kind"),
                wire
            );
            let session = verifier
                .validate_access_token(&token, &[MCP_AUDIENCE], NOW)
                .expect("validated session");
            assert_eq!(session.principal_kind, kind);
            assert_eq!(session.user_id, USER_ID, "the subject is untouched by kind");
        }
    }

    /// Tokens minted before the claim existed are still in flight when a server
    /// carrying it starts. They authenticated a user then, and the issuer minted
    /// nothing else, so reading them as anything but a user would change what an
    /// already-signed token means.
    #[test]
    fn a_token_without_the_actor_kind_claim_authenticates_a_user() {
        let issuer = test_issuer();
        let mut predating = serde_json::to_value(claims(&issuer)).expect("claims as json");
        predating
            .as_object_mut()
            .expect("claims object")
            .remove("principal_kind")
            .expect("the claim is present before it is removed");
        let mut header = Header::new(SESSION_TOKEN_ALGORITHM);
        header.kid = Some(issuer.signing_key_id.clone());
        header.typ = Some("at+jwt".to_string());
        let token = encode(&header, &predating, &issuer.signing_key).expect("signed token");

        let session = issuer
            .verifier()
            .validate_access_token(&token, &[MCP_AUDIENCE], NOW)
            .expect("a token predating the claim still validates");
        assert_eq!(session.principal_kind, PrincipalKind::User);
    }

    #[test]
    fn issuance_rejects_subjects_that_could_never_authenticate() {
        let issuer = test_issuer();
        for user_id in ["", "   ", "user id", "user\tid", LOCAL_PRINCIPAL_ID] {
            let Err(_error) = issuer.issue_access_token(user_id, CLIENT_ID, MCP_AUDIENCE, NOW)
            else {
                panic!("token issuance should reject the subject {user_id:?}");
            };
        }
    }

    #[test]
    fn access_token_rejects_invalid_claims_headers_and_signatures() {
        let issuer = test_issuer();
        let verifier = issuer.verifier();
        let original = claims(&issuer);
        let invalid = [
            changed(original.clone(), |c| c.core.iss = "other".into()),
            changed(original.clone(), |c| c.core.aud = "other".into()),
            changed(original.clone(), |c| c.core.sub = " ".into()),
            // Issuance refuses these two, so verification must refuse them as
            // well: a signed token is not a reason to admit a subject no
            // request principal could be built from.
            changed(original.clone(), |c| {
                c.core.sub = LOCAL_PRINCIPAL_ID.into();
            }),
            changed(original.clone(), |c| c.core.sub = "user\u{7f}id".into()),
            changed(original.clone(), |c| c.core.client_id = " ".into()),
            changed(original.clone(), |c| c.core.jti = " ".into()),
        ];
        for claims in &invalid {
            assert_invalid(&issuer, claims);
        }
        let mut missing_client_id = serde_json::to_value(&original).unwrap();
        missing_client_id
            .as_object_mut()
            .unwrap()
            .remove("client_id");
        let mut access_token_header = Header::new(SESSION_TOKEN_ALGORITHM);
        access_token_header.kid = Some(issuer.signing_key_id.clone());
        access_token_header.typ = Some("at+jwt".to_string());
        let missing_client_id = encode(
            &access_token_header,
            &missing_client_id,
            &issuer.signing_key,
        )
        .unwrap();
        verifier
            .validate_access_token(&missing_client_id, &[MCP_AUDIENCE], NOW)
            .expect_err("missing client_id");
        let mut array_issuer = serde_json::to_value(&original).unwrap();
        array_issuer
            .as_object_mut()
            .unwrap()
            .insert("iss".into(), serde_json::json!([&issuer.issuer, "other"]));
        let array_issuer =
            encode(&access_token_header, &array_issuer, &issuer.signing_key).unwrap();
        verifier
            .validate_access_token(&array_issuer, &[MCP_AUDIENCE], NOW)
            .expect_err("array issuer");
        let mut wrong_algorithm_header = Header::new(Algorithm::HS256);
        wrong_algorithm_header.kid = Some(issuer.signing_key_id.clone());
        let wrong_algorithm = encode(
            &wrong_algorithm_header,
            &original,
            &EncodingKey::from_secret(b"test-only-HMAC-key-that-is-long-enough").unwrap(),
        )
        .unwrap();
        verifier
            .validate_access_token(&wrong_algorithm, &[MCP_AUDIENCE], NOW)
            .expect_err("wrong algorithm");
        let mut wrong_type_header = Header::new(SESSION_TOKEN_ALGORITHM);
        wrong_type_header.kid = Some(issuer.signing_key_id.clone());
        let wrong_type = encode(&wrong_type_header, &original, &issuer.signing_key).unwrap();
        verifier
            .validate_access_token(&wrong_type, &[MCP_AUDIENCE], NOW)
            .expect_err("wrong token type");
        let other = test_issuer();
        let signed_by_other = sign(&other, &original, Some(&issuer.signing_key_id));
        verifier
            .validate_access_token(&signed_by_other, &[MCP_AUDIENCE], NOW)
            .expect_err("wrong key");
        let missing_key_id = sign(&issuer, &original, None);
        verifier
            .validate_access_token(&missing_key_id, &[MCP_AUDIENCE], NOW)
            .expect_err("missing key id");
        let wrong_key_id = sign(&issuer, &original, Some("unknown"));
        verifier
            .validate_access_token(&wrong_key_id, &[MCP_AUDIENCE], NOW)
            .expect_err("unknown key id");
    }

    /// The verifier dates a token by the caller's instant alone, in whole
    /// seconds, and lets each time claim be [`CLOCK_SKEW`] off. The instant
    /// is in 2100, so a verifier that read the host's clock would refuse
    /// every case here that is accepted.
    #[test]
    fn a_token_is_valid_from_its_start_to_its_expiry_give_or_take_the_clock_skew() {
        type Change = fn(&mut SessionTokenClaims, u64, u64);
        const SKEW: u64 = CLOCK_SKEW.as_secs();
        const EXPIRED: Result<(), &str> = Err("token has expired");
        const TOO_LONG: Result<(), &str> = Err("expiration exceeds configured access token TTL");
        let issuer = test_issuer();
        let ttl = issuer.access_token_ttl.as_secs();
        let now = NOW.whole_seconds();
        // Each change gets the second the verifier reads and the lifetime.
        let cases: [(&str, Result<(), &str>, Change); 11] = [
            ("issued this second", Ok(()), |_claims, _now, _ttl| {}),
            ("expired as long ago as the skew", Ok(()), |c, now, ttl| {
                c.core.exp = now - SKEW;
                c.core.iat = c.core.exp - ttl;
                c.core.nbf = c.core.iat;
            }),
            (
                "expired a second longer ago than the skew",
                EXPIRED,
                |c, now, ttl| {
                    c.core.exp = now - SKEW - 1;
                    c.core.iat = c.core.exp - ttl;
                    c.core.nbf = c.core.iat;
                },
            ),
            ("starts as far ahead as the skew", Ok(()), |c, now, _ttl| {
                c.core.nbf = now + SKEW;
            }),
            (
                "starts a second further ahead than the skew",
                Err("token is not valid yet"),
                |c, now, _ttl| c.core.nbf = now + SKEW + 1,
            ),
            ("issued as far ahead as the skew", Ok(()), |c, now, ttl| {
                c.core.iat = now + SKEW;
                c.core.nbf = c.core.iat;
                c.core.exp = c.core.iat + ttl;
            }),
            (
                "issued a second further ahead than the skew",
                Err("issued-at timestamp is in the future"),
                // It starts and expires as the case above does: only its
                // issue time is too far ahead.
                |c, now, ttl| {
                    c.core.iat = now + SKEW + 1;
                    c.core.nbf = now + SKEW;
                    c.core.exp = now + SKEW + ttl;
                },
            ),
            (
                "lasts a second longer than the lifetime",
                Err("token lifetime exceeds configured access token TTL"),
                |c, _now, ttl| c.core.exp = c.core.iat + ttl + 1,
            ),
            (
                "issued ahead and expires later than a token issued now can",
                TOO_LONG,
                |c, now, ttl| {
                    c.core.iat = now + SKEW;
                    c.core.exp = c.core.iat + ttl + 2;
                },
            ),
            (
                "expires before it is issued",
                Err("expiration is earlier than issued-at timestamp"),
                |c, _now, _ttl| c.core.exp = c.core.iat - 1,
            ),
            ("expires at the end of time", TOO_LONG, |c, _now, _ttl| {
                c.core.exp = u64::MAX;
            }),
        ];
        for (case, expected, change) in cases {
            let claims = changed(claims(&issuer), |claims| change(claims, now, ttl));
            assert_eq!(
                validate(&issuer, &claims).map(drop),
                expected.map_err(invalid_token),
                "{case}"
            );
        }
    }

    /// The caller's host time alone dates a token. Issuance reads no clock, so
    /// the real date changes nothing.
    #[test]
    fn a_token_is_issued_at_the_callers_host_time() {
        const SECOND: i64 = 1_000_000_000;
        let issuer = test_issuer();
        let ttl = issuer.access_token_ttl.as_secs();
        // 2001 and 2100: one long past, one far ahead of any real clock.
        for issued_at in [1_000_000_000_u64, 4_102_444_800] {
            // A token carries whole seconds: the last nanosecond of a second
            // is still that second.
            let last_nanosecond = i64::try_from(issued_at).expect("seconds") * SECOND + SECOND - 1;
            let token = issuer
                .issue_access_token(
                    USER_ID,
                    CLIENT_ID,
                    MCP_AUDIENCE,
                    UnixNanos::new(last_nanosecond),
                )
                .expect("issued token");
            let claims = decode_unverified_claims(&token.access_token);
            let claim = |name: &str| claims.get(name).and_then(serde_json::Value::as_u64);
            assert_eq!(claim("iat"), Some(issued_at));
            assert_eq!(claim("nbf"), Some(issued_at));
            assert_eq!(claim("exp"), Some(issued_at + ttl));
            assert_eq!(token.expires_at, issued_at + ttl);
        }
        assert_eq!(
            issuer
                .issue_access_token(USER_ID, CLIENT_ID, MCP_AUDIENCE, UnixNanos::new(-1))
                .err(),
            Some("host time is before the Unix epoch".to_string())
        );
    }

    #[test]
    fn audience_policies_are_caller_owned_and_fail_closed() {
        let issuer = test_issuer();
        let verifier = issuer.verifier();
        let mcp = issuer
            .issue_access_token("user-123", "mcp-client", MCP_AUDIENCE, NOW)
            .unwrap();
        let bff = issuer
            .issue_access_token("user-123", "bff-client", BFF_AUDIENCE, NOW)
            .unwrap();

        verifier
            .validate_access_token(&mcp.access_token, &[MCP_AUDIENCE], NOW)
            .expect("MCP token should validate for the MCP audience");
        verifier
            .validate_access_token(&bff.access_token, &[BFF_AUDIENCE], NOW)
            .expect("BFF token should validate for the BFF audience");
        verifier
            .validate_access_token(&mcp.access_token, &[BFF_AUDIENCE], NOW)
            .expect_err("MCP token should not validate for the BFF audience");
        for token in [&mcp.access_token, &bff.access_token] {
            verifier
                .validate_access_token(token, &[MCP_AUDIENCE, BFF_AUDIENCE], NOW)
                .expect("token should validate for the combined audience policy");
            verifier
                .validate_access_token(token, &[], NOW)
                .expect_err("an empty audience policy must fail closed");
            verifier
                .validate_access_token(token, &[" "], NOW)
                .expect_err("an invalid audience policy must fail closed");
        }

        for (client_id, audience) in [
            ("", MCP_AUDIENCE),
            (" client", MCP_AUDIENCE),
            (CLIENT_ID, ""),
            (CLIENT_ID, "audience "),
        ] {
            let Err(_error) = issuer.issue_access_token("user-123", client_id, audience, NOW)
            else {
                panic!(
                    "token issuance should reject client_id={client_id:?}, audience={audience:?}"
                );
            };
        }
    }

    #[test]
    fn public_jwks_support_detached_validation() {
        let issuer = test_issuer();
        let token = issuer
            .issue_access_token("user-123", CLIENT_ID, MCP_AUDIENCE, NOW)
            .unwrap();
        let expected = issuer
            .verifier()
            .validate_access_token(&token.access_token, &[MCP_AUDIENCE], NOW)
            .expect("issuer verifier should accept the token");

        let document: serde_json::Value =
            serde_json::from_str(issuer.jwks_json()).expect("JWKS JSON");
        let keys = document
            .get("keys")
            .and_then(serde_json::Value::as_array)
            .expect("keys array");
        assert_eq!(keys.len(), 1);
        let serialized = keys.first().expect("one verification key");
        assert_eq!(
            serialized.get("alg").and_then(serde_json::Value::as_str),
            Some("ES256")
        );
        assert_eq!(
            serialized.get("use").and_then(serde_json::Value::as_str),
            Some("sig")
        );
        assert_eq!(
            serialized.get("kty").and_then(serde_json::Value::as_str),
            Some("EC")
        );
        assert_eq!(
            serialized.get("crv").and_then(serde_json::Value::as_str),
            Some("P-256")
        );
        assert!(serialized.get("x").is_some());
        assert!(serialized.get("y").is_some());
        assert!(serialized.get("d").is_none());

        let published: JwkSet = serde_json::from_str(issuer.jwks_json()).expect("JWK Set");
        let public_jwk = only_jwk(&published);
        let header = decode_header(&token.access_token).expect("token header");
        assert_eq!(public_jwk.common.key_id, header.kid);
        assert_eq!(
            public_jwk
                .thumbprint(ThumbprintHash::SHA256)
                .expect("JWK thumbprint"),
            header.kid.expect("token kid")
        );
        let detached =
            SessionTokenVerifier::new(Some(ISSUER), &published, Duration::from_hours(1)).unwrap();
        assert_eq!(
            detached
                .validate_access_token(&token.access_token, &[MCP_AUDIENCE], NOW)
                .unwrap(),
            expected
        );

        SessionTokenVerifier::new(
            Some(ISSUER),
            &JwkSet {
                keys: vec![public_jwk.clone(), public_jwk.clone()],
            },
            Duration::from_hours(1),
        )
        .expect_err("duplicate key id");
    }

    #[test]
    fn verifier_rejects_unsafe_jwks_metadata() {
        let issuer = test_issuer();
        let original: JwkSet = serde_json::from_str(issuer.jwks_json()).expect("JWK Set");

        let mut missing_key_id = original.clone();
        only_jwk_mut(&mut missing_key_id).common.key_id = None;
        SessionTokenVerifier::new(Some(ISSUER), &missing_key_id, Duration::from_hours(1))
            .expect_err("missing key id");

        let mut wrong_algorithm = original.clone();
        only_jwk_mut(&mut wrong_algorithm).common.key_algorithm = Some(KeyAlgorithm::HS256);
        SessionTokenVerifier::new(Some(ISSUER), &wrong_algorithm, Duration::from_hours(1))
            .expect_err("wrong algorithm");

        let mut wrong_use = original.clone();
        only_jwk_mut(&mut wrong_use).common.public_key_use = Some(PublicKeyUse::Encryption);
        SessionTokenVerifier::new(Some(ISSUER), &wrong_use, Duration::from_hours(1))
            .expect_err("wrong key use");

        let mut conflicting_key_operations = original.clone();
        only_jwk_mut(&mut conflicting_key_operations)
            .common
            .key_operations = Some(Vec::new());
        SessionTokenVerifier::new(
            Some(ISSUER),
            &conflicting_key_operations,
            Duration::from_hours(1),
        )
        .expect_err("conflicting key operations");

        let mut wrong_curve = original;
        let AlgorithmParameters::EllipticCurve(parameters) =
            &mut only_jwk_mut(&mut wrong_curve).algorithm
        else {
            panic!("expected EC key");
        };
        parameters.curve = EllipticCurve::P384;
        SessionTokenVerifier::new(Some(ISSUER), &wrong_curve, Duration::from_hours(1))
            .expect_err("wrong curve");
    }
}

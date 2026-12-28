//! The provisioning mode: how a build adds inbound Directory provisioning.
//!
//! # Interface
//!
//! A launching binary registers each provisioning mode it has as a
//! [`ProvisioningModeFactory`] in [`ProvisioningModes`], under a
//! [`ProvisioningModeName`]: the value of `mode` in `[auth.provisioning]`.
//! Bootstrap extracts the core fields (`mode`, `token_env`, `link_by`,
//! `allow_owner_invitations`), validates the remaining [`ProvisioningSettings`]
//! against the factory without touching secrets or the database, resolves the
//! bearer token verifiers ([`ProvisioningCredentials`]), and hands the factory
//! a [`ProvisioningEnvironment`] to build the [`ProvisioningMode`].
//!
//! A mode supplies the HTTP router mounted onto `[listeners.auth]`, logs what
//! an operator must know at startup ([`ProvisioningMode::started`]), and
//! answers live enablement checks ([`ProvisioningMode::is_enabled`]).
//!
//! Core does not know the Edition. A mode that is an Enterprise Feature checks
//! it live at each use and never caches the answer.
//!
//! No error or [`fmt::Debug`] implementation here repeats a configured secret
//! or rejected value, since an operator can paste a secret under the wrong key.

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

use axum::Router;
use coral_auth::DirectoryIdentifierKind;
use coral_credentials::{BearerToken, BearerTokenError};
use coral_db::{Clock, Database, UnixNanos};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use sha2::{Digest as _, Sha256};
use subtle::ConstantTimeEq as _;
use url::Url;
use zeroize::Zeroizing;

#[cfg(any(test, feature = "test-support"))]
pub mod testing;

#[cfg(test)]
mod tests;

/// Serde messages that quote the value they reject.
const VALUE_BEARING_MESSAGES: [&str; 3] = ["invalid type: ", "invalid value: ", "unknown variant "];

/// Serde's message for a key that a struct does not read.
const UNKNOWN_FIELD_MESSAGE: &str = "unknown field ";

/// The name a build registers a provisioning mode under: the value of `mode`
/// in `[auth.provisioning]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProvisioningModeName(&'static str);

impl ProvisioningModeName {
    /// The name `name`.
    ///
    /// # Errors
    /// Returns [`InvalidName`] unless `name` has the form of a provisioning
    /// mode's name ([`Self::is_name`]).
    pub const fn new(name: &'static str) -> Result<Self, InvalidName> {
        if Self::is_name(name) {
            Ok(Self(name))
        } else {
            Err(InvalidName)
        }
    }

    /// Whether `value` has the form of a provisioning mode's name: at most 32
    /// lowercase ASCII letters, digits, `-`, or `_`, starting with a letter. A
    /// message may repeat only such a value.
    #[must_use]
    pub const fn is_name(value: &str) -> bool {
        is_token(value, 32)
    }

    /// The name as config writes it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

/// A provisioning mode's name that does not have the form of one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "a provisioning mode's name must be at most 32 lowercase letters, digits, `-` or `_`, starting with a letter"
)]
pub struct InvalidName;

/// At most `max_len` lowercase ASCII letters, digits, `_`, or `-`, starting
/// with a lowercase ASCII letter.
const fn is_token(value: &str, max_len: usize) -> bool {
    let mut rest = value.as_bytes();
    if rest.len() > max_len || !matches!(rest.first(), Some(b'a'..=b'z')) {
        return false;
    }
    while let Some((byte, tail)) = rest.split_first() {
        if !(byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_' || *byte == b'-') {
            return false;
        }
        rest = tail;
    }
    true
}

/// The Directory attribute compared against an Identity Provider sign-in
/// identifier when linking a Directory-provisioned person and a sign-in
/// (ADR 0049).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DirectoryLinkAttribute {
    /// The Directory's `externalId` (`directory_external_id`).
    ExternalId,
    /// The Directory's `userName` (`directory_user_name`).
    UserName,
}

impl DirectoryLinkAttribute {
    /// Parses a `link_by` configuration value (`"external_id"` or `"user_name"`).
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "external_id" => Some(Self::ExternalId),
            "user_name" => Some(Self::UserName),
            _ => None,
        }
    }

    /// The attribute name as `[auth.provisioning] link_by` writes it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExternalId => "external_id",
            Self::UserName => "user_name",
        }
    }

    /// Converts this link attribute into the corresponding
    /// [`DirectoryIdentifierKind`].
    #[must_use]
    pub const fn into_directory_identifier_kind(self) -> DirectoryIdentifierKind {
        match self {
            Self::ExternalId => DirectoryIdentifierKind::ExternalId,
            Self::UserName => DirectoryIdentifierKind::UserName,
        }
    }
}

impl From<DirectoryLinkAttribute> for DirectoryIdentifierKind {
    fn from(attribute: DirectoryLinkAttribute) -> Self {
        attribute.into_directory_identifier_kind()
    }
}

impl<'de> Deserialize<'de> for DirectoryLinkAttribute {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Discard serde's type error because it quotes non-string values.
        let Ok(value) = String::deserialize(deserializer) else {
            return Err(serde::de::Error::custom(
                "must be `external_id` or `user_name`",
            ));
        };
        Self::parse(&value)
            .ok_or_else(|| serde::de::Error::custom("must be `external_id` or `user_name`"))
    }
}

/// Why a bearer token supplied via `[auth.provisioning] token_env` was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ProvisioningTokenError {
    /// No bearer tokens were supplied.
    #[error("requires at least one bearer token")]
    Missing,
    /// More than two bearer tokens were supplied.
    #[error("accepts at most two bearer tokens")]
    TooMany,
    /// Invalid bearer token format or length.
    #[error("{0}")]
    Invalid(BearerTokenError),
}

/// SHA-256 verifiers for the bearer tokens configured on `[auth.provisioning]`.
///
/// Raw token values are zeroized immediately after hashing and never retained.
#[derive(Clone)]
pub struct ProvisioningCredentials {
    verifiers: Arc<Vec<[u8; 32]>>,
}

impl fmt::Debug for ProvisioningCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProvisioningCredentials")
            .field("tokens", &self.verifiers.len())
            .finish()
    }
}

impl ProvisioningCredentials {
    /// Maximum number of bearer tokens admitted concurrently (one active, or
    /// two during rotation).
    pub const MAX_TOKENS: usize = 2;

    /// Validates one or two bearer tokens and stores only their SHA-256
    /// verifiers. Raw token bytes are dropped and zeroized immediately.
    ///
    /// # Errors
    /// Returns `(index, reason)` when zero tokens, more than two tokens, or an
    /// invalid token is supplied, without repeating any token characters.
    pub fn from_tokens(
        tokens: impl IntoIterator<Item = Zeroizing<String>>,
    ) -> Result<Self, (usize, ProvisioningTokenError)> {
        let mut verifiers = Vec::new();
        for (index, raw) in tokens.into_iter().enumerate() {
            if index >= Self::MAX_TOKENS {
                return Err((index, ProvisioningTokenError::TooMany));
            }
            let token = BearerToken::new(raw)
                .map_err(|error| (index, ProvisioningTokenError::Invalid(error)))?;
            let digest: [u8; 32] = Sha256::digest(token.expose().as_bytes()).into();
            verifiers.push(digest);
        }
        if verifiers.is_empty() {
            return Err((0, ProvisioningTokenError::Missing));
        }
        Ok(Self {
            verifiers: Arc::new(verifiers),
        })
    }

    /// Number of configured bearer tokens (`1`, or `2` during secret rotation).
    #[must_use]
    pub fn len(&self) -> usize {
        self.verifiers.len()
    }

    /// Whether no bearer tokens are configured (always `false` for constructed
    /// credentials).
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
        let presented: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let mut matched = subtle::Choice::from(0);
        for verifier in self.verifiers.iter() {
            matched |= presented.ct_eq(verifier);
        }
        bool::from(matched)
    }
}

/// Why one setting of a provisioning mode is unusable: the field below
/// `[auth.provisioning]`, and a reason that never holds the value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettingError {
    field: String,
    reason: Cow<'static, str>,
    unknown: bool,
}

impl SettingError {
    /// The setting at `field` (empty for the table itself) is unusable for
    /// `reason`. The reason is static, so it cannot hold the value.
    #[must_use]
    pub fn new(field: impl Into<String>, reason: &'static str) -> Self {
        Self {
            field: field.into(),
            reason: Cow::Borrowed(reason),
            unknown: false,
        }
    }

    /// Whether [`ProvisioningSettings::check`] found a nonempty key that the
    /// mode's settings do not read. The reason then names no mode, so that the
    /// caller can name it.
    #[must_use]
    pub const fn is_unknown(&self) -> bool {
        self.unknown
    }

    /// The field below `[auth.provisioning]`. Empty for the table itself, and
    /// for a key that is the empty string.
    #[must_use]
    pub fn field(&self) -> &str {
        &self.field
    }

    /// Why the setting is unusable.
    #[must_use]
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl fmt::Display for SettingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.field.is_empty() {
            f.write_str(&self.reason)
        } else {
            write!(f, "{}: {}", self.field, self.reason)
        }
    }
}

impl std::error::Error for SettingError {}

/// `[auth.provisioning]` without the core fields (`mode`, `token_env`,
/// `link_by`, `allow_owner_invitations`) that core extracts.
#[derive(Clone, Default)]
pub struct ProvisioningSettings(toml::Table);

/// Prints no value: an operator can paste a secret under any key.
impl fmt::Debug for ProvisioningSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProvisioningSettings")
            .finish_non_exhaustive()
    }
}

impl ProvisioningSettings {
    /// The mode-specific settings in `table`.
    #[must_use]
    pub const fn new(table: toml::Table) -> Self {
        Self(table)
    }

    /// Deserializes the remaining mode-specific settings.
    ///
    /// A message that serde writes with the value it rejects becomes
    /// `"unsupported value"`. When `T` has `#[serde(deny_unknown_fields)]`, a
    /// nonempty key that it does not read gives an error for which
    /// [`SettingError::is_unknown`] holds. Any custom `Deserialize`
    /// implementation must never quote the value it rejects nor start a message
    /// with `"unknown field "`.
    ///
    /// # Errors
    /// Returns the field and reason a value is rejected, never the value.
    pub fn check<T: DeserializeOwned>(&self) -> Result<T, SettingError> {
        let raw = toml::to_string(&self.0)
            .map_err(|_error| SettingError::new("", "unsupported value"))?;
        let deserializer = toml::Deserializer::parse(&raw)
            .map_err(|_error| SettingError::new("", "unsupported value"))?;
        serde_path_to_error::deserialize(deserializer).map_err(
            |error: serde_path_to_error::Error<toml::de::Error>| {
                let field = if error.path().iter().next().is_none() {
                    String::new()
                } else {
                    error.path().to_string()
                };
                let message = error.inner().message();
                // An empty key names no field, so serde's text stays.
                let unknown = !field.is_empty() && message.starts_with(UNKNOWN_FIELD_MESSAGE);
                let reason = if unknown {
                    Cow::Borrowed("not a setting of this provisioning mode")
                } else if VALUE_BEARING_MESSAGES
                    .iter()
                    .any(|prefix| message.starts_with(prefix))
                {
                    Cow::Borrowed("unsupported value")
                } else {
                    Cow::Owned(message.to_owned())
                };
                SettingError {
                    field,
                    reason,
                    unknown,
                }
            },
        )
    }
}

/// Target sign-in identifier channel matched when inbound Directory
/// provisioning adopts an existing Identity Provider User (ADR 0049).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ProvisioningSignInTarget {
    /// OIDC `sub` bound to the deployment's configured OIDC issuer URL.
    OidcSubject {
        /// Configured OIDC issuer URL that owns the sign-in channel.
        issuer: String,
    },
    /// Non-Subject `NameID` sign-in identifier.
    NameId,
}

/// What core gives a provisioning mode factory beside its remaining settings.
#[derive(Clone)]
pub struct ProvisioningEnvironment {
    /// Coral's auth listener public URL (`listeners.auth.public_url`).
    pub coral_url: Url,
    /// Constant-time SHA-256 bearer token verifiers resolved from `token_env`.
    pub credentials: ProvisioningCredentials,
    /// Directory attribute mapped to Identity Provider sign-in identifiers, or
    /// `None` under Built-in Sign-in.
    pub link_by: Option<DirectoryLinkAttribute>,
    /// Active Identity Provider sign-in identifier channel for cross-channel
    /// adoption, or `None` under Built-in Sign-in.
    pub sign_in_target: Option<ProvisioningSignInTarget>,
    /// Whether Organization Owners may still send invitations while this
    /// provisioning mode is configured.
    pub allow_owner_invitations: bool,
    /// The deployment's single shared database pool.
    pub database: Arc<Database>,
    /// The deployment's single shared clock.
    pub clock: Arc<dyn Clock>,
}

impl fmt::Debug for ProvisioningEnvironment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProvisioningEnvironment")
            .field("coral_url", &self.coral_url)
            .field("credentials", &self.credentials)
            .field("link_by", &self.link_by)
            .field("sign_in_target", &self.sign_in_target)
            .field("allow_owner_invitations", &self.allow_owner_invitations)
            .finish_non_exhaustive()
    }
}

/// Builds a deployment's inbound Directory provisioning mode from its settings
/// and resolved runtime environment.
pub trait ProvisioningModeFactory: Send + Sync {
    /// The name this factory builds a provisioning mode for.
    fn name(&self) -> ProvisioningModeName;

    /// Checks mode-specific `settings` during static configuration validation,
    /// before secrets are read or the database is opened.
    ///
    /// The default rejects any key core did not consume, so a mode with no
    /// extra settings only needs to implement [`Self::name`] and
    /// [`Self::build`].
    ///
    /// # Errors
    /// Returns the setting that is unusable and why, never its value.
    fn validate(&self, settings: &ProvisioningSettings) -> Result<(), SettingError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct NoExtraSettings {}

        let NoExtraSettings {} = settings.check()?;
        Ok(())
    }

    /// Checks `settings` and builds the provisioning mode. Sends nothing.
    ///
    /// # Errors
    /// Returns the setting that is unusable and why, never its value.
    fn build(
        &self,
        settings: &ProvisioningSettings,
        environment: ProvisioningEnvironment,
    ) -> Result<Arc<dyn ProvisioningMode>, SettingError>;
}

/// The provisioning modes a build has, by name. The default has none.
#[derive(Clone, Default)]
pub struct ProvisioningModes(Vec<Arc<dyn ProvisioningModeFactory>>);

impl ProvisioningModes {
    /// Adds a provisioning mode. A later factory for the same name replaces
    /// the earlier one.
    #[must_use]
    pub fn with(mut self, factory: Arc<dyn ProvisioningModeFactory>) -> Self {
        self.0.retain(|other| other.name() != factory.name());
        self.0.push(factory);
        self
    }

    /// The factory of the provisioning mode that config names `name`.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Arc<dyn ProvisioningModeFactory>> {
        self.0
            .iter()
            .find(|factory| factory.name().as_str() == name)
    }

    /// The name of each registered provisioning mode, once.
    pub fn names(&self) -> impl Iterator<Item = &'static str> {
        self.0.iter().map(|factory| factory.name().as_str())
    }

    /// Whether no provisioning modes are registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// One inbound Directory provisioning mode, built from a deployment's settings.
pub trait ProvisioningMode: Send + Sync {
    /// HTTP router mounted onto `[listeners.auth]`, wrapped by auth request
    /// telemetry before `/healthz` and `/readyz`.
    fn router(&self) -> Router;

    /// Core calls this once when the authorization server starts, after
    /// telemetry starts and the License or cloud state is applied, with `now`
    /// read from the deployment's clock. An enterprise mode logs here when its
    /// Enterprise Feature is not enabled; startup continues regardless.
    fn started(&self, _now: UnixNanos) {}

    /// Whether this provisioning mode is currently enabled. Core queries this
    /// live at runtime (never cached at startup) so Directory joins at sign-in
    /// pause when an Enterprise Feature is inactive while `[auth.provisioning]`
    /// remains configured.
    fn is_enabled(&self) -> bool;
}

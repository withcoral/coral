// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! Sets the Edition and active Enterprise Features from a License (ADR 0038),
//! an AWS Marketplace contract, or `[cloud]`.
//!
//! A License is one line: a PASETO `v4.public` token signed under the
//! implicit assertion `coral-license`, whose footer names the signing key by
//! its PASERK id. It covers this build when the build's Release Date is on or
//! before the License's `exp_date`; a later build refuses to start with it.
//! A Commercial License never consults the clock: the clock only dates a
//! warning that it expires soon. An Evaluation License also needs the clock
//! on or before `exp_date`: Coral refuses to start after that, and a running
//! Coral stops when the periodic recheck finds it passed.
//!
//! An AWS Marketplace contract covers a build the same way, up to the end of
//! the Marketplace Agreement that AWS License Manager reports (see
//! [`marketplace`]). With both a License and a contract, either one that
//! covers the build sets Enterprise.
//!
//! A managed cloud deployment uses `[cloud]` instead of a License, enabling
//! strictly the Enterprise Features granted by the control plane. A released
//! build requires `https` on `api.withcoral.com` or
//! `api.staging.withcoral.com`.

use std::fmt;
use std::sync::{PoisonError, RwLock};
use std::time::Duration;

use chrono::NaiveDate;
use coral_edition::{
    CloudEdition, Edition, EditionReport, EditionSource, EnterpriseFeature, EnterpriseFeatureId,
    FeatureState, LicenseNotice, LicenseRefusal, LicenseSources,
};
use coral_outbound::{Configured, EndpointUrl};
use pasetors::keys::AsymmetricPublicKey;
use pasetors::paserk::{FormatAsPaserk, Id};
use pasetors::token::UntrustedToken;
use pasetors::version4::{PublicToken, V4};
use serde::Deserialize;
use url::Url;

use crate::marketplace::MarketplaceRefusal;

mod marketplace;

/// The implicit assertion every License is signed under, so that no other
/// token signed with the same signing key passes as one.
const IMPLICIT_ASSERTION: &[u8] = b"coral-license";

/// How long before a License's expiry, or a Marketplace Agreement's end,
/// startup starts to warn about it.
const EXPIRY_WARNING: chrono::Days = chrono::Days::new(60);

/// The License format this build reads.
const FORMAT_VERSION: u64 = 1;

/// The production public keys, as PASERK `k4.public` strings with a comment
/// naming each. A build with a Release Date trusts these alone.
///
/// To revoke a leaked signing key, move its literal from here to [`REVOKED_KEYS`].
/// Builds released after that refuse its Licenses by name; builds released
/// before still trust it (ADR 0038).
const PRODUCTION_KEYS: &[&str] = &[
    // coral-license-signing, in AWS KMS in Coral's prod licensing account.
    "k4.public.Ss4ilKoJBHAX6j3_WArO3kmErH_BATMH_Y9xkaeOUUI",
];

/// Production public keys that leaked, as PASERK `k4.public` strings moved
/// here from [`PRODUCTION_KEYS`]. Builds released before the leak still trust
/// them.
const REVOKED_KEYS: &[&str] = &[];

/// The test public key, which every build without a Release Date trusts
/// alone. Its private half never leaves AWS KMS in Coral's staging licensing
/// account, so it is never in this repository or CI.
const TEST_KEY: &str = "k4.public.amHVXG5-96AhJYS79NY8SdjjbP9Wq6uQT1OKR9u8IR4";

/// This build, as its build script dated it.
#[must_use]
pub fn this_build() -> Build {
    let date = NaiveDate::parse_from_str(env!("CORAL_LICENSE_RELEASE_DATE"), "%Y-%m-%d")
        .unwrap_or_default();
    match env!("CORAL_LICENSE_BUILD_KIND") {
        "released" => Build::Released(date),
        _ => Build::Development(date),
    }
}

/// The Edition and active Enterprise Features set by a License or `[cloud]`.
pub struct LicensedEdition {
    keys: Keys,
    build: Build,
    /// The waits before each retry of a marketplace checkout that another
    /// Coral Instance may have held the unit for.
    checkout_retries: Vec<Duration>,
    grant: RwLock<Grant>,
}

/// What the applied License or `[cloud]` source grants.
enum Grant {
    /// No License, or one that does not set Enterprise on this build.
    Community,
    /// A Commercial License that covers this build.
    Commercial,
    /// A marketplace contract whose agreement ended on or after this build's
    /// Release Date.
    Marketplace,
    /// An Evaluation License, which stops Coral once the clock passes
    /// `expiry`. Until Coral stops, the Edition stays Enterprise, so no
    /// Enterprise Feature breaks while Coral still serves.
    Evaluation { customer: String, expiry: NaiveDate },
    /// A managed cloud deployment whose Edition and active features come from
    /// the control plane over `[cloud]`.
    Cloud(CloudEdition),
}

impl Grant {
    const fn edition(&self) -> Edition {
        match self {
            Self::Community => Edition::Community,
            Self::Commercial | Self::Marketplace | Self::Evaluation { .. } => Edition::Enterprise,
            Self::Cloud(state) => state.edition(),
        }
    }

    fn feature_state(&self, feature: EnterpriseFeatureId) -> FeatureState {
        match self {
            Self::Community => FeatureState::NeedsEnterprise,
            Self::Commercial | Self::Marketplace | Self::Evaluation { .. } => FeatureState::Enabled,
            Self::Cloud(state) => state.feature_state(feature),
        }
    }
}

impl LicensedEdition {
    /// The source for this build: it trusts the keys [`Keys::for_build`]
    /// gives it.
    #[must_use]
    pub fn for_this_build() -> Self {
        let build = this_build();
        Self::new(Keys::for_build(build), build)
    }

    /// A source for `build` that trusts `keys`. Until startup applies a
    /// License, it answers Community.
    #[must_use]
    pub fn new(keys: Keys, build: Build) -> Self {
        Self {
            keys,
            build,
            checkout_retries: marketplace::CHECKOUT_RETRIES.to_vec(),
            grant: RwLock::new(Grant::Community),
        }
    }

    /// The same source, waiting `delays` before each retry of a marketplace
    /// checkout that another Coral Instance may have held the unit for.
    #[must_use]
    pub fn with_checkout_retries(mut self, delays: Vec<Duration>) -> Self {
        self.checkout_retries = delays;
        self
    }

    /// Decides what `license` grants this build.
    fn decide(
        &self,
        license: &str,
        today: NaiveDate,
    ) -> Result<(Grant, Vec<LicenseNotice>), Refusal> {
        let license = self.keys.verify(license)?;
        match license.kind {
            Kind::Commercial => self.decide_commercial(&license, today),
            Kind::Evaluation => self.decide_evaluation(license, today),
        }
    }

    /// A Commercial License covers every build released on or before its
    /// expiry, whatever the clock says. A later build refuses to start with
    /// it, so that a rolling deploy keeps the covered build running.
    fn decide_commercial(
        &self,
        license: &License,
        today: NaiveDate,
    ) -> Result<(Grant, Vec<LicenseNotice>), Refusal> {
        let release_date = self.build.release_date();
        let expiry = license.exp_date;
        let customer = &license.customer;
        if release_date > expiry {
            return Err(Refusal::Expired {
                customer: customer.clone(),
                expiry,
                release_date,
            });
        }
        let mut notices = vec![LicenseNotice::info(format!(
            "The License for {customer} sets the Enterprise Edition. It expires on {expiry}: \
             updates are covered until {expiry}."
        ))];
        if today >= expiry - EXPIRY_WARNING {
            notices.push(LicenseNotice::warning(format!(
                "Builds released after {expiry} will not start with this License. Renew the \
                 License before you upgrade to one."
            )));
        }
        Ok((Grant::Commercial, notices))
    }

    /// An Evaluation License sets Enterprise only while the clock is on or
    /// before its expiry, and only on builds released by then. After that,
    /// Coral does not start with it.
    fn decide_evaluation(
        &self,
        license: License,
        today: NaiveDate,
    ) -> Result<(Grant, Vec<LicenseNotice>), Refusal> {
        let expiry = license.exp_date;
        let customer = license.customer;
        let release_date = self.build.release_date();
        if today > expiry {
            return Err(Refusal::EvaluationEnded { customer, expiry });
        }
        if release_date > expiry {
            return Err(Refusal::EvaluationTooOld {
                customer,
                expiry,
                release_date,
            });
        }
        let notices = vec![
            LicenseNotice::info(format!(
                "The Evaluation License for {customer} sets the Enterprise Edition until \
                 {expiry}."
            )),
            LicenseNotice::warning(format!(
                "Coral stops after {expiry}, and does not start again with this License. Ask \
                 Coral for a Commercial License before then."
            )),
        ];
        Ok((Grant::Evaluation { customer, expiry }, notices))
    }

    /// Takes the License the deployment configures, alone.
    #[cfg(test)]
    fn apply(
        &self,
        license: Option<&str>,
        today: NaiveDate,
    ) -> Result<Vec<LicenseNotice>, Refusal> {
        let (grant, notices) = match license {
            None => (Grant::Community, Vec::new()),
            Some(license) => self.decide(license, today)?,
        };
        *self.grant.write().unwrap_or_else(PoisonError::into_inner) = grant;
        Ok(notices)
    }

    /// Takes the License and the marketplace contract the deployment
    /// configures. Either one that covers this build sets Enterprise; the
    /// other's refusal is then only a warning. See
    /// [`EditionSource::apply_license`].
    async fn apply_sources(
        &self,
        sources: LicenseSources<'_>,
        today: NaiveDate,
    ) -> Result<Vec<LicenseNotice>, Refusal> {
        let license = sources
            .license
            .map(|license| self.decide(license.expose(), today));
        let marketplace = match sources.marketplace {
            Some(check) => Some(
                marketplace::decide(
                    check,
                    self.build.release_date(),
                    today,
                    &self.checkout_retries,
                )
                .await,
            ),
            None => None,
        };
        let (grant, notices) = match (license, marketplace) {
            (None, None) => (Grant::Community, Vec::new()),
            (Some(license), None) => license?,
            (None, Some(marketplace)) => (Grant::Marketplace, marketplace?),
            (Some(license), Some(marketplace)) => either(license, marketplace)?,
        };
        *self.grant.write().unwrap_or_else(PoisonError::into_inner) = grant;
        Ok(notices)
    }

    /// Whether Coral may keep running on `today`. See
    /// [`EditionSource::recheck_license`].
    fn recheck(&self, today: NaiveDate) -> Result<(), Refusal> {
        match &*self.grant.read().unwrap_or_else(PoisonError::into_inner) {
            Grant::Evaluation { customer, expiry } if today > *expiry => {
                Err(Refusal::EvaluationStopped {
                    customer: customer.clone(),
                    expiry: *expiry,
                })
            }
            Grant::Community
            | Grant::Commercial
            | Grant::Marketplace
            | Grant::Evaluation { .. }
            | Grant::Cloud(_) => Ok(()),
        }
    }

    /// Validates `url` for `[cloud]` against `self.build` and installs `initial`
    /// (or empty [`Edition::Community`] state when `None`).
    fn cloud(&self, url: &Url, initial: Option<CloudEdition>) -> Result<(), Refusal> {
        EndpointUrl::<Configured>::from_parsed(url.clone())
            .map_err(|error| Refusal::InvalidCloudEndpoint(error.to_string()))?;
        if matches!(self.build, Build::Released(_)) && !is_released_cloud_origin(url) {
            return Err(Refusal::UntrustedCloudOrigin);
        }
        *self.grant.write().unwrap_or_else(PoisonError::into_inner) =
            Grant::Cloud(initial.unwrap_or_default());
        Ok(())
    }
}

/// What a License and a marketplace contract grant together: whichever
/// covers the build, with the other's refusal as a warning. A contract
/// outlasts an Evaluation License, which would stop Coral.
fn either(
    license: Result<(Grant, Vec<LicenseNotice>), Refusal>,
    marketplace: Result<Vec<LicenseNotice>, MarketplaceRefusal>,
) -> Result<(Grant, Vec<LicenseNotice>), Refusal> {
    match (license, marketplace) {
        (Ok((Grant::Evaluation { .. }, _)), Ok(notices)) => Ok((Grant::Marketplace, notices)),
        (Ok((grant, mut notices)), Ok(more)) => {
            notices.extend(more);
            Ok((grant, notices))
        }
        (Ok((grant, mut notices)), Err(refusal)) => {
            notices.push(LicenseNotice::warning(format!(
                "The License sets the Edition, since the AWS Marketplace Agreement does not \
                 cover this build: {refusal}"
            )));
            Ok((grant, notices))
        }
        (Err(refusal), Ok(mut notices)) => {
            notices.push(LicenseNotice::warning(format!(
                "The AWS Marketplace Agreement sets the Edition, since the License does not \
                 cover this build: {refusal}"
            )));
            Ok((Grant::Marketplace, notices))
        }
        (Err(license), Err(marketplace)) => Err(Refusal::Neither {
            license: Box::new(license),
            marketplace,
        }),
    }
}

/// Whether `url` uses HTTPS on an official Coral cloud control-plane origin.
fn is_released_cloud_origin(url: &Url) -> bool {
    url.scheme() == "https"
        && url.port().is_none()
        && matches!(
            url.host_str(),
            Some("api.withcoral.com" | "api.staging.withcoral.com")
        )
}

/// Why Coral does not start, or stops, with the configured License or `[cloud]`
/// source. Its text says what is wrong and what the operator can do about it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Refusal {
    /// The text is not a Coral License.
    Malformed(Malformed),
    /// The signing key was revoked.
    Revoked { kid: String },
    /// This build does not trust the signing key.
    Untrusted { kid: String },
    /// The signature, or the implicit assertion, does not check out.
    BadSignature,
    /// The License has a format version this build does not read.
    UnknownVersion(u64),
    /// The License has a kind this build does not read.
    UnknownKind(String),
    /// A Commercial License that expired before this build was released.
    Expired {
        customer: String,
        expiry: NaiveDate,
        release_date: NaiveDate,
    },
    /// An Evaluation License that ended before Coral started.
    EvaluationEnded { customer: String, expiry: NaiveDate },
    /// An Evaluation License that has not ended, on a build released after
    /// its expiry.
    EvaluationTooOld {
        customer: String,
        expiry: NaiveDate,
        release_date: NaiveDate,
    },
    /// An Evaluation License that ended while Coral ran.
    EvaluationStopped { customer: String, expiry: NaiveDate },
    /// The `[cloud]` endpoint URL is not a valid configured endpoint.
    InvalidCloudEndpoint(String),
    /// A released build was pointed at a `[cloud]` origin outside Coral Cloud.
    UntrustedCloudOrigin,
    /// The marketplace contract, alone, does not cover this build.
    Marketplace(MarketplaceRefusal),
    /// Neither the License nor the marketplace contract covers this build.
    Neither {
        license: Box<Refusal>,
        marketplace: MarketplaceRefusal,
    },
}

impl From<MarketplaceRefusal> for Refusal {
    fn from(refusal: MarketplaceRefusal) -> Self {
        Self::Marketplace(refusal)
    }
}

/// What makes a text not a Coral License.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Malformed {
    NotAToken,
    NoSigningKey,
    PayloadNotJson,
    NoFormatVersion,
    NoKind,
    NotALicense,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let remove = "To run as the Community Edition, remove the License from config.toml.";
        match self {
            Self::Malformed(problem) => {
                let problem = match problem {
                    Malformed::NotAToken => "it is not a PASETO v4.public token",
                    Malformed::NoSigningKey => "its footer does not name a signing key",
                    Malformed::PayloadNotJson => "its payload is not JSON",
                    Malformed::NoFormatVersion => "its payload has no format version",
                    Malformed::NoKind => "its payload has no kind",
                    Malformed::NotALicense => "its payload is not a License",
                };
                write!(
                    f,
                    "The configured License is not a Coral License: {problem}."
                )
            }
            Self::Revoked { kid } => write!(
                f,
                "The configured License is signed with key {kid}, which Coral has revoked. Ask \
                 Coral for a new License."
            ),
            Self::Untrusted { kid } => write!(
                f,
                "The configured License is signed with key {kid}, which this build does not \
                 trust."
            ),
            Self::BadSignature => {
                f.write_str("The configured License's signature does not check out.")
            }
            Self::UnknownVersion(version) => write!(
                f,
                "The configured License has format version {version}, which this build does not \
                 read. Run a newer build, or ask Coral for a License this build reads."
            ),
            Self::UnknownKind(kind) => write!(
                f,
                "The configured License is of kind `{kind}`, which this build does not read. Run \
                 a newer build, or ask Coral for a License this build reads."
            ),
            Self::Expired {
                customer,
                expiry,
                release_date,
            } => write!(
                f,
                "The License for {customer} expired on {expiry}, and this build was released on \
                 {release_date}, so Coral does not start. Run a build released on or before \
                 {expiry}, or renew the License. {remove}"
            ),
            Self::EvaluationEnded { customer, expiry } => write!(
                f,
                "The Evaluation License for {customer} ended on {expiry}, so Coral does not \
                 start. Add a Commercial License to config.toml. {remove}"
            ),
            Self::EvaluationTooOld {
                customer,
                expiry,
                release_date,
            } => write!(
                f,
                "The Evaluation License for {customer} covers builds released on or before \
                 {expiry}, and this build was released on {release_date}, so Coral does not \
                 start. Run a build released on or before {expiry}, or add a Commercial License \
                 to config.toml. {remove}"
            ),
            Self::EvaluationStopped { customer, expiry } => write!(
                f,
                "The Evaluation License for {customer} ended on {expiry}, so Coral stops. Add a \
                 Commercial License to config.toml. {remove}"
            ),
            Self::InvalidCloudEndpoint(problem) => {
                write!(f, "The configured [cloud] url is invalid: {problem}.")
            }
            Self::UntrustedCloudOrigin => f.write_str(
                "The configured [cloud] url must use https on api.withcoral.com or \
                 api.staging.withcoral.com in a released build.",
            ),
            Self::Marketplace(refusal) => refusal.fmt(f),
            Self::Neither {
                license,
                marketplace,
            } => write!(
                f,
                "Neither the License nor the AWS Marketplace Agreement covers this build. \
                 {license} {marketplace}"
            ),
        }
    }
}

impl From<Refusal> for LicenseRefusal {
    fn from(refusal: Refusal) -> Self {
        Self::new(refusal.to_string())
    }
}

#[async_trait::async_trait]
impl EditionSource for LicensedEdition {
    fn edition(&self) -> Edition {
        self.grant
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .edition()
    }

    fn feature_state(&self, feature: EnterpriseFeatureId) -> FeatureState {
        self.grant
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .feature_state(feature)
    }

    fn report(&self, features: &[EnterpriseFeature]) -> EditionReport {
        let grant = self.grant.read().unwrap_or_else(PoisonError::into_inner);
        EditionReport::from_features(grant.edition(), features, |id| grant.feature_state(id))
    }

    async fn apply_license(
        &self,
        sources: LicenseSources<'_>,
        today: NaiveDate,
    ) -> Result<Vec<LicenseNotice>, LicenseRefusal> {
        Ok(Box::pin(self.apply_sources(sources, today)).await?)
    }

    fn recheck_license(&self, today: NaiveDate) -> Result<(), LicenseRefusal> {
        Ok(self.recheck(today)?)
    }

    fn configure_cloud(
        &self,
        url: &Url,
        initial: Option<CloudEdition>,
    ) -> Result<(), LicenseRefusal> {
        Ok(self.cloud(url, initial)?)
    }

    fn set_cloud_edition(&self, state: CloudEdition) {
        if let Grant::Cloud(current) =
            &mut *self.grant.write().unwrap_or_else(PoisonError::into_inner)
        {
            *current = state;
        }
    }
}

/// What kind of build this is, and when it counts as released.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Build {
    /// A build the release workflow published, with its Release Date.
    Released(NaiveDate),
    /// A source or development build, dated by its own commit.
    Development(NaiveDate),
}

impl Build {
    fn release_date(self) -> NaiveDate {
        match self {
            Self::Released(date) | Self::Development(date) => date,
        }
    }
}

/// The public keys a build trusts, and the keys it refuses by name because
/// they were revoked.
pub struct Keys {
    /// Each trusted key, beside its PASERK id.
    trusted: Vec<(String, AsymmetricPublicKey<V4>)>,
    /// The PASERK id of each revoked key, which a License's footer names.
    revoked: Vec<String>,
}

impl Keys {
    /// Trusts each PASERK `k4.public` key in `trusted`, and refuses each one
    /// in `revoked`.
    ///
    /// # Errors
    ///
    /// Returns what is wrong with a key that does not parse.
    pub fn new(trusted: &[&str], revoked: &[&str]) -> Result<Self, String> {
        let parse = |paserk: &&str| {
            let key = AsymmetricPublicKey::<V4>::try_from(paserk.trim())
                .map_err(|error| format!("public key `{paserk}`: {error:?}"))?;
            Ok((paserk_id(&key), key))
        };
        Ok(Self {
            trusted: trusted.iter().map(parse).collect::<Result<_, String>>()?,
            revoked: revoked
                .iter()
                .map(|paserk| parse(paserk).map(|(id, _)| id))
                .collect::<Result<_, String>>()?,
        })
    }

    /// The signing keys `build` trusts: the production signing keys for a
    /// build with a Release Date, the test signing key for any other.
    ///
    /// # Panics
    ///
    /// Panics if a key checked into this crate does not parse, which a test
    /// rules out.
    #[must_use]
    pub fn for_build(build: Build) -> Self {
        let keys = match build {
            Build::Released(_) => Self::new(PRODUCTION_KEYS, REVOKED_KEYS),
            Build::Development(_) => Self::new(&[TEST_KEY], &[]),
        };
        keys.expect("the keys checked into coral-ee-license parse")
    }

    /// The PASERK id of each key trusted.
    #[must_use]
    pub fn trusted_ids(&self) -> Vec<String> {
        self.trusted.iter().map(|(id, _)| id.clone()).collect()
    }

    /// Checks `license`'s signature and reads its payload.
    fn verify(&self, license: &str) -> Result<License, Refusal> {
        let token = UntrustedToken::<pasetors::token::Public, V4>::try_from(license.trim())
            .map_err(|_not_a_token| Refusal::Malformed(Malformed::NotAToken))?;
        let footer: Footer = serde_json::from_slice(token.untrusted_footer())
            .map_err(|_no_kid| Refusal::Malformed(Malformed::NoSigningKey))?;
        if self.revoked.contains(&footer.kid) {
            return Err(Refusal::Revoked { kid: footer.kid });
        }
        let Some((_, key)) = self.trusted.iter().find(|(id, _)| *id == footer.kid) else {
            return Err(Refusal::Untrusted { kid: footer.kid });
        };
        let trusted = PublicToken::verify(key, &token, None, Some(IMPLICIT_ASSERTION))
            .map_err(|_forged| Refusal::BadSignature)?;
        let payload: serde_json::Value = serde_json::from_str(trusted.payload())
            .map_err(|_not_json| Refusal::Malformed(Malformed::PayloadNotJson))?;
        match payload.get("v").and_then(serde_json::Value::as_u64) {
            Some(FORMAT_VERSION) => {}
            Some(version) => return Err(Refusal::UnknownVersion(version)),
            None => return Err(Refusal::Malformed(Malformed::NoFormatVersion)),
        }
        match payload.get("kind").and_then(serde_json::Value::as_str) {
            Some("commercial" | "evaluation") => {}
            Some(kind) => return Err(Refusal::UnknownKind(kind.to_owned())),
            None => return Err(Refusal::Malformed(Malformed::NoKind)),
        }
        serde_json::from_value(payload)
            .map_err(|_not_a_license| Refusal::Malformed(Malformed::NotALicense))
    }
}

/// A key's PASERK id, `k4.pid.…`.
fn paserk_id(key: &AsymmetricPublicKey<V4>) -> String {
    let mut id = String::new();
    Id::from(key)
        .fmt(&mut id)
        .expect("writing to a String does not fail");
    id
}

#[derive(Deserialize)]
struct Footer {
    kid: String,
}

/// A License's payload. Format version 1 requires every field, including
/// `lid` and `iat`, which only people read.
#[derive(Deserialize)]
struct License {
    kind: Kind,
    #[expect(dead_code, reason = "required by the format; only people read it")]
    lid: String,
    customer: String,
    #[expect(dead_code, reason = "required by the format; only people read it")]
    iat: chrono::DateTime<chrono::Utc>,
    exp_date: NaiveDate,
}

/// Whether a License was paid for or is a trial (ADR 0038).
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Kind {
    /// Covers builds released on or before its expiry, after it passes.
    Commercial,
    /// Stops Coral when the clock passes its expiry.
    Evaluation,
}

#[cfg(test)]
mod tests;

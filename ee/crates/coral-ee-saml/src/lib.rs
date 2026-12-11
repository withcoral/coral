// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! SAML Sign-in: the sign-in mode `saml`, in place of OIDC. It begins a
//! sign-in by SAML 2.0, serves Coral's metadata, and checks a response: its
//! shape, its signatures, then the assertion they cover, which proves the
//! person who signs in.
//!
//! [`SamlModeFactory`] builds the mode from `[auth.provider]` with
//! `mode = "saml"`. The mode is the Enterprise Feature [`SAML_SIGN_IN`]: it
//! asks whether [`SAML_SIGN_IN`] is enabled at each use. While it is not, the
//! mode ends each sign-in before the browser leaves Coral, refuses each
//! response before it reads it, both with `saml_needs_enterprise`, and its
//! metadata answers 404 Not Found. Nothing is deleted. Once [`SAML_SIGN_IN`] is
//! enabled the mode begins sign-ins, checks each response, proves its person
//! and serves its metadata again.
//!
//! A sign-in begins with an unsigned `AuthnRequest` sent by the
//! HTTP-Redirect binding, with no `RelayState`, whose ID is `_` and the
//! sign-in's random value. Coral's metadata is a static asset that answers a
//! GET at `/auth/saml/metadata`, its entity ID, with no sign-in. At startup
//! the mode warns while the Edition is Community, and of a certificate past
//! its last day or ending within 30 days.
//!
//! The response arrives as a form posted to `/auth/saml/acs`. The mode runs
//! its checks in order and stops at the first that fails. The
//! first three run before any sign-in is known, so core answers them with a
//! 400: the form and its one `SAMLResponse` in base64; the XML with no DTD,
//! at most 256 occurrences of `xmlns`, no `:xmlns` before an `=`, and no
//! element that declares the default namespace twice; and the request that
//! its `InResponseTo` names. A response that names no request is one that
//! Coral did not ask for: core begins an ordinary sign-in in its place.
//! The status, the one `Assertion` and each signature are checked once
//! core has found the sign-in's cookie, so their refusals go back to the
//! client. A signature holds by the key of a certificate in the settings,
//! never one from the response, and that certificate is inside its dates.
//! The checks of the assertion (`assertion.rs`) then read the assertion
//! that every signature covers, and, outside it, only the `Response`'s own
//! `Issuer` and `Destination`, which can only refuse. The person is the
//! assertion's `NameID`, with a name and an email from two of its
//! attributes.
//!
//! A certificate in the settings holds an RSA key of 2048 to 8192 bits or
//! an EC key on P-256, P-384 or P-521; the start refuses any other.

use std::sync::Arc;

use coral_db::{Clock, UnixNanos};
use coral_edition::{EditionCheck, EnterpriseFeature, EnterpriseFeatureId};
use coral_sign_in::{
    Admission, Checked, ModeEnvironment, ModeName, ModeRequest, ModeSettings, ModeUrl, Named,
    PersonIdentifier, Refusal, RefusalCode, SameSite, SettingError, SignInClient, SignInMode,
    SignInModeFactory, SignInValue, StaticAsset, refusal_code,
};
use url::Url;

mod assertion;
mod canonical;
mod certificate;
mod key;
mod metadata;
mod request;
mod response;
mod settings;
mod signature;

use response::{Request, Response};
use settings::Settings;
use signature::Signatures;

/// The Enterprise Feature that signs people in by SAML 2.0, for a launching
/// binary to register among its Enterprise Features, and the id the mode checks
/// at each use.
pub const SAML_SIGN_IN: EnterpriseFeature =
    EnterpriseFeature::new(EnterpriseFeatureId::new("saml-sign-in"), "SAML sign-in");

/// The mode's name: `mode = "saml"`, and its URLs below `/auth/saml/`.
const NAME: ModeName = match ModeName::new("saml") {
    Ok(name) => name,
    Err(_) => panic!("`saml` has the form of a mode's name"),
};

/// The segment of Coral's metadata, whose URL is Coral's entity ID.
const METADATA: &str = "metadata";

/// The URL that receives the response: a form of at most 256 KiB.
const ACS: ModeUrl = ModeUrl::post("acs", 256 * 1024);

/// The namespace of the SAML 2.0 protocol, which holds requests and
/// responses.
const PROTOCOL: &str = "urn:oasis:names:tc:SAML:2.0:protocol";

/// The namespace of SAML 2.0 assertions.
const ASSERTION: &str = "urn:oasis:names:tc:SAML:2.0:assertion";

/// The binding by which the Identity Provider posts its response.
const POST_BINDING: &str = "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST";

/// The code of a sign-in that the Community Edition refuses.
const NEEDS_ENTERPRISE: RefusalCode = refusal_code!("saml_needs_enterprise");

/// The code of a response that names no sign-in of this browser: its
/// `InResponseTo` is not `_` followed by a value, or the browser has no live
/// sign-in cookie for that value.
const NO_SIGN_IN: RefusalCode = refusal_code!("saml_no_sign_in");

/// The code of a response that Coral cannot read, or whose assertion holds
/// no `AuthnStatement`.
const MALFORMED: RefusalCode = refusal_code!("saml_malformed");

/// The code of a response that Coral did not ask for, in a deployment with
/// no web interface to begin a sign-in.
const NOT_REQUESTED: RefusalCode = refusal_code!("saml_not_requested");

/// The code of a response whose status is not `Success`.
const STATUS: RefusalCode = refusal_code!("saml_status");

/// The code of a response that holds an encrypted assertion.
const ENCRYPTED: RefusalCode = refusal_code!("saml_encrypted");

/// The code of a response whose signature does not hold.
const SIGNATURE: RefusalCode = refusal_code!("saml_signature");

/// The code of a signature whose digest or signature method Coral does not
/// accept.
const SIGNATURE_ALGORITHM: RefusalCode = refusal_code!("saml_signature_algorithm");

/// The code of a signature that only a certificate outside its dates
/// verifies.
const CERTIFICATE_EXPIRED: RefusalCode = refusal_code!("saml_certificate_expired");

/// The code of an assertion whose issuer, or the response's, is not the
/// Identity Provider.
const ISSUER: RefusalCode = refusal_code!("saml_issuer");

/// The code of an assertion that has not exactly one `Subject`, bearer
/// `SubjectConfirmation` and `SubjectConfirmationData`, or whose
/// confirmation is not for Coral's URL that receives the response, and of a
/// response whose `Destination` is another URL.
const RECIPIENT: RefusalCode = refusal_code!("saml_recipient");

/// The code of an assertion that does not answer the sign-in whose cookie
/// the browser holds.
const REQUEST_ID: RefusalCode = refusal_code!("saml_request_id");

/// The code of an assertion that Coral's clock is not inside, and of one
/// with more than one `Conditions`, a confirmation with no `NotOnOrAfter`,
/// or a time that does not read.
const VALIDITY: RefusalCode = refusal_code!("saml_validity");

/// The code of an assertion that is not for Coral, or that holds a
/// condition Coral does not know.
const AUDIENCE: RefusalCode = refusal_code!("saml_audience");

/// The code of an assertion whose `NameID` Coral does not accept.
const NAME_ID: RefusalCode = refusal_code!("saml_name_id");

/// Builds the SAML mode, which works only while `edition` says Enterprise.
pub struct SamlModeFactory {
    edition: EditionCheck,
}

impl SamlModeFactory {
    /// The factory of a deployment whose Edition `edition` decides.
    #[must_use]
    pub const fn new(edition: EditionCheck) -> Self {
        Self { edition }
    }
}

impl SignInModeFactory for SamlModeFactory {
    fn name(&self) -> ModeName {
        NAME
    }

    fn build(
        &self,
        settings: &ModeSettings,
        environment: &ModeEnvironment,
    ) -> Result<Arc<dyn SignInMode>, SettingError> {
        let settings = Settings::check(settings)?;
        let coral_entity_id = coral_url_at(&environment.coral_url, ModeUrl::get(METADATA));
        let acs_url = coral_url_at(&environment.coral_url, ACS);
        let metadata = StaticAsset::new(
            METADATA,
            metadata::MEDIA_TYPE,
            metadata::document(&coral_entity_id, &acs_url),
        );
        Ok(Arc::new(SamlMode {
            edition: self.edition.clone(),
            coral_entity_id,
            acs_url,
            metadata,
            settings,
        }))
    }
}

/// The mode's URL `url` of Coral at `coral_url`, which core mounts at the
/// root.
fn coral_url_at(coral_url: &Url, url: ModeUrl) -> String {
    format!(
        "{}{}",
        coral_url.as_str().trim_end_matches('/'),
        url.path(NAME)
    )
}

struct SamlMode {
    edition: EditionCheck,
    settings: Settings,
    /// Coral's entity ID: its metadata URL.
    coral_entity_id: String,
    /// Coral's URL that receives the response.
    acs_url: String,
    /// Coral's metadata, a static asset.
    metadata: StaticAsset,
}

#[async_trait::async_trait]
impl SignInMode for SamlMode {
    /// The URL that receives the response.
    fn urls(&self) -> Vec<ModeUrl> {
        vec![ACS]
    }

    /// Coral's metadata, at its entity ID. It answers with no sign-in.
    fn static_assets(&self) -> Vec<StaticAsset> {
        vec![self.metadata.clone()]
    }

    /// While [`SAML_SIGN_IN`] is enabled, asked at each request.
    fn serves_static_assets(&self) -> bool {
        self.edition.is_enabled(SAML_SIGN_IN.id())
    }

    /// Warns, while [`SAML_SIGN_IN`] is not enabled, that each sign-in is
    /// refused, then of each certificate past its last day or ending soon.
    fn started(&self, now: UnixNanos) {
        if !self.edition.is_enabled(SAML_SIGN_IN.id()) {
            tracing::warn!("SAML sign-in needs the Enterprise Edition, so each sign-in is refused");
        }
        certificate::warn_at_start(&self.settings.certificates, now);
    }

    /// The Identity Provider's response arrives as a POST from its own site.
    fn same_site(&self) -> SameSite {
        SameSite::None
    }

    async fn begin(&self, sign_in: &SignInValue, now: UnixNanos) -> Result<Url, Refusal> {
        if !self.edition.is_enabled(SAML_SIGN_IN.id()) {
            return Err(Refusal::new(NEEDS_ENTERPRISE, now));
        }
        Ok(request::redirect(
            &self.settings.sign_in_url,
            &self.acs_url,
            &self.coral_entity_id,
            sign_in,
            now,
        ))
    }

    /// Checks 1 to 3: the form, the XML, and the request the response
    /// answers. While [`SAML_SIGN_IN`] is not enabled, it reads nothing.
    fn names(&self, request: &ModeRequest<'_>, now: UnixNanos) -> Named {
        let refused = |code| Named::Refused(Refusal::new(code, now));
        if !self.edition.is_enabled(SAML_SIGN_IN.id()) {
            return refused(NEEDS_ENTERPRISE);
        }
        let xml = match response::xml(request.body) {
            Ok(xml) => xml,
            Err(code) => return refused(code),
        };
        let response = match Response::parse(&xml) {
            Ok(response) => response,
            Err(code) => return refused(code),
        };
        match response.request() {
            Request::SignIn(value) => Named::SignIn(SignInValue::new(value.to_owned())),
            Request::Unasked => Named::NoSignIn(Refusal::new(NOT_REQUESTED, now)),
            Request::Unknown => refused(NO_SIGN_IN),
        }
    }

    fn no_sign_in_cookie(&self, now: UnixNanos) -> Refusal {
        Refusal::new(NO_SIGN_IN, now)
    }

    /// Reads the response again, as [`Self::names`] did, then runs checks 4
    /// and 5, the status and the one assertion, then check 6: where each
    /// signature is, its form, its algorithms, its key against the
    /// certificates in the settings, the certificate's dates, and its
    /// digest. Checks 7 to 12 then read the assertion that every signature
    /// covers, and return the person it proves. Every check that needs the
    /// time reads the one reading of the clock.
    async fn check(
        &self,
        request: &ModeRequest<'_>,
        sign_in: &SignInValue,
        _client: &SignInClient<'_>,
        clock: &dyn Clock,
    ) -> Result<Checked, Refusal> {
        let now = clock.now();
        let refused = |code| Refusal::new(code, now);
        if !self.edition.is_enabled(SAML_SIGN_IN.id()) {
            return Err(refused(NEEDS_ENTERPRISE));
        }
        // Core hands `check` the request that `names` accepted, with the
        // sign-in that it named, so checks 1 to 3 and the comparison below
        // pass again here. Their refusals would reach the client only if core
        // handed another request.
        let xml = response::xml(request.body).map_err(refused)?;
        let response = Response::parse(&xml).map_err(refused)?;
        if response.request() != Request::SignIn(sign_in.as_str()) {
            return Err(refused(NO_SIGN_IN));
        }
        response.status().map_err(refused)?;
        let assertion = response.assertion().map_err(refused)?;
        // Every refusal of a signature's form or algorithm comes before any
        // key, and every key before any digest.
        let signatures = Signatures::read(assertion).map_err(refused)?;
        let verified = signatures
            .verify(&self.settings.certificates, now)
            .map_err(refused)?;
        self.prove(&response, &verified, sign_in, now)
            .map(Checked::Person)
            .map_err(refused)
    }

    fn first_owner(&self) -> Option<PersonIdentifier<'_>> {
        self.settings
            .bootstrap_owner_name_id
            .as_deref()
            .map(PersonIdentifier::NameId)
    }

    fn admission(&self) -> Admission {
        self.settings.admission
    }
}

#[cfg(test)]
mod tests;

// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use std::io::Read as _;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use coral_db::{Clock as _, UnixNanos};
use coral_edition::test_fixtures::SwitchedEdition;
use coral_edition::{Edition, EditionCheck};
use coral_sign_in::{
    Admission, ModeEnvironment, ModeRequest, ModeSettings, Named, PersonIdentifier, RefusalError,
    RequestMethod, SameSite, SettingError, SignInClient, SignInMode, SignInModeFactory as _,
    SignInValue,
};
use coral_test_support::ManualClock;
use url::Url;

use super::SamlModeFactory;
use super::canonical::{InclusivePrefixes, canonical_form};
use super::key::Method;
use super::response::{self, parsing_options};
use super::settings::Settings;

pub(crate) mod keys;
mod okta_fixtures;

use keys::{P256, RSA_2048, RsaOfBits, TestKey, certificate_holding};

const CORAL_URL: &str = "https://coral.example.test/";
const SIGN_IN_URL: &str = "https://idp.example.test/app/coral/sso/saml";
/// A sign-in's random value of the form core makes: 43 characters of
/// base64url. A macro, so that [`ASSERTION_XML`] can hold it.
macro_rules! sign_in {
    () => {
        "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789-_abcde"
    };
}

/// [`sign_in!`].
const SIGN_IN: &str = sign_in!();

/// Coral's URL that receives the response, under [`CORAL_URL`].
const ACS_URL: &str = "https://coral.example.test/auth/saml/acs";

/// Coral's entity ID, under [`CORAL_URL`].
const CORAL_ENTITY_ID: &str = "https://coral.example.test/auth/saml/metadata";

/// The start of the day `(year, month, day)` in UTC.
pub(crate) fn day_start(year: i32, month: u32, day: u32) -> UnixNanos {
    let at = chrono::NaiveDate::from_ymd_opt(year, month, day)
        .and_then(|day| day.and_hms_opt(0, 0, 0))
        .expect("a day")
        .and_utc();
    UnixNanos::new(at.timestamp_nanos_opt().expect("in range"))
}

/// The instant that `time` writes in RFC 3339.
fn at(time: &str) -> UnixNanos {
    let at = chrono::DateTime::parse_from_rfc3339(time).expect("a time");
    UnixNanos::new(at.timestamp_nanos_opt().expect("in range"))
}

/// The instant `2026-11-25T10:15:42.5Z`.
pub(crate) fn instant() -> UnixNanos {
    let at = chrono::NaiveDate::from_ymd_opt(2026, 11, 25)
        .and_then(|day| day.and_hms_milli_opt(10, 15, 42, 500))
        .expect("an instant")
        .and_utc();
    UnixNanos::new(at.timestamp_nanos_opt().expect("in range"))
}

/// A self-signed certificate of the test key on P-256, whose last instant
/// is the start of the day `(year, month, day)` in UTC.
fn certificate_ending(year: i32, month: u8, day: u8) -> String {
    P256.certificate((2026, 1, 1), (year, month, day), Duration::ZERO)
}

/// Settings TOML with every required setting, the `certificates` given, and
/// `extra` after them.
fn settings_toml(certificates: &[String], extra: &str) -> String {
    let certificates = certificates
        .iter()
        .map(|pem| format!("'''\n{pem}'''"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "idp_entity_id = 'http://idp.example.test/exk1'\n\
         sign_in_url = '{SIGN_IN_URL}'\n\
         certificates = [{certificates}]\n\
         {extra}\n"
    )
}

fn mode_settings(toml: &str) -> ModeSettings {
    ModeSettings::new(toml::from_str(toml).expect("TOML"))
}

fn environment() -> ModeEnvironment {
    ModeEnvironment::new(Url::parse(CORAL_URL).expect("Coral's URL"))
}

/// The mode that `toml` configures, under the Edition `edition`.
fn build(toml: &str, edition: EditionCheck) -> Result<Arc<dyn SignInMode>, SettingError> {
    let settings = mode_settings(toml);
    SamlModeFactory::new(edition).build(&settings, &environment())
}

/// Asserts that `refusal` is `access_denied`, described as `code` and the
/// time of [`instant`]. A failure names `case`.
fn assert_refused(refusal: &coral_sign_in::Refusal, code: &str, case: &str) {
    assert_refused_as(refusal, &format!("{code} 2026-11-25T10:15:42Z"), case);
}

/// Asserts that `refusal` is `access_denied`, described as `description`:
/// a code and a time. A failure names `case`.
fn assert_refused_as(refusal: &coral_sign_in::Refusal, description: &str, case: &str) {
    assert_eq!(refusal.error(), RefusalError::AccessDenied, "{case}");
    assert_eq!(refusal.description(), description, "{case}");
}

fn enterprise() -> EditionCheck {
    EditionCheck::new(Arc::new(Edition::Enterprise))
}

/// Each case in which Coral refuses to start names the setting and why,
/// never its value, and builds no mode.
#[test]
#[expect(clippy::too_many_lines, reason = "one row for each refusal at start")]
fn refuses_to_start() {
    const UNUSABLE: &str = "certificates[0]: must hold an RSA key of 2048 to 8192 bits, \
                            or an EC key on P-256, P-384 or P-521";
    let one = certificate_ending(2030, 1, 1);
    let good = settings_toml(std::slice::from_ref(&one), "");
    let key = rcgen::KeyPair::generate().expect("a key").serialize_pem();
    let not_der = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n".to_owned();
    let (_label, mut der) = x509_cert::der::pem::decode_vec(one.as_bytes()).expect("PEM");
    der.extend_from_slice(&[0, 0]);
    let trailing = x509_cert::der::pem::encode_string(
        "CERTIFICATE",
        x509_cert::der::pem::LineEnding::LF,
        &der,
    )
    .expect("PEM");
    let with = |extra: &str| settings_toml(std::slice::from_ref(&one), extra);
    let cases = [
        (
            good.replace("idp_entity_id = 'http://idp.example.test/exk1'\n", ""),
            "missing field `idp_entity_id`",
            false,
        ),
        (
            format!("{good}\nissuer = 'https://accounts.example.test'"),
            "issuer: not a setting of this sign-in mode",
            true,
        ),
        (
            with("client_secret = 'sk-live-0123456789abcdef'"),
            "client_secret: not a setting of this sign-in mode",
            true,
        ),
        (
            good.replace("'http://idp.example.test/exk1'", "' '"),
            "idp_entity_id: must not be empty",
            false,
        ),
        (
            with("email_attribute = ''"),
            "email_attribute: must not be empty",
            false,
        ),
        (
            with("name_attribute = ''"),
            "name_attribute: must not be empty",
            false,
        ),
        (
            with("bootstrap_owner_name_id = ''"),
            "bootstrap_owner_name_id: must not be empty",
            false,
        ),
        (
            with("admission = 'sk-live-0123456789abcdef'"),
            "admission: must be `open` or `invited`",
            false,
        ),
        (
            good.replace(SIGN_IN_URL, "http://idp.example.test/sso"),
            "sign_in_url: SAML sign-in needs https",
            false,
        ),
        (
            good.replace(SIGN_IN_URL, "http://localhost:8443/sso"),
            "sign_in_url: SAML sign-in needs https",
            false,
        ),
        (
            good.replace(SIGN_IN_URL, " "),
            "sign_in_url: must not be empty",
            false,
        ),
        (
            good.replace(SIGN_IN_URL, &format!("{SIGN_IN_URL}#start")),
            "sign_in_url: must have no fragment",
            false,
        ),
        (
            good.replace(SIGN_IN_URL, "https://okta:hunter2@idp.example.test/sso"),
            "sign_in_url: must hold no user name or password",
            false,
        ),
        (
            good.replace(SIGN_IN_URL, "idp.example.test/sso"),
            "sign_in_url: must be a URL",
            false,
        ),
        (
            settings_toml(&[], ""),
            "certificates: needs one or two certificates",
            false,
        ),
        (
            settings_toml(&[one.clone(), one.clone(), one.clone()], ""),
            "certificates: needs one or two certificates",
            false,
        ),
        (
            good.replace(&format!("[{}]", "'''\n".to_owned() + &one + "'''"), "'x'"),
            "certificates: unsupported value",
            false,
        ),
        (
            settings_toml(&["not a certificate\n".to_owned()], ""),
            "certificates[0]: must be one PEM certificate",
            false,
        ),
        (
            settings_toml(&[one.clone(), not_der], ""),
            "certificates[1]: must be one PEM certificate",
            false,
        ),
        (
            settings_toml(&[format!("{one}{one}")], ""),
            "certificates[0]: must be one PEM certificate",
            false,
        ),
        (
            settings_toml(&[key], ""),
            "certificates[0]: must be one PEM certificate",
            false,
        ),
        (
            settings_toml(&[trailing], ""),
            "certificates[0]: must be one PEM certificate",
            false,
        ),
        (
            settings_toml(&[certificate_holding(&RsaOfBits::new(1024))], ""),
            UNUSABLE,
            false,
        ),
    ];
    for (toml, message, unknown) in cases {
        let Err(error) = build(&toml, enterprise()) else {
            panic!("{message}: expected a refusal");
        };
        assert_eq!(error.to_string(), message);
        assert_eq!(error.is_unknown(), unknown, "{message}");
    }
}

/// Settings with only the required keys build, with the two attributes'
/// defaults, and the mode names the first Owner only when they say so. A
/// line of text before a certificate's PEM block is skipped.
#[test]
fn builds_with_the_defaults() {
    let pems = [
        certificate_ending(2030, 1, 1),
        format!(
            "\n  the Identity Provider's certificate\n{}\n\n  \n",
            certificate_ending(2031, 1, 1)
        ),
    ];
    let settings = Settings::check(&mode_settings(&settings_toml(&pems, ""))).expect("settings");
    assert_eq!(settings.idp_entity_id, "http://idp.example.test/exk1");
    assert_eq!(settings.email_attribute, "email");
    assert_eq!(settings.name_attribute, "name");
    assert_eq!(settings.certificates.len(), 2);

    let mode = build(&settings_toml(&pems, ""), enterprise()).expect("the mode");
    assert_eq!(mode.first_owner(), None);
    assert_eq!(mode.admission(), Admission::Open);
    assert_eq!(
        build(&settings_toml(&pems, "admission = 'open'"), enterprise())
            .expect("open admission")
            .admission(),
        Admission::Open
    );
    assert_eq!(
        build(&settings_toml(&pems, "admission = 'invited'"), enterprise())
            .expect("invited admission")
            .admission(),
        Admission::Invited
    );
    assert_eq!(mode.same_site(), SameSite::None);
    assert_eq!(mode.urls(), [super::ACS]);
    assert_refused(
        &mode.no_sign_in_cookie(instant()),
        "saml_no_sign_in",
        "no cookie",
    );

    // Each value is kept without the whitespace around it.
    let owner = build(
        &settings_toml(&pems, "bootstrap_owner_name_id = ' 00u1abcd '"),
        enterprise(),
    )
    .expect("the mode");
    assert_eq!(
        owner.first_owner(),
        Some(PersonIdentifier::NameId("00u1abcd"))
    );
}

/// The begin sends the browser to `sign_in_url` with an unsigned
/// `AuthnRequest`, deflated and in base64, and with no `RelayState`. The
/// URL keeps its own query, and the request escapes what it repeats.
#[tokio::test]
async fn begin_sends_an_unsigned_request_by_redirect() {
    let clock = ManualClock::starting_at(instant());
    let pem = certificate_ending(2030, 1, 1);
    for (sign_in_url, own_query, destination) in [
        (SIGN_IN_URL, vec![], SIGN_IN_URL.to_owned()),
        (
            "https://idp.example.test/sso?tenant=a&x=1",
            vec![("tenant", "a"), ("x", "1")],
            "https://idp.example.test/sso?tenant=a&amp;x=1".to_owned(),
        ),
    ] {
        let toml = settings_toml(std::slice::from_ref(&pem), "").replace(SIGN_IN_URL, sign_in_url);
        let mode = build(&toml, enterprise()).expect("the mode");
        let url = mode
            .begin(&SignInValue::new(SIGN_IN.to_owned()), clock.now())
            .await
            .expect("a redirect");
        assert_eq!(
            url.as_str().split('?').next(),
            sign_in_url.split('?').next(),
            "{url}"
        );
        let pairs: Vec<(String, String)> = url.query_pairs().into_owned().collect();
        let (request_pairs, rest): (Vec<_>, Vec<_>) =
            pairs.into_iter().partition(|(key, _)| key == "SAMLRequest");
        assert_eq!(
            rest.iter()
                .map(|(key, value)| (key.as_str(), value.as_str()))
                .collect::<Vec<_>>(),
            own_query,
            "only the URL's own query beside the request: no RelayState, SigAlg or Signature"
        );
        let [(_, request)] = request_pairs.as_slice() else {
            panic!("one SAMLRequest: {url}");
        };
        let deflated = base64::engine::general_purpose::STANDARD
            .decode(request)
            .expect("base64");
        let mut xml = String::new();
        flate2::read::DeflateDecoder::new(deflated.as_slice())
            .read_to_string(&mut xml)
            .expect("raw DEFLATE");
        assert_eq!(
            xml,
            format!(
                "<samlp:AuthnRequest xmlns:samlp=\"urn:oasis:names:tc:SAML:2.0:protocol\" \
                 xmlns:saml=\"urn:oasis:names:tc:SAML:2.0:assertion\" \
                 ID=\"_{SIGN_IN}\" Version=\"2.0\" IssueInstant=\"2026-11-25T10:15:42Z\" \
                 Destination=\"{destination}\" \
                 ProtocolBinding=\"urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST\" \
                 AssertionConsumerServiceURL=\"https://coral.example.test/auth/saml/acs\">\
                 <saml:Issuer>https://coral.example.test/auth/saml/metadata</saml:Issuer>\
                 </samlp:AuthnRequest>"
            )
        );
    }
}

/// While [`crate::SAML_SIGN_IN`] is not enabled (whether the Edition is
/// Community, or Enterprise with only other features enabled), each sign-in
/// ends before the browser leaves Coral with `saml_needs_enterprise`, each
/// response is refused with it before Coral reads it, and the mode serves no
/// static asset. The mode asks at each use, so enabling `saml-sign-in` makes it
/// work, and removing it stops it again.
#[tokio::test]
async fn refuses_each_sign_in_while_saml_sign_in_is_not_enabled() {
    use coral_edition::CloudEdition;

    let clock = ManualClock::starting_at(instant());
    let source = Arc::new(SwitchedEdition::default());
    let check = EditionCheck::new(source.clone());
    let mode = build(
        &settings_toml(&[certificate_ending(2030, 1, 1)], ""),
        check.clone(),
    )
    .expect("the mode starts while SAML Sign-in is not enabled");
    let sign_in = SignInValue::new(SIGN_IN.to_owned());
    let good = form(response());
    let malformed = form("not XML");
    for (case, apply, refused) in [
        (
            "community",
            Box::new(|s: &SwitchedEdition, _c: &EditionCheck| s.set(Edition::Community))
                as Box<dyn Fn(&SwitchedEdition, &EditionCheck)>,
            true,
        ),
        (
            "enterprise without saml-sign-in",
            Box::new(|_s, c| {
                c.set_cloud_edition(CloudEdition::new(
                    Edition::Enterprise,
                    ["external-secret-stores"],
                ));
            }),
            true,
        ),
        (
            "enterprise with saml-sign-in",
            Box::new(|_s, c| {
                c.set_cloud_edition(CloudEdition::new(
                    Edition::Enterprise,
                    [crate::SAML_SIGN_IN.id()],
                ));
            }),
            false,
        ),
        (
            "enterprise after saml-sign-in removed",
            Box::new(|_s, c| {
                c.set_cloud_edition(CloudEdition::new(
                    Edition::Enterprise,
                    ["external-secret-stores"],
                ));
            }),
            true,
        ),
        (
            "licensed enterprise",
            Box::new(|s, _c| s.set(Edition::Enterprise)),
            false,
        ),
        (
            "community again",
            Box::new(|s, _c| s.set(Edition::Community)),
            true,
        ),
    ] {
        apply(&source, &check);
        assert_eq!(mode.serves_static_assets(), !refused, "{case}");
        let begun = mode.begin(&sign_in, clock.now()).await;
        let named = mode.names(&request(&malformed), clock.now());
        let Err(checked) = mode
            .check(&request(&good), &sign_in, &SignInClient::Web, &clock)
            .await
        else {
            panic!("{case}: the mode proves a person");
        };
        let Named::Refused(named) = named else {
            panic!("{case}: the mode names no sign-in: {named:?}");
        };
        match begun {
            Err(refusal) => {
                assert!(refused, "{case}");
                assert_refused(&refusal, "saml_needs_enterprise", case);
                assert_refused(&named, "saml_needs_enterprise", case);
                assert_refused(&checked, "saml_needs_enterprise", case);
            }
            Ok(url) => {
                assert!(!refused, "{case}: {url}");
                assert_refused(&named, "saml_malformed", case);
                assert_refused(&checked, "saml_signature", case);
            }
        }
    }
}

/// The enveloped signature of the element whose `ID` is `$id`, of the one
/// form that Coral accepts, written as Okta writes it. Its values are
/// [`DIGEST_VALUE`] and [`SIGNATURE_VALUE`], which [`signed`] computes in
/// their place.
macro_rules! signature {
    ($id:literal) => {
        concat!(
            r##"<ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#">
    <ds:SignedInfo>
      <ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/>
      <ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#rsa-sha256"/>
      <ds:Reference URI="#"##,
            $id,
            r#"">
        <ds:Transforms>
          <ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"/>
          <ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"><ec:InclusiveNamespaces xmlns:ec="http://www.w3.org/2001/10/xml-exc-c14n#" PrefixList="xs"/></ds:Transform>
        </ds:Transforms>
        <ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"/>
        <ds:DigestValue>AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=</ds:DigestValue>
      </ds:Reference>
    </ds:SignedInfo>
    <ds:SignatureValue>c2lnbmF0dXJl</ds:SignatureValue>
    <ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIIC</ds:X509Certificate></ds:X509Data></ds:KeyInfo>
  </ds:Signature>"#
        )
    };
}

/// The `DigestValue` of [`signature!`]: 32 bytes, as SHA-256 writes.
const DIGEST_VALUE: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";

/// The `SignatureValue` of [`signature!`].
pub(crate) const SIGNATURE_VALUE: &str = "c2lnbmF0dXJl";

/// The signature of the `Response` of [`response`].
const RESPONSE_SIGNATURE: &str = signature!("_response");

/// The signature of the `Assertion` of [`response`].
const ASSERTION_SIGNATURE: &str = signature!("_assertion");

/// The `Assertion` of [`response`], with the elements that Okta sends. It
/// declares `xs`, as Okta's does, and uses it only in a value: only the
/// prefix list of each signature writes it into the canonical form.
///
/// It is valid at [`instant`], 2026-11-25T10:15:42.5Z: the conditions from
/// 10:10:42.25 to 10:25:42, the confirmation until 10:20:42.
const ASSERTION_XML: &str = concat!(
    r#"<saml:Assertion ID="_assertion" Version="2.0" IssueInstant="2026-11-25T10:15:42Z"
    xmlns:xs="http://www.w3.org/2001/XMLSchema">
    <saml:Issuer Format="urn:oasis:names:tc:SAML:2.0:nameid-format:entity">http://idp.example.test/exk1</saml:Issuer>
    "#,
    signature!("_assertion"),
    r#"
    <saml:Subject>
      <saml:NameID Format="urn:oasis:names:tc:SAML:1.1:nameid-format:unspecified">00u1abcd</saml:NameID>
      <saml:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer">
        <saml:SubjectConfirmationData InResponseTo="_"#,
    sign_in!(),
    r#"" NotOnOrAfter="2026-11-25T10:20:42Z" Recipient="https://coral.example.test/auth/saml/acs"/>
      </saml:SubjectConfirmation>
    </saml:Subject>
    <saml:Conditions NotBefore="2026-11-25T10:10:42.250Z" NotOnOrAfter="2026-11-25T10:25:42Z">
      <saml:AudienceRestriction>
        <saml:Audience>https://coral.example.test/auth/saml/metadata</saml:Audience>
      </saml:AudienceRestriction>
    </saml:Conditions>
    <saml:AuthnStatement AuthnInstant="2026-11-25T10:15:40Z" SessionNotOnOrAfter="2026-11-25T10:15:41Z">
      <saml:AuthnContext>
        <saml:AuthnContextClassRef>urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport</saml:AuthnContextClassRef>
      </saml:AuthnContext>
    </saml:AuthnStatement>
    <saml:AttributeStatement xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
      <saml:Attribute Name="email" NameFormat="urn:oasis:names:tc:SAML:2.0:attrname-format:unspecified">
        <saml:AttributeValue xsi:type="xs:string">ada@example.test</saml:AttributeValue>
      </saml:Attribute>
      <saml:Attribute Name="name" NameFormat="urn:oasis:names:tc:SAML:2.0:attrname-format:unspecified">
        <saml:AttributeValue xsi:type="xs:string">Ada Lovelace</saml:AttributeValue>
      </saml:Attribute>
    </saml:AttributeStatement>
  </saml:Assertion>"#
);

/// The person that [`ASSERTION_XML`] proves.
const ADA: Person = Person {
    name_id: "00u1abcd",
    name: Some("Ada Lovelace"),
    email: Some("ada@example.test"),
};

/// The `SubjectConfirmationData` of [`ASSERTION_XML`] up to its
/// `InResponseTo`'s value, `_` then [`SIGN_IN`].
const CONFIRMATION_DATA: &str = r#"<saml:SubjectConfirmationData InResponseTo="_"#;

/// The confirmation's `Recipient` in [`ASSERTION_XML`].
const RECIPIENT_ATTRIBUTE: &str = r#"Recipient="https://coral.example.test/auth/saml/acs""#;

/// The bounds of the validity of [`ASSERTION_XML`]: the conditions' two,
/// then the confirmation's `NotOnOrAfter`.
const CONDITIONS_NOT_BEFORE: &str = "NotBefore=\"2026-11-25T10:10:42.250Z\"";
const CONDITIONS_NOT_ON_OR_AFTER: &str = "NotOnOrAfter=\"2026-11-25T10:25:42Z\"";
const CONFIRMATION_NOT_ON_OR_AFTER: &str = "NotOnOrAfter=\"2026-11-25T10:20:42Z\"";

/// The `Audience` of [`ASSERTION_XML`].
const AUDIENCE_ELEMENT: &str =
    "<saml:Audience>https://coral.example.test/auth/saml/metadata</saml:Audience>";

/// The `NameID` of [`ASSERTION_XML`], up to its value.
const NAME_ID_OPEN: &str =
    r#"<saml:NameID Format="urn:oasis:names:tc:SAML:1.1:nameid-format:unspecified">"#;

/// The `Issuer` of the `Assertion` of [`response`].
const ASSERTION_ISSUER: &str = r#"<saml:Issuer Format="urn:oasis:names:tc:SAML:2.0:nameid-format:entity">http://idp.example.test/exk1</saml:Issuer>"#;

/// The `Issuer` of the `Response` of [`response`]: the one with no
/// `Format`.
const RESPONSE_ISSUER: &str = "<saml:Issuer>http://idp.example.test/exk1</saml:Issuer>";

/// The person that a response proves, as a row of a table expects it.
#[derive(Clone, Copy, Debug)]
struct Person {
    name_id: &'static str,
    name: Option<&'static str>,
    email: Option<&'static str>,
}

/// The `Status` of [`response`].
const STATUS_XML: &str = r#"<samlp:Status>
    <samlp:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/>
  </samlp:Status>"#;

/// An `EncryptedAssertion`, whose content Coral never reads.
const ENCRYPTED_XML: &str = r#"<saml:EncryptedAssertion>
    <xenc:EncryptedData xmlns:xenc="http://www.w3.org/2001/04/xmlenc#"/>
  </saml:EncryptedAssertion>"#;

/// A response of the right shape to the sign-in [`SIGN_IN`], written by hand.
/// Its `Response` and its `Assertion` each hold a signature of the form that
/// Okta writes. Their values are placeholders, which [`signed`] computes.
fn response() -> String {
    format!(
        r#"<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol"
    xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion"
    ID="_response" Version="2.0" IssueInstant="2026-11-25T10:15:42Z"
    Destination="https://coral.example.test/auth/saml/acs" InResponseTo="_{SIGN_IN}">
  <saml:Issuer>http://idp.example.test/exk1</saml:Issuer>
  {RESPONSE_SIGNATURE}
  {STATUS_XML}
  {ASSERTION_XML}
</samlp:Response>"#
    )
}

/// The form that posts `value` as its one `SAMLResponse`.
fn field(value: &str) -> String {
    url::form_urlencoded::Serializer::new(String::new())
        .append_pair("SAMLResponse", value)
        .finish()
}

/// The form that posts `xml` as its `SAMLResponse`, in base64.
fn form(xml: impl AsRef<[u8]>) -> String {
    field(&base64::engine::general_purpose::STANDARD.encode(xml))
}

/// `text` with every occurrence of each `from` replaced by its `to`, one
/// pair after the other.
pub(crate) fn changed(text: &str, edits: &[(&str, &str)]) -> String {
    replaced(text, edits, usize::MAX)
}

/// `text` with the first occurrence of each `from` replaced by its `to`,
/// one pair after the other.
pub(crate) fn changed_once(text: &str, edits: &[(&str, &str)]) -> String {
    replaced(text, edits, 1)
}

/// `text` with the first `count` occurrences of each `from`, which it must
/// hold, replaced by its `to`, one pair after the other.
fn replaced(text: &str, edits: &[(&str, &str)], count: usize) -> String {
    let mut text = text.to_owned();
    for (from, to) in edits {
        assert!(text.contains(from), "{from}");
        text = text.replacen(from, to, count);
    }
    text
}

/// The namespace of XML Signature.
const DSIG: &str = "http://www.w3.org/2000/09/xmldsig#";

/// `xml` with each of its two signatures completed, the `Assertion`'s
/// first since the `Response`'s covers it: its digest computed, then its
/// value signed over its `SignedInfo` by its key in `keys`, the
/// `Assertion`'s then the `Response`'s, by the method that the signature
/// names. A key of `None` leaves the value as it is, and an element with
/// no signature is skipped.
pub(crate) fn signed(xml: &str, keys: [Option<&TestKey>; 2]) -> String {
    let mut xml = xml.to_owned();
    for (id, key) in ["_assertion", "_response"].into_iter().zip(keys) {
        for part in ["DigestValue", "SignatureValue"] {
            let (range, text) = {
                let document =
                    roxmltree::Document::parse_with_options(&xml, parsing_options()).expect("XML");
                let covers = document
                    .descendants()
                    .find(|node| response::id(*node) == Some(id))
                    .expect("the signed element");
                let Some(signature) = covers
                    .children()
                    .find(|node| node.has_tag_name((DSIG, "Signature")))
                else {
                    break;
                };
                let text = if part == "DigestValue" {
                    // The prefix list of `signature!`'s canonicalization
                    // transform.
                    let prefixes = InclusivePrefixes::parse("xs").expect("a prefix list");
                    let form =
                        canonical_form(covers, Some(signature), &prefixes).expect("its form");
                    aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, form.as_bytes())
                        .as_ref()
                        .to_vec()
                } else {
                    let Some(key) = key else {
                        break;
                    };
                    let method =
                        response::attribute(dsig_part(signature, "SignatureMethod"), "Algorithm")
                            .and_then(Method::named)
                            .expect("a method that Coral accepts");
                    // The prefix list of `SignedInfo`'s canonicalization
                    // method, if it has one.
                    let prefixes = dsig_part(signature, "CanonicalizationMethod")
                        .first_element_child()
                        .and_then(|list| response::attribute(list, "PrefixList"))
                        .map_or_else(InclusivePrefixes::default, |list| {
                            InclusivePrefixes::parse(list).expect("a prefix list")
                        });
                    let form = canonical_form(dsig_part(signature, "SignedInfo"), None, &prefixes)
                        .expect("the form of `SignedInfo`");
                    key.sign(method, form.as_bytes())
                };
                let value = dsig_part(signature, part)
                    .first_child()
                    .expect("the part's text");
                (
                    value.range(),
                    base64::engine::general_purpose::STANDARD.encode(text),
                )
            };
            xml.replace_range(range, &text);
        }
    }
    xml
}

/// The XML Signature element `name` in `signature`.
fn dsig_part<'a, 'input>(
    signature: roxmltree::Node<'a, 'input>,
    name: &str,
) -> roxmltree::Node<'a, 'input> {
    signature
        .descendants()
        .find(|node| node.has_tag_name((DSIG, name)))
        .expect("a part of the signature")
}

/// [`response`] with each digest computed and each value signed by
/// [`RSA_2048`] with RSA-SHA256, as Okta signs.
pub(crate) fn signed_response() -> String {
    signed(&response(), [Some(&RSA_2048), Some(&RSA_2048)])
}

/// [`response`] signed by `key` with the signature method `method`.
pub(crate) fn signed_by(key: &TestKey, method: &str) -> String {
    let xml = changed(&response(), &[(RSA_SHA256, method)]);
    signed(&xml, [Some(key), Some(key)])
}

/// [`response`] with the signature of the `Assertion` signed by `assertion`
/// and that of the `Response` by `response`, each with RSA-SHA256. A key of
/// `None` removes that signature.
pub(crate) fn signed_each(assertion: Option<&TestKey>, response: Option<&TestKey>) -> String {
    signed_each_edited(assertion, response, &[])
}

/// [`signed_each`] with each `(from, to)` replaced in turn before the
/// signatures are computed.
fn signed_each_edited(
    assertion: Option<&TestKey>,
    response: Option<&TestKey>,
    edits: &[(&str, &str)],
) -> String {
    let mut xml = changed(&self::response(), edits);
    for (key, signature) in [
        (assertion, ASSERTION_SIGNATURE),
        (response, RESPONSE_SIGNATURE),
    ] {
        if key.is_none() {
            xml = changed(&xml, &[(signature, "")]);
        }
    }
    signed(&xml, [assertion, response])
}

/// A certificate of [`RSA_2048`] from 2026-01-01T23:59:59Z through
/// 2030-01-01T23:59:59Z, and those two instants.
pub(crate) fn dated_certificate() -> (String, UnixNanos, UnixNanos) {
    let last_second = Duration::from_secs(24 * 60 * 60 - 1);
    (
        RSA_2048.certificate((2026, 1, 1), (2030, 1, 1), last_second),
        day_start(2026, 1, 1).saturating_add(last_second),
        day_start(2030, 1, 1).saturating_add(last_second),
    )
}

/// [`response`] with each digest computed and each value left a
/// placeholder.
pub(crate) fn digested_response() -> String {
    signed(&response(), [None, None])
}

/// The form of [`response`] with each `(from, to)` replaced in turn.
fn edited(edits: &[(&str, &str)]) -> String {
    form(changed(&response(), edits))
}

/// The form of [`response`] with each `(from, to)` replaced in turn, then
/// both signed as [`signed_response`] is.
fn signed_edited(edits: &[(&str, &str)]) -> String {
    form(signed_each_edited(Some(&RSA_2048), Some(&RSA_2048), edits))
}

/// [`signed_edited`] with only the `Assertion` signed.
fn assertion_signed(edits: &[(&str, &str)]) -> String {
    form(signed_each_edited(Some(&RSA_2048), None, edits))
}

/// [`signed_edited`] with only the `Response` signed.
fn response_only_signed(edits: &[(&str, &str)]) -> String {
    form(signed_each_edited(None, Some(&RSA_2048), edits))
}

/// The algorithm of the digest of [`signature!`], SHA-256.
const SHA256: &str = "http://www.w3.org/2001/04/xmlenc#sha256";

/// The signature method of [`signature!`], RSA-SHA256.
const RSA_SHA256: &str = "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256";

/// RSA-SHA1, a signature method that Coral does not accept.
const RSA_SHA1: &str = "http://www.w3.org/2000/09/xmldsig#rsa-sha1";

/// SHA-1, a digest that Coral does not accept.
const SHA1: &str = "http://www.w3.org/2000/09/xmldsig#sha1";

/// Exclusive XML Canonicalization 1.0, without comments.
pub(crate) const EXCLUSIVE: &str = "http://www.w3.org/2001/10/xml-exc-c14n#";

/// The enveloped signature transform of [`signature!`].
const ENVELOPED_TRANSFORM: &str =
    r#"<ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"/>"#;

/// The prefix list of the canonicalization transform of [`signature!`].
pub(crate) const PREFIX_LIST: &str = r#"<ec:InclusiveNamespaces xmlns:ec="http://www.w3.org/2001/10/xml-exc-c14n#" PrefixList="xs"/>"#;

/// The form of [`response`] whose `Assertion` signature names a SHA-1
/// digest, with each `(from, to)` then replaced in turn. Coral reads the
/// whole form of each signature in document order before it names its
/// digest, and the `Assertion`'s comes last. So a response of this form
/// that gets `saml_signature` was refused for a fault of its own, and one
/// of no other fault gets `saml_signature_algorithm`.
fn with_sha1_assertion(edits: &[(&str, &str)]) -> String {
    let sha1 = changed(ASSERTION_SIGNATURE, &[(SHA256, SHA1)]);
    edited(&[&[(ASSERTION_SIGNATURE, sha1.as_str())], edits].concat())
}

/// [`with_sha1_assertion`], with each `(from, to)` replaced in turn in the
/// signature of the `Response` alone.
fn response_signed(edits: &[(&str, &str)]) -> String {
    with_sha1_assertion(&[(RESPONSE_SIGNATURE, &changed(RESPONSE_SIGNATURE, edits))])
}

/// A POST of `body` at the URL that receives the response.
fn request(body: &str) -> ModeRequest<'_> {
    ModeRequest {
        segment: "acs",
        method: RequestMethod::Post,
        query: "",
        body: body.as_bytes(),
    }
}

/// A row of a fault of a response's signature: its name, the edits of the
/// `Response`'s signature (see `response_signed`), and where it ends.
type SignatureCase<'a> = (&'a str, &'a [(&'a str, &'a str)], Outcome);

/// Where a response's check ends.
#[derive(Clone, Copy, Debug)]
enum Outcome {
    /// `names` refuses it with the code, and core answers 400.
    Refused(&'static str),
    /// `names` finds that it answers no request, and core begins an
    /// ordinary sign-in.
    NotRequested,
    /// `names` names [`SIGN_IN`], and `check` refuses it with the code.
    Checked(&'static str),
    /// `names` names [`SIGN_IN`], and `check` proves the person.
    Proven(Person),
}

/// The codes of the mode's refusals that a row of [`checks_each_fault`]
/// cannot show.
const SHOWN_ELSEWHERE: [&str; 2] = [
    // `refuses_each_sign_in_while_community` shows it.
    "saml_needs_enterprise",
    // `reads_the_clock_once` shows it.
    "saml_certificate_expired",
];

/// Each fault of a response refuses it with its exact code, and a response
/// with no fault proves its person. Checks 1 to 3 answer before any client
/// is known, checks 4 to 12 to the client. Check 6 reads where each
/// signature is, its form and its algorithms, then its key, its
/// certificate's dates and its digest; checks 7 to 12 read the assertion
/// that every signature covers. Every code of `lib.rs` has a row here, but
/// those of [`SHOWN_ELSEWHERE`].
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one row for each fault")]
async fn checks_each_fault() {
    use Outcome::{Checked, NotRequested, Proven, Refused};
    const MALFORMED: &str = "saml_malformed";
    const NO_SIGN_IN: &str = "saml_no_sign_in";
    const NOT_REQUESTED: &str = "saml_not_requested";
    const STATUS: &str = "saml_status";
    const ENCRYPTED: &str = "saml_encrypted";
    const SIGNATURE: &str = "saml_signature";
    const ALGORITHM: &str = "saml_signature_algorithm";
    const ISSUER: &str = "saml_issuer";
    const RECIPIENT: &str = "saml_recipient";
    const REQUEST_ID: &str = "saml_request_id";
    const VALIDITY: &str = "saml_validity";
    const AUDIENCE: &str = "saml_audience";
    const NAME_ID: &str = "saml_name_id";
    // A row of a signature (see `with_sha1_assertion`): `FORM_REFUSED` for
    // a fault of its own, `FORM_ACCEPTED` for a form that Coral accepts.
    const FORM_REFUSED: Outcome = Checked(SIGNATURE);
    const FORM_ACCEPTED: Outcome = Checked(ALGORITHM);

    let clock = ManualClock::starting_at(instant());
    let exclusive_transform =
        format!("<ds:Transform Algorithm=\"{EXCLUSIVE}\">{PREFIX_LIST}</ds:Transform>");
    let canonicalization = format!("<ds:CanonicalizationMethod Algorithm=\"{EXCLUSIVE}\"/>");
    let signature_value = format!("<ds:SignatureValue>{SIGNATURE_VALUE}</ds:SignatureValue>");
    let (digest_start, digest_end) = DIGEST_VALUE.split_at(20);
    let exclusive_open = format!("Algorithm=\"{EXCLUSIVE}\">");
    let sha512_value = format!("{}==", "A".repeat(86));
    let key = "<ds:KeyInfo><ds:X509Data><ds:X509Certificate>MIIC</ds:X509Certificate>\
               </ds:X509Data></ds:KeyInfo>";
    let mode = build(
        &settings_toml(&[RSA_2048.good_certificate()], ""),
        enterprise(),
    )
    .expect("the mode");
    let sign_in = SignInValue::new(SIGN_IN.to_owned());
    let good = form(signed_response());
    let assertion_sha1_method = changed(ASSERTION_SIGNATURE, &[(RSA_SHA256, RSA_SHA1)]);
    let wrapped = base64::engine::general_purpose::STANDARD
        .encode(response())
        .as_bytes()
        .chunks(76)
        .map(|line| std::str::from_utf8(line).expect("base64"))
        .collect::<Vec<_>>()
        .join("\r\n");
    let second = ASSERTION_XML.replace("_assertion", "_second");
    let in_advice = format!(
        "<saml:Advice>{}</saml:Advice><saml:Subject>",
        ASSERTION_XML.replace("_assertion", "_advice")
    );
    // The `Response`'s `InResponseTo`, which ends its start tag: the
    // confirmation's is followed by a space.
    let in_response_to = format!("InResponseTo=\"_{SIGN_IN}\">");
    // The form of [`response`] whose `InResponseTo` is `value`.
    let answering =
        |value: &str| edited(&[(&in_response_to, &format!("InResponseTo=\"{value}\">"))]);
    // The element of [`ASSERTION_XML`] from `start` through `end`.
    let part = |start: &str, end: &str| {
        let (_, from) = ASSERTION_XML.split_once(start).expect("its start");
        let (inside, _) = from.split_once(end).expect("its end");
        format!("{start}{inside}{end}")
    };
    let subject = part("<saml:Subject>", "</saml:Subject>");
    let name_id = part("<saml:NameID", "</saml:NameID>");
    let confirmation = part("<saml:SubjectConfirmation ", "</saml:SubjectConfirmation>");
    let confirmation_data = part("<saml:SubjectConfirmationData", "/>");
    let conditions = part("<saml:Conditions", "</saml:Conditions>");
    let audience_restriction = part("<saml:AudienceRestriction>", "</saml:AudienceRestriction>");
    let authn_statement = part("<saml:AuthnStatement", "</saml:AuthnStatement>");
    let attribute_statement = part("<saml:AttributeStatement", "</saml:AttributeStatement>");
    let max_name = format!("{}N", "é".repeat(127));
    let max_email = format!("{}@example.test", "e".repeat(320 - "@example.test".len()));
    // The confirmation's `InResponseTo`, and the bound after it.
    let confirmation_request =
        format!("InResponseTo=\"_{SIGN_IN}\" {CONFIRMATION_NOT_ON_OR_AFTER}");
    let destination = format!("Destination=\"{ACS_URL}\" ");
    let long_name_id = "n".repeat(1024);
    // The form of [`response`] whose root declares more namespaces, so
    // that the response writes `xmlns` `count` times, and whose root also
    // holds the attributes `extra`.
    let declaring = |count: usize, extra: &str| {
        let declarations = (response().matches("xmlns").count()..count)
            .map(|index| format!("xmlns:n{index}=\"urn:example:{index}\" "))
            .collect::<Vec<_>>()
            .concat();
        edited(&[(
            "ID=\"_response\"",
            &format!("{declarations}{extra}ID=\"_response\""),
        )])
    };
    let cases = [
        // Check 1: the form and its one field, from base64.
        ("no field", String::new(), Refused(MALFORMED)),
        ("two fields", format!("{good}&{good}"), Refused(MALFORMED)),
        ("not base64", field("not*base64"), Refused(MALFORMED)),
        ("not UTF-8", form([0xff, 0xfe, 0xfd]), Refused(MALFORMED)),
        (
            "in lines, beside RelayState",
            format!("RelayState=&{}", field(&wrapped)),
            Checked(SIGNATURE),
        ),
        // Check 2: the XML, with no DTD, and its root.
        ("an empty document", field(""), Refused(MALFORMED)),
        ("not XML", form("not XML"), Refused(MALFORMED)),
        (
            "cut short",
            form(response().trim_end_matches("</samlp:Response>")),
            Refused(MALFORMED),
        ),
        (
            "a DTD",
            form(format!("<!DOCTYPE samlp:Response []>{}", response())),
            Refused(MALFORMED),
        ),
        (
            "another root",
            edited(&[("samlp:Response", "samlp:AuthnRequest")]),
            Refused(MALFORMED),
        ),
        (
            "another namespace",
            edited(&[(
                "urn:oasis:names:tc:SAML:2.0:protocol",
                "urn:oasis:names:tc:SAML:1.0:protocol",
            )]),
            Refused(MALFORMED),
        ),
        (
            "no version",
            edited(&[("ID=\"_response\" Version=\"2.0\"", "ID=\"_response\"")]),
            Refused(MALFORMED),
        ),
        (
            "a version in another namespace before the response's own",
            edited(&[(
                "ID=\"_response\" Version=\"2.0\"",
                "ID=\"_response\" xmlns:x=\"urn:example:x\" x:Version=\"1.1\" Version=\"2.0\"",
            )]),
            Checked(SIGNATURE),
        ),
        (
            "a version only in another namespace",
            edited(&[(
                "ID=\"_response\" Version=\"2.0\"",
                "ID=\"_response\" xmlns:x=\"urn:example:x\" x:Version=\"2.0\"",
            )]),
            Refused(MALFORMED),
        ),
        (
            "version 1.1",
            edited(&[(
                "ID=\"_response\" Version=\"2.0\"",
                "ID=\"_response\" Version=\"1.1\"",
            )]),
            Refused(MALFORMED),
        ),
        (
            "an ID twice, behind an `ID` in another namespace",
            edited(&[(
                "ID=\"_response\"",
                "xmlns:x=\"urn:example:x\" x:ID=\"_other\" ID=\"_assertion\"",
            )]),
            Refused(MALFORMED),
        ),
        (
            "an ID twice",
            edited(&[("ID=\"_assertion\"", "ID=\"_response\"")]),
            Refused(MALFORMED),
        ),
        ("`xmlns` 256 times", declaring(256, ""), Checked(SIGNATURE)),
        ("`xmlns` 257 times", declaring(257, ""), Refused(MALFORMED)),
        (
            "`xmlns` 257 times, once in a value",
            declaring(256, "Consent=\"xmlns\" "),
            Refused(MALFORMED),
        ),
        (
            "an attribute named `xmlns` with a prefix",
            edited(&[(
                "ID=\"_response\"",
                "xmlns:p=\"urn:p\" p:xmlns=\"urn:2\" ID=\"_response\"",
            )]),
            Refused(MALFORMED),
        ),
        (
            "an attribute named `xmlns` with a prefix, spaced before `=`",
            edited(&[(
                "ID=\"_response\"",
                "xmlns:p=\"urn:p\" p:xmlns\n  =\"urn:2\" ID=\"_response\"",
            )]),
            Refused(MALFORMED),
        ),
        (
            "`:xmlns=` inside a value",
            edited(&[("ID=\"_response\"", "Consent=\"a:xmlns=b\" ID=\"_response\"")]),
            Refused(MALFORMED),
        ),
        (
            "the default namespace declared below, and ended",
            edited(&[(
                "<saml:Subject>",
                "<saml:Subject xmlns=\"urn:example:a\"><Note xmlns=\"\"/>",
            )]),
            Checked(SIGNATURE),
        ),
        (
            "the default namespace declared twice on one element",
            edited(&[(
                "<saml:Assertion ID=",
                "<saml:Assertion xmlns=\"urn:1\" xmlns=\"urn:2\" ID=",
            )]),
            Refused(MALFORMED),
        ),
        // Check 3: the request it answers.
        (
            "no request",
            edited(&[(&in_response_to, ">")]),
            NotRequested,
        ),
        ("an empty request", answering(""), Refused(NO_SIGN_IN)),
        (
            "a request in another namespace before the response's own",
            edited(&[(
                &in_response_to,
                &format!("xmlns:x=\"urn:example:x\" x:InResponseTo=\"_other\" {in_response_to}"),
            )]),
            Checked(SIGNATURE),
        ),
        (
            "a request only in another namespace",
            edited(&[(
                &in_response_to,
                &format!("xmlns:x=\"urn:example:x\" x:{in_response_to}"),
            )]),
            NotRequested,
        ),
        (
            "a request with no `_`",
            answering(SIGN_IN),
            Refused(NO_SIGN_IN),
        ),
        (
            "a request of `_` alone",
            answering("_"),
            Refused(NO_SIGN_IN),
        ),
        // Check 4: the status.
        (
            "a failed status",
            edited(&[("status:Success", "status:Requester")]),
            Checked(STATUS),
        ),
        ("no status", edited(&[(STATUS_XML, "")]), Checked(STATUS)),
        (
            "a status code value in another namespace before its own",
            edited(&[(
                "<samlp:StatusCode Value=",
                "<samlp:StatusCode xmlns:x=\"urn:example:x\" \
                 x:Value=\"urn:oasis:names:tc:SAML:2.0:status:Requester\" Value=",
            )]),
            Checked(SIGNATURE),
        ),
        (
            "a status code value only in another namespace",
            edited(&[(
                "<samlp:StatusCode Value=",
                "<samlp:StatusCode xmlns:x=\"urn:example:x\" x:Value=",
            )]),
            Checked(STATUS),
        ),
        (
            "two statuses",
            edited(&[(STATUS_XML, &format!("{STATUS_XML}{STATUS_XML}"))]),
            Checked(STATUS),
        ),
        (
            "a second status code",
            edited(&[(
                "status:Success\"/>",
                "status:Success\"/>\
                 <samlp:StatusCode Value=\"urn:oasis:names:tc:SAML:2.0:status:Requester\"/>",
            )]),
            Checked(STATUS),
        ),
        (
            "a failed status and no assertion",
            edited(&[("status:Success", "status:Requester"), (ASSERTION_XML, "")]),
            Checked(STATUS),
        ),
        // Check 5: exactly one assertion, as the response's child.
        (
            "no assertion",
            edited(&[(ASSERTION_XML, "")]),
            Checked(MALFORMED),
        ),
        (
            "two assertions",
            edited(&[(ASSERTION_XML, &format!("{ASSERTION_XML}{second}"))]),
            Checked(MALFORMED),
        ),
        (
            "an assertion deeper",
            edited(&[(
                ASSERTION_XML,
                &format!("<samlp:Extensions>{ASSERTION_XML}</samlp:Extensions>"),
            )]),
            Checked(MALFORMED),
        ),
        (
            "an assertion inside the assertion",
            edited(&[("<saml:Subject>", &in_advice)]),
            Checked(MALFORMED),
        ),
        (
            "an assertion in another namespace",
            edited(&[(ASSERTION_XML, &saml_1_element("Assertion", "_assertion"))]),
            Checked(MALFORMED),
        ),
        (
            "a second assertion in another namespace",
            edited(&[(
                ASSERTION_XML,
                &format!("{ASSERTION_XML}{}", saml_1_element("Assertion", "_second")),
            )]),
            Checked(MALFORMED),
        ),
        (
            "an encrypted assertion in another namespace",
            edited(&[(
                ASSERTION_XML,
                &format!(
                    "{ASSERTION_XML}{}",
                    saml_1_element("EncryptedAssertion", "_encrypted")
                ),
            )]),
            Checked(ENCRYPTED),
        ),
        (
            "an encrypted assertion",
            edited(&[(ASSERTION_XML, ENCRYPTED_XML)]),
            Checked(ENCRYPTED),
        ),
        (
            "an encrypted assertion beside one",
            edited(&[(ASSERTION_XML, &format!("{ASSERTION_XML}{ENCRYPTED_XML}"))]),
            Checked(ENCRYPTED),
        ),
        (
            "an encrypted assertion inside the assertion",
            edited(&[(
                "<saml:Subject>",
                &format!("<saml:Advice>{ENCRYPTED_XML}</saml:Advice><saml:Subject>"),
            )]),
            Checked(ENCRYPTED),
        ),
        // Check 6, where: a signature only as a child of the `Response` or
        // of the `Assertion`, one at most for each, one at least in all.
        (
            "both signed, as Okta places them",
            with_sha1_assertion(&[]),
            FORM_ACCEPTED,
        ),
        (
            "the response alone signed",
            edited(&[(ASSERTION_SIGNATURE, ""), (SHA256, SHA1)]),
            FORM_ACCEPTED,
        ),
        (
            "the assertion alone signed",
            with_sha1_assertion(&[(RESPONSE_SIGNATURE, "")]),
            FORM_ACCEPTED,
        ),
        (
            "no signature",
            edited(&[(RESPONSE_SIGNATURE, ""), (ASSERTION_SIGNATURE, "")]),
            FORM_REFUSED,
        ),
        (
            "a second signature on the response",
            with_sha1_assertion(&[(RESPONSE_SIGNATURE, &RESPONSE_SIGNATURE.repeat(2))]),
            FORM_REFUSED,
        ),
        (
            "a signature in the response's extensions",
            with_sha1_assertion(&[(
                STATUS_XML,
                &format!("<samlp:Extensions>{RESPONSE_SIGNATURE}</samlp:Extensions>{STATUS_XML}"),
            )]),
            FORM_REFUSED,
        ),
        (
            "a signature inside the subject",
            with_sha1_assertion(&[(
                "<saml:Subject>",
                &format!("<saml:Subject>{RESPONSE_SIGNATURE}"),
            )]),
            FORM_REFUSED,
        ),
        (
            "the assertion's reference names the response",
            with_sha1_assertion(&[("URI=\"#_assertion\"", "URI=\"#_response\"")]),
            FORM_REFUSED,
        ),
        (
            "an empty ID, and a reference of `#`",
            with_sha1_assertion(&[
                ("ID=\"_response\"", "ID=\"\""),
                ("URI=\"#_response\"", "URI=\"#\""),
            ]),
            FORM_REFUSED,
        ),
        (
            "a response with no ID",
            with_sha1_assertion(&[("ID=\"_response\" ", "")]),
            FORM_REFUSED,
        ),
        (
            "an `ID` only in another namespace",
            with_sha1_assertion(&[(
                "ID=\"_response\"",
                "xmlns:x=\"urn:example:x\" x:ID=\"_response\"",
            )]),
            FORM_REFUSED,
        ),
        (
            "an `ID` in another namespace before the response's own",
            with_sha1_assertion(&[(
                "ID=\"_response\"",
                "xmlns:x=\"urn:example:x\" x:ID=\"_other\" ID=\"_response\"",
            )]),
            FORM_ACCEPTED,
        ),
        // Each signature's digest is SHA-256, SHA-384 or SHA-512.
        (
            "a SHA-1 digest",
            edited(&[(SHA256, SHA1)]),
            Checked(ALGORITHM),
        ),
        (
            "a SHA-224 digest",
            edited(&[(SHA256, "http://www.w3.org/2001/04/xmldsig-more#sha224")]),
            Checked(ALGORITHM),
        ),
        (
            "an unknown digest",
            edited(&[(SHA256, "urn:example:digest")]),
            Checked(ALGORITHM),
        ),
        // Each signature method is RSA or ECDSA with SHA-256, SHA-384 or
        // SHA-512 (the list is `key.rs`'s), named before any key is used.
        (
            "an RSA-SHA1 method",
            edited(&[(RSA_SHA256, RSA_SHA1)]),
            Checked(ALGORITHM),
        ),
        (
            "an RSA-SHA1 method on the assertion, after the response's broken value",
            edited(&[(ASSERTION_SIGNATURE, &assertion_sha1_method)]),
            Checked(ALGORITHM),
        ),
        // A response with no fault proves its person, from the assertion
        // that every signature covers.
        ("the right shape, signed", good.clone(), Proven(ADA)),
        (
            "the assertion alone signed, and good",
            assertion_signed(&[]),
            Proven(ADA),
        ),
        (
            "the response alone signed, and good",
            response_only_signed(&[]),
            Proven(ADA),
        ),
        (
            "no `Destination`, no `Issuer` and no signature on the response",
            assertion_signed(&[(&destination, ""), (RESPONSE_ISSUER, "")]),
            Proven(ADA),
        ),
        (
            "a comment inside each value",
            signed_edited(&[
                ("00u1abcd", "00u1<!-- a note -->abcd"),
                ("exk1</saml:Issuer>", "ex<!---->k1</saml:Issuer>"),
                (
                    "metadata</saml:Audience>",
                    "meta<!---->data</saml:Audience>",
                ),
                ("ada@example.test", "ada@<!---->example.test"),
            ]),
            Proven(ADA),
        ),
        (
            "no attributes",
            signed_edited(&[(&attribute_statement, "")]),
            Proven(Person {
                name: None,
                email: None,
                ..ADA
            }),
        ),
        (
            "attributes of another name format, the email twice, and an empty name",
            signed_edited(&[
                (":attrname-format:unspecified", ":attrname-format:basic"),
                (
                    "ada@example.test</saml:AttributeValue>",
                    "ada@example.test</saml:AttributeValue>\
                     <saml:AttributeValue>other@example.test</saml:AttributeValue>",
                ),
                ("Ada Lovelace", ""),
            ]),
            Proven(Person { name: None, ..ADA }),
        ),
        (
            "an attribute with an element in its value, and one named twice",
            signed_edited(&[
                ("Ada Lovelace", "Ada <b/>Lovelace"),
                (
                    "<saml:Attribute Name=\"email\"",
                    "<saml:Attribute Name=\"email\"><saml:AttributeValue>first@example.test\
                     </saml:AttributeValue></saml:Attribute><saml:Attribute Name=\"email\"",
                ),
            ]),
            Proven(Person {
                name: None,
                email: Some("first@example.test"),
                ..ADA
            }),
        ),
        (
            "an attribute in another namespace, or outside the assertion",
            signed_edited(&[
                (
                    "<saml:Attribute Name=\"name\"",
                    "<x:Attribute xmlns:x=\"urn:example:x\" Name=\"name\"><x:AttributeValue>Eve\
                     </x:AttributeValue></x:Attribute><saml:Attribute Name=\"other\"",
                ),
                (
                    STATUS_XML,
                    &format!(
                        "{STATUS_XML}<saml:AttributeStatement><saml:Attribute Name=\"name\">\
                         <saml:AttributeValue>Eve</saml:AttributeValue></saml:Attribute>\
                         </saml:AttributeStatement>"
                    ),
                ),
            ]),
            Proven(Person { name: None, ..ADA }),
        ),
        (
            "a NameID of 1,024 bytes, of another format",
            signed_edited(&[
                ("00u1abcd", &long_name_id),
                (
                    ":1.1:nameid-format:unspecified",
                    ":2.0:nameid-format:persistent",
                ),
            ]),
            Proven(Person {
                name_id: long_name_id.clone().leak(),
                ..ADA
            }),
        ),
        (
            "a NameID with spaces and capitals, kept as it is",
            signed_edited(&[("00u1abcd", " Ada.L ")]),
            Proven(Person {
                name_id: " Ada.L ",
                ..ADA
            }),
        ),
        (
            "an `SPNameQualifier` of Coral, a `NameQualifier` of the Identity Provider, \
             and the confirmation's own `NotBefore`",
            signed_edited(&[
                (
                    NAME_ID_OPEN,
                    &NAME_ID_OPEN.replace(
                        " Format=",
                        &format!(
                            " NameQualifier=\"http://idp.example.test/exk1\" \
                             SPNameQualifier=\"{CORAL_ENTITY_ID}\" Format="
                        ),
                    ),
                ),
                (
                    CONFIRMATION_NOT_ON_OR_AFTER,
                    &format!("NotBefore=\"2026-11-25T10:14:42Z\" {CONFIRMATION_NOT_ON_OR_AFTER}"),
                ),
            ]),
            Proven(ADA),
        ),
        (
            "whitespace-only email and name attributes",
            signed_edited(&[
                ("ada@example.test", "   \u{00a0}"),
                ("Ada Lovelace", " \u{00a0} "),
            ]),
            Proven(Person {
                name: None,
                email: None,
                ..ADA
            }),
        ),
        (
            "attributes with control characters",
            signed_edited(&[
                ("ada@example.test", "ada&#10;@example.test"),
                ("Ada Lovelace", "Ada&#x7f;Lovelace"),
            ]),
            Proven(Person {
                name: None,
                email: None,
                ..ADA
            }),
        ),
        (
            "attributes at their byte limits",
            signed_edited(&[
                ("ada@example.test", &max_email),
                ("Ada Lovelace", &max_name),
            ]),
            Proven(Person {
                name: Some(max_name.clone().leak()),
                email: Some(max_email.clone().leak()),
                ..ADA
            }),
        ),
        (
            "attributes one byte past their limits",
            signed_edited(&[
                ("ada@example.test", &format!("{max_email}x")),
                ("Ada Lovelace", &format!("{max_name}x")),
            ]),
            Proven(Person {
                name: None,
                email: None,
                ..ADA
            }),
        ),
        (
            "no `NotBefore` and no `Format` on the issuers",
            signed_edited(&[
                (&format!("{CONDITIONS_NOT_BEFORE} "), ""),
                (
                    " Format=\"urn:oasis:names:tc:SAML:2.0:nameid-format:entity\"",
                    "",
                ),
            ]),
            Proven(ADA),
        ),
        (
            "two audiences in one restriction, Coral's second",
            signed_edited(&[(
                AUDIENCE_ELEMENT,
                &format!("<saml:Audience>urn:other</saml:Audience>{AUDIENCE_ELEMENT}"),
            )]),
            Proven(ADA),
        ),
        // An authentication statement in the assertion.
        (
            "no authentication statement",
            signed_edited(&[(&authn_statement, "")]),
            Checked(MALFORMED),
        ),
        (
            "an authentication statement only in another namespace",
            signed_edited(&[(
                &authn_statement,
                "<x:AuthnStatement xmlns:x=\"urn:example:x\" \
                 AuthnInstant=\"2026-11-25T10:15:40Z\"/>",
            )]),
            Checked(MALFORMED),
        ),
        // Check 7: each issuer is the Identity Provider.
        (
            "the assertion's issuer another",
            signed_edited(&[(ASSERTION_ISSUER, &ASSERTION_ISSUER.replace("exk1", "exk2"))]),
            Checked(ISSUER),
        ),
        (
            "the assertion's issuer with spaces around it",
            signed_edited(&[(
                ASSERTION_ISSUER,
                &ASSERTION_ISSUER.replace("http://", " http://"),
            )]),
            Checked(ISSUER),
        ),
        (
            "no issuer in the assertion",
            signed_edited(&[(ASSERTION_ISSUER, "")]),
            Checked(ISSUER),
        ),
        (
            "an issuer only in the response",
            assertion_signed(&[(ASSERTION_ISSUER, "")]),
            Checked(ISSUER),
        ),
        (
            "two issuers in the assertion",
            signed_edited(&[(ASSERTION_ISSUER, &ASSERTION_ISSUER.repeat(2))]),
            Checked(ISSUER),
        ),
        (
            "the assertion's issuer of another format",
            signed_edited(&[(
                ASSERTION_ISSUER,
                &ASSERTION_ISSUER.replace(
                    ":2.0:nameid-format:entity",
                    ":1.1:nameid-format:unspecified",
                ),
            )]),
            Checked(ISSUER),
        ),
        (
            "the assertion's issuer in another namespace",
            signed_edited(&[(
                ASSERTION_ISSUER,
                "<x:Issuer xmlns:x=\"urn:example:x\">http://idp.example.test/exk1</x:Issuer>",
            )]),
            Checked(ISSUER),
        ),
        (
            "the response's issuer another, only the assertion signed",
            assertion_signed(&[(RESPONSE_ISSUER, &RESPONSE_ISSUER.replace("exk1", "exk2"))]),
            Checked(ISSUER),
        ),
        (
            "two issuers in the response",
            signed_edited(&[(RESPONSE_ISSUER, &RESPONSE_ISSUER.repeat(2))]),
            Checked(ISSUER),
        ),
        // Check 8: the one bearer confirmation is for Coral's URL, and so is
        // the response's `Destination`.
        (
            "no subject",
            signed_edited(&[(&subject, "")]),
            Checked(RECIPIENT),
        ),
        (
            "no confirmation",
            signed_edited(&[(&confirmation, "")]),
            Checked(RECIPIENT),
        ),
        (
            "two confirmations",
            signed_edited(&[(&confirmation, &confirmation.repeat(2))]),
            Checked(RECIPIENT),
        ),
        (
            "a confirmation of another method",
            signed_edited(&[(":cm:bearer", ":cm:holder-of-key")]),
            Checked(RECIPIENT),
        ),
        (
            "a confirmation with no data",
            signed_edited(&[(&confirmation_data, "")]),
            Checked(RECIPIENT),
        ),
        (
            "a confirmation for another URL",
            signed_edited(&[(
                RECIPIENT_ATTRIBUTE,
                &RECIPIENT_ATTRIBUTE.replace("/acs", "/other"),
            )]),
            Checked(RECIPIENT),
        ),
        (
            "a confirmation for Coral's URL with a `/` after it",
            signed_edited(&[(
                RECIPIENT_ATTRIBUTE,
                &RECIPIENT_ATTRIBUTE.replace("/acs", "/acs/"),
            )]),
            Checked(RECIPIENT),
        ),
        (
            "a confirmation with no recipient",
            signed_edited(&[(&format!(" {RECIPIENT_ATTRIBUTE}"), "")]),
            Checked(RECIPIENT),
        ),
        (
            "a recipient only in another namespace",
            signed_edited(&[(
                RECIPIENT_ATTRIBUTE,
                &format!("xmlns:x=\"urn:example:x\" x:{RECIPIENT_ATTRIBUTE}"),
            )]),
            Checked(RECIPIENT),
        ),
        (
            "the response for another URL, only the assertion signed",
            assertion_signed(&[(&destination, &destination.replace("/acs", "/other"))]),
            Checked(RECIPIENT),
        ),
        // Check 9: the assertion's own confirmation answers this sign-in.
        (
            "a confirmation that answers no request, only the assertion signed",
            assertion_signed(&[(&confirmation_request, CONFIRMATION_NOT_ON_OR_AFTER)]),
            Checked(REQUEST_ID),
        ),
        (
            "a confirmation that answers another sign-in, only the assertion signed",
            assertion_signed(&[(CONFIRMATION_DATA, &format!("{CONFIRMATION_DATA}other"))]),
            Checked(REQUEST_ID),
        ),
        (
            "a confirmation that answers another sign-in, both signed",
            signed_edited(&[(CONFIRMATION_DATA, &format!("{CONFIRMATION_DATA}other"))]),
            Checked(REQUEST_ID),
        ),
        (
            "a confirmation that answers the sign-in with no `_`",
            signed_edited(&[(CONFIRMATION_DATA, &CONFIRMATION_DATA.replace("\"_", "\""))]),
            Checked(REQUEST_ID),
        ),
        (
            "a confirmation's request only in another namespace",
            signed_edited(&[(
                &confirmation_request,
                &format!("xmlns:x=\"urn:example:x\" x:{confirmation_request}"),
            )]),
            Checked(REQUEST_ID),
        ),
        // Check 10: Coral's clock inside the conditions and the confirmation
        // (`allows_a_minute_of_skew` shows each bound).
        (
            "a confirmation with no end",
            signed_edited(&[(&format!("{CONFIRMATION_NOT_ON_OR_AFTER} "), "")]),
            Checked(VALIDITY),
        ),
        (
            "two conditions",
            signed_edited(&[(&conditions, &conditions.repeat(2))]),
            Checked(VALIDITY),
        ),
        // `assertion.rs`'s own test reads each form of a time.
        (
            "not a time",
            signed_edited(&[(CONFIRMATION_NOT_ON_OR_AFTER, "NotOnOrAfter=\"soon\"")]),
            Checked(VALIDITY),
        ),
        // Check 11: the audience is Coral, and no condition is unknown.
        (
            "no conditions",
            signed_edited(&[(&conditions, "")]),
            Checked(AUDIENCE),
        ),
        (
            "no audience restriction",
            signed_edited(&[(&audience_restriction, "")]),
            Checked(AUDIENCE),
        ),
        (
            "an audience of another",
            signed_edited(&[(AUDIENCE_ELEMENT, "<saml:Audience>urn:other</saml:Audience>")]),
            Checked(AUDIENCE),
        ),
        (
            "a restriction with no audience",
            signed_edited(&[(AUDIENCE_ELEMENT, "")]),
            Checked(AUDIENCE),
        ),
        (
            "a second restriction that names another",
            signed_edited(&[(
                &audience_restriction,
                &format!(
                    "{audience_restriction}<saml:AudienceRestriction>\
                     <saml:Audience>urn:other</saml:Audience></saml:AudienceRestriction>"
                ),
            )]),
            Checked(AUDIENCE),
        ),
        (
            "an audience with an element inside",
            signed_edited(&[("metadata</saml:Audience>", "meta<b/>data</saml:Audience>")]),
            Checked(AUDIENCE),
        ),
        (
            "an audience in another namespace",
            signed_edited(&[(
                AUDIENCE_ELEMENT,
                &format!("<x:Audience xmlns:x=\"urn:example:x\">{CORAL_ENTITY_ID}</x:Audience>"),
            )]),
            Checked(AUDIENCE),
        ),
        (
            "a condition of one use",
            signed_edited(&[(
                &audience_restriction,
                &format!("{audience_restriction}<saml:OneTimeUse/>"),
            )]),
            Checked(AUDIENCE),
        ),
        (
            "a condition on proxies",
            signed_edited(&[(
                &audience_restriction,
                &format!("{audience_restriction}<saml:ProxyRestriction Count=\"0\"/>"),
            )]),
            Checked(AUDIENCE),
        ),
        (
            "a condition of another schema",
            signed_edited(&[(
                &audience_restriction,
                &format!("{audience_restriction}<x:Rule xmlns:x=\"urn:example:x\"/>"),
            )]),
            Checked(AUDIENCE),
        ),
        // Check 12: the NameID.
        (
            "no NameID",
            signed_edited(&[(&name_id, "")]),
            Checked(NAME_ID),
        ),
        (
            "a NameID only inside the signature's key",
            signed_edited(&[
                (&name_id, ""),
                ("<ds:X509Data>", &format!("{name_id}<ds:X509Data>")),
            ]),
            Checked(NAME_ID),
        ),
        (
            "two NameIDs",
            signed_edited(&[(
                &name_id,
                &format!("{name_id}{}", name_id.replace("00u1abcd", "00u1other")),
            )]),
            Checked(NAME_ID),
        ),
        (
            "an empty NameID",
            signed_edited(&[("00u1abcd", "")]),
            Checked(NAME_ID),
        ),
        (
            "a NameID with an element inside",
            signed_edited(&[("00u1abcd", "00u1<b/>abcd")]),
            Checked(NAME_ID),
        ),
        (
            "a NameID of 1,025 bytes",
            signed_edited(&[("00u1abcd", &format!("{long_name_id}x"))]),
            Checked(NAME_ID),
        ),
        (
            "a transient NameID",
            signed_edited(&[(
                ":1.1:nameid-format:unspecified",
                ":2.0:nameid-format:transient",
            )]),
            Checked(NAME_ID),
        ),
        (
            "a NameID for another service",
            signed_edited(&[(
                NAME_ID_OPEN,
                &NAME_ID_OPEN.replace(" Format=", " SPNameQualifier=\"urn:other\" Format="),
            )]),
            Checked(NAME_ID),
        ),
        (
            "a NameID from another qualifier",
            signed_edited(&[(
                NAME_ID_OPEN,
                &NAME_ID_OPEN.replace(" Format=", " NameQualifier=\"urn:other\" Format="),
            )]),
            Checked(NAME_ID),
        ),
        (
            "a whitespace-only NameID",
            signed_edited(&[("00u1abcd", "   \u{00a0}")]),
            Checked(NAME_ID),
        ),
        (
            "a NameID with a control character",
            signed_edited(&[("00u1abcd", "00u1&#10;abcd")]),
            Checked(NAME_ID),
        ),
        (
            "a NameID with DEL",
            signed_edited(&[("00u1abcd", "00u1&#x7f;abcd")]),
            Checked(NAME_ID),
        ),
        (
            "a NameID naming the local Owner",
            signed_edited(&[(
                "00u1abcd",
                coral_workspace::local_organization_owner()
                    .user_id()
                    .as_str(),
            )]),
            Checked(NAME_ID),
        ),
        (
            "an encrypted NameID",
            signed_edited(&[(
                &name_id,
                "<saml:EncryptedID><xenc:EncryptedData \
                 xmlns:xenc=\"http://www.w3.org/2001/04/xmlenc#\"/></saml:EncryptedID>",
            )]),
            Checked(NAME_ID),
        ),
        (
            "an encrypted NameID beside one",
            signed_edited(&[(
                &name_id,
                &format!(
                    "{name_id}<saml:EncryptedID><xenc:EncryptedData \
                     xmlns:xenc=\"http://www.w3.org/2001/04/xmlenc#\"/></saml:EncryptedID>"
                ),
            )]),
            Checked(NAME_ID),
        ),
        (
            "a base ID beside the NameID",
            signed_edited(&[(
                &name_id,
                &format!("<saml:BaseID NameQualifier=\"urn:other\"/>{name_id}"),
            )]),
            Checked(NAME_ID),
        ),
        (
            "a NameID in another namespace",
            signed_edited(&[
                (NAME_ID_OPEN, "<x:NameID xmlns:x=\"urn:example:x\">"),
                ("00u1abcd</saml:NameID>", "00u1abcd</x:NameID>"),
            ]),
            Checked(NAME_ID),
        ),
    ];
    // Check 6, the one form: each row edits the `Response`'s signature
    // alone (see `response_signed`).
    let in_signature: &[SignatureCase<'_>] = &[
        // Its one `Reference` names the element that holds it.
        (
            "the reference names the assertion",
            &[("#_response", "#_assertion")],
            FORM_REFUSED,
        ),
        (
            "a reference with no URI",
            &[(" URI=\"#_response\"", "")],
            FORM_REFUSED,
        ),
        (
            "a reference to the whole document",
            &[("\"#_response\"", "\"\"")],
            FORM_REFUSED,
        ),
        (
            "a reference by XPointer",
            &[("#_response", "#xpointer(id('_response'))")],
            FORM_REFUSED,
        ),
        (
            "a reference to another document",
            &[("#_response", "https://idp.example.test/r.xml#_response")],
            FORM_REFUSED,
        ),
        (
            "a reference with a type",
            &[("URI=", "Type=\"urn:example:t\" URI=")],
            FORM_REFUSED,
        ),
        // The elements of its schema, in their order, and nothing else.
        (
            "an `Id` on each element that may hold one",
            &[
                ("<ds:Signature ", "<ds:Signature Id=\"s\" "),
                ("<ds:SignedInfo>", "<ds:SignedInfo Id=\"i\">"),
                ("URI=", "Id=\"r\" URI="),
                ("<ds:SignatureValue>", "<ds:SignatureValue Id=\"v\">"),
            ],
            FORM_ACCEPTED,
        ),
        (
            "a signature in another namespace",
            &[
                ("<ds:Signature ", "<o:Signature xmlns:o=\"urn:example:o\" "),
                ("</ds:Signature>", "</o:Signature>"),
            ],
            FORM_REFUSED,
        ),
        (
            "an `Id` in the XML Signature namespace",
            &[("<ds:Signature ", "<ds:Signature ds:Id=\"s\" ")],
            FORM_REFUSED,
        ),
        (
            "an attribute on `SignedInfo`",
            &[("<ds:SignedInfo>", "<ds:SignedInfo Note=\"a\">")],
            FORM_REFUSED,
        ),
        (
            "an attribute on `Transforms`",
            &[("<ds:Transforms>", "<ds:Transforms Note=\"a\">")],
            FORM_REFUSED,
        ),
        (
            "an attribute on the digest value",
            &[("<ds:DigestValue>", "<ds:DigestValue Note=\"a\">")],
            FORM_REFUSED,
        ),
        (
            "an attribute on the signature value",
            &[("<ds:SignatureValue>", "<ds:SignatureValue Note=\"a\">")],
            FORM_REFUSED,
        ),
        (
            "another attribute on the digest method",
            &[("<ds:DigestMethod ", "<ds:DigestMethod Note=\"a\" ")],
            FORM_REFUSED,
        ),
        (
            "another attribute",
            &[("<ds:Signature ", "<ds:Signature Note=\"a\" ")],
            FORM_REFUSED,
        ),
        (
            "the default namespace",
            &[("xmlns:ds=", "xmlns="), ("ds:", "")],
            FORM_ACCEPTED,
        ),
        (
            "a signature inside its key",
            &[("<ds:KeyInfo>", &format!("<ds:KeyInfo>{RESPONSE_SIGNATURE}"))],
            FORM_REFUSED,
        ),
        ("no key", &[(key, "")], FORM_ACCEPTED),
        (
            "an object in place of the key",
            &[(key, "<ds:Object/>")],
            FORM_REFUSED,
        ),
        (
            "an object",
            &[("</ds:Signature>", "<ds:Object/></ds:Signature>")],
            FORM_REFUSED,
        ),
        (
            "two references",
            &[(
                "</ds:Reference>",
                "</ds:Reference><ds:Reference URI=\"#_response\"/>",
            )],
            FORM_REFUSED,
        ),
        (
            "a manifest in place of the reference",
            &[
                ("<ds:Reference ", "<ds:Manifest "),
                ("</ds:Reference>", "</ds:Manifest>"),
            ],
            FORM_REFUSED,
        ),
        (
            "two `SignedInfo`",
            &[("</ds:SignedInfo>", "</ds:SignedInfo><ds:SignedInfo/>")],
            FORM_REFUSED,
        ),
        (
            "text in `SignedInfo`",
            &[("<ds:SignedInfo>", "<ds:SignedInfo>text")],
            FORM_REFUSED,
        ),
        (
            "a comment in `SignedInfo`",
            &[("<ds:SignedInfo>", "<ds:SignedInfo><!---->")],
            FORM_REFUSED,
        ),
        (
            "no signature value",
            &[(&signature_value, "")],
            FORM_REFUSED,
        ),
        (
            "the key before the signature value",
            &[
                (&signature_value, ""),
                ("</ds:KeyInfo>", &format!("</ds:KeyInfo>{signature_value}")),
            ],
            FORM_REFUSED,
        ),
        (
            "a signature method with a child",
            &[(
                "rsa-sha256\"/>",
                "rsa-sha256\"><ds:HMACOutputLength>128</ds:HMACOutputLength></ds:SignatureMethod>",
            )],
            FORM_REFUSED,
        ),
        (
            "a signature method with no algorithm",
            &[(
                "SignatureMethod Algorithm=\"http://www.w3.org/2001/04/xmldsig-more#rsa-sha256\"",
                "SignatureMethod",
            )],
            FORM_REFUSED,
        ),
        // The enveloped signature, then exclusive canonicalization.
        (
            "no transforms",
            &[
                ("<ds:Transforms>", ""),
                ("</ds:Transforms>", ""),
                (ENVELOPED_TRANSFORM, ""),
                (&exclusive_transform, ""),
            ],
            FORM_REFUSED,
        ),
        (
            "the enveloped signature transform alone",
            &[(&exclusive_transform, "")],
            FORM_REFUSED,
        ),
        (
            "the canonicalization transform alone",
            &[(ENVELOPED_TRANSFORM, "")],
            FORM_REFUSED,
        ),
        (
            "another transform in place of the enveloped signature",
            &[(
                ENVELOPED_TRANSFORM,
                "<ds:Transform Algorithm=\"http://www.w3.org/2000/09/xmldsig#base64\"/>",
            )],
            FORM_REFUSED,
        ),
        (
            "the two transforms in the other order",
            &[
                (ENVELOPED_TRANSFORM, ""),
                (
                    "</ds:Transforms>",
                    &format!("{ENVELOPED_TRANSFORM}</ds:Transforms>"),
                ),
            ],
            FORM_REFUSED,
        ),
        (
            "a third transform",
            &[(
                "</ds:Transforms>",
                "<ds:Transform Algorithm=\"http://www.w3.org/TR/1999/REC-xpath-19991116\">\
                 <ds:XPath>1</ds:XPath></ds:Transform></ds:Transforms>",
            )],
            FORM_REFUSED,
        ),
        (
            "inclusive canonicalization as the transform",
            &[(
                &exclusive_open,
                "Algorithm=\"http://www.w3.org/TR/2001/REC-xml-c14n-20010315\">",
            )],
            FORM_REFUSED,
        ),
        (
            "canonicalization with comments as the transform",
            &[(
                &exclusive_open,
                &format!("Algorithm=\"{EXCLUSIVE}WithComments\">"),
            )],
            FORM_REFUSED,
        ),
        (
            "a canonicalization method that is not exclusive",
            &[(
                &canonicalization,
                &canonicalization.replace(EXCLUSIVE, "http://www.w3.org/2006/12/xml-c14n11"),
            )],
            FORM_REFUSED,
        ),
        (
            "a canonicalization method with comments",
            &[(
                &canonicalization,
                &canonicalization.replace(EXCLUSIVE, &format!("{EXCLUSIVE}WithComments")),
            )],
            FORM_REFUSED,
        ),
        // One prefix list, which Coral follows.
        (
            "a prefix list for `SignedInfo`",
            &[(
                &canonicalization,
                &format!(
                    "<ds:CanonicalizationMethod Algorithm=\"{EXCLUSIVE}\">{}</ds:CanonicalizationMethod>",
                    PREFIX_LIST.replace("\"xs\"", "\"#default xs\"")
                ),
            )],
            FORM_ACCEPTED,
        ),
        ("no prefix list", &[(PREFIX_LIST, "")], FORM_ACCEPTED),
        (
            "two prefix lists",
            &[(PREFIX_LIST, &PREFIX_LIST.repeat(2))],
            FORM_REFUSED,
        ),
        (
            "a prefix list in another namespace",
            &[(
                &format!("xmlns:ec=\"{EXCLUSIVE}\""),
                "xmlns:ec=\"urn:example:o\"",
            )],
            FORM_REFUSED,
        ),
        (
            "an inclusive namespaces element with no list",
            &[(" PrefixList=\"xs\"", "")],
            FORM_REFUSED,
        ),
        (
            "a prefix list that `parse` refuses",
            &[("\"xs\"", "\"xs saml:xs\"")],
            FORM_REFUSED,
        ),
        (
            "another attribute on the prefix list",
            &[("PrefixList=\"xs\"", "PrefixList=\"xs\" Note=\"a\"")],
            FORM_REFUSED,
        ),
        (
            "an element in the prefix list",
            &[(
                "PrefixList=\"xs\"/>",
                "PrefixList=\"xs\"><ec:P/></ec:InclusiveNamespaces>",
            )],
            FORM_REFUSED,
        ),
        // The digest: SHA-256, SHA-384 or SHA-512.
        (
            "a SHA-384 digest",
            &[
                (SHA256, "http://www.w3.org/2001/04/xmldsig-more#sha384"),
                (DIGEST_VALUE, &"A".repeat(64)),
            ],
            FORM_ACCEPTED,
        ),
        (
            "a SHA-512 digest",
            &[
                (SHA256, "http://www.w3.org/2001/04/xmlenc#sha512"),
                (DIGEST_VALUE, &sha512_value),
            ],
            FORM_ACCEPTED,
        ),
        (
            "a digest method with no algorithm",
            &[(&format!(" Algorithm=\"{SHA256}\""), "")],
            FORM_REFUSED,
        ),
        // A base64 value is the whole text of its element, which
        // holds no comment.
        (
            "the values in lines, and in CDATA",
            &[
                (
                    DIGEST_VALUE,
                    &format!("<![CDATA[{digest_start}]]>&#13;\n  {digest_end}\n"),
                ),
                (SIGNATURE_VALUE, "c2ln\r\n bmF0dXJl\t"),
            ],
            FORM_ACCEPTED,
        ),
        (
            "a comment in the digest value",
            &[(DIGEST_VALUE, &format!("{digest_start}<!---->{digest_end}"))],
            FORM_REFUSED,
        ),
        (
            "a comment in the signature value",
            &[(SIGNATURE_VALUE, "c2ln<!---->bmF0dXJl")],
            FORM_REFUSED,
        ),
        (
            "an element in the digest value",
            &[("<ds:DigestValue>", "<ds:DigestValue><ds:P/>")],
            FORM_REFUSED,
        ),
        (
            "a digest value not in base64",
            &[(DIGEST_VALUE, "not*base64")],
            FORM_REFUSED,
        ),
        ("an empty digest value", &[(DIGEST_VALUE, "")], FORM_REFUSED),
        (
            "a digest value of SHA-512 under SHA-256",
            &[(DIGEST_VALUE, &sha512_value)],
            FORM_REFUSED,
        ),
        (
            "a signature value not in base64",
            &[(SIGNATURE_VALUE, "not*base64")],
            FORM_REFUSED,
        ),
        (
            "an empty signature value",
            &[(SIGNATURE_VALUE, "")],
            FORM_REFUSED,
        ),
    ];
    let signature_cases = in_signature
        .iter()
        .map(|&(row, edits, outcome)| (row, response_signed(edits), outcome));
    let mut shown = std::collections::BTreeSet::new();
    for (row, body, outcome) in cases.into_iter().chain(signature_cases) {
        let named = mode.names(&request(&body), clock.now());
        let (refusal, code) = match (named, outcome) {
            (Named::Refused(refusal), Refused(code)) => (refusal, code),
            (Named::NoSignIn(refusal), NotRequested) => (refusal, NOT_REQUESTED),
            (Named::SignIn(named), Checked(code)) => {
                assert_eq!(named, sign_in, "{row}");
                let Err(refusal) = mode
                    .check(&request(&body), &sign_in, &SignInClient::Web, &clock)
                    .await
                else {
                    panic!("{row}: the mode proves a person");
                };
                (refusal, code)
            }
            (Named::SignIn(named), Proven(person)) => {
                assert_eq!(named, sign_in, "{row}");
                assert_proven(
                    mode.check(&request(&body), &sign_in, &SignInClient::Web, &clock)
                        .await,
                    person,
                    row,
                );
                continue;
            }
            (named, outcome) => panic!("{row}: {named:?}, not {outcome:?}"),
        };
        assert_refused(&refusal, code, row);
        shown.insert(code);
    }
    // Every code of `lib.rs` has a row, but those shown elsewhere.
    shown.extend(SHOWN_ELSEWHERE);
    assert_eq!(shown, codes_of_lib());

    // Only the body counts: a response in the query is no response.
    let in_query = ModeRequest {
        segment: "acs",
        method: RequestMethod::Post,
        query: &good,
        body: b"",
    };
    let Named::Refused(refusal) = mode.names(&in_query, clock.now()) else {
        panic!("a response in the query is refused");
    };
    assert_refused(&refusal, MALFORMED, "a response in the query");

    // Any value after `_` names a sign-in. Core finds no cookie for one that
    // is not a live sign-in's, and refuses it with `saml_no_sign_in`.
    let Named::SignIn(named) = mode.names(&request(&answering("_unknown")), clock.now()) else {
        panic!("a request of another form names its sign-in");
    };
    assert_eq!(named, SignInValue::new("unknown".to_owned()));

    // `check` reads the request again, and finds the same sign-in that
    // `names` gave core.
    let other = SignInValue::new(SIGN_IN.replace('A', "B"));
    let Err(refusal) = mode
        .check(&request(&good), &other, &SignInClient::Web, &clock)
        .await
    else {
        panic!("another sign-in proves a person");
    };
    assert_refused(&refusal, NO_SIGN_IN, "another sign-in");
}

/// Asserts that `checked` proves `person`: its `NameID`, its name, also as
/// the name Coral shows, and its email, which counts as verified when there
/// is one. A failure names `case`.
fn assert_proven(
    checked: Result<coral_sign_in::Checked, coral_sign_in::Refusal>,
    person: Person,
    case: &str,
) {
    let proven = match checked {
        Ok(coral_sign_in::Checked::Person(proven)) => proven,
        Ok(coral_sign_in::Checked::Page(_)) => panic!("{case}: returned a page, not a person"),
        Err(refusal) => panic!("{case}: refused, {}", refusal.description()),
    };
    assert_eq!(
        (
            proven.identifier(),
            proven.display_name(),
            proven.name(),
            proven.email(),
            proven.email_verified(),
            proven.hosted_domain(),
            proven.observed_at(),
        ),
        (
            PersonIdentifier::NameId(person.name_id),
            person.name,
            person.name,
            person.email,
            person.email.map(|_| true),
            None,
            None,
        ),
        "{case}"
    );
}

/// Each code that `lib.rs` writes: each text between two quotes that is
/// `saml_` and more lowercase letters or `_`.
fn codes_of_lib() -> std::collections::BTreeSet<&'static str> {
    include_str!("lib.rs")
        .split('"')
        .filter(|text| {
            text.starts_with("saml_")
                && text
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
        })
        .collect()
}

/// The name and the email come from the attributes that the settings name,
/// and from no other.
#[tokio::test]
async fn reads_the_configured_attributes() {
    let mode = build(
        &settings_toml(
            &[RSA_2048.good_certificate()],
            "email_attribute = 'mail'\nname_attribute = 'displayName'",
        ),
        enterprise(),
    )
    .expect("the mode");
    let clock = ManualClock::starting_at(instant());
    let sign_in = SignInValue::new(SIGN_IN.to_owned());
    let renamed = signed_edited(&[
        ("Name=\"email\"", "Name=\"mail\""),
        ("Name=\"name\"", "Name=\"displayName\""),
    ]);
    let cases = [
        ("the attributes the settings name", renamed, ADA),
        (
            "the default attributes only",
            form(signed_response()),
            Person {
                name: None,
                email: None,
                ..ADA
            },
        ),
    ];
    for (case, body, person) in cases {
        assert_proven(
            mode.check(&request(&body), &sign_in, &SignInClient::Web, &clock)
                .await,
            person,
            case,
        );
    }
}

/// Coral's clock may be up to 60 seconds outside each bound of the
/// conditions and of the confirmation: 59 seconds outside passes, 61 does
/// not. At exactly 60 seconds a start still holds and an end has passed.
#[tokio::test]
async fn allows_a_minute_of_skew() {
    let mode = build(
        &settings_toml(&[RSA_2048.good_certificate()], ""),
        enterprise(),
    )
    .expect("the mode");
    let sign_in = SignInValue::new(SIGN_IN.to_owned());
    // Each bound with no later or earlier bound beside it: the conditions'
    // `NotBefore`, the confirmation's own `NotBefore` after it, the
    // confirmation's `NotOnOrAfter`, and the conditions' `NotOnOrAfter`
    // once the confirmation's ends later.
    let confirmation_begins =
        format!("NotBefore=\"2026-11-25T10:14:00Z\" {CONFIRMATION_NOT_ON_OR_AFTER}");
    let confirmation_ends_later = "NotOnOrAfter=\"2026-11-25T10:40:00Z\"";
    let good = signed_response();
    let bounds = [
        (
            "the conditions' start",
            form(&good),
            "2026-11-25T10:10:42.25Z",
            false,
        ),
        (
            "the confirmation's start",
            signed_edited(&[(CONFIRMATION_NOT_ON_OR_AFTER, &confirmation_begins)]),
            "2026-11-25T10:14:00Z",
            false,
        ),
        (
            "the confirmation's end",
            form(&good),
            "2026-11-25T10:20:42Z",
            true,
        ),
        (
            "the conditions' end",
            signed_edited(&[(CONFIRMATION_NOT_ON_OR_AFTER, confirmation_ends_later)]),
            "2026-11-25T10:25:42Z",
            true,
        ),
    ];
    for (bound, body, bound_at, is_end) in bounds {
        for (seconds, passes) in [(59, true), (60, !is_end), (61, false)] {
            let skew = Duration::from_secs(seconds);
            let now = if is_end {
                at(bound_at).saturating_add(skew)
            } else {
                at(bound_at).checked_sub(skew).expect("in range")
            };
            let case = format!("{bound}, {seconds}s outside");
            let checked = mode
                .check(
                    &request(&body),
                    &sign_in,
                    &SignInClient::Web,
                    &ManualClock::starting_at(now),
                )
                .await;
            if passes {
                assert_proven(checked, ADA, &case);
            } else {
                let Err(refusal) = checked else {
                    panic!("{case}: the mode proves a person");
                };
                let time = chrono::DateTime::from_timestamp_nanos(now.get());
                let description = format!("saml_validity {}", time.format("%Y-%m-%dT%H:%M:%SZ"));
                assert_refused_as(&refusal, &description, &case);
            }
        }
    }
}

/// A value is the whole text of its element: a comment does not cut it
/// short, and an element or a processing instruction inside it has none.
#[test]
fn reads_the_whole_text() {
    let cases = [
        ("text", "<v>00u1abcd</v>", Some("00u1abcd")),
        ("empty", "<v/>", Some("")),
        (
            "split by a comment",
            "<v>00u1<!-- a note -->abcd</v>",
            Some("00u1abcd"),
        ),
        (
            "CDATA and a reference",
            "<v>00u1<![CDATA[ab]]>c&amp;d</v>",
            Some("00u1abc&d"),
        ),
        ("an element", "<v>00u1<b/>abcd</v>", None),
        ("a processing instruction", "<v>00u1<?p?>abcd</v>", None),
    ];
    for (case, xml, text) in cases {
        let document =
            roxmltree::Document::parse_with_options(xml, parsing_options()).expect("XML");
        assert_eq!(
            response::whole_text(document.root_element()).as_deref(),
            text,
            "{case}"
        );
    }
}

/// A clock that moves one second later after each reading.
#[derive(Debug)]
struct Ticking(std::sync::atomic::AtomicI64);

impl coral_db::Clock for Ticking {
    fn now(&self) -> UnixNanos {
        UnixNanos::new(
            self.0
                .fetch_add(1_000_000_000, std::sync::atomic::Ordering::SeqCst),
        )
    }
}

/// The dates of the certificate that signed and the validity of the
/// assertion decide at the one reading of the clock that `check` takes,
/// which the refusal also names: the certificate holds to its last instant,
/// and not the day after. The assertion holds at that instant too, and not
/// one second later.
#[tokio::test]
async fn reads_the_clock_once() {
    let (dated, _first, last) = dated_certificate();
    let dated = build(&settings_toml(&[dated], ""), enterprise()).expect("the mode");
    let later = RSA_2048.certificate((2026, 1, 1), (2031, 1, 1), Duration::ZERO);
    let later = build(&settings_toml(&[later], ""), enterprise()).expect("the mode");
    // With a minute of skew, the assertion holds through 23:59:59.
    let ends = "NotOnOrAfter=\"2030-01-01T23:59:00Z\"";
    let body = signed_edited(&[
        (CONDITIONS_NOT_ON_OR_AFTER, ends),
        (CONFIRMATION_NOT_ON_OR_AFTER, ends),
    ]);
    let sign_in = SignInValue::new(SIGN_IN.to_owned());
    let ticking = Ticking(std::sync::atomic::AtomicI64::new(last.get()));
    let second_after = ManualClock::starting_at(day_start(2030, 1, 2));
    assert_proven(
        dated
            .check(&request(&body), &sign_in, &SignInClient::Web, &ticking)
            .await,
        ADA,
        "at its last instant, with a clock past it after its first reading",
    );
    for (case, mode, description) in [
        (
            "the certificate's day after",
            &dated,
            "saml_certificate_expired 2030-01-02T00:00:00Z",
        ),
        (
            "the assertion's second after, by a certificate in its dates",
            &later,
            "saml_validity 2030-01-02T00:00:00Z",
        ),
    ] {
        let Err(refusal) = mode
            .check(&request(&body), &sign_in, &SignInClient::Web, &second_after)
            .await
        else {
            panic!("{case}: the mode proves a person");
        };
        assert_refused_as(&refusal, description, case);
    }
}

/// An empty element `name` with the ID `id`, in the namespace of SAML 1.0
/// assertions.
fn saml_1_element(name: &str, id: &str) -> String {
    format!("<saml1:{name} xmlns:saml1=\"urn:oasis:names:tc:SAML:1.0:assertion\" ID=\"{id}\"/>")
}

/// Coral's metadata names Coral's entity ID and the URL that receives
/// the response, at the URL that is the entity ID.
#[test]
fn serves_the_metadata() {
    let mode = build(
        &settings_toml(&[certificate_ending(2030, 1, 1)], ""),
        enterprise(),
    )
    .expect("the mode");
    let assets = mode.static_assets();
    let [asset] = assets.as_slice() else {
        panic!("one static asset");
    };
    assert_eq!(asset.path(super::NAME), "/auth/saml/metadata");
    assert_eq!(asset.media_type(), "application/samlmetadata+xml");
    assert_eq!(
        asset.body(),
        "<md:EntityDescriptor xmlns:md=\"urn:oasis:names:tc:SAML:2.0:metadata\" \
         entityID=\"https://coral.example.test/auth/saml/metadata\">\
         <md:SPSSODescriptor \
         protocolSupportEnumeration=\"urn:oasis:names:tc:SAML:2.0:protocol\" \
         AuthnRequestsSigned=\"false\" WantAssertionsSigned=\"true\">\
         <md:AssertionConsumerService \
         Binding=\"urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST\" \
         Location=\"https://coral.example.test/auth/saml/acs\" index=\"0\" isDefault=\"true\"/>\
         </md:SPSSODescriptor>\
         </md:EntityDescriptor>"
    );
}

/// At startup the mode warns once for each certificate past its dates and
/// for each that ends within 30 days, naming the entry in the exported
/// message, and for no other. A certificate ends at the end of the second
/// of its `notAfter`. A warning never stops the start: `started` returns
/// nothing to stop it with.
#[test]
fn warns_at_start_by_last_day() {
    const FIRST_PAST: &str = "the first SAML signing certificate in auth.provider.certificates \
                              is past its last day, so each response it signs is refused";
    const FIRST_ENDING: &str =
        "the first SAML signing certificate in auth.provider.certificates ends within 30 days";
    const SECOND_ENDING: &str =
        "the second SAML signing certificate in auth.provider.certificates ends within 30 days";
    const SECOND_PAST: &str = "the second SAML signing certificate in auth.provider.certificates \
                               is past its last day, so each response it signs is refused";
    let pem = certificate_ending(2030, 6, 15);
    let later = certificate_ending(2031, 6, 15);
    let thirty_days = Duration::from_hours(24 * 30);
    let nanosecond = Duration::from_nanos(1);
    let before = |instant: UnixNanos, span| instant.checked_sub(span).expect("in range");
    // The first instant past each certificate's dates.
    let end = day_start(2030, 6, 15).saturating_add(Duration::from_secs(1));
    let later_end = day_start(2031, 6, 15).saturating_add(Duration::from_secs(1));
    for (now, certificates, warnings) in [
        (
            before(before(end, thirty_days), nanosecond),
            vec![pem.clone()],
            vec![],
        ),
        (
            before(end, thirty_days),
            vec![pem.clone()],
            vec![FIRST_ENDING],
        ),
        (
            before(end, nanosecond),
            vec![pem.clone()],
            vec![FIRST_ENDING],
        ),
        (end, vec![pem.clone()], vec![FIRST_PAST]),
        (end, vec![pem.clone(), later.clone()], vec![FIRST_PAST]),
        (
            before(later_end, thirty_days),
            vec![pem.clone(), later.clone()],
            vec![FIRST_PAST, SECOND_ENDING],
        ),
        (
            before(later_end, thirty_days),
            vec![later.clone(), pem.clone()],
            vec![FIRST_ENDING, SECOND_PAST],
        ),
    ] {
        let mode = build(&settings_toml(&certificates, ""), enterprise()).expect("the mode");
        assert_warns(mode.as_ref(), now, &warnings);
    }
}

/// While [`crate::SAML_SIGN_IN`] is not enabled, the mode warns once at startup
/// that each sign-in is refused; when `saml-sign-in` is enabled it does not.
#[test]
fn warns_at_start_while_saml_sign_in_is_not_enabled() {
    use coral_edition::CloudEdition;

    const NEEDS_ENTERPRISE: &str =
        "SAML sign-in needs the Enterprise Edition, so each sign-in is refused";
    let subset_without_saml = EditionCheck::new(Arc::new(SwitchedEdition::default()));
    subset_without_saml.set_cloud_edition(CloudEdition::new(
        Edition::Enterprise,
        ["external-secret-stores"],
    ));
    let subset_with_saml = EditionCheck::new(Arc::new(SwitchedEdition::default()));
    subset_with_saml.set_cloud_edition(CloudEdition::new(
        Edition::Enterprise,
        [crate::SAML_SIGN_IN.id()],
    ));
    for (check, warnings) in [
        (
            EditionCheck::new(Arc::new(Edition::Community)),
            vec![NEEDS_ENTERPRISE],
        ),
        (subset_without_saml, vec![NEEDS_ENTERPRISE]),
        (subset_with_saml, vec![]),
        (EditionCheck::new(Arc::new(Edition::Enterprise)), vec![]),
    ] {
        let mode =
            build(&settings_toml(&[certificate_ending(2030, 1, 1)], ""), check).expect("the mode");
        assert_warns(mode.as_ref(), instant(), &warnings);
    }
}

/// Asserts that `mode`, told at `now` that it started, exports exactly one
/// warning for each of `warnings` and nothing else.
fn assert_warns(mode: &dyn SignInMode, now: UnixNanos, warnings: &[&str]) {
    use tracing_subscriber::layer::SubscriberExt as _;

    let exported = coral_telemetry::testing::ExportCapture::default();
    {
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(exported.log_layer()),
        );
        mode.started(now);
    }
    let records = exported.log_records();
    assert_eq!(records.len(), warnings.len(), "{now:?}: {records:?}");
    for warning in warnings {
        assert_eq!(
            records
                .iter()
                .filter(|record| record.contains(warning) && record.contains("Warn"))
                .count(),
            1,
            "{now:?}: {warning}: {records:?}"
        );
    }
}

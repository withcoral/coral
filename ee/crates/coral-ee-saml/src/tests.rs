// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use std::io::Read as _;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use coral_db::{Clock as _, UnixNanos};
use coral_edition::test_fixtures::SwitchedEdition;
use coral_edition::{Edition, EditionCheck};
use coral_sign_in::{
    ModeEnvironment, ModeRequest, ModeSettings, Named, PersonIdentifier, RefusalError, SameSite,
    SettingError, SignInMode, SignInModeFactory as _, SignInValue,
};
use coral_test_support::ManualClock;
use url::Url;

use super::SamlModeFactory;
use super::canonical::{InclusivePrefixes, canonical_form};
use super::key::Method;
use super::response::{self, parsing_options};
use super::settings::Settings;

pub(crate) mod keys;

use keys::{P256, RSA_2048, RsaOfBits, TestKey, certificate_holding};

const CORAL_URL: &str = "https://coral.example.test/";
const SIGN_IN_URL: &str = "https://idp.example.test/app/coral/sso/saml";
/// A sign-in's random value of the form core makes: 43 characters of base64url.
const SIGN_IN: &str = "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789-_abcde";

/// The start of the day `(year, month, day)` in UTC.
pub(crate) fn day_start(year: i32, month: u32, day: u32) -> UnixNanos {
    let at = chrono::NaiveDate::from_ymd_opt(year, month, day)
        .and_then(|day| day.and_hms_opt(0, 0, 0))
        .expect("a day")
        .and_utc();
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
    assert_eq!(refusal.error(), RefusalError::AccessDenied, "{case}");
    assert_eq!(
        refusal.description(),
        format!("{code} 2026-11-25T10:15:42Z"),
        "{case}"
    );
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
            "the Identity Provider's certificate\n{}",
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

/// While the Edition is Community, each sign-in ends before the browser
/// leaves Coral with `saml_needs_enterprise`, each response is refused with
/// it before Coral reads it, and the mode serves no static asset. The mode
/// asks at each use, so a License makes it work, and its loss stops it
/// again.
#[tokio::test]
async fn refuses_each_sign_in_while_community() {
    let clock = ManualClock::starting_at(instant());
    let source = Arc::new(SwitchedEdition::default());
    let mode = build(
        &settings_toml(&[certificate_ending(2030, 1, 1)], ""),
        EditionCheck::new(source.clone()),
    )
    .expect("the mode starts while the Edition is Community");
    let sign_in = SignInValue::new(SIGN_IN.to_owned());
    let good = form(response());
    let malformed = form("not XML");
    for (edition, refused) in [
        (Edition::Community, true),
        (Edition::Enterprise, false),
        (Edition::Community, true),
    ] {
        source.set(edition);
        assert_eq!(mode.serves_static_assets(), !refused, "{edition:?}");
        let begun = mode.begin(&sign_in, clock.now()).await;
        let named = mode.names(&request(&malformed), clock.now());
        let Err(checked) = mode.check(&request(&good), &sign_in, &clock).await else {
            panic!("{edition:?}: the mode proves no person");
        };
        let Named::Refused(named) = named else {
            panic!("{edition:?}: the mode names no sign-in: {named:?}");
        };
        let case = format!("{edition:?}");
        match begun {
            Err(refusal) => {
                assert!(refused, "{case}");
                assert_refused(&refusal, "saml_needs_enterprise", &case);
                assert_refused(&named, "saml_needs_enterprise", &case);
                assert_refused(&checked, "saml_needs_enterprise", &case);
            }
            Ok(url) => {
                assert!(!refused, "{case}: {url}");
                assert_refused(&named, "saml_malformed", &case);
                assert_refused(&checked, "saml_signature", &case);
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

/// The `Assertion` of [`response`]. It declares `xs`, as Okta's does, though
/// nothing in it uses `xs`: only the prefix list of each signature writes
/// it into the canonical form.
const ASSERTION_XML: &str = concat!(
    r#"<saml:Assertion ID="_assertion" Version="2.0" IssueInstant="2026-11-25T10:15:42Z"
    xmlns:xs="http://www.w3.org/2001/XMLSchema">
    <saml:Issuer>http://idp.example.test/exk1</saml:Issuer>
    "#,
    signature!("_assertion"),
    r#"
    <saml:Subject><saml:NameID>00u1abcd</saml:NameID></saml:Subject>
  </saml:Assertion>"#
);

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
    let mut xml = self::response();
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
        query: "",
        body: body.as_bytes(),
    }
}

/// A row of a fault of a response's signature: its name, the edits of the
/// `Response`'s signature (see `response_signed`), and where it ends.
type SignatureCase<'a> = (&'a str, &'a [(&'a str, &'a str)], Outcome);

/// Where a response's check of its shape ends.
#[derive(Clone, Copy, Debug)]
enum Outcome {
    /// `names` refuses it with the code, and core answers 400.
    Refused(&'static str),
    /// `names` finds that it answers no request, and core begins an
    /// ordinary sign-in.
    NotRequested,
    /// `names` names [`SIGN_IN`], and `check` refuses it with the code.
    Checked(&'static str),
}

/// Each fault of a response's shape refuses it with its exact code. Checks 1
/// to 3 of #3484 answer before any client is known, checks 4 to 6 to the
/// client. Check 6 reads where each signature is, its form and its
/// algorithms, then its key, its certificate's dates and its digest. The
/// assertion is not checked yet, so a response whose signatures hold is
/// refused too: the owner's tests show a signature that holds.
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one row for each fault")]
async fn refuses_each_fault_of_shape() {
    use Outcome::{Checked, NotRequested, Refused};
    const MALFORMED: &str = "saml_malformed";
    const NO_SIGN_IN: &str = "saml_no_sign_in";
    const NOT_REQUESTED: &str = "saml_not_requested";
    const STATUS: &str = "saml_status";
    const ENCRYPTED: &str = "saml_encrypted";
    const SIGNATURE: &str = "saml_signature";
    const ALGORITHM: &str = "saml_signature_algorithm";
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
    let in_response_to = format!("InResponseTo=\"_{SIGN_IN}\"");
    // The form of [`response`] whose `InResponseTo` is `value`.
    let answering =
        |value: &str| edited(&[(&in_response_to, &format!("InResponseTo=\"{value}\""))]);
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
        ("no request", edited(&[(&in_response_to, "")]), NotRequested),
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
        // The assertion is not checked yet, so a response whose signatures
        // hold is refused too.
        ("the right shape, signed", good.clone(), Checked(SIGNATURE)),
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
    for (row, body, outcome) in cases.into_iter().chain(signature_cases) {
        let named = mode.names(&request(&body), clock.now());
        let (refusal, code) = match (named, outcome) {
            (Named::Refused(refusal), Refused(code)) => (refusal, code),
            (Named::NoSignIn(refusal), NotRequested) => (refusal, NOT_REQUESTED),
            (Named::SignIn(named), Checked(code)) => {
                assert_eq!(named, sign_in, "{row}");
                let Err(refusal) = mode.check(&request(&body), &sign_in, &clock).await else {
                    panic!("{row}: the mode proves no person");
                };
                (refusal, code)
            }
            (named, outcome) => panic!("{row}: {named:?}, not {outcome:?}"),
        };
        assert_refused(&refusal, code, row);
    }

    // Only the body counts: a response in the query is no response.
    let in_query = ModeRequest {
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
    let Err(refusal) = mode.check(&request(&good), &other, &clock).await else {
        panic!("another sign-in proves no person");
    };
    assert_refused(&refusal, NO_SIGN_IN, "another sign-in");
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

/// The dates of the certificate that signed decide at the one reading of
/// the clock that `check` takes, which the refusal also names: the
/// certificate holds to its last instant, and not the day after.
#[tokio::test]
async fn reads_the_clock_once_for_the_certificates_dates() {
    let (dated, _first, last) = dated_certificate();
    let mode = build(&settings_toml(&[dated], ""), enterprise()).expect("the mode");
    let body = form(signed_response());
    let sign_in = SignInValue::new(SIGN_IN.to_owned());
    let ticking = Ticking(std::sync::atomic::AtomicI64::new(last.get()));
    let day_after = ManualClock::starting_at(day_start(2030, 1, 2));
    let cases: [(&str, &dyn coral_db::Clock, &str); 2] = [
        (
            "the day after its last day",
            &day_after,
            "saml_certificate_expired 2030-01-02T00:00:00Z",
        ),
        (
            "at its last instant, with a clock past it after its first reading",
            &ticking,
            "saml_signature 2030-01-01T23:59:59Z",
        ),
    ];
    for (case, clock, description) in cases {
        let Err(refusal) = mode.check(&request(&body), &sign_in, clock).await else {
            panic!("{case}: the mode proves no person");
        };
        assert_eq!(refusal.error(), RefusalError::AccessDenied, "{case}");
        assert_eq!(refusal.description(), description, "{case}");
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

/// While the Edition is Community, the mode warns once at startup that each
/// sign-in is refused; with a License it does not.
#[test]
fn warns_at_start_while_community() {
    const NEEDS_ENTERPRISE: &str =
        "SAML sign-in needs the Enterprise Edition, so each sign-in is refused";
    for (edition, warnings) in [
        (Edition::Community, vec![NEEDS_ENTERPRISE]),
        (Edition::Enterprise, vec![]),
    ] {
        let mode = build(
            &settings_toml(&[certificate_ending(2030, 1, 1)], ""),
            EditionCheck::new(Arc::new(edition)),
        )
        .expect("the mode");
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

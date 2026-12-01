// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use std::io::Read as _;
use std::sync::Arc;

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
use super::settings::Settings;

const CORAL_URL: &str = "https://coral.example.test/";
const SIGN_IN_URL: &str = "https://idp.example.test/app/coral/sso/saml";
/// A sign-in's random value of the form core makes: 43 characters of base64url.
const SIGN_IN: &str = "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789-_abcde";

/// The start of the day `(year, month, day)` in UTC.
fn day_start(year: i32, month: u32, day: u32) -> UnixNanos {
    let at = chrono::NaiveDate::from_ymd_opt(year, month, day)
        .and_then(|day| day.and_hms_opt(0, 0, 0))
        .expect("a day")
        .and_utc();
    UnixNanos::new(at.timestamp_nanos_opt().expect("in range"))
}

/// The instant `2026-11-25T10:15:42.5Z`.
fn instant() -> UnixNanos {
    let at = chrono::NaiveDate::from_ymd_opt(2026, 11, 25)
        .and_then(|day| day.and_hms_milli_opt(10, 15, 42, 500))
        .expect("an instant")
        .and_utc();
    UnixNanos::new(at.timestamp_nanos_opt().expect("in range"))
}

/// A self-signed certificate, made for the test, whose last instant is the
/// start of the day `(year, month, day)` in UTC.
fn certificate_ending(year: i32, month: u8, day: u8) -> String {
    let key = rcgen::KeyPair::generate().expect("a key");
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("parameters");
    params.not_before = rcgen::date_time_ymd(2026, 1, 1);
    params.not_after = rcgen::date_time_ymd(year, month, day);
    params.self_signed(&key).expect("a certificate").pem()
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

/// The `Assertion` of [`response`].
const ASSERTION_XML: &str = r#"<saml:Assertion ID="_assertion" Version="2.0" IssueInstant="2026-11-25T10:15:42Z">
    <saml:Issuer>http://idp.example.test/exk1</saml:Issuer>
    <saml:Subject><saml:NameID>00u1abcd</saml:NameID></saml:Subject>
  </saml:Assertion>"#;

/// The `Status` of [`response`].
const STATUS_XML: &str = r#"<samlp:Status>
    <samlp:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/>
  </samlp:Status>"#;

/// An `EncryptedAssertion`, whose content Coral never reads.
const ENCRYPTED_XML: &str = r#"<saml:EncryptedAssertion>
    <xenc:EncryptedData xmlns:xenc="http://www.w3.org/2001/04/xmlenc#"/>
  </saml:EncryptedAssertion>"#;

/// A response of the right shape to the sign-in [`SIGN_IN`], written by hand.
fn response() -> String {
    format!(
        r#"<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol"
    xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion"
    ID="_response" Version="2.0" IssueInstant="2026-11-25T10:15:42Z"
    Destination="https://coral.example.test/auth/saml/acs" InResponseTo="_{SIGN_IN}">
  <saml:Issuer>http://idp.example.test/exk1</saml:Issuer>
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

/// The form of [`response`] with each `(from, to)` replaced in turn.
fn edited(edits: &[(&str, &str)]) -> String {
    let mut xml = response();
    for (from, to) in edits {
        assert!(xml.contains(from), "{from}");
        xml = xml.replace(from, to);
    }
    form(xml)
}

/// A POST of `body` at the URL that receives the response.
fn request(body: &str) -> ModeRequest<'_> {
    ModeRequest {
        query: "",
        body: body.as_bytes(),
    }
}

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

/// Each fault of a response's shape refuses it with its exact code, where
/// spec 3.4 answers it: checks 1 to 3 before any client is known, checks 4
/// and 5 to the client. A response of the right shape is still refused: the
/// signature, check 6, is not read yet.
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

    let clock = ManualClock::starting_at(instant());
    let mode = build(
        &settings_toml(&[certificate_ending(2030, 1, 1)], ""),
        enterprise(),
    )
    .expect("the mode");
    let sign_in = SignInValue::new(SIGN_IN.to_owned());
    let good = form(response());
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
    // The form of [`response`] whose root declares `count - 2` more
    // namespaces, so that its declarations write `xmlns` `count` times,
    // and whose root also holds the attributes `extra`.
    let declaring = |count: usize, extra: &str| {
        let declarations = (2..count)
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
            "version 1.1",
            edited(&[(
                "ID=\"_response\" Version=\"2.0\"",
                "ID=\"_response\" Version=\"1.1\"",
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
        // Check 6 is not read yet.
        ("the right shape", good.clone(), Checked(SIGNATURE)),
    ];
    for (row, body, outcome) in cases {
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

/// At startup the mode warns once for each certificate past its last
/// instant and for each that ends within 30 days, naming the entry in the
/// exported message, and for no other. A warning never stops the start:
/// `started` returns nothing to stop it with.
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
    let last = day_start(2030, 6, 15);
    let thirty_days = std::time::Duration::from_hours(24 * 30);
    let nanosecond = std::time::Duration::from_nanos(1);
    let before = |instant: UnixNanos, span| instant.checked_sub(span).expect("in range");
    let after = |instant: UnixNanos, span| instant.checked_add(span).expect("in range");
    for (now, certificates, warnings) in [
        (
            before(before(last, thirty_days), nanosecond),
            vec![pem.clone()],
            vec![],
        ),
        (
            before(last, thirty_days),
            vec![pem.clone()],
            vec![FIRST_ENDING],
        ),
        (last, vec![pem.clone()], vec![FIRST_ENDING]),
        (after(last, nanosecond), vec![pem.clone()], vec![FIRST_PAST]),
        (
            after(last, nanosecond),
            vec![pem.clone(), later.clone()],
            vec![FIRST_PAST],
        ),
        (
            before(day_start(2031, 6, 15), thirty_days),
            vec![pem.clone(), later.clone()],
            vec![FIRST_PAST, SECOND_ENDING],
        ),
        (
            before(day_start(2031, 6, 15), thirty_days),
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

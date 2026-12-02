// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use std::time::Duration;

use coral_db::UnixNanos;
use coral_sign_in::RefusalCode;

use super::Signatures;
use crate::certificate::Certificate;
use crate::response::Response;
use crate::tests::keys::{OTHER_RSA_2048, P256, P384, P521, RSA_2048, RSA_3072, TestKey};
use crate::tests::{
    EXCLUSIVE, PREFIX_LIST, SIGNATURE_VALUE, changed, changed_once, dated_certificate, day_start,
    digested_response, instant, signed, signed_by, signed_each, signed_response,
};
use crate::{CERTIFICATE_EXPIRED, SIGNATURE};

/// Each digest holds over the element its signature covers, less that
/// signature, read whole: a change to what a signature covers refuses the
/// response, and a comment or a namespace that the form does not write
/// does not. The form writes a namespace on the prefix list even when
/// nothing uses it. Each edit replaces the first `from` in the document.
#[test]
fn digests_hold_over_what_each_signature_covers() {
    let signed = digested_response();
    let signature_value = format!("<ds:SignatureValue>{SIGNATURE_VALUE}</ds:SignatureValue>");
    let cases = [
        ("as signed", Vec::new(), Ok(())),
        (
            "a comment in the name",
            vec![("00u1abcd", "00u1<!-- a note -->abcd")],
            Ok(()),
        ),
        (
            "a namespace that nothing uses",
            vec![(
                "<saml:Assertion ",
                "<saml:Assertion xmlns:u=\"urn:example:u\" ",
            )],
            Ok(()),
        ),
        (
            "the response's own signature value",
            vec![(SIGNATURE_VALUE, "c2lnbmF0dXJm")],
            Ok(()),
        ),
        ("the name", vec![("00u1abcd", "00u1abce")], Err(SIGNATURE)),
        (
            "the response's destination",
            vec![("/auth/saml/acs\"", "/auth/saml/acz\"")],
            Err(SIGNATURE),
        ),
        (
            "a prefix bound again to another namespace",
            vec![(
                "<saml:Subject>",
                "<saml:Subject xmlns:saml=\"urn:example:o\">",
            )],
            Err(SIGNATURE),
        ),
        (
            "the namespace of a prefix on the list, which nothing uses",
            vec![(
                "xmlns:xs=\"http://www.w3.org/2001/XMLSchema\"",
                "xmlns:xs=\"urn:example:xs\"",
            )],
            Err(SIGNATURE),
        ),
        (
            "every signature value",
            vec![
                (
                    signature_value.as_str(),
                    "<ds:SignatureValue>c2lnbmF0dXJm</ds:SignatureValue>",
                ),
                (
                    signature_value.as_str(),
                    "<ds:SignatureValue>c2lnbmF0dXJm</ds:SignatureValue>",
                ),
            ],
            Err(SIGNATURE),
        ),
    ];
    for (case, edits, digests) in cases {
        let xml = changed_once(&signed, &edits);
        let response = Response::parse(&xml).expect("a response of the right shape");
        let assertion = response.assertion().expect("its assertion");
        let signatures = Signatures::read(assertion).expect("signatures of the one form");
        assert_eq!(signatures.digests_hold(), digests, "{case}");
    }
}

/// Asserts that `xml`, checked against `certificates` at `now`, `holds` or
/// is refused with its code, and that the assertion a holding response
/// gives is its own. A failure names `case`.
fn assert_verifies(
    xml: &str,
    certificates: &[String],
    now: UnixNanos,
    holds: Result<(), RefusalCode>,
    case: &str,
) {
    let response = Response::parse(xml).expect("a response of the right shape");
    let assertion = response.assertion().expect("its assertion");
    let certificates: Vec<Certificate> = certificates
        .iter()
        .map(|pem| Certificate::parse(pem).expect("a certificate"))
        .collect();
    let verified = Signatures::read(assertion)
        .expect("signatures of the one form")
        .verify(&certificates, now);
    assert_eq!(
        verified.map(|verified| verified.node()),
        holds.map(|()| assertion),
        "{case}"
    );
}

/// A response that a key of each kind signs, by a method it makes, holds
/// against that key's certificate, and against no other. `key.rs`'s tests
/// check each method of each kind of key.
#[test]
fn verifies_with_each_kind_of_key() {
    const MORE: &str = "http://www.w3.org/2001/04/xmldsig-more#";
    let cases: [(&TestKey, String); 5] = [
        (&RSA_2048, format!("{MORE}rsa-sha384")),
        (&RSA_3072, format!("{MORE}rsa-sha512")),
        (&P256, format!("{MORE}ecdsa-sha256")),
        (&P384, format!("{MORE}ecdsa-sha384")),
        (&P521, format!("{MORE}ecdsa-sha512")),
    ];
    let other = OTHER_RSA_2048.good_certificate();
    for (key, method) in cases {
        let xml = signed_by(key, &method);
        assert_verifies(&xml, &[key.good_certificate()], instant(), Ok(()), &method);
        assert_verifies(
            &xml,
            std::slice::from_ref(&other),
            instant(),
            Err(SIGNATURE),
            &format!("{method}, against another key"),
        );
    }
}

/// Each signature that the response holds must hold by the key of a
/// certificate in the settings, whichever one, and never by a certificate
/// in `KeyInfo`. Its value is over its `SignedInfo`, and its digest is
/// checked after its key.
#[test]
fn verifies_each_signature_that_exists() {
    let canonicalization = format!(r#"<ds:CanonicalizationMethod Algorithm="{EXCLUSIVE}"/>"#);
    let with_prefix_list = format!(
        r#"<ds:CanonicalizationMethod Algorithm="{EXCLUSIVE}">{PREFIX_LIST}</ds:CanonicalizationMethod>"#
    );
    let mine = RSA_2048.good_certificate();
    let other = OTHER_RSA_2048.good_certificate();
    // The other key's certificate as `KeyInfo` carries it: DER in base64.
    let other_in_key_info = other
        .lines()
        .filter(|line| !line.starts_with("-----"))
        .collect::<String>();
    let cases = [
        (
            "the response's alone",
            signed_each(None, Some(&RSA_2048)),
            vec![mine.clone()],
            Ok(()),
        ),
        (
            "the assertion's alone",
            signed_each(Some(&RSA_2048), None),
            vec![mine.clone()],
            Ok(()),
        ),
        (
            "each by another certificate",
            signed_each(Some(&OTHER_RSA_2048), Some(&RSA_2048)),
            vec![mine.clone(), other.clone()],
            Ok(()),
        ),
        (
            "the assertion's by a key not in the settings",
            signed_each(Some(&OTHER_RSA_2048), Some(&RSA_2048)),
            vec![mine.clone()],
            Err(SIGNATURE),
        ),
        (
            "the response's by a key not in the settings",
            signed_each(Some(&RSA_2048), Some(&OTHER_RSA_2048)),
            vec![mine.clone()],
            Err(SIGNATURE),
        ),
        (
            "signed by a key not in the settings, whose certificate is in KeyInfo",
            signed(
                &changed(&digested_response(), &[("MIIC", &other_in_key_info)]),
                [Some(&OTHER_RSA_2048), Some(&OTHER_RSA_2048)],
            ),
            vec![mine.clone()],
            Err(SIGNATURE),
        ),
        (
            "SignedInfo canonicalized with a prefix list, which the assertion's form writes",
            signed(
                &changed(
                    &digested_response(),
                    &[(canonicalization.as_str(), with_prefix_list.as_str())],
                ),
                [Some(&RSA_2048), Some(&RSA_2048)],
            ),
            vec![mine.clone()],
            Ok(()),
        ),
        (
            "SignedInfo changed after signing",
            changed_once(
                &signed_response(),
                &[("<ds:SignedInfo>", "<ds:SignedInfo> ")],
            ),
            vec![mine.clone()],
            Err(SIGNATURE),
        ),
        (
            "the name changed, and each digest computed again: no key holds",
            signed(
                &changed(&signed_response(), &[("00u1abcd", "00u1abce")]),
                [None, None],
            ),
            vec![mine.clone()],
            Err(SIGNATURE),
        ),
        (
            "the name changed after signing: every key holds, a digest does not",
            changed_once(&signed_response(), &[("00u1abcd", "00u1abce")]),
            vec![mine],
            Err(SIGNATURE),
        ),
    ];
    for (case, xml, certificates, holds) in cases {
        assert_verifies(&xml, &certificates, instant(), holds, case);
    }
}

/// The certificate whose key made the signature is inside its dates,
/// both ends included, with no skew. With two certificates, a signature
/// that a good one made holds.
#[test]
fn holds_inside_the_certificates_dates() {
    let (dated, first, last) = dated_certificate();
    let expired = RSA_2048.certificate((2020, 1, 1), (2025, 1, 1), Duration::ZERO);
    let good = RSA_2048.good_certificate();
    let other_good = OTHER_RSA_2048.good_certificate();
    let other_expired = OTHER_RSA_2048.certificate((2020, 1, 1), (2025, 1, 1), Duration::ZERO);
    let cases = [
        ("at its first instant", vec![dated.clone()], first, Ok(())),
        (
            "a second before its first instant",
            vec![dated.clone()],
            first
                .checked_sub(Duration::from_secs(1))
                .expect("an instant"),
            Err(CERTIFICATE_EXPIRED),
        ),
        (
            "on its last day",
            vec![dated.clone()],
            day_start(2030, 1, 1),
            Ok(()),
        ),
        ("at its last instant", vec![dated.clone()], last, Ok(())),
        (
            "half a second into the second of its last instant",
            vec![dated.clone()],
            last.saturating_add(Duration::from_millis(500)),
            Ok(()),
        ),
        (
            "the day after its last day: a second past its last instant",
            vec![dated],
            day_start(2030, 1, 2),
            Err(CERTIFICATE_EXPIRED),
        ),
        (
            "expired, beside a good one of another key",
            vec![expired.clone(), other_good.clone()],
            instant(),
            Err(CERTIFICATE_EXPIRED),
        ),
        (
            "good, after an expired one of another key",
            vec![other_expired, good.clone()],
            instant(),
            Ok(()),
        ),
        (
            "expired, then good, of the same key",
            vec![expired.clone(), good.clone()],
            instant(),
            Ok(()),
        ),
        (
            "good, then expired, of the same key",
            vec![good, expired],
            instant(),
            Ok(()),
        ),
        (
            "only another key's",
            vec![other_good],
            instant(),
            Err(SIGNATURE),
        ),
    ];
    let xml = signed_response();
    for (case, certificates, now, holds) in cases {
        assert_verifies(&xml, &certificates, now, holds, case);
    }
}

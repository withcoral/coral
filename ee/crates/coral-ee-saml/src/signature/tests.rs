// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use aws_lc_rs::digest;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use roxmltree::Document;

use super::{DSIG, Signatures, whole_text};
use crate::SIGNATURE;
use crate::canonical::{InclusivePrefixes, canonical_form};
use crate::response::{Response, parsing_options};
use crate::tests::{SIGNATURE_VALUE, response};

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
        let document = Document::parse_with_options(xml, parsing_options()).expect("XML");
        assert_eq!(
            whole_text(document.root_element()).as_deref(),
            text,
            "{case}"
        );
    }
}

/// The test's response with the digest of each signature computed: the
/// `Assertion`'s first, since the `Response`'s covers it.
fn signed() -> String {
    let mut xml = response();
    for id in ["_assertion", "_response"] {
        let (range, digest) = {
            let document = Document::parse_with_options(&xml, parsing_options()).expect("XML");
            let covers = document
                .descendants()
                .find(|node| node.attribute("ID") == Some(id))
                .expect("the signed element");
            let signature = covers
                .children()
                .find(|node| node.has_tag_name((DSIG, "Signature")))
                .expect("its signature");
            let value = signature
                .descendants()
                .find(|node| node.has_tag_name((DSIG, "DigestValue")))
                .and_then(|value| value.first_child())
                .expect("its digest value");
            // The prefix list of `signature!`'s canonicalization transform.
            let prefixes = InclusivePrefixes::parse("xs").expect("a prefix list");
            let form = canonical_form(covers, Some(signature), &prefixes).expect("its form");
            let digest = digest::digest(&digest::SHA256, form.as_bytes());
            (value.range(), STANDARD.encode(digest))
        };
        xml.replace_range(range, &digest);
    }
    xml
}

/// Each digest holds over the element its signature covers, less that
/// signature, read whole: a change to what a signature covers refuses the
/// response, and a comment or a namespace that the form does not write
/// does not. Each edit replaces the first `from` in the document.
#[test]
fn digests_hold_over_what_each_signature_covers() {
    let signed = signed();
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
        let mut xml = signed.clone();
        for (from, to) in edits {
            assert!(xml.contains(from), "{case}: {from}");
            xml = xml.replacen(from, to, 1);
        }
        let response = Response::parse(&xml).expect("a response of the right shape");
        let assertion = response.assertion().expect("its assertion");
        let signatures = Signatures::read(assertion).expect("signatures of the one form");
        assert_eq!(signatures.digests_hold(), digests, "{case}");
    }
}

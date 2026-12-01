// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

use roxmltree::Document;

use super::{Signatures, whole_text};
use crate::SIGNATURE;
use crate::response::{Response, parsing_options};
use crate::tests::{SIGNATURE_VALUE, changed_once, signed_response};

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

/// Each digest holds over the element its signature covers, less that
/// signature, read whole: a change to what a signature covers refuses the
/// response, and a comment or a namespace that the form does not write
/// does not. The form writes a namespace on the prefix list even when
/// nothing uses it. Each edit replaces the first `from` in the document.
#[test]
fn digests_hold_over_what_each_signature_covers() {
    let signed = signed_response();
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

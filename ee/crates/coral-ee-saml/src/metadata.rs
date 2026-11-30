// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! Coral's metadata document: what an Identity Provider needs to know of
//! Coral, at the URL that is Coral's entity ID.

use quick_xml::Writer;

/// The media type of a SAML metadata document.
pub(crate) const MEDIA_TYPE: &str = "application/samlmetadata+xml";

/// The metadata document of Coral at the entity ID `entity_id`, whose URL
/// `acs_url` receives the response. It holds no key, no `NameIDFormat`, no
/// logout service, no signature and no end date. `WantAssertionsSigned`
/// states a wish, not a rule.
///
/// # Panics
/// Only if writing to memory fails, which it never does, or if quick-xml
/// writes text that is not UTF-8, which it does not with the `&str` values
/// it is given.
pub(crate) fn document(entity_id: &str, acs_url: &str) -> String {
    let mut writer = Writer::new(Vec::new());
    writer
        .create_element("md:EntityDescriptor")
        .with_attributes([
            ("xmlns:md", "urn:oasis:names:tc:SAML:2.0:metadata"),
            ("entityID", entity_id),
        ])
        .write_inner_content(|writer| {
            writer
                .create_element("md:SPSSODescriptor")
                .with_attributes([
                    (
                        "protocolSupportEnumeration",
                        "urn:oasis:names:tc:SAML:2.0:protocol",
                    ),
                    ("AuthnRequestsSigned", "false"),
                    ("WantAssertionsSigned", "true"),
                ])
                .write_inner_content(|writer| {
                    writer
                        .create_element("md:AssertionConsumerService")
                        .with_attributes([
                            ("Binding", "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST"),
                            ("Location", acs_url),
                            ("index", "0"),
                            ("isDefault", "true"),
                        ])
                        .write_empty()
                        .map(drop)
                })
                .map(drop)
        })
        .expect("writing to memory does not fail");
    String::from_utf8(writer.into_inner()).expect("quick-xml writes the UTF-8 it is given")
}

// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! The request that begins a sign-in: an unsigned `AuthnRequest`, sent by
//! the HTTP-Redirect binding with no `RelayState`.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use coral_db::UnixNanos;
use coral_sign_in::SignInValue;
use flate2::Compression;
use flate2::write::DeflateEncoder;
use quick_xml::Writer;
use quick_xml::events::BytesText;
use url::Url;

use crate::{ASSERTION, POST_BINDING, PROTOCOL};

/// The URL that sends the browser to the Identity Provider with the
/// request of the sign-in `sign_in`, issued at `now`: `sign_in_url` with
/// `SAMLRequest`, the request deflated (RFC 1951) and in base64, added to
/// its query. Its ID is `_` and the sign-in's value, which the response
/// returns as `InResponseTo`. It asks for no `NameID` format and no way
/// of signing in: the Identity Provider's setup decides both.
///
/// # Panics
/// Only if writing or deflating to memory fails, which it never does.
pub(crate) fn redirect(
    sign_in_url: &Url,
    acs_url: &str,
    coral_entity_id: &str,
    sign_in: &SignInValue,
    now: UnixNanos,
) -> Url {
    // UTC, to the second.
    let instant = chrono::DateTime::from_timestamp_nanos(now.get())
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let id = format!("_{}", sign_in.as_str());
    let mut writer = Writer::new(DeflateEncoder::new(Vec::new(), Compression::default()));
    writer
        .create_element("samlp:AuthnRequest")
        .with_attributes([
            ("xmlns:samlp", PROTOCOL),
            ("xmlns:saml", ASSERTION),
            ("ID", id.as_str()),
            ("Version", "2.0"),
            ("IssueInstant", instant.as_str()),
            ("Destination", sign_in_url.as_str()),
            ("ProtocolBinding", POST_BINDING),
            ("AssertionConsumerServiceURL", acs_url),
        ])
        .write_inner_content(|writer| {
            writer
                .create_element("saml:Issuer")
                .write_text_content(BytesText::new(coral_entity_id))
                .map(drop)
        })
        .expect("writing to memory does not fail");
    let request = STANDARD.encode(
        writer
            .into_inner()
            .finish()
            .expect("writing to memory does not fail"),
    );
    let mut url = sign_in_url.clone();
    url.query_pairs_mut().append_pair("SAMLRequest", &request);
    url
}

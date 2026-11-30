// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! The request that begins a sign-in: an unsigned `AuthnRequest`, sent by
//! the HTTP-Redirect binding with no `RelayState`.

use std::io::Write;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use coral_db::UnixNanos;
use coral_sign_in::SignInValue;
use flate2::Compression;
use flate2::write::DeflateEncoder;
use quick_xml::Writer;
use quick_xml::events::BytesText;
use url::Url;

/// Where a request sends the browser, and what it names.
pub(crate) struct RequestTarget<'a> {
    /// The Identity Provider's `sign_in_url`.
    pub(crate) sign_in_url: &'a Url,
    /// Coral's URL that receives the response.
    pub(crate) acs_url: &'a str,
    /// Coral's entity ID.
    pub(crate) coral_entity_id: &'a str,
}

impl RequestTarget<'_> {
    /// The URL that sends the browser to the Identity Provider with the
    /// request of the sign-in `sign_in`, issued at `now`: `sign_in_url` with
    /// `SAMLRequest`, the request deflated (RFC 1951) and in base64, added to
    /// its query.
    ///
    /// # Errors
    /// Returns an error when the request cannot be written or deflated,
    /// which writing to memory never causes.
    pub(crate) fn redirect(&self, sign_in: &SignInValue, now: UnixNanos) -> std::io::Result<Url> {
        let mut deflater = DeflateEncoder::new(Vec::new(), Compression::default());
        self.write_authn_request(&mut Writer::new(&mut deflater), sign_in, now)?;
        let request = STANDARD.encode(deflater.finish()?);
        let mut url = self.sign_in_url.clone();
        url.query_pairs_mut().append_pair("SAMLRequest", &request);
        Ok(url)
    }

    /// Writes to `writer` the `AuthnRequest` of the sign-in `sign_in` at
    /// `now`. Its ID is `_` and the sign-in's value, which the response
    /// returns as `InResponseTo`. It asks for no `NameID` format and no way
    /// of signing in: the Identity Provider's setup decides both.
    fn write_authn_request(
        &self,
        writer: &mut Writer<impl Write>,
        sign_in: &SignInValue,
        now: UnixNanos,
    ) -> std::io::Result<()> {
        // UTC, to the second.
        let instant = chrono::DateTime::from_timestamp_nanos(now.get())
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let id = format!("_{}", sign_in.as_str());
        writer
            .create_element("samlp:AuthnRequest")
            .with_attributes([
                ("xmlns:samlp", "urn:oasis:names:tc:SAML:2.0:protocol"),
                ("xmlns:saml", "urn:oasis:names:tc:SAML:2.0:assertion"),
                ("ID", id.as_str()),
                ("Version", "2.0"),
                ("IssueInstant", instant.as_str()),
                ("Destination", self.sign_in_url.as_str()),
                (
                    "ProtocolBinding",
                    "urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST",
                ),
                ("AssertionConsumerServiceURL", self.acs_url),
            ])
            .write_inner_content(|writer| {
                writer
                    .create_element("saml:Issuer")
                    .write_text_content(BytesText::new(self.coral_entity_id))
                    .map(drop)
            })
            .map(drop)
    }
}

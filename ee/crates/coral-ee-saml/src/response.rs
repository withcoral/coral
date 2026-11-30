// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! The shape of a SAML response: checks 1 to 5 of spec 3.4. Each check
//! fails with the code of its refusal.

use std::collections::HashSet;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use roxmltree::{Document, Node, ParsingOptions};

use crate::{ENCRYPTED, MALFORMED, STATUS};

/// The namespace of the SAML protocol, which holds the `Response`.
const PROTOCOL: &str = "urn:oasis:names:tc:SAML:2.0:protocol";

/// The namespace of SAML assertions.
const ASSERTION: &str = "urn:oasis:names:tc:SAML:2.0:assertion";

/// The status of a response that signs a person in.
const SUCCESS: &str = "urn:oasis:names:tc:SAML:2.0:status:Success";

/// The length of a sign-in's random value: 32 bytes in base64url with no
/// padding.
const SIGN_IN_LEN: usize = 43;

/// Check 1: the XML of the response that `body`, a form, posts as its one
/// `SAMLResponse` field in base64. Other fields, such as `RelayState`, are
/// ignored. ASCII whitespace in the value is skipped, since an Identity
/// Provider may break it into lines.
pub(crate) fn xml(body: &[u8]) -> Result<String, &'static str> {
    let mut fields = url::form_urlencoded::parse(body)
        .filter(|(key, _)| key == "SAMLResponse")
        .map(|(_, value)| value);
    let (Some(value), None) = (fields.next(), fields.next()) else {
        return Err(MALFORMED);
    };
    let mut value = value.into_owned();
    value.retain(|char| !char.is_ascii_whitespace());
    let xml = STANDARD.decode(value).map_err(|_error| MALFORMED)?;
    String::from_utf8(xml).map_err(|_error| MALFORMED)
}

/// A response whose XML passed check 2.
pub(crate) struct Response<'input>(Document<'input>);

/// The request a response answers: check 3.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Request<'a> {
    /// The `Response` has no `InResponseTo`, so Coral did not ask for it.
    Unasked,
    /// The sign-in whose random value is this: the `InResponseTo` is `_`
    /// and the value.
    SignIn(&'a str),
    /// An `InResponseTo` that is no request of Coral's.
    Unknown,
}

impl<'input> Response<'input> {
    /// Check 2: `xml` parses with no DTD, its root is a `Response` of
    /// version 2.0, and no `ID` occurs twice.
    pub(crate) fn parse(xml: &'input str) -> Result<Self, &'static str> {
        let options = ParsingOptions {
            allow_dtd: false,
            ..ParsingOptions::default()
        };
        let document = Document::parse_with_options(xml, options).map_err(|_error| MALFORMED)?;
        let root = document.root_element();
        if !root.has_tag_name((PROTOCOL, "Response")) || root.attribute("Version") != Some("2.0") {
            return Err(MALFORMED);
        }
        // A signature names the element it covers by this `ID`.
        let mut ids = HashSet::new();
        if !document
            .descendants()
            .filter_map(|node| node.attribute("ID"))
            .all(|id| ids.insert(id))
        {
            return Err(MALFORMED);
        }
        Ok(Self(document))
    }

    fn root(&self) -> Node<'_, 'input> {
        self.0.root_element()
    }

    /// Check 3: the request that the `Response`'s `InResponseTo` names.
    pub(crate) fn request(&self) -> Request<'_> {
        let Some(id) = self.root().attribute("InResponseTo") else {
            return Request::Unasked;
        };
        id.strip_prefix('_')
            .filter(|value| {
                value.len() == SIGN_IN_LEN
                    && value
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            })
            .map_or(Request::Unknown, Request::SignIn)
    }

    /// Check 4: the `Response` has one `Status`, whose `StatusCode` is
    /// `Success`.
    pub(crate) fn status(&self) -> Result<(), &'static str> {
        let mut statuses = self
            .root()
            .children()
            .filter(|node| node.has_tag_name((PROTOCOL, "Status")));
        let (Some(status), None) = (statuses.next(), statuses.next()) else {
            return Err(STATUS);
        };
        let value = status
            .children()
            .find(|node| node.has_tag_name((PROTOCOL, "StatusCode")))
            .and_then(|code| code.attribute("Value"));
        if value == Some(SUCCESS) {
            Ok(())
        } else {
            Err(STATUS)
        }
    }

    /// Check 5: the one `Assertion` of the document, which must be a child
    /// of the `Response`. No `EncryptedAssertion` may occur anywhere.
    pub(crate) fn assertion(&self) -> Result<Node<'_, 'input>, &'static str> {
        if self
            .0
            .descendants()
            .any(|node| node.has_tag_name((ASSERTION, "EncryptedAssertion")))
        {
            return Err(ENCRYPTED);
        }
        let mut assertions = self
            .0
            .descendants()
            .filter(|node| node.has_tag_name((ASSERTION, "Assertion")));
        match (assertions.next(), assertions.next()) {
            (Some(assertion), None) if assertion.parent_element() == Some(self.root()) => {
                Ok(assertion)
            }
            _ => Err(MALFORMED),
        }
    }
}

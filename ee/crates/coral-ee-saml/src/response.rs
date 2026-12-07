// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! The shape of a SAML response: checks 1 to 5 of #3484. Each check
//! fails with the code of its refusal.

use std::collections::HashSet;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use coral_sign_in::RefusalCode;
use roxmltree::{Document, Node, NodeType, ParsingOptions};

use crate::{ASSERTION, ENCRYPTED, MALFORMED, PROTOCOL, STATUS};

/// The `StatusCode` value of a response that succeeded.
const SUCCESS: &str = "urn:oasis:names:tc:SAML:2.0:status:Success";

/// The most times a response's XML may write `xmlns`, in a namespace
/// declaration or anywhere else. A response declares about 20 namespaces.
const MAX_XMLNS: usize = 256;

/// Check 1: the XML of the response that `body`, a form, posts as its one
/// `SAMLResponse` field in base64. Other fields, such as `RelayState`, are
/// ignored. ASCII whitespace in the value is skipped, since an Identity
/// Provider may break it into lines.
pub(crate) fn xml(body: &[u8]) -> Result<String, RefusalCode> {
    let fields = url::form_urlencoded::parse(body)
        .filter(|(key, _)| key == "SAMLResponse")
        .map(|(_, value)| value);
    let value = only(fields).ok_or(MALFORMED)?.into_owned();
    let xml = decode_base64(value).ok_or(MALFORMED)?;
    String::from_utf8(xml).map_err(|_error| MALFORMED)
}

/// The bytes that `text` writes in base64, with its ASCII whitespace
/// skipped. `None` when it is not base64.
pub(crate) fn decode_base64(mut text: String) -> Option<Vec<u8>> {
    text.retain(|character| !character.is_ascii_whitespace());
    STANDARD.decode(text).ok()
}

/// A response whose XML passed check 2.
pub(crate) struct Response<'input>(Document<'input>);

/// The request a response answers: check 3. No `Debug`, since it holds a
/// sign-in's value, which `SignInValue` keeps out of logs.
#[derive(PartialEq, Eq)]
pub(crate) enum Request<'a> {
    /// The `Response` has no `InResponseTo`, so Coral did not ask for it.
    Unasked,
    /// The sign-in that the `InResponseTo` names: `_` and this value. Core
    /// finds no cookie for a value that is not a live sign-in's.
    SignIn(&'a str),
    /// An `InResponseTo` that is not `_` followed by a value.
    Unknown,
}

impl<'input> Response<'input> {
    /// Check 2: `xml` writes `xmlns` at most [`MAX_XMLNS`] times and never
    /// `:xmlns` before an `=`, parses with no DTD, no element declares the
    /// default namespace twice, its root is a `Response` of version 2.0,
    /// and no two elements share an [`id`].
    pub(crate) fn parse(xml: &'input str) -> Result<Self, RefusalCode> {
        // `roxmltree` 0.21.2 copies in-scope namespaces per element
        // (`parse.rs:958`), misparses `p:xmlns="..."` as a default namespace,
        // and skips duplicate checks on `xmlns="..."` (`parse.rs:818-831`).
        if xml.matches("xmlns").nth(MAX_XMLNS).is_some() || names_prefixed_xmlns(xml) {
            return Err(MALFORMED);
        }
        let document =
            Document::parse_with_options(xml, parsing_options()).map_err(|_error| MALFORMED)?;
        if document.descendants().any(|node| {
            node.namespaces()
                .filter(|namespace| namespace.name().is_none())
                .nth(1)
                .is_some()
        }) {
            return Err(MALFORMED);
        }
        let root = document.root_element();
        if !root.has_tag_name((PROTOCOL, "Response")) || attribute(root, "Version") != Some("2.0") {
            return Err(MALFORMED);
        }
        // A signature names the element it covers by this `ID`.
        let mut ids = HashSet::new();
        if !document
            .descendants()
            .filter_map(id)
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
        let Some(id) = attribute(self.root(), "InResponseTo") else {
            return Request::Unasked;
        };
        sign_in_named(id).map_or(Request::Unknown, Request::SignIn)
    }

    /// The `Response`'s `Issuer`, if it has one.
    pub(crate) fn issuer(&self) -> Result<Option<Node<'_, 'input>>, TooMany> {
        at_most_one(children_named(self.root(), ASSERTION, "Issuer"))
    }

    /// The `Response`'s `Destination`, if it has one.
    pub(crate) fn destination(&self) -> Option<&str> {
        attribute(self.root(), "Destination")
    }

    /// Check 4: the `Response` has one `Status`, which has one
    /// `StatusCode`, whose value is `Success`.
    pub(crate) fn status(&self) -> Result<(), RefusalCode> {
        let value = only_child(self.root(), PROTOCOL, "Status")
            .and_then(|status| only_child(status, PROTOCOL, "StatusCode"))
            .and_then(|code| attribute(code, "Value"));
        if value == Some(SUCCESS) {
            Ok(())
        } else {
            Err(STATUS)
        }
    }

    /// Check 5: the one `Assertion` of the document, which must be a child
    /// of the `Response` in the SAML 2.0 namespace. No `EncryptedAssertion`
    /// may occur anywhere. Both count in any namespace (a name with no
    /// namespace matches the local name), so the assertion that the later
    /// checks read is the document's only one.
    pub(crate) fn assertion(&self) -> Result<Node<'_, 'input>, RefusalCode> {
        if self
            .0
            .descendants()
            .any(|node| node.has_tag_name("EncryptedAssertion"))
        {
            return Err(ENCRYPTED);
        }
        only(
            self.0
                .descendants()
                .filter(|node| node.has_tag_name("Assertion")),
        )
        .filter(|assertion| {
            assertion.has_tag_name((ASSERTION, "Assertion"))
                && assertion.parent_element() == Some(self.root())
        })
        .ok_or(MALFORMED)
    }
}

/// `xml` writes `:xmlns`, then whitespace or none, then `=`, anywhere in
/// its text: as an attribute named `xmlns` with a prefix, or in a value.
fn names_prefixed_xmlns(xml: &str) -> bool {
    xml.match_indices(":xmlns").any(|(at, found)| {
        xml.get(at + found.len()..).is_some_and(|rest| {
            rest.trim_start_matches(|character: char| character.is_ascii_whitespace())
                .starts_with('=')
        })
    })
}

/// The value of `node`'s attribute `name` with no namespace. An attribute
/// of that name in another namespace is another attribute. Use it in place
/// of `Node::attribute`, whose bare name matches any namespace.
pub(crate) fn attribute<'a>(node: Node<'a, '_>, name: &str) -> Option<&'a str> {
    node.attributes()
        .find(|attribute| attribute.namespace().is_none() && attribute.name() == name)
        .map(|attribute| attribute.value())
}

/// The `ID` of `node`: its attribute `ID` with no namespace.
pub(crate) fn id<'a>(node: Node<'a, '_>) -> Option<&'a str> {
    attribute(node, "ID")
}

/// The whole text of `element`: each of its text children, joined, with its
/// comments skipped. `None` when it holds an element or a processing
/// instruction. A value is read with it, never with `Node::text`, which
/// gives only the first text child.
pub(crate) fn whole_text(element: Node<'_, '_>) -> Option<String> {
    let mut text = String::new();
    for child in element.children() {
        match child.node_type() {
            NodeType::Text => text.push_str(child.text().unwrap_or_default()),
            NodeType::Comment => {}
            NodeType::Root | NodeType::Element | NodeType::PI => return None,
        }
    }
    Some(text)
}

/// The options of check 2's parse: no DTD.
pub(crate) fn parsing_options<'input>() -> ParsingOptions<'input> {
    ParsingOptions {
        allow_dtd: false,
        ..ParsingOptions::default()
    }
}

/// The sign-in that a request ID names: the value after its `_`, or `None`
/// when it is not `_` followed by a value.
pub(crate) fn sign_in_named(id: &str) -> Option<&str> {
    id.strip_prefix('_').filter(|value| !value.is_empty())
}

/// The children of `parent` named `name` in the namespace `namespace`.
pub(crate) fn children_named<'a, 'input>(
    parent: Node<'a, 'input>,
    namespace: &'static str,
    name: &'static str,
) -> impl Iterator<Item = Node<'a, 'input>> {
    parent
        .children()
        .filter(move |node| node.has_tag_name((namespace, name)))
}

/// The one child of `parent` named `name` in the namespace `namespace`, or
/// `None` when it has none or more than one.
pub(crate) fn only_child<'a, 'input>(
    parent: Node<'a, 'input>,
    namespace: &'static str,
    name: &'static str,
) -> Option<Node<'a, 'input>> {
    only(children_named(parent, namespace, name))
}

/// The one item of `items`, or `None` when it has none or more than one.
fn only<T>(items: impl Iterator<Item = T>) -> Option<T> {
    at_most_one(items).ok().flatten()
}

/// More than one item, where at most one may be.
pub(crate) struct TooMany;

/// The one item of `items`, if it has one.
///
/// # Errors
/// [`TooMany`] when it has more than one.
pub(crate) fn at_most_one<T>(mut items: impl Iterator<Item = T>) -> Result<Option<T>, TooMany> {
    let first = items.next();
    match items.next() {
        None => Ok(first),
        Some(_) => Err(TooMany),
    }
}

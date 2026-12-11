// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! The exclusive canonical form of a signed element: Exclusive XML
//! Canonicalization 1.0, without comments, as XML Signature applies it to
//! one element less its enveloped `Signature`. The signature's digest is
//! computed over these bytes.
//!
//! The form reads the tree that check 2 parsed, and parses nothing again.
//! It walks the tree through its links, with no recursion, so the depth of
//! a document costs memory and no stack.
//!
//! The rules, from Canonical XML 1.0 and the exclusive changes to it:
//!
//! - Each element is a start tag and an end tag, with its name as the input
//!   wrote it, and whitespace inside tags normalized.
//! - A namespace declaration is written on an element that uses its prefix,
//!   in its own name or an attribute's, unless an open element already
//!   declared that prefix with that value. A prefix inside an attribute value
//!   is no use. A prefix on the `InclusiveNamespaces` list is written where
//!   it is in scope, used or not, and `#default` lists the default
//!   namespace. `xmlns=""` ends a default that an open element declared. The
//!   `xml` prefix is never declared.
//! - Declarations sort by prefix, the default first; attributes then sort
//!   by namespace, then name, with no namespace first.
//! - An `xml:` attribute is written only where the element holds it.
//! - Values and text are escaped as the rules say; comments are dropped.
//!
//! The form fails where it would write a relative namespace URI, a prefix
//! bound to no namespace, one prefix with two values on one element, or a
//! name with an empty prefix, and once it passes [`MAX_FORM`] bytes.

use std::collections::{HashMap, HashSet};

use coral_sign_in::RefusalCode;
use roxmltree::{NS_XML_URI, Node, NodeType};

use crate::SIGNATURE;

/// The longest canonical form, in bytes: 1 MiB.
const MAX_FORM: usize = 1024 * 1024;

/// The most tokens a prefix list may hold.
const MAX_PREFIXES: usize = 256;

/// The prefixes that an `InclusiveNamespaces` element lists: those that
/// the form writes wherever they are in scope.
#[derive(Default)]
pub(crate) struct InclusivePrefixes<'a> {
    /// `#default` is listed.
    default: bool,
    prefixes: HashSet<&'a str>,
}

impl<'a> InclusivePrefixes<'a> {
    /// The prefixes of a `PrefixList` value: separated by whitespace, with
    /// `#default` for the default namespace. `None` when it holds more than
    /// [`MAX_PREFIXES`] tokens, or a token that can name no prefix: one that
    /// holds `:`, begins with `#`, or is `xml` or `xmlns`. A prefix that is
    /// not in scope never matches, so it is ignored.
    pub(crate) fn parse(list: &'a str) -> Option<Self> {
        let mut inclusive = Self::default();
        for (count, token) in list.split_ascii_whitespace().enumerate() {
            if count == MAX_PREFIXES {
                return None;
            }
            if token == "#default" {
                inclusive.default = true;
            } else if token.contains(':')
                || token.starts_with('#')
                || matches!(token, "xml" | "xmlns")
            {
                return None;
            } else {
                inclusive.prefixes.insert(token);
            }
        }
        Some(inclusive)
    }

    /// The prefix, `None` for the default namespace, is listed.
    fn contains(&self, prefix: Option<&str>) -> bool {
        prefix.map_or(self.default, |prefix| self.prefixes.contains(&prefix))
    }

    fn is_empty(&self) -> bool {
        !self.default && self.prefixes.is_empty()
    }
}

/// The exclusive canonical form, without comments, of `element` and all it
/// holds, less `omitted` and all it holds. `omitted` is the enveloped
/// `Signature`; the form of a `SignedInfo` omits nothing.
///
/// # Errors
/// `saml_signature`, where the form would write a relative namespace URI,
/// a prefix bound to no namespace, one prefix with two values on one
/// element, or a name with an empty prefix, and once it passes
/// [`MAX_FORM`] bytes.
pub(crate) fn canonical_form(
    element: Node<'_, '_>,
    omitted: Option<Node<'_, '_>>,
    inclusive: &InclusivePrefixes<'_>,
) -> Result<String, RefusalCode> {
    let mut canonicalizer = Canonicalizer {
        source: element.document().input_text(),
        inclusive,
        text: String::with_capacity(element.range().len()),
        // The default namespace starts empty, and the `xml` prefix is bound
        // from the start, so it is never declared.
        declared: HashMap::from([(None, ""), (Some("xml"), NS_XML_URI)]),
        undo: Vec::new(),
        open: Vec::new(),
    };
    canonicalizer.start(element)?;
    let mut next = element.first_child();
    while !canonicalizer.open.is_empty() {
        next = match next {
            Some(node) if Some(node) == omitted => node.next_sibling(),
            Some(node) if node.is_element() => {
                canonicalizer.start(node)?;
                node.first_child()
            }
            Some(node) => {
                canonicalizer.leaf(node);
                node.next_sibling()
            }
            // The last child of the open element is done: close it, and go
            // on after it. The loop ends once `element` is closed.
            None => canonicalizer.end().and_then(|closed| closed.next_sibling()),
        };
        // A check after each step of the walk stops the form within one
        // node of the size.
        if canonicalizer.text.len() > MAX_FORM {
            return Err(SIGNATURE);
        }
    }
    Ok(canonicalizer.text)
}

/// Writes the canonical form, one node at a time.
struct Canonicalizer<'a, 'input, 'list> {
    /// The input, from which each name is read as it was written.
    source: &'input str,
    inclusive: &'list InclusivePrefixes<'list>,
    text: String,
    /// The value that open elements last declared for each prefix, `None`
    /// for the default namespace.
    declared: HashMap<Option<&'a str>, &'a str>,
    /// Each change to `declared` with the value it replaced, to restore
    /// when the element that made it closes.
    undo: Vec<(Option<&'a str>, Option<&'a str>)>,
    open: Vec<Open<'a, 'input>>,
}

/// An element whose end tag is not written yet.
struct Open<'a, 'input> {
    element: Node<'a, 'input>,
    /// Its name as written.
    name: &'input str,
    /// The length of `undo` before its start tag.
    mark: usize,
}

/// An attribute as the form writes it.
struct Attribute<'a, 'input> {
    /// Its namespace, empty for none.
    namespace: &'a str,
    local: &'input str,
    /// Its name as written.
    name: &'input str,
    value: &'a str,
}

impl<'a, 'input: 'a> Canonicalizer<'a, 'input, '_> {
    /// Writes the start tag of `element` and opens it.
    fn start(&mut self, element: Node<'a, 'input>) -> Result<(), RefusalCode> {
        let name = written_name(self.source, element.range().start + 1)?;
        let prefix = prefix_of(name, element.tag_name().name())?;
        let mut used = vec![(prefix, element.tag_name().namespace().unwrap_or(""))];
        let mut attributes = Vec::new();
        for attribute in element.attributes() {
            let attribute = Attribute {
                namespace: attribute.namespace().unwrap_or(""),
                local: attribute.name(),
                name: written_name(self.source, attribute.range().start)?,
                value: attribute.value(),
            };
            if let Some(prefix) = prefix_of(attribute.name, attribute.local)? {
                used.push((Some(prefix), attribute.namespace));
            }
            attributes.push(attribute);
        }
        if !self.inclusive.is_empty() {
            used.extend(
                element
                    .namespaces()
                    .filter(|namespace| self.inclusive.contains(namespace.name()))
                    .map(|namespace| (namespace.name(), namespace.uri())),
            );
        }
        // A prefix used twice comes twice with one value, and the second is
        // already declared. An element that gives one prefix two values
        // fails.
        used.sort_unstable();
        if used.windows(2).any(|pair| {
            matches!(pair, [(prefix, value), (next, next_value)] if prefix == next && value != next_value)
        }) {
            return Err(SIGNATURE);
        }
        attributes.sort_unstable_by_key(|attribute| (attribute.namespace, attribute.local));

        self.open.push(Open {
            element,
            name,
            mark: self.undo.len(),
        });
        self.text.push('<');
        self.text.push_str(name);
        for (prefix, value) in used {
            if self.declared.get(&prefix) == Some(&value) {
                continue;
            }
            // Only the default may be empty: that is `xmlns=""`.
            if !has_scheme(value) && (prefix.is_some() || !value.is_empty()) {
                return Err(SIGNATURE);
            }
            self.text.push_str(" xmlns");
            if let Some(prefix) = prefix {
                self.text.push(':');
                self.text.push_str(prefix);
            }
            self.attribute_value(value);
            let previous = self.declared.insert(prefix, value);
            self.undo.push((prefix, previous));
        }
        for attribute in attributes {
            self.text.push(' ');
            self.text.push_str(attribute.name);
            self.attribute_value(attribute.value);
        }
        self.text.push('>');
        Ok(())
    }

    /// Writes the end tag of the last open element, undoes its namespace
    /// declarations, and returns it.
    fn end(&mut self) -> Option<Node<'a, 'input>> {
        let open = self.open.pop()?;
        self.text.push_str("</");
        self.text.push_str(open.name);
        self.text.push('>');
        while self.undo.len() > open.mark
            && let Some((prefix, previous)) = self.undo.pop()
        {
            match previous {
                Some(value) => self.declared.insert(prefix, value),
                None => self.declared.remove(&prefix),
            };
        }
        Some(open.element)
    }

    /// Writes text or a processing instruction. A comment writes nothing.
    fn leaf(&mut self, node: Node<'_, '_>) {
        match node.node_type() {
            NodeType::Text => {
                for character in node.text().unwrap_or_default().chars() {
                    match character {
                        '&' => self.text.push_str("&amp;"),
                        '<' => self.text.push_str("&lt;"),
                        '>' => self.text.push_str("&gt;"),
                        '\r' => self.text.push_str("&#xD;"),
                        character => self.text.push(character),
                    }
                }
            }
            NodeType::PI => {
                if let Some(instruction) = node.pi() {
                    self.text.push_str("<?");
                    self.text.push_str(instruction.target);
                    if let Some(value) = instruction.value.filter(|value| !value.is_empty()) {
                        // The parse keeps an instruction's line ends as
                        // written; the form has each as one line feed.
                        self.text.push(' ');
                        self.text
                            .push_str(&value.replace("\r\n", "\n").replace('\r', "\n"));
                    }
                    self.text.push_str("?>");
                }
            }
            NodeType::Root | NodeType::Element | NodeType::Comment => {}
        }
    }

    /// Writes `="value"`, escaped as an attribute's value.
    fn attribute_value(&mut self, value: &str) {
        self.text.push_str("=\"");
        for character in value.chars() {
            match character {
                '&' => self.text.push_str("&amp;"),
                '<' => self.text.push_str("&lt;"),
                '"' => self.text.push_str("&quot;"),
                '\t' => self.text.push_str("&#x9;"),
                '\n' => self.text.push_str("&#xA;"),
                '\r' => self.text.push_str("&#xD;"),
                character => self.text.push(character),
            }
        }
        self.text.push('"');
    }
}

/// The name that starts at byte `start` of `source`, as the input wrote it.
/// A name ends before whitespace, `=`, `/` or `>`.
fn written_name(source: &str, start: usize) -> Result<&str, RefusalCode> {
    source
        .get(start..)
        .and_then(|rest| {
            rest.split(|character: char| {
                character.is_ascii_whitespace() || matches!(character, '=' | '/' | '>')
            })
            .next()
        })
        .ok_or(SIGNATURE)
}

/// The prefix of `name`, as written, whose local part the parse found to
/// be `local`. A name that does not end so is refused.
fn prefix_of<'n>(name: &'n str, local: &str) -> Result<Option<&'n str>, RefusalCode> {
    match name.strip_suffix(local) {
        Some("") => Ok(None),
        Some(rest) => rest
            .strip_suffix(':')
            .filter(|prefix| !prefix.is_empty())
            .map(Some)
            .ok_or(SIGNATURE),
        None => Err(SIGNATURE),
    }
}

/// `uri` begins with a scheme (RFC 3986): a letter, then letters, digits,
/// `+`, `-` or `.`, then `:`. A relative URI has none.
fn has_scheme(uri: &str) -> bool {
    uri.split_once(':').is_some_and(|(scheme, _)| {
        let mut characters = scheme.chars();
        characters
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic())
            && characters.all(|character| {
                character.is_ascii_alphanumeric() || matches!(character, '+' | '-' | '.')
            })
    })
}

#[cfg(test)]
mod tests;

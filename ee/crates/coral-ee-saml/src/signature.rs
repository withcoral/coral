// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! The signatures of a response: where each may be, its one form, its
//! algorithms, its key and its digest (#3486, #3487).
//!
//! - A `Signature` is accepted only as a child of the `Response` or of the
//!   `Assertion`: one at most for each, and one at least in all. A
//!   `Signature` anywhere else, in any namespace, refuses the response.
//! - Each holds one `SignedInfo` with one `Reference`, whose `URI` is `#`
//!   and the `ID`, with no namespace, of the element that holds the
//!   signature. Its transforms
//!   are the enveloped signature and exclusive canonicalization, in that
//!   order. Exclusive canonicalization, there and as the canonicalization
//!   method, may list prefixes in one `InclusiveNamespaces`, in the
//!   namespace of exclusive canonicalization.
//! - Every other element of a signature is in the XML Signature namespace,
//!   in the order of its schema. They hold no other element, no comment,
//!   and no text but whitespace. `KeyInfo` may follow `SignatureValue`, and
//!   is never read.
//! - A base64 value is the whole text of its element, which holds no
//!   comment, with its whitespace removed.
//! - The digest is SHA-256, SHA-384 or SHA-512, and the signature method
//!   one of those that [`Method`] names. Each signature's form is read
//!   whole, in document order, before its two algorithms are named, and
//!   every form and every algorithm before any key is used.
//! - The signature value is checked over the canonical form of
//!   `SignedInfo` with the key of a certificate in the settings only. A
//!   certificate whose key verifies it is inside its dates. Every
//!   signature's key is checked before any digest is computed.
//! - The digest is that of the canonical form of the element the signature
//!   covers, less the signature.
//! - Only once every signature holds is the assertion given to the checks
//!   that read it, as a [`VerifiedAssertion`].

use aws_lc_rs::digest;
use coral_db::UnixNanos;
use roxmltree::Node;

use crate::canonical::{InclusivePrefixes, canonical_form};
use crate::certificate::Certificate;
use crate::key::Method;
use crate::response;
use crate::{CERTIFICATE_EXPIRED, SIGNATURE, SIGNATURE_ALGORITHM};

/// The namespace of XML Signature.
const DSIG: &str = "http://www.w3.org/2000/09/xmldsig#";

/// Exclusive XML Canonicalization 1.0, without comments. It also names the
/// namespace of `InclusiveNamespaces`.
const EXCLUSIVE: &str = "http://www.w3.org/2001/10/xml-exc-c14n#";

/// The enveloped signature transform.
const ENVELOPED: &str = "http://www.w3.org/2000/09/xmldsig#enveloped-signature";

/// The digests that Coral accepts.
const SHA256: &str = "http://www.w3.org/2001/04/xmlenc#sha256";
const SHA384: &str = "http://www.w3.org/2001/04/xmldsig-more#sha384";
const SHA512: &str = "http://www.w3.org/2001/04/xmlenc#sha512";

/// The signatures of a response, in document order, each of the one form,
/// and the assertion of that response.
pub(crate) struct Signatures<'a, 'input> {
    assertion: Node<'a, 'input>,
    signatures: Vec<Signature<'a, 'input>>,
}

/// The assertion of a response whose every signature holds: its key, its
/// certificate's dates and its digest. Only [`Signatures::verify`] builds
/// one, so the checks of the assertion read only an assertion that a
/// signature covers. They read each value with [`response::whole_text`],
/// along exact paths of children, and nothing outside this node.
pub(crate) struct VerifiedAssertion<'a, 'input> {
    assertion: Node<'a, 'input>,
}

impl<'a, 'input> VerifiedAssertion<'a, 'input> {
    /// The `Assertion`.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the checks of the assertion read it")
    )]
    pub(crate) fn node(&self) -> Node<'a, 'input> {
        self.assertion
    }
}

/// One signature, of the one form.
struct Signature<'a, 'input> {
    /// The element that it covers: the `Response` or the `Assertion`.
    covers: Node<'a, 'input>,
    /// The `Signature` itself, which the canonical form of `covers` leaves
    /// out.
    element: Node<'a, 'input>,
    /// The prefix list of the `Reference`'s canonicalization transform.
    reference_prefixes: InclusivePrefixes<'a>,
    /// The `Reference`'s digest algorithm.
    digest: &'static digest::Algorithm,
    /// The `Reference`'s `DigestValue`, decoded.
    digest_value: Vec<u8>,
    /// The `SignedInfo`, over which the signature value is computed.
    signed_info: Node<'a, 'input>,
    /// The prefix list of `SignedInfo`'s `CanonicalizationMethod`.
    signed_info_prefixes: InclusivePrefixes<'a>,
    /// The `SignatureMethod`.
    method: Method,
    /// The `SignatureValue`, decoded.
    value: Vec<u8>,
}

impl<'a, 'input> Signatures<'a, 'input> {
    /// Each signature of the response whose assertion is `assertion`, the
    /// child of its root, where it may be and of the one form.
    ///
    /// # Errors
    /// `saml_signature`, or `saml_signature_algorithm` for a digest or a
    /// signature method that Coral does not accept.
    pub(crate) fn read(assertion: Node<'a, 'input>) -> Result<Self, &'static str> {
        let root = assertion.document().root_element();
        let mut placed: Vec<(Node<'a, 'input>, Node<'a, 'input>)> = Vec::new();
        for element in root
            .descendants()
            .filter(|node| node.has_tag_name("Signature"))
        {
            let holder = element
                .parent_element()
                .filter(|parent| *parent == root || *parent == assertion)
                .filter(|parent| placed.iter().all(|(_, held)| held != parent));
            match holder {
                Some(holder) if element.has_tag_name((DSIG, "Signature")) => {
                    placed.push((element, holder));
                }
                _ => return Err(SIGNATURE),
            }
        }
        if placed.is_empty() {
            return Err(SIGNATURE);
        }
        let signatures = placed
            .into_iter()
            .map(|(element, covers)| Signature::read(element, covers))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            assertion,
            signatures,
        })
    }

    /// The assertion, once every signature holds: first the key and the
    /// dates of each, against `certificates` at `now`, then the digest of
    /// each.
    ///
    /// # Errors
    /// `saml_signature`, or `saml_certificate_expired` for a signature that
    /// only a certificate outside its dates verifies.
    pub(crate) fn verify(
        self,
        certificates: &[Certificate],
        now: UnixNanos,
    ) -> Result<VerifiedAssertion<'a, 'input>, &'static str> {
        for signature in &self.signatures {
            signature.key_holds(certificates, now)?;
        }
        self.digests_hold()?;
        Ok(VerifiedAssertion {
            assertion: self.assertion,
        })
    }

    /// The digest of each signature holds: that of the canonical form of
    /// the element it covers, less the signature.
    ///
    /// # Errors
    /// `saml_signature`.
    fn digests_hold(&self) -> Result<(), &'static str> {
        for signature in &self.signatures {
            let form = canonical_form(
                signature.covers,
                Some(signature.element),
                &signature.reference_prefixes,
            )?;
            if digest::digest(signature.digest, form.as_bytes()).as_ref() != signature.digest_value
            {
                return Err(SIGNATURE);
            }
        }
        Ok(())
    }
}

impl<'a, 'input> Signature<'a, 'input> {
    /// The signature `element`, held by `covers`, of the one form.
    fn read(element: Node<'a, 'input>, covers: Node<'a, 'input>) -> Result<Self, &'static str> {
        attributes(element, &["Id"])?;
        let mut parts = elements(element);
        let [signed_info, signature_value] = take(&mut parts, ["SignedInfo", "SignatureValue"])?;
        // `KeyInfo` may follow `SignatureValue`, and is never read.
        if let Some(key) = parts.next()
            && (!key?.has_tag_name((DSIG, "KeyInfo")) || parts.next().is_some())
        {
            return Err(SIGNATURE);
        }
        attributes(signed_info, &["Id"])?;
        let [canonicalization, signature_method, reference] = named(
            signed_info,
            ["CanonicalizationMethod", "SignatureMethod", "Reference"],
        )?;
        let signed_info_prefixes = exclusive(canonicalization)?;
        let signature_method = leaf_algorithm(signature_method)?;

        attributes(reference, &["URI", "Id"])?;
        let id = response::id(covers)
            .filter(|id| !id.is_empty())
            .ok_or(SIGNATURE)?;
        if response::attribute(reference, "URI").and_then(|uri| uri.strip_prefix('#')) != Some(id) {
            return Err(SIGNATURE);
        }
        let [transforms, digest_method, digest_value] =
            named(reference, ["Transforms", "DigestMethod", "DigestValue"])?;
        attributes(transforms, &[])?;
        let [enveloped, canonical] = named(transforms, ["Transform", "Transform"])?;
        if leaf_algorithm(enveloped)? != ENVELOPED {
            return Err(SIGNATURE);
        }
        let reference_prefixes = exclusive(canonical)?;
        let digest = leaf_algorithm(digest_method)?;
        attributes(digest_value, &[])?;
        let digest_value = base64_value(digest_value)?;
        attributes(signature_value, &["Id"])?;
        let signature_value = base64_value(signature_value)?;

        let digest = digest_named(digest).ok_or(SIGNATURE_ALGORITHM)?;
        let method = Method::named(signature_method).ok_or(SIGNATURE_ALGORITHM)?;
        if digest_value.len() != digest.output_len() {
            return Err(SIGNATURE);
        }
        Ok(Self {
            covers,
            element,
            reference_prefixes,
            digest,
            digest_value,
            signed_info,
            signed_info_prefixes,
            method,
            value: signature_value,
        })
    }

    /// A certificate in `certificates` whose key made this signature's
    /// value is inside its dates at `now`. A good one that verifies wins,
    /// whichever their order.
    ///
    /// # Errors
    /// `saml_certificate_expired` when only a certificate outside its dates
    /// verifies the value, `saml_signature` when none does.
    fn key_holds(&self, certificates: &[Certificate], now: UnixNanos) -> Result<(), &'static str> {
        let signed = canonical_form(self.signed_info, None, &self.signed_info_prefixes)?;
        let mut refused = SIGNATURE;
        for certificate in certificates {
            if certificate.verifies(self.method, signed.as_bytes(), &self.value) {
                if certificate.inside_dates(now) {
                    return Ok(());
                }
                refused = CERTIFICATE_EXPIRED;
            }
        }
        Err(refused)
    }
}

/// The element children of `element`, in order. Anything else that it
/// holds but whitespace is an error.
fn elements<'a, 'input>(
    element: Node<'a, 'input>,
) -> impl Iterator<Item = Result<Node<'a, 'input>, &'static str>> {
    element
        .children()
        .filter(|child| {
            !(child.is_text()
                && child
                    .text()
                    .is_some_and(|text| text.trim_ascii().is_empty()))
        })
        .map(|child| {
            if child.is_element() {
                Ok(child)
            } else {
                Err(SIGNATURE)
            }
        })
}

/// The next of `children`, which are the XML Signature elements `names`, in
/// order.
fn take<'a, 'input, const N: usize>(
    children: &mut impl Iterator<Item = Result<Node<'a, 'input>, &'static str>>,
    names: [&str; N],
) -> Result<[Node<'a, 'input>; N], &'static str> {
    let mut taken = Vec::with_capacity(N);
    for name in names {
        match children.next() {
            Some(Ok(child)) if child.has_tag_name((DSIG, name)) => taken.push(child),
            _ => return Err(SIGNATURE),
        }
    }
    taken.try_into().map_err(|_taken| SIGNATURE)
}

/// The element children of `element`, which are the XML Signature elements
/// `names`, in order, and no other.
fn named<'a, 'input, const N: usize>(
    element: Node<'a, 'input>,
    names: [&str; N],
) -> Result<[Node<'a, 'input>; N], &'static str> {
    let mut children = elements(element);
    let taken = take(&mut children, names)?;
    if children.next().is_some() {
        Err(SIGNATURE)
    } else {
        Ok(taken)
    }
}

/// Each attribute of `element` has no namespace and is one of `allowed`.
fn attributes(element: Node<'_, '_>, allowed: &[&str]) -> Result<(), &'static str> {
    if element
        .attributes()
        .all(|attribute| attribute.namespace().is_none() && allowed.contains(&attribute.name()))
    {
        Ok(())
    } else {
        Err(SIGNATURE)
    }
}

/// The `Algorithm` of `element`, which holds no other attribute.
fn algorithm<'a>(element: Node<'a, '_>) -> Result<&'a str, &'static str> {
    attributes(element, &["Algorithm"])?;
    response::attribute(element, "Algorithm").ok_or(SIGNATURE)
}

/// The `Algorithm` of `element`, which holds no other attribute and no
/// element.
fn leaf_algorithm<'a>(element: Node<'a, '_>) -> Result<&'a str, &'static str> {
    if elements(element).next().is_none() {
        algorithm(element)
    } else {
        Err(SIGNATURE)
    }
}

/// The prefix list of `element`, whose algorithm is exclusive
/// canonicalization, and which may hold one `InclusiveNamespaces`.
fn exclusive<'a>(element: Node<'a, '_>) -> Result<InclusivePrefixes<'a>, &'static str> {
    if algorithm(element)? != EXCLUSIVE {
        return Err(SIGNATURE);
    }
    let mut children = elements(element);
    let Some(list) = children.next() else {
        return Ok(InclusivePrefixes::default());
    };
    let list = list?;
    if !list.has_tag_name((EXCLUSIVE, "InclusiveNamespaces"))
        || children.next().is_some()
        || elements(list).next().is_some()
    {
        return Err(SIGNATURE);
    }
    attributes(list, &["PrefixList"])?;
    response::attribute(list, "PrefixList")
        .and_then(InclusivePrefixes::parse)
        .ok_or(SIGNATURE)
}

/// The value of `element`, which holds base64 text and no comment.
fn base64_value(element: Node<'_, '_>) -> Result<Vec<u8>, &'static str> {
    if element.children().any(|child| child.is_comment()) {
        return Err(SIGNATURE);
    }
    response::whole_text(element)
        .and_then(response::decode_base64)
        .filter(|value| !value.is_empty())
        .ok_or(SIGNATURE)
}

/// The digest that XML Signature names `uri`, among those Coral accepts.
fn digest_named(uri: &str) -> Option<&'static digest::Algorithm> {
    match uri {
        SHA256 => Some(&digest::SHA256),
        SHA384 => Some(&digest::SHA384),
        SHA512 => Some(&digest::SHA512),
        _ => None,
    }
}

#[cfg(test)]
mod tests;

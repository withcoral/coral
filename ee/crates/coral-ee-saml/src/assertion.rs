// SPDX-License-Identifier: LicenseRef-Coral-Enterprise

//! Checks 7 to 12 of a response, on the assertion that every signature
//! covers, and the person it proves (#3488).
//!
//! Each value is read from the [`VerifiedAssertion`] along an exact path of
//! children in the SAML 2.0 assertion namespace, as the whole text of its
//! element ([`whole_text`]), and each attribute with no namespace
//! ([`attribute`]). Outside the assertion, only the `Response`'s own
//! `Issuer` and `Destination` are read, and they can only refuse.
//!
//! - The assertion holds at least one `AuthnStatement`; its
//!   `SessionNotOnOrAfter`, if any, is ignored.
//! - **Check 7.** The assertion has one `Issuer`, whose text is the
//!   Identity Provider's entity ID and whose `Format`, if any, is `entity`.
//!   The `Response` has at most one `Issuer`, which passes the same check.
//! - **Check 8.** The assertion has one `Subject`, which has exactly one
//!   `SubjectConfirmation`. Its method is bearer, and it has one
//!   `SubjectConfirmationData`, whose `Recipient` is Coral's URL that
//!   receives the response. The `Response`'s `Destination`, if any, is that
//!   URL too.
//! - **Check 9.** That confirmation's `InResponseTo` is `_` and the value of
//!   the sign-in whose cookie the browser holds.
//! - **Check 10.** The assertion has at most one `Conditions`, and the
//!   confirmation has a `NotOnOrAfter`. Coral's clock is inside each
//!   `NotBefore` and `NotOnOrAfter` of the two, with 60 seconds of skew: a
//!   start holds from 60 seconds before it, and an end passes 60 seconds
//!   after it. A time is UTC, written `YYYY-MM-DDTHH:MM:SS`, then a fraction
//!   of 1 to 9 digits or none, then `Z`.
//! - **Check 11.** The assertion has its `Conditions`. They hold at least one
//!   `AudienceRestriction` and no other condition, and each
//!   `AudienceRestriction` has an `Audience` that is Coral's entity ID.
//! - **Check 12.** The `Subject` holds no `EncryptedID` or `BaseID`, in any
//!   namespace, and one `NameID` whose text has 1 to 1,024 bytes, is not
//!   whitespace-only, holds no control character, is not the local
//!   Organization Owner's User ID, whose `Format` is not `transient`, whose
//!   `NameQualifier`, if any, is the Identity Provider's entity ID, and
//!   whose `SPNameQualifier`, if any, is Coral's entity ID.
//!
//! The person is the `NameID`'s text, byte for byte. The name (at most 255
//! bytes) and the email (at most 320 bytes) are each the first value of the
//! first attribute whose `Name` the settings give, in any `NameFormat`, in a
//! statement of the assertion. A value that is empty, whitespace-only, over
//! its byte limit, holds a control character, or holds an element is none.
//! The email counts as verified when there is one.

use std::time::Duration;

use coral_db::UnixNanos;
use coral_sign_in::{ProvenPerson, RefusalCode, SignInValue};
use roxmltree::Node;

use crate::response::{
    Response, TooMany, at_most_one, attribute, children_named, only_child, sign_in_named,
    whole_text,
};
use crate::signature::VerifiedAssertion;
use crate::{
    ASSERTION, AUDIENCE, ISSUER, MALFORMED, NAME_ID, RECIPIENT, REQUEST_ID, SamlMode, VALIDITY,
};

/// The `Format` of an `Issuer` that names an entity.
const ENTITY: &str = "urn:oasis:names:tc:SAML:2.0:nameid-format:entity";

/// The `Method` of a bearer confirmation.
const BEARER: &str = "urn:oasis:names:tc:SAML:2.0:cm:bearer";

/// The `Format` of a `NameID` that changes at each sign-in.
const TRANSIENT: &str = "urn:oasis:names:tc:SAML:2.0:nameid-format:transient";

/// The most bytes that a `NameID` may hold.
const MAX_NAME_ID: usize = 1024;

/// The most bytes that a profile or display name attribute may hold.
const MAX_NAME_BYTES: usize = 255;

/// The most bytes that an email attribute may hold.
const MAX_EMAIL_BYTES: usize = 320;

/// How far Coral's clock may be outside a bound of the assertion's validity.
const SKEW: Duration = Duration::from_secs(60);

impl SamlMode {
    /// Checks 7 to 12 on `verified`, the assertion of `response`, for the
    /// sign-in `sign_in` at `now`, then the person it proves.
    ///
    /// # Errors
    /// The code of the first check that fails.
    pub(crate) fn prove(
        &self,
        response: &Response<'_>,
        verified: &VerifiedAssertion<'_, '_>,
        sign_in: &SignInValue,
        now: UnixNanos,
    ) -> Result<ProvenPerson, RefusalCode> {
        let assertion = verified.node();
        if children(assertion, "AuthnStatement").next().is_none() {
            return Err(MALFORMED);
        }

        // Check 7.
        let names_idp = |issuer: Node<'_, '_>| {
            attribute(issuer, "Format").is_none_or(|format| format == ENTITY)
                && whole_text(issuer).as_deref() == Some(self.settings.idp_entity_id.as_str())
        };
        let response_issuer_holds = response
            .issuer()
            .is_ok_and(|issuer| issuer.is_none_or(names_idp));
        if !child(assertion, "Issuer").is_some_and(names_idp) || !response_issuer_holds {
            return Err(ISSUER);
        }

        // Check 8.
        let subject = child(assertion, "Subject").ok_or(RECIPIENT)?;
        let confirmation = child(subject, "SubjectConfirmation")
            .filter(|confirmation| attribute(*confirmation, "Method") == Some(BEARER))
            .and_then(|confirmation| child(confirmation, "SubjectConfirmationData"))
            .ok_or(RECIPIENT)?;
        if attribute(confirmation, "Recipient") != Some(self.acs_url.as_str())
            || response
                .destination()
                .is_some_and(|destination| destination != self.acs_url)
        {
            return Err(RECIPIENT);
        }

        // Check 9.
        if attribute(confirmation, "InResponseTo").and_then(sign_in_named) != Some(sign_in.as_str())
        {
            return Err(REQUEST_ID);
        }

        // Check 10.
        let conditions =
            at_most_one(children(assertion, "Conditions")).map_err(|TooMany| VALIDITY)?;
        if attribute(confirmation, "NotOnOrAfter").is_none()
            || !conditions.is_none_or(|conditions| inside(conditions, now))
            || !inside(confirmation, now)
        {
            return Err(VALIDITY);
        }

        // Check 11.
        let mut each_condition = conditions
            .ok_or(AUDIENCE)?
            .children()
            .filter(Node::is_element)
            .peekable();
        let names_coral = |condition: Node<'_, '_>| {
            condition.has_tag_name((ASSERTION, "AudienceRestriction"))
                && children(condition, "Audience").any(|audience| {
                    whole_text(audience).as_deref() == Some(self.coral_entity_id.as_str())
                })
        };
        if each_condition.peek().is_none() || !each_condition.all(names_coral) {
            return Err(AUDIENCE);
        }

        // Check 12.
        if subject
            .children()
            .any(|node| node.has_tag_name("EncryptedID") || node.has_tag_name("BaseID"))
        {
            return Err(NAME_ID);
        }
        let name_id = child(subject, "NameID")
            .filter(|name_id| attribute(*name_id, "Format") != Some(TRANSIENT))
            .filter(|name_id| {
                attribute(*name_id, "NameQualifier")
                    .is_none_or(|qualifier| qualifier == self.settings.idp_entity_id)
                    && attribute(*name_id, "SPNameQualifier")
                        .is_none_or(|qualifier| qualifier == self.coral_entity_id)
            })
            .and_then(whole_text)
            .filter(|value| {
                usable_text(value, MAX_NAME_ID)
                    && value
                        != coral_workspace::local_organization_owner()
                            .user_id()
                            .as_str()
            })
            .ok_or(NAME_ID)?;

        let name = attribute_value(assertion, &self.settings.name_attribute, MAX_NAME_BYTES);
        let email = attribute_value(assertion, &self.settings.email_attribute, MAX_EMAIL_BYTES);
        let email_verified = email.as_ref().map(|_| true);
        Ok(ProvenPerson::name_id(name_id)
            .with_display_name(name.clone())
            .with_profile(name, email, email_verified, None))
    }
}

/// The children of `parent` named `name` in the assertion namespace.
fn children<'a, 'input>(
    parent: Node<'a, 'input>,
    name: &'static str,
) -> impl Iterator<Item = Node<'a, 'input>> {
    children_named(parent, ASSERTION, name)
}

/// The one child of `parent` named `name` in the assertion namespace, or
/// `None` when it has none or more than one.
fn child<'a, 'input>(parent: Node<'a, 'input>, name: &'static str) -> Option<Node<'a, 'input>> {
    only_child(parent, ASSERTION, name)
}

/// `now` is inside the bounds of `element` that it has, with [`SKEW`]: its
/// `NotBefore` and its `NotOnOrAfter`. A bound that does not read as a time
/// fails.
fn inside(element: Node<'_, '_>, now: UnixNanos) -> bool {
    let begun = attribute(element, "NotBefore").is_none_or(|value| {
        read_time(value).is_some_and(|begins| now.saturating_add(SKEW) >= begins)
    });
    let not_ended = attribute(element, "NotOnOrAfter").is_none_or(|value| {
        read_time(value)
            .is_some_and(|ends| now.checked_sub(SKEW).is_none_or(|earliest| earliest < ends))
    });
    begun && not_ended
}

/// The instant that `value` writes in the one form of a time (see the
/// module's doc), or `None`.
fn read_time(value: &str) -> Option<UnixNanos> {
    let value = value.strip_suffix('Z')?;
    let (whole, fraction) = value
        .split_once('.')
        .map_or((value, None), |(whole, fraction)| (whole, Some(fraction)));
    let digits = |from: usize, to: usize| {
        whole
            .get(from..to)
            .filter(|digits| digits.bytes().all(|byte| byte.is_ascii_digit()))
            .and_then(|digits| digits.parse::<u32>().ok())
    };
    let separated = whole.len() == 19
        && [(4, b'-'), (7, b'-'), (10, b'T'), (13, b':'), (16, b':')]
            .iter()
            .all(|(at, separator)| whole.as_bytes().get(*at) == Some(separator));
    if !separated {
        return None;
    }
    let nanos = match fraction {
        None => 0,
        Some(fraction)
            if (1..=9).contains(&fraction.len())
                && fraction.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            format!("{fraction:0<9}").parse().ok()?
        }
        Some(_) => return None,
    };
    // `chrono` refuses a second of 60.
    let at = chrono::NaiveDate::from_ymd_opt(
        i32::try_from(digits(0, 4)?).ok()?,
        digits(5, 7)?,
        digits(8, 10)?,
    )?
    .and_hms_nano_opt(digits(11, 13)?, digits(14, 16)?, digits(17, 19)?, nanos)?
    .and_utc();
    at.timestamp_nanos_opt().map(UnixNanos::new)
}

/// Whether `value` has non-whitespace text within `max_bytes` and holds no
/// control character.
fn usable_text(value: &str, max_bytes: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max_bytes && !value.chars().any(char::is_control)
}

/// The first value of the first attribute named `name` in a statement of
/// `assertion`, or `None` when it is empty, whitespace-only, longer than
/// `max_bytes`, holds a control character, or holds an element.
fn attribute_value(assertion: Node<'_, '_>, name: &str, max_bytes: usize) -> Option<String> {
    children(assertion, "AttributeStatement")
        .flat_map(|statement| children(statement, "Attribute"))
        .find(|found| attribute(*found, "Name") == Some(name))
        .and_then(|found| children(found, "AttributeValue").next())
        .and_then(whole_text)
        .filter(|value| usable_text(value, max_bytes))
}

#[cfg(test)]
mod tests;

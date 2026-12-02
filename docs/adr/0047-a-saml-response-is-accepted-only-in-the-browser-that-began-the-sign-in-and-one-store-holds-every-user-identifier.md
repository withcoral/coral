---
status: accepted
---

# A SAML response is accepted only in the browser that began the sign-in, and one store holds every User Identifier

Coral can sign people in by SAML 2.0 in place of OIDC through **SAML Sign-in**, an Enterprise Feature. SAML delivers
its response as a cross-site HTTP POST and names a person by a `NameID` rather than an OIDC `sub`, while future
channels (such as SCIM provisioning and identity assertions) will introduce more identifiers for the same **User**.
Five architectural decisions keep SAML Sign-in stateless across Coral Instances, bound to the starting browser, free of
enterprise coupling in core, and ready for additional identity channels.

The decisions behind this record are in [#3475](https://github.com/withcoral/coral/issues/3475).

## The sign-in cookie is `SameSite=None` under SAML

Coral stores no pending sign-in table on the server: every in-flight sign-in travels in a short-lived, sealed browser
cookie so any Coral Instance sharing the deployment's session signing key and database can finish a sign-in another
started and only the browser that began it can complete it.
Under OIDC, the Identity Provider returns via a top-level GET redirect, so a `SameSite=Lax` cookie arrives with the
callback. Under SAML, the Identity Provider posts its response from its own origin, and browsers withhold `SameSite=Lax`
cookies on cross-site POST requests.

A sign-in mode therefore chooses the `SameSite` attribute of its sign-in cookie. SAML asks for `SameSite=None`, and
core always marks a `SameSite=None` cookie `Secure` (including on loopback `http`, where the cookie keeps no `__Host-`
prefix; non-loopback SAML deployments require `https`). The cookie stays `SameSite=Lax` under OIDC. It is Coral's
first non-`Lax` cookie, lives briefly, holds no person, and is read only by the sign-in callback.

## Coral keeps no list of used assertion IDs

The SAML 2.0 Web Browser SSO profile recommends keeping the IDs of used assertions until they expire to prevent replay.
Coral meets that goal without a shared assertion-ID table:

- Every response that names a request must match a live sign-in cookie in the browser that began the sign-in.
- Once core locates that cookie, it clears the cookie with every answer, whether the response succeeds or fails.
- Each sign-in issues at most one authorization code.

A response posted in another browser finds no cookie; a response replayed in the same browser finds the cookie cleared;
a response replayed after expiry finds the cookie expired. One narrow residual case is accepted: an actor who captures
both the sealed cookie value and the signed POST body before the first submission can submit both again before an
authorization code is issued. Even then, the sign-in issues at most one code, to the client bound inside the cookie,
and holding both already requires reading the person's browser or its TLS stream.

A response that names no request (such as an Identity Provider dashboard tile click) has no sign-in cookie and
therefore no browser binding or replay protection. After parsing only enough of the response to confirm it names no
request, Coral checks no signature, uses nothing from any assertion or `RelayState`, signs nobody in, and redirects
the browser to Reef's fresh sign-in entry (or refuses directly when the deployment has no Reef) so the Identity
Provider completes an ordinary sign-in that Coral starts in the same browser. Completing that fresh sign-in ends
any replaced Web Session at Coral.

## One store holds every kind of User Identifier

A User's immutable key is Coral's own User ID. Every name an Identity Provider uses for that person in a channel—an
OIDC Subject, a SAML NameID, and later directory or assertion identifiers—lives in one deployment-wide store mapping
each kind and value to the User ID. One User Identifier belongs to at most one User, and a User holds at most one of
each kind. Values are compared byte for byte. For SAML, Coral stores only the `NameID` value (not its format,
qualifiers, or the Identity Provider's entity ID), so reconfiguring an integration or changing the NameID format
within that Identity Provider does not orphan existing Users.

Identity Provider sign-ins look up a User by kind and value in that store (before any first-sign-in email or password
join of an unjoined User, [ADR 0045](0045-coral-can-sign-people-in-without-an-identity-provider.md); Built-in Sign-in
resolves Users by email and a Sign-in Credential instead). When the store does not find an OIDC Subject, Coral falls
back to the User record's legacy Subject only for a User who holds no identifier in the store yet and links it into
the store, covering OIDC Users created concurrently by an earlier release during a rolling upgrade. Non-OIDC Users
leave the optional OIDC issuer and Subject fields on the User record empty; OIDC Users retain them for issuer-affinity
checks and upstream token attribution as well as compatibility with the previous release.
Future identity channels add identifier kinds and callers to the same store without adding new lookup tables.

## Sign-in modes sit behind a core extension point

In keeping with [ADR 0033](0033-enterprise-code-lives-in-ee-and-runs-only-in-the-enterprise-edition.md), core owns the
User Identifier store, sign-in cookie, User provisioning, consent and Workspace selection, authorization codes, tokens,
and a general sign-in mode extension point. Core never names SAML. OIDC sits beside registered modes, and Built-in
Sign-in ([ADR 0045](0045-coral-can-sign-people-in-without-an-identity-provider.md)) follows the same
one-mode-at-a-time rule, so a deployment runs one sign-in mode at a time.

Unlike an unavailable Secret Store kind ([ADR 0036](0036-credential-fields-read-from-a-secret-store-by-reference.md)),
which still lets Coral boot and marks only that store unusable, a build that lacks the configured sign-in mode refuses
to start with a generic message listing the modes present in that build: without a sign-in mode, nobody can enter the
deployment. In the released binary without a License (Community Edition), Coral starts, logs a warning, refuses every
SAML sign-in at runtime, and withholds its SAML metadata endpoint as not found without deleting anything.

## Narrow pure-Rust XML signature verification against configured certificates

Coral verifies SAML XML signatures itself in pure Rust over a single parsed XML tree, backed by the AWS-LC cryptography
Coral already ships, rather than linking a C XML-security library or adopting a general-purpose XML-dsig crate. Coral
accepts only a narrow, fixed signature shape over the response or assertion, verifies only against operator-configured
certificates within their validity dates, ignores any key or certificate carried inside the response, and reads
assertion claims only from the verified assertion node of that same parse. This avoids native cross-compilation and
memory-safety risk across published build targets and binds signature verification directly to the parsed values Coral
acts on.

## Considered options

- **A same-origin bounce page that resubmits the SAML POST from Coral's origin.** Keeps `SameSite=Lax` with the same
  browser-binding property, but costs an interstitial page, a second round trip, and client-side script. Rejected for
  now; it can be adopted later without changing the model.
- **Redirecting the SAML POST to a GET callback.** Rejected: Coral would have to store an untrusted cross-site response
  before knowing which sign-in or browser sent it.
- **A server-side pending-request table with no sign-in cookie.** Rejected: it breaks browser binding, allowing a
  response to finish in a different browser, and reintroduces server-side anonymous sign-in state.
- **Accepting unsolicited SAML responses directly.** Rejected: without a sign-in cookie, direct acceptance requires a
  shared assertion-ID replay table and loses the protection against signing the wrong browser in.
- **Adding SAML columns directly to the User table or creating a separate table per protocol.** Rejected: each new
  identity channel would duplicate lookup logic and schema migrations instead of sharing one store keyed by kind and
  value.
- **Linking a C XML-security library (`xmlsec1` / `libxml2`) or a general XML-dsig crate.** Rejected: C toolchains
  complicate every published target and bring memory-safety exposure, while Coral still has to enforce strict SAML
  element placement and single-parse binding itself.

## Consequences

- Non-loopback SAML deployments require `https` because `SameSite=None` cookies must be `Secure`; a browser that blocks
  `SameSite=None` cookies cannot complete a SAML sign-in.
- Every dashboard-tile click starts a fresh sign-in at the Identity Provider (an extra round trip, and another entry
  in the Identity Provider's log) and ends any replaced Web Session in Reef.
- Adding direct unsolicited SAML sign-in in the future would require introducing a shared table of used assertion IDs
  and a periodic cleanup pass.
- Operators must map the Identity Provider's `NameID` to a stable value; changing a person's `NameID` without SCIM or
  an assertion linking the old and new values creates a new User.
- A deployment switching from an older release to SAML must upgrade every Coral Instance to a release that supports
  optional legacy subject columns before enabling SAML.
- Coral owns and maintains its narrow XML canonicalization and signature-verification code as security-critical surface
  within `ee/`.

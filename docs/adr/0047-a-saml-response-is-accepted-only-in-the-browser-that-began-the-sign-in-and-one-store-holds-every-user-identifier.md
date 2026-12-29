---
status: accepted
---

# A SAML response is accepted only in the browser that began the sign-in, and one store holds every User Identifier

Coral supports **SAML Sign-in** (SAML 2.0) as an Enterprise Feature in place of OIDC. Because SAML delivers responses
via cross-site HTTP POST and identifies people by `NameID`, five decisions keep sign-in stateless across Coral
Instances, bound to the originating browser, decoupled from core, and extensible to other identity channels
([#3475](https://github.com/withcoral/coral/issues/3475)).

## Decisions

- **`SameSite=None; Secure` sign-in cookie for SAML.** Coral keeps no server-side pending-sign-in table: in-flight
  sign-ins travel in a short-lived, sealed browser cookie so any Coral Instance can complete a sign-in while binding it
  to the starting browser. Each sign-in mode chooses its cookie's `SameSite` policy—`Lax` for OIDC's GET redirect, and
  `None` (always `Secure`) so browsers send the cookie on SAML's cross-site POST.
- **No assertion-ID replay table; unsolicited responses restart sign-in.** Instead of maintaining a shared table of
  used SAML assertion IDs, every SP-initiated response must match a live sign-in cookie, core clears that cookie on
  every response (success or failure), and each sign-in issues at most one authorization code. An unsolicited
  (Identity Provider-initiated) response has no cookie and therefore no browser binding: Coral parses only enough to
  detect that it names
  no request, verifies nothing from it, and redirects to a fresh Reef-initiated sign-in (or refuses directly if no Reef
  is configured).
- **One `user_identifiers` store for every identity channel.** Every external identifier for a User—OIDC `subject`,
  SAML `name_id`, and Directory identifiers
  ([ADR 0049](0049-a-directory-manages-people-through-stable-coral-user-ids.md))—lives in one deployment-wide table
  keyed by `(kind, value)` (byte-for-byte, one per kind per User), rather than per-protocol columns or tables. SAML
  stores only the bare `NameID` value so reconfiguring formats or entity IDs within the same Identity Provider does not
  orphan Users.
  Non-OIDC Users leave legacy `users.issuer`/`users.subject` null; OIDC falls back to an unlinked `users.subject` only
  when the User has no stored sign-in identifier yet.
- **Core sign-in mode extension point.** Core owns the sign-in cookie, `user_identifiers`, provisioning, consent,
  codes and tokens, and never names SAML ([ADR 0033](0033-enterprise-code-lives-in-ee-and-runs-only-in-the-enterprise-edition.md)).
  A build lacking the configured sign-in mode refuses to start (unlike unavailable Secret Store kinds in
  [ADR 0036](0036-credential-fields-read-from-a-secret-store-by-reference.md), because nobody could sign in); an
  unlicensed Enterprise binary starts, refuses SAML sign-ins at runtime, and hides SAML metadata without deleting data.
- **Narrow pure-Rust XML signature verification.** Coral verifies SAML XML signatures itself in pure Rust over a single
  parsed XML tree backed by AWS-LC, accepting only a fixed signature shape against operator-configured certificates
  within their validity dates, ignoring any key or certificate carried inside the response, and reading claims solely
  from the verified node.

## Considered options

- **Same-origin POST bounce page.** Rejected for now: keeps `SameSite=Lax` but adds an interstitial page, extra round
  trip and client script; remains a future option without changing the model.
- **Server-side pending-request table or accepting unsolicited SAML responses directly.** Rejected: reintroduces
  anonymous server-side state, requires a shared assertion-ID replay table and cleanup pass, and weakens browser
  binding.
- **Per-protocol columns on `users` or separate lookup tables.** Rejected: duplicates lookup logic and migrations for
  each new identity channel.
- **C XML-security libraries (`xmlsec1`/`libxml2`) or general XML-dsig crates.** Rejected: C toolchains complicate
  cross-compilation and add memory-safety risk while still requiring strict SAML placement and single-parse checks.

## Consequences

- Non-loopback SAML deployments require HTTPS, and browsers blocking `SameSite=None` cookies cannot sign in via SAML.
- Every Identity Provider dashboard-tile click triggers an extra SP-initiated round trip and replaces any existing Reef
  Web Session.
- Operators must map SAML `NameID` to a stable identifier; changing it without SCIM linkage creates a new User.
- Residual replay window: an attacker who intercepts both the sealed cookie and signed POST before first submission can
  race one submission, still bounded to a single authorization code for the bound client.
- Coral owns its narrow XML canonicalization and signature verifier as security-critical code in `ee/`.

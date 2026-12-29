---
status: accepted
---

# Coral can sign people in without an identity provider

Requiring an OIDC Identity Provider before anyone can sign in is too heavy for small teams or teams without one. Every
build and Edition therefore supports **Built-in Sign-in**, where Users authenticate with an email and a Coral-verified
password (**Sign-in Credential**). [#3457](https://github.com/withcoral/coral/issues/3457) holds the detailed product
rules.

## Decisions

- **One sign-in mode at a time.** A deployment uses either Built-in Sign-in or an external Identity Provider, never
  both, and there is no backdoor Organization Owner password login beside an Identity Provider (config fixes only need
  a restart, and existing sessions survive Identity Provider outages).
- **Coral sends no email.** Built-in Sign-in adds no mail server:
  - While no Organization Owner exists, Coral prints a single-use, in-memory claim link on startup (so operators run one
    Coral Instance to claim; once an Owner exists, claiming never reopens). With
    [SCIM Provisioning](0049-a-directory-manages-people-through-stable-coral-user-ids.md), claiming can promote an
    enabled Directory-managed Member who holds neither a Sign-in Credential nor an upstream sign-in identifier.
  - Admission (invite or Directory provisioning) and setting a password are separate: an Organization Owner creates a
    one-time **Credential Link** for a Member to set or reset their password.
  - Lost-owner recovery runs a host CLI command that prints a Credential Link, since host and database access already
    equates to deployment authority.
- **Case-insensitive email as login identifier, password-only credential.** Under Built-in Sign-in, each current
  Organization Member has a unique case-insensitive email. Coral stores only a one-way password hash, enforces fixed
  password rules with rate-limited retries, and does not lock accounts (preventing unrecoverable lockouts). Passkeys and
  2FA are excluded; teams needing stronger auth use an Identity Provider.
- **The authorization server owns every password page.** All sign-in, claim, Credential Link, password-change and
  Identity Provider join pages are served by Coral's authorization server, keeping passwords out of Reef and off a
  second origin. The authorization server holds no session, so each client authenticates independently.
- **One-way migration to an Identity Provider.** A deployment can switch from Built-in Sign-in to OIDC or SAML without
  losing User IDs, Memberships or Provider Accounts, and cannot switch back once any User holds an Identity Provider
  sign-in identifier (`subject` or `name_id`). On first Identity Provider sign-in, Coral links to an existing User in
  order:
  1. An unambiguous Directory mapping match ([ADR 0049](0049-a-directory-manages-people-through-stable-coral-user-ids.md)).
  2. A verified Identity Provider email matching an unjoined invitation with no User Identifier or Sign-in Credential.
  3. Explicit Coral email + password proof on the join page for Users holding a Sign-in Credential (retiring the
     credential and any unused Credential Links; needed because Owner-entered emails are unverified and may differ from
     the Identity Provider email, [#3459](https://github.com/withcoral/coral/issues/3459)).

## Considered options

- **Allowing Built-in Sign-in alongside an Identity Provider.** Rejected: adds a second auth path and admin backdoor
  that recovery does not need.
- **Passkeys or self-service email/code recovery.** Rejected: passkeys break without stable HTTPS domains (common on
  initial installs), and Coral has no mail transport.
- **Auto-joining password Users by matching email when moving to an Identity Provider.** Rejected: Owner-entered emails
  are unverified, so email alone cannot prove ownership of a User's Provider Accounts and history.
- **Supporting a rollback from an Identity Provider back to Built-in Sign-in.** Rejected: requires re-issuing
  credentials and a second join model.
- **Serving password forms from Reef.** Rejected: exposes passwords to a second origin and routes MCP sign-in through
  Reef.

## Consequences

- Setting or changing a password ends the User's Refresh Grants (keeping the current Web Session); moving to an
  Identity Provider leaves existing sessions valid until they expire.
- An invite always creates a new User; a removed User is never revived by email match.
- After moving to an Identity Provider, existing password Users must join before Directory provisioning attempts to
  manage them, as the Directory cannot adopt them by email.

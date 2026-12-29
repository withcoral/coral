---
status: accepted
---

# A Directory manages people through stable Coral User IDs

When an external Directory provisions people alongside an Identity Provider, sign-in and provisioning can happen in
either order and must converge on the same User, Workspace Memberships and suspension state. **SCIM Provisioning** (an
Enterprise Feature) therefore manages people through Coral's stable User IDs.

## Decisions

- **Directory ownership and boundaries.** One Directory supplies people to a deployment; it holds no Organization role
  and cannot set passwords, grant Organization Owner, or assign Workspace Memberships. While provisioning is
  configured, the Directory owns managed Users' names and emails (enforcing unique emails among current Members) and
  disables Organization Owner invitations unless explicitly opted in. Core owns the rules shared with sign-in and the
  lifecycle listener so they hold even outside SCIM requests. Directory user listing pages by 0-based offset/limit in
  `UserId` order with `total_results` to satisfy RFC 7644 §3.4.2.4, an explicit exception to
  [ADR 0037](0037-lists-page-by-a-plain-key.md).
- **Exact, unambiguous bidirectional linking.** Directory identifiers share the `user_identifiers` store with sign-in
  identifiers ([ADR 0047](0047-a-saml-response-is-accepted-only-in-the-browser-that-began-the-sign-in-and-one-store-holds-every-user-identifier.md)).
  With an Identity Provider, whichever arrives second (sign-in or SCIM create—never search or update) links to the
  existing User only on a single unambiguous, byte-for-byte match under the operator's configured identifier mapping.
  Because SCIM `userName` is case-insensitive while sign-in identifiers may be case-sensitive, a case mismatch or
  ambiguous candidate aborts the join rather than falling back. Emails are never used to link or adopt Users because
  email addresses can be reassigned. Under
  [Built-in Sign-in](0045-coral-can-sign-people-in-without-an-identity-provider.md), the Directory creates Members and
  never adopts an existing User (while no Organization Owner exists yet, the first-owner claim can promote an existing
  enabled Directory-managed Member who holds neither a Sign-in Credential nor an upstream sign-in identifier to Owner).
- **SCIM delete suspends rather than removes.** Deliberately departing from RFC 7644 §3.6, a SCIM delete suspends the
  User and leaves them readable and reactivatable rather than deleting their Organization Membership. Removal deletes
  credentials and Private Tools and may require transferring sole Workspace ownership, so only an Organization Owner
  decides removal—and only after suspension while provisioning is configured, preventing an Owner from overriding an
  active Directory record ([ADR 0015](0015-workspace-authority-from-membership.md)). Removal preserves stored
  identifiers so a returning person keeps the same User ID without restoring deleted work.

## Consequences

- Both explicit switch-off and unlicensing SCIM Provisioning preserve stored identifiers and suspensions, and existing
  sign-in links continue working for enabled Users. Explicit switch-off restores ordinary profile and removal rules,
  whereas unlicensing pauses new Directory joins while leaving those restrictions in place.
- Changing Identity Provider sign-in protocols requires verifying identifier mappings under both protocols to avoid
  creating duplicate Users.

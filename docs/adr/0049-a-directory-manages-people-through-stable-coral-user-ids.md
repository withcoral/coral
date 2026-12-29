---
status: accepted
---

# A Directory manages people through stable Coral User IDs

With an Identity Provider, a person can sign in before the Directory provisions them, or the Directory can provision
them before they sign in. In either order, the person must reach the same Workspace Memberships and the Directory
must be able to suspend the same User. **SCIM Provisioning** gives the Directory the stable Coral User ID for that
person.

## What the Directory controls

One Directory supplies people to a deployment. With an Identity Provider, that provider is the Directory. With
[Built-in Sign-in](0045-coral-can-sign-people-in-without-an-identity-provider.md), the Directory signs nobody in.
Provisioning can create a Member before first sign-in, even a suspended one. It gives the person no password,
Organization Owner role or Workspace Membership. An enabled Member can receive a Workspace Membership immediately.

While provisioning is configured, the Directory controls the name and email of each User it manages. A sign-in or a
local edit could otherwise undo the Directory's last change. A Directory write cannot give a person an email that
another User with a current Organization Membership holds, even if that User is suspended.

The operator must opt in to allow new invitations by an Organization Owner while provisioning is configured. An
Owner can still give an eligible Member a Credential Link. With an Identity Provider, the deployment chooses
separately whether an unknown person can become a Member by signing in.

Coral acts on the Directory's instruction. A change names the affected User and its source so that an operator can
distinguish it from an Owner's action. The Directory holds no Organization role. Directory user listing pages by 0-based
offset and limit in `UserId` byte order and returns total counts to satisfy RFC 7644 section 3.4.2.4, an explicit
exception to [ADR 0037](0037-lists-page-by-a-plain-key.md); the protocol adapter translates 1-based wire indices at its
edge. SCIM Provisioning is an Enterprise Feature. Core owns the rules shared with sign-in and the lifecycle listener, so
those rules also hold when no SCIM request is in progress.

## How two arrivals reach one User

Directory identifiers share the store for User Identifiers with sign-in identifiers ([ADR 0047][store]). With
Built-in Sign-in there is no sign-in identifier: the Directory creates the Member first, an Organization Owner gives
that User a Credential Link, and the Directory cannot adopt an existing User. While a Built-in Sign-in deployment
still has no Organization Owner, the first-owner claim ([ADR 0045](0045-coral-can-sign-people-in-without-an-identity-provider.md))
may promote an existing enabled Directory-managed Member who holds no Sign-in Credential into the first Owner and set
their password, keeping their stable User ID and Directory-controlled profile untouched; a suspended Member cannot be
claimed. With an Identity Provider, an existing sign-in identifier finds its User first. To make a new link, the
operator's mapping compares the active protocol's sign-in identifier with one Directory identifier.

- If the Directory arrives first, a successful sign-in can add its identifier to the provisioned User.
- If the person signs in first, the Directory's create can adopt that User. Adoption keeps the User ID, roles,
  Workspace Memberships and Provider Accounts. A search or an update cannot adopt a User.

Either direction requires one unambiguous, byte-for-byte match. SCIM treats `userName` values as equal across
differences of case. Sign-in identifiers can distinguish those spellings. A spelling difference alone or a second
equivalent candidate therefore stops the join, even if one candidate matches exactly. A disagreement ends the
attempt without trying another way in. A true miss leaves the ordinary invitation, password and admission rules in
place.

An email address can pass to another person. It cannot establish that a provisioned User and a signing-in person
are the same. A rename leaves a held sign-in identifier in place. Neither a rename nor suspension moves it to
another User. A mapping that misses can leave two Users for one person, so a change of sign-in protocol at the
same Identity Provider requires checking the mapping under both protocols before relying on it.

## What survives a change in provisioning

Suspension preserves the User and their work. Even a SCIM delete leaves the User readable and available for
reactivation. This deliberately departs from RFC 7644 section 3.6. Treating the person as gone would hide the
identity the Directory needs to reactivate. An Organization Owner decides whether to remove the suspended person
because [removal](0015-workspace-authority-from-membership.md) can delete work and require a transfer of ownership.
Removal preserves the identifiers. A later return through a held identifier keeps the same User ID without
restoring the deleted work or the old Workspace Memberships. A suspended User cannot return by signing in.

Turning provisioning off keeps the identifiers and any suspension. Existing sign-in links still work for enabled
people. Only an explicit switch-off restores ordinary profile and removal rules. When the Enterprise Feature is not
enabled, Coral pauses new Directory joins just as switch-off does, but leaves those restrictions in place. An
expired Directory credential stops delivery without changing who controls a User.

New joins resume immediately when the feature is configured and enabled again. The operator must hold first
sign-ins while reconciling missed changes. A replacement SCIM integration in the same Directory can continue with
the same mappings. Changing credentials alone cannot establish continuity with a different Directory.

[store]: 0047-a-saml-response-is-accepted-only-in-the-browser-that-began-the-sign-in-and-one-store-holds-every-user-identifier.md

---
status: accepted
---

# Workspace authority comes only from a Workspace Membership

An Organization Owner used to hold Owner authority in every Workspace without a Membership. The need was an IT admin who
can see and recover any Workspace. That answer was much bigger than the need: the Organization Owner became a working
Owner everywhere and appeared in Workspaces nobody had invited them to. Authority inside a Workspace now comes only from
a Workspace Membership. Removing one always ends access there and clears that User's stored Provider Account
credentials and Saved Functions.

An Organization Owner keeps a small governance surface over Workspaces they are not in: list them with their state and
designated Owners, assign a designated Owner (themselves included), archive and restore, and grant a Secret Store to a
Workspace or revoke that grant (ADR 0036), which shows them nothing inside it. Assigning themselves is the explicit, recorded way in.
Rejected: a separate IT admin or auditor role, which self-assignment makes unnecessary for now.

## Every Workspace keeps a designated Owner

Leaving, removal and demotion of the last designated Owner are denied, and removing the Organization Membership of a
sole Owner needs a transfer target. The rule counts Owners on record, enabled or not. Within Coral, only the
Organization needs a count of enabled Owners, because no Coral role sits above it; a Workspace has the Organization
Owner above it. So suspending a person never changes ownership, and there is no "needs an Owner" state. The accepted cost: a Workspace whose remaining
Owner is disabled has nobody to administer it until an Organization Owner assigns someone. Rejected: archiving a
Workspace automatically when its last Owner leaves, which would stop every Agent and Member in it.

## Identity-provider deprovisioning

Deprovisioning from an upstream directory suspends a joined User, ends their Refresh Grants and Web Sessions, and never
removes the Organization Membership, even on a hard delete ([#3619](https://github.com/withcoral/coral/issues/3619)).
Removal deletes credentials and Private Tools and can need a transfer target, so a person decides it. The lifecycle
listener can remove an unjoined invitation when it is removed upstream. This exception requires a User invited by
email who holds neither a User Identifier nor a Sign-in Credential and is not the sole designated Owner of a Workspace.

With [SCIM Provisioning](0049-a-directory-manages-people-through-stable-coral-user-ids.md), a delete from the
Directory suspends the User and never removes the Organization Membership, even before first sign-in. While
provisioning is configured, an Organization Owner can remove a User the Directory manages only after suspension. An
Owner therefore cannot use removal to overrule an upstream decision to keep the person active.

Suspension comes only from upstream. Reef has no separate disable switch
([#3718](https://github.com/withcoral/coral/issues/3718)). SCIM Provisioning and the lifecycle listener change the
same suspension, so the last committed change wins. Coral protects the last enabled Organization Owner from demotion
and removal, but either source can suspend that Owner. The operator can designate a replacement through the lifecycle
listener. SCIM Provisioning cannot designate an Owner.

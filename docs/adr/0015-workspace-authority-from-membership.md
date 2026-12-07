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

Deprovisioning from an identity provider suspends a joined User, ends their Refresh Grants and Web Sessions, and never
removes the Organization Membership, even on a hard delete ([#3619](https://github.com/withcoral/coral/issues/3619)).
Removal deletes credentials and Private Tools and can need a transfer target, so a person decides it. Only an unjoined
invitation—a User created from an email who holds no identifier from an identity provider and is not the sole designated
Owner of a Workspace—is removed when removed upstream.

Suspension of a joined Membership comes only from an upstream identity directory; within Coral, an Organization Owner
ends a person's access by removing the Membership ([#3718](https://github.com/withcoral/coral/issues/3718)), so Reef
never holds a Coral-local disable switch that competes with the directory's. While Coral denies demoting or removing
the last enabled Organization Owner, upstream suspension may suspend the last enabled Organization Owner, because the
directory or operator sits above the deployment and can designate a replacement Organization Owner to recover.

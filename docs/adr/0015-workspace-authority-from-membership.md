---
status: accepted
---

# Workspace authority comes only from a Workspace Membership

An Organization Owner previously held implicit Owner authority in every Workspace, making them an uninvited working
Owner everywhere. Workspace authority now comes exclusively from a Workspace Membership: removing a Membership ends
access and clears that User's stored Provider Account credentials and Private Tools.

An Organization Owner retains only a narrow governance surface over Workspaces they are not in: listing them with
their state and designated Owners, assigning a designated Owner (including themselves as an explicit, audited way in),
archiving/restoring, and granting or revoking Secret Stores
([ADR 0036](0036-credential-fields-read-from-a-secret-store-by-reference.md)). Rejected: a separate IT admin or auditor
role, which explicit self-assignment makes unnecessary.

## Every Workspace keeps a designated Owner

Leaving, removing, or demoting a Workspace's last designated Owner is refused, and removing a sole Owner's Organization
Membership requires a transfer target. This counts designated Owners on record whether enabled or suspended, because an
Organization Owner sits above every Workspace to reassign ownership if needed (only the Organization itself enforces a
minimum of one enabled Owner). Rejected: auto-archiving a Workspace when its last Owner leaves, which would stop active
Members and Agents.

## Upstream deprovisioning suspends, never removes

Deprovisioning from an upstream directory or lifecycle listener suspends a joined User and ends their Refresh Grants
and Web Sessions, never removing their Organization Membership ([#3619](https://github.com/withcoral/coral/issues/3619),
[ADR 0049](0049-a-directory-manages-people-through-stable-coral-user-ids.md)). Because removal destroys credentials and
Private Tools and may require ownership transfer, a human Organization Owner decides it. For upstream removals, only
the lifecycle listener may remove an unjoined email invitation (holding no User Identifier, Sign-in Credential, or sole
Workspace ownership).
Suspension comes solely from upstream—Reef has no separate disable switch
([#3718](https://github.com/withcoral/coral/issues/3718))—and can suspend even the last enabled Organization Owner
(recoverable via the lifecycle listener).

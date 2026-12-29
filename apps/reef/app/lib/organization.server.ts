import type { OrganizationMembership } from '@/generated/coral/management/v1/organization_membership_pb'
import type { OrganizationWorkspace } from '@/generated/coral/management/v1/organization_workspace_pb'
import { WorkspaceState } from '@/generated/coral/management/v1/workspace_pb'
import type {
  OrganizationPersonView,
  OrganizationWorkspaceView,
  PersonView,
} from '@/views/management/types'
import { collectPages, pages, type ManagementApi } from './management.server'
import { ownerView, profileView } from './management-views.server'

/**
 * Every enabled organization member, by name. Each can own a workspace. Only
 * an organization owner can list them.
 */
export async function enabledOrganizationPeople(
  api: Pick<ManagementApi, 'organizationMemberships'>,
): Promise<OrganizationPersonView[]> {
  return enabledPeople(await organizationMemberships(api))
}

/** Every organization member, enabled or not. Only an organization owner can list them. */
export function organizationMemberships(
  api: Pick<ManagementApi, 'organizationMemberships'>,
): Promise<OrganizationMembership[]> {
  return collectPages(
    (pageToken) =>
      api.organizationMemberships.listOrganizationMemberships({ pageSize: 100, pageToken }),
    (page) => page.memberships,
  )
}

/** The enabled people among organization memberships, by name, in name order. */
export function enabledPeople(
  memberships: readonly OrganizationMembership[],
): OrganizationPersonView[] {
  const people: OrganizationPersonView[] = []
  for (const m of memberships)
    if (m.enabled && m.profile?.user)
      people.push({ name: m.name, profile: profileView(m.profile, m.profile.user) })
  return people.toSorted((a, b) => sortKey(a).localeCompare(sortKey(b)))
}

/**
 * One organization member, enabled or not, by membership name or user name.
 * Null for a person who left. Only an organization owner can list the members.
 */
export async function organizationMember(
  api: Pick<ManagementApi, 'organizationMemberships'>,
  target: string,
): Promise<PersonView | null> {
  for await (const page of pages((pageToken) =>
    api.organizationMemberships.listOrganizationMemberships({ pageSize: 100, pageToken }),
  )) {
    const member = page.memberships.find((m) => m.name === target || m.profile?.user === target)
    if (member) return profileView(member.profile, member.profile?.user ?? '')
  }
  return null
}

const sortKey = (p: OrganizationPersonView) => p.profile.name || p.profile.email

/** Every workspace in the organization. Only an organization owner can list them. */
export async function organizationWorkspaces(
  api: Pick<ManagementApi, 'organizationWorkspaces'>,
): Promise<OrganizationWorkspace[]> {
  return collectPages(
    (pageToken) =>
      api.organizationWorkspaces.listOrganizationWorkspaces({ pageSize: 100, pageToken }),
    (page) => page.workspaces,
  )
}

/**
 * The workspaces each user alone owns, by user. Removing that user from the
 * organization needs another person to take them over. A disabled owner is
 * still an owner, so a workspace with one beside the user is not listed.
 */
export function soleOwnerWorkspaces(workspaces: readonly OrganizationWorkspace[]) {
  const owned = new Map<string, string[]>()
  for (const w of workspaces) {
    if (w.owners.length !== 1) continue
    const user = w.owners[0].user
    owned.set(user, [...(owned.get(user) ?? []), w.displayName])
  }
  return owned
}

export function organizationWorkspaceView(w: OrganizationWorkspace): OrganizationWorkspaceView {
  if (w.state !== WorkspaceState.ACTIVE && w.state !== WorkspaceState.ARCHIVED)
    throw new Response('Unrecognized management classification', { status: 503 })
  return {
    name: w.name,
    displayName: w.displayName,
    state: w.state === WorkspaceState.ACTIVE ? 'active' : 'archived',
    etag: w.etag,
    owners: w.owners.map(ownerView),
  }
}

/** A secret store's name without its resource prefix. */
export const secretStoreId = (name: string) => name.replace(/^secretStores\//, '')

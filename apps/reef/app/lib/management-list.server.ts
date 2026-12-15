import {
  OrganizationMembershipOrder,
  OrganizationMemberState,
  OrganizationRole,
} from '@/generated/coral/management/v1/organization_membership_pb'
import { WorkspaceMembershipOrder } from '@/generated/coral/management/v1/membership_pb'
import { OrganizationWorkspaceOrder } from '@/generated/coral/management/v1/organization_workspace_pb'
import { AgentOrder, AgentStatusFilter } from '@/generated/coral/management/v1/agent_pb'
import { WorkspaceRole, WorkspaceState } from '@/generated/coral/management/v1/workspace_pb'
import type { MemberState } from '@/views/management/types'
import type {
  AgentSortColumn,
  AgentStatusOption,
  MemberRoleFilter,
  MemberSortColumn,
  SortDirection,
  WorkspaceSortColumn,
  WorkspaceStateFilter,
} from '@/views/management/list-controls'

const MAX_LIST_QUERY_BYTES = 1024
const UTF8_ENCODER = new TextEncoder()

function parseDirection(raw: string | null): SortDirection {
  return raw === 'desc' ? 'descending' : 'ascending'
}

function parseQuery(raw: string | null): string {
  if (!raw) return ''
  const cleaned = raw.replaceAll('\0', '')
  if (UTF8_ENCODER.encode(cleaned).byteLength <= MAX_LIST_QUERY_BYTES) return cleaned
  let out = ''
  let bytes = 0
  for (const ch of cleaned) {
    const chBytes = UTF8_ENCODER.encode(ch).byteLength
    if (bytes + chBytes > MAX_LIST_QUERY_BYTES) break
    out += ch
    bytes += chBytes
  }
  return out
}

const ORG_MEMBER_ORDERS: Record<
  MemberSortColumn,
  Record<SortDirection, OrganizationMembershipOrder>
> = {
  name: {
    ascending: OrganizationMembershipOrder.NAME_ASC,
    descending: OrganizationMembershipOrder.NAME_DESC,
  },
  email: {
    ascending: OrganizationMembershipOrder.EMAIL_ASC,
    descending: OrganizationMembershipOrder.EMAIL_DESC,
  },
  role: {
    ascending: OrganizationMembershipOrder.ROLE_ASC,
    descending: OrganizationMembershipOrder.ROLE_DESC,
  },
  state: {
    ascending: OrganizationMembershipOrder.STATE_ASC,
    descending: OrganizationMembershipOrder.STATE_DESC,
  },
}

const ORG_MEMBER_STATES: Record<string, { proto: OrganizationMemberState; label: MemberState }> = {
  enabled: { proto: OrganizationMemberState.ENABLED, label: 'Enabled' },
  invited: { proto: OrganizationMemberState.INVITED, label: 'Invited' },
  not_joined: { proto: OrganizationMemberState.NOT_JOINED, label: 'Not joined' },
  disabled: { proto: OrganizationMemberState.DISABLED, label: 'Disabled' },
}

export function parseOrganizationMembersListParams(url: URL) {
  const params = url.searchParams
  const rawSort = params.get('sort')
  const column: MemberSortColumn =
    rawSort === 'email' || rawSort === 'role' || rawSort === 'state' ? rawSort : 'name'
  const direction = parseDirection(params.get('dir'))
  const rawRole = params.get('role')
  const roleFilter: MemberRoleFilter =
    rawRole === 'owner' ? 'Owner' : rawRole === 'member' ? 'Member' : 'all'
  const protoRole =
    roleFilter === 'Owner'
      ? OrganizationRole.OWNER
      : roleFilter === 'Member'
        ? OrganizationRole.MEMBER
        : OrganizationRole.UNSPECIFIED
  const stateEntry = ORG_MEMBER_STATES[params.get('state') ?? '']
  const stateFilter: 'all' | MemberState = stateEntry?.label ?? 'all'
  const protoState = stateEntry?.proto ?? OrganizationMemberState.UNSPECIFIED
  const query = parseQuery(params.get('q'))
  return {
    pageToken: params.get('page') ?? '',
    orderBy: ORG_MEMBER_ORDERS[column][direction],
    role: protoRole,
    state: protoState,
    query,
    view: {
      column,
      direction,
      role: roleFilter,
      state: stateFilter,
      query,
    },
  }
}

const WORKSPACE_MEMBER_ORDERS: Record<
  MemberSortColumn,
  Record<SortDirection, WorkspaceMembershipOrder>
> = {
  name: {
    ascending: WorkspaceMembershipOrder.NAME_ASC,
    descending: WorkspaceMembershipOrder.NAME_DESC,
  },
  email: {
    ascending: WorkspaceMembershipOrder.EMAIL_ASC,
    descending: WorkspaceMembershipOrder.EMAIL_DESC,
  },
  role: {
    ascending: WorkspaceMembershipOrder.ROLE_ASC,
    descending: WorkspaceMembershipOrder.ROLE_DESC,
  },
  state: {
    ascending: WorkspaceMembershipOrder.STATE_ASC,
    descending: WorkspaceMembershipOrder.STATE_DESC,
  },
}

export function parseWorkspaceMembersListParams(url: URL) {
  const params = url.searchParams
  const rawSort = params.get('sort')
  const column: MemberSortColumn =
    rawSort === 'email' || rawSort === 'role' || rawSort === 'state' ? rawSort : 'name'
  const direction = parseDirection(params.get('dir'))
  const rawRole = params.get('role')
  const roleFilter: MemberRoleFilter =
    rawRole === 'owner' ? 'Owner' : rawRole === 'member' ? 'Member' : 'all'
  const protoRole =
    roleFilter === 'Owner'
      ? WorkspaceRole.OWNER
      : roleFilter === 'Member'
        ? WorkspaceRole.MEMBER
        : WorkspaceRole.UNSPECIFIED
  const query = parseQuery(params.get('q'))
  return {
    membersToken: params.get('members') ?? '',
    ownersToken: params.get('owners') ?? '',
    orderBy: WORKSPACE_MEMBER_ORDERS[column][direction],
    role: protoRole,
    query,
    view: {
      column,
      direction,
      role: roleFilter,
      query,
    },
  }
}

const ORG_WORKSPACE_ORDERS: Record<
  WorkspaceSortColumn,
  Record<SortDirection, OrganizationWorkspaceOrder>
> = {
  name: {
    ascending: OrganizationWorkspaceOrder.NAME_ASC,
    descending: OrganizationWorkspaceOrder.NAME_DESC,
  },
  state: {
    ascending: OrganizationWorkspaceOrder.STATE_ASC,
    descending: OrganizationWorkspaceOrder.STATE_DESC,
  },
}

export function parseOrganizationWorkspacesListParams(url: URL) {
  const params = url.searchParams
  const rawSort = params.get('sort')
  const column: WorkspaceSortColumn = rawSort === 'state' ? 'state' : 'name'
  const direction = parseDirection(params.get('dir'))
  const rawState = params.get('state')
  const stateFilter: WorkspaceStateFilter =
    rawState === 'active' ? 'active' : rawState === 'archived' ? 'archived' : 'all'
  const protoState =
    stateFilter === 'active'
      ? WorkspaceState.ACTIVE
      : stateFilter === 'archived'
        ? WorkspaceState.ARCHIVED
        : WorkspaceState.UNSPECIFIED
  const query = parseQuery(params.get('q'))
  return {
    pageToken: params.get('page') ?? '',
    orderBy: ORG_WORKSPACE_ORDERS[column][direction],
    state: protoState,
    query,
    view: {
      column,
      direction,
      state: stateFilter,
      query,
    },
  }
}

const AGENT_ORDERS: Record<AgentSortColumn, Record<SortDirection, AgentOrder>> = {
  name: {
    ascending: AgentOrder.NAME_ASC,
    descending: AgentOrder.NAME_DESC,
  },
  status: {
    ascending: AgentOrder.STATUS_ASC,
    descending: AgentOrder.STATUS_DESC,
  },
  creator: {
    ascending: AgentOrder.CREATOR_ASC,
    descending: AgentOrder.CREATOR_DESC,
  },
}

export function parseAgentsListParams(url: URL) {
  const params = url.searchParams
  const rawSort = params.get('sort')
  const column: AgentSortColumn = rawSort === 'status' || rawSort === 'creator' ? rawSort : 'name'
  const direction = parseDirection(params.get('dir'))
  const rawStatus = params.get('status')
  const statusFilter: AgentStatusOption =
    rawStatus === 'ready' ? 'ready' : rawStatus === 'blocked' ? 'blocked' : 'all'
  const protoStatus =
    statusFilter === 'ready'
      ? AgentStatusFilter.READY
      : statusFilter === 'blocked'
        ? AgentStatusFilter.BLOCKED
        : AgentStatusFilter.UNSPECIFIED
  const query = parseQuery(params.get('q'))
  return {
    pageToken: params.get('page') ?? '',
    orderBy: AGENT_ORDERS[column][direction],
    status: protoStatus,
    query,
    view: {
      column,
      direction,
      status: statusFilter,
      query,
    },
  }
}

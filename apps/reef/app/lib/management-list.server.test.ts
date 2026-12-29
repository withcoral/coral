import { describe, expect, it } from 'vitest'
import {
  OrganizationMembershipOrder,
  OrganizationMemberState,
  OrganizationRole,
} from '@/generated/coral/management/v1/organization_membership_pb'
import { WorkspaceMembershipOrder } from '@/generated/coral/management/v1/membership_pb'
import { OrganizationWorkspaceOrder } from '@/generated/coral/management/v1/organization_workspace_pb'
import { AgentOrder, AgentStatusFilter } from '@/generated/coral/management/v1/agent_pb'
import { WorkspaceRole, WorkspaceState } from '@/generated/coral/management/v1/workspace_pb'
import {
  parseAgentsListParams,
  parseOrganizationMembersListParams,
  parseOrganizationWorkspacesListParams,
  parseWorkspaceMembersListParams,
} from './management-list.server'

describe('management list URL parameter parsers', () => {
  it('defaults every list to Name ascending and ignores unrecognized params', () => {
    const base = new URL(
      'http://localhost/x?sort=bogus&dir=sideways&role=admin&state=weird&status=unknown',
    )
    expect(parseOrganizationMembersListParams(base)).toMatchObject({
      orderBy: OrganizationMembershipOrder.NAME_ASC,
      role: OrganizationRole.UNSPECIFIED,
      state: OrganizationMemberState.UNSPECIFIED,
      query: '',
      view: { column: 'name', direction: 'ascending', role: 'all', state: 'all', query: '' },
    })
    expect(parseWorkspaceMembersListParams(base)).toMatchObject({
      orderBy: WorkspaceMembershipOrder.NAME_ASC,
      role: WorkspaceRole.UNSPECIFIED,
      query: '',
      view: { column: 'name', direction: 'ascending', role: 'all', query: '' },
    })
    expect(parseOrganizationWorkspacesListParams(base)).toMatchObject({
      orderBy: OrganizationWorkspaceOrder.NAME_ASC,
      state: WorkspaceState.UNSPECIFIED,
      query: '',
      view: { column: 'name', direction: 'ascending', state: 'all', query: '' },
    })
    expect(parseAgentsListParams(base)).toMatchObject({
      orderBy: AgentOrder.NAME_ASC,
      status: AgentStatusFilter.UNSPECIFIED,
      query: '',
      view: { column: 'name', direction: 'ascending', status: 'all', query: '' },
    })
  })

  it('maps valid sort, direction, filter, query, and page tokens to gRPC enums', () => {
    expect(
      parseOrganizationMembersListParams(
        new URL(
          'http://localhost/organization/members?sort=state&dir=desc&role=owner&state=not_joined&q=saul&page=p2',
        ),
      ),
    ).toEqual({
      pageToken: 'p2',
      orderBy: OrganizationMembershipOrder.STATE_DESC,
      role: OrganizationRole.OWNER,
      state: OrganizationMemberState.NOT_JOINED,
      query: 'saul',
      view: {
        column: 'state',
        direction: 'descending',
        role: 'Owner',
        state: 'Not joined',
        query: 'saul',
      },
    })

    expect(
      parseWorkspaceMembersListParams(
        new URL(
          'http://localhost/w/members?sort=email&dir=desc&role=member&q=ada&members=m2&owners=o2',
        ),
      ),
    ).toEqual({
      membersToken: 'm2',
      ownersToken: 'o2',
      orderBy: WorkspaceMembershipOrder.EMAIL_DESC,
      role: WorkspaceRole.MEMBER,
      query: 'ada',
      view: {
        column: 'email',
        direction: 'descending',
        role: 'Member',
        query: 'ada',
      },
    })

    expect(
      parseOrganizationWorkspacesListParams(
        new URL(
          'http://localhost/organization/workspaces?sort=state&dir=desc&state=archived&q=ops&page=w2',
        ),
      ),
    ).toEqual({
      pageToken: 'w2',
      orderBy: OrganizationWorkspaceOrder.STATE_DESC,
      state: WorkspaceState.ARCHIVED,
      query: 'ops',
      view: {
        column: 'state',
        direction: 'descending',
        state: 'archived',
        query: 'ops',
      },
    })

    expect(
      parseAgentsListParams(
        new URL('http://localhost/w/agents?sort=creator&dir=asc&status=blocked&q=bot&page=a2'),
      ),
    ).toEqual({
      pageToken: 'a2',
      orderBy: AgentOrder.CREATOR_ASC,
      status: AgentStatusFilter.BLOCKED,
      query: 'bot',
      view: {
        column: 'creator',
        direction: 'ascending',
        status: 'blocked',
        query: 'bot',
      },
    })
  })

  it('strips NUL bytes and clamps oversized UTF-8 queries to 1024 bytes', () => {
    const withNul = parseOrganizationMembersListParams(
      new URL('http://localhost/organization/members?q=al%00berto'),
    )
    expect(withNul.query).toBe('alberto')
    expect(withNul.view.query).toBe('alberto')

    const longMultibyte = 'é'.repeat(600) // 1200 UTF-8 bytes
    const clamped = parseOrganizationMembersListParams(
      new URL(`http://localhost/organization/members?q=${encodeURIComponent(longMultibyte)}`),
    )
    expect(new TextEncoder().encode(clamped.query).byteLength).toBe(1024)
    expect(clamped.query).toBe('é'.repeat(512))
  })
})

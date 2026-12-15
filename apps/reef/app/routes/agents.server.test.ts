import { beforeEach, expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { AgentOrder, AgentStatusFilter } from '@/generated/coral/management/v1/agent_pb'
import { WorkspaceRole, WorkspaceState } from '@/generated/coral/management/v1/workspace_pb'
import { fakeManagementTransport } from '@/lib/management.test-support'
import { loader } from './agents'

const coral = vi.hoisted(() => ({ transport: undefined as unknown }))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => coral.transport,
}))

const workspace = '00000000-0000-4000-8000-000000000001'
const url = `http://127.0.0.1:3000/workspaces/${workspace}/agents`
let lastListRequest: {
  parent: string
  pageToken: string
  orderBy: AgentOrder
  status: AgentStatusFilter
  query: string
} | null
let appliedOrder: AgentOrder

beforeEach(() => {
  lastListRequest = null
  appliedOrder = AgentOrder.NAME_ASC
  coral.transport = fakeManagementTransport({
    workspaces: {
      getWorkspace: ({ name }) => ({
        name,
        effectiveRole: WorkspaceRole.OWNER,
        state: WorkspaceState.ACTIVE,
      }),
    },
    agents: {
      listAgents: ({ parent, pageToken, orderBy, status, query }) => {
        lastListRequest = { parent, pageToken, orderBy, status, query }
        return { agents: [], nextPageToken: 'p2', appliedOrder }
      },
    },
  })
})

it('forwards sort, status, query, and pageToken to Coral and reports serverApplied', async () => {
  appliedOrder = AgentOrder.CREATOR_DESC
  const result = await loader(
    authRouteTestArgs(new Request(`${url}?sort=creator&dir=desc&status=blocked&q=runner&page=c1`), {
      workspace,
    }),
  )
  expect(lastListRequest).toEqual({
    parent: `workspaces/${workspace}`,
    pageToken: 'c1',
    orderBy: AgentOrder.CREATOR_DESC,
    status: AgentStatusFilter.BLOCKED,
    query: 'runner',
  })
  expect(result.data.list).toEqual({
    column: 'creator',
    direction: 'descending',
    status: 'blocked',
    query: 'runner',
    serverApplied: true,
  })

  appliedOrder = AgentOrder.UNSPECIFIED
  const legacy = await loader(authRouteTestArgs(new Request(url), { workspace }))
  expect(legacy.data.list.serverApplied).toBe(false)
})

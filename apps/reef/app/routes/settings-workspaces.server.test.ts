import { beforeEach, expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { WorkspaceRole, WorkspaceState } from '@/generated/coral/management/v1/workspace_pb'
import { fakeManagementTransport } from '@/lib/management.test-support'
import { action, loader } from './settings-workspaces'

const coral = vi.hoisted(() => ({ transport: undefined as unknown }))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => coral.transport,
}))
const origin = 'http://127.0.0.1:3000'
const url = `${origin}/settings/workspaces`
const name = 'workspaces/00000000-0000-4000-8000-000000000001'
let calls: unknown[]
/** The workspaces whose owners the loader read. */
let ownersRead: string[]

beforeEach(() => {
  calls = []
  ownersRead = []
  const mutation = (method: string) => (request: object) => {
    // Only the fields the form set, without the message's own metadata.
    calls.push([method, Object.fromEntries(Object.entries(request).filter(([k]) => k[0] !== '$'))])
    return {}
  }
  coral.transport = fakeManagementTransport({
    workspaces: {
      listWorkspaces: () => ({
        workspaces: [
          {
            name: 'workspaces/ops',
            displayName: 'Operations',
            state: WorkspaceState.ACTIVE,
            effectiveRole: WorkspaceRole.OWNER,
            etag: 'v1',
          },
          {
            name: 'workspaces/old',
            displayName: 'Old ops',
            state: WorkspaceState.ARCHIVED,
            effectiveRole: WorkspaceRole.MEMBER,
            etag: 'v2',
          },
        ],
      }),
      archiveWorkspace: mutation('archive'),
      restoreWorkspace: mutation('restore'),
    },
    memberships: {
      listWorkspaceOwners: ({ parent }) => {
        ownersRead.push(parent)
        return {
          owners: [
            {
              user: 'users/grace',
              enabled: true,
              profile: { user: 'users/grace', displayName: 'Grace Hopper' },
            },
          ],
        }
      },
    },
  })
})

const submit = (fields: Record<string, string>) => {
  const form = new FormData()
  form.set('name', name)
  form.set('etag', 'v1')
  for (const [key, value] of Object.entries(fields)) form.set(key, value)
  return action(
    authRouteTestArgs(
      new Request(url, { method: 'POST', headers: { origin }, body: form }),
      {},
      null,
    ),
  )
}

const grace = {
  user: 'users/grace',
  enabled: true,
  profile: { user: 'users/grace', name: 'Grace Hopper', email: '', local: false },
}

// Catches: an archived workspace left out, as the switcher leaves it out, a row
// that opens a page the archived workspace no longer has, or a member not told
// who can restore it. A local deployment has one person, so it reads no owners.
it.each([
  ['with people', 'test-coral-token', [grace]],
  ['in a local deployment', null, []],
])(
  'lists every workspace you are a member of, archived ones on their activity, %s',
  async (_, token, owners) => {
    const result = await loader(authRouteTestArgs(new Request(url), {}, token))
    expect(result?.data.workspaces).toEqual([
      {
        name: 'workspaces/ops',
        displayName: 'Operations',
        path: '/workspaces/ops',
        state: 'active',
        role: 'owner',
        etag: 'v1',
        owners,
      },
      {
        name: 'workspaces/old',
        displayName: 'Old ops',
        path: '/workspaces/old/activity',
        state: 'archived',
        role: 'member',
        etag: 'v2',
        owners,
      },
    ])
    expect(result?.data.people).toBe(token !== null)
    expect(ownersRead).toEqual(token ? ['workspaces/ops', 'workspaces/old'] : [])
  },
)

// Catches: an action sent to the wrong method, or without the etag you read.
it.each([
  ['an archive', 'archive', 'Workspace archived.'],
  ['a restore', 'restore', 'Workspace restored.'],
])('applies %s to the workspace the row names', async (_, intent, message) => {
  const result = await submit({ intent })
  expect(result).toMatchObject({ data: { error: null, message } })
  expect(calls).toEqual([[intent, { name, etag: 'v1' }]])
})

// Catches: a forged form reaching Coral with an unknown action or a target
// that is not a workspace.
it.each([
  ['an unknown action', { intent: 'deleteWorkspace' }],
  ['an action named like an inherited object key', { intent: 'constructor' }],
  ['a target that is not a workspace', { intent: 'archive', name: 'users/ada' }],
])('refuses %s without calling Coral', async (_, fields) => {
  const refused = await submit(fields).then(
    () => undefined,
    (error: unknown) => error as Response,
  )
  expect(refused?.status).toBe(400)
  expect(calls).toEqual([])
})

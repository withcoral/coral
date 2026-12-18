import { Code, ConnectError } from '@connectrpc/connect'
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

const listed = (id: string, displayName: string, archived = false, owner = !archived) => ({
  name: `workspaces/${id}`,
  displayName,
  state: archived ? WorkspaceState.ARCHIVED : WorkspaceState.ACTIVE,
  effectiveRole: owner ? WorkspaceRole.OWNER : WorkspaceRole.MEMBER,
  etag: archived ? 'v2' : 'v1',
})
const graceOwner = {
  user: 'users/grace',
  enabled: true,
  profile: { user: 'users/grace', displayName: 'Grace Hopper' },
}

/** Serves `workspaces`, and answers each owners read with `owners`. */
function serve({
  workspaces = [listed('ops', 'Operations'), listed('old', 'Old ops', true)],
  owners = async (_parent: string, _pageToken: string) => ({ owners: [graceOwner] }) as object,
  mutationError,
}: {
  workspaces?: ReturnType<typeof listed>[]
  owners?: (parent: string, pageToken: string) => Promise<object>
  mutationError?: ConnectError
} = {}) {
  const mutation = (method: string) => (request: object) => {
    // Only the fields the form set, without the message's own metadata.
    calls.push([method, Object.fromEntries(Object.entries(request).filter(([k]) => k[0] !== '$'))])
    if (mutationError) throw mutationError
    return {}
  }
  coral.transport = fakeManagementTransport({
    workspaces: {
      listWorkspaces: () => ({ workspaces }),
      archiveWorkspace: mutation('archive'),
      restoreWorkspace: mutation('restore'),
    },
    memberships: {
      listWorkspaceOwners: ({ parent, pageToken }) => {
        ownersRead.push(parent)
        return owners(parent, pageToken)
      },
    },
  })
}

beforeEach(() => {
  calls = []
  ownersRead = []
  serve()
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

const people = () => authRouteTestArgs(new Request(url), {}, 'test-coral-token')

// Catches: a member who left a workspace after the list was read losing the
// whole page instead of that one row.
it('leaves out a workspace whose owners Coral no longer shows you', async () => {
  serve({
    owners: async (parent) => {
      if (parent === 'workspaces/old') throw new ConnectError('not found', Code.NotFound)
      return { owners: [graceOwner] }
    },
  })
  const result = await loader(people())
  expect(result?.data.workspaces.map((w) => w.name)).toEqual(['workspaces/ops'])
})

// Catches: a page that shows only the first page of owners, so the "+N"
// count under-reports them.
it('reads every page of owners', async () => {
  serve({
    workspaces: [listed('ops', 'Operations')],
    owners: async (_parent, pageToken) =>
      pageToken
        ? { owners: [graceOwner] }
        : {
            owners: [{ ...graceOwner, user: 'users/ada', profile: { user: 'users/ada' } }],
            nextPageToken: 'next',
          },
  })
  const result = await loader(people())
  expect(result?.data.workspaces[0]?.owners.map((o) => o.user)).toEqual([
    'users/ada',
    'users/grace',
  ])
})

// Catches: a person in many workspaces sending every owners read at once.
it('reads the owners of a few workspaces at a time', async () => {
  let inFlight = 0
  let most = 0
  serve({
    workspaces: Array.from({ length: 20 }, (_, i) => listed(`w${i}`, `Workspace ${i}`)),
    owners: async () => {
      most = Math.max(most, ++inFlight)
      await new Promise((resolve) => setTimeout(resolve, 1))
      inFlight--
      return { owners: [graceOwner] }
    },
  })
  const result = await loader(people())
  expect(result?.data.workspaces).toHaveLength(20)
  expect(most).toBeGreaterThan(1)
  expect(most).toBeLessThanOrEqual(6)
})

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

// Catches: a refusal reported as a success, or a stale etag reported as a
// generic failure, so you do not learn to reload.
it.each([
  [
    'a member',
    new ConnectError('denied', Code.PermissionDenied),
    403,
    'You do not have permission for this action.',
  ],
  [
    'a stale etag',
    new ConnectError('changed', Code.Aborted),
    409,
    'This item changed. Reload the page.',
  ],
])('reports the refusal of %s', async (_, error, status, reason) => {
  serve({ mutationError: error })
  const result = await submit({ intent: 'archive' })
  expect(result).toMatchObject({ init: { status } })
  expect((result as { data: { error: string } }).data.error).toMatch(
    new RegExp(`^Coral could not archive the workspace\\. .*${reason.replace(/\./g, '\\.')}`),
  )
})

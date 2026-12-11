import type { RouteConfigEntry } from '@react-router/dev/routes'
import { Code, ConnectError } from '@connectrpc/connect'
import {
  createMemoryRouter,
  isRouteErrorResponse,
  matchRoutes,
  type RouteObject,
} from 'react-router'
import { afterEach, beforeEach, expect, it, onTestFinished, vi } from 'vitest'
import { authTestContext } from '@/auth/server-context.test-helper'
import { fakeManagement } from '@/lib/management.test-support'
import routes from '../routes'
import * as tools from './tools'
import { CredentialRoute_Kind } from '@/generated/coral/management/v1/provider_pb'
import { selectionKey } from '@/views/providers/selection'

const TOOL_COUNT = 1229
let toolCount = TOOL_COUNT

const mocks = vi.hoisted(() => ({
  workspace: vi.fn(),
  tools: vi.fn(),
  tool: vi.fn(),
  providers: vi.fn(),
  userAccounts: vi.fn(),
  summary: vi.fn(),
  privateTools: vi.fn(),
  sharedTools: vi.fn(),
  provider: vi.fn(),
}))
vi.mock('@/lib/workspace-route.server', () => ({ authorizedWorkspace: mocks.workspace }))
vi.mock('@/views/tools/tools-page', () => ({
  ToolsPage: () => null,
}))

const workspace = '29a180e5-397c-4844-92de-8bbea6066235'
const providerId = '11111111-1111-4111-8111-111111111111'
const base = `/workspaces/${workspace}/providers/${providerId}`
const provider = `workspaces/${workspace}/providers/11111111-1111-4111-8111-111111111111`
const privateProvider = `workspaces/${workspace}/providers/99999999-9999-4999-8999-999999999999`
const sharedProvider = `workspaces/${workspace}/providers/88888888-8888-4888-8888-888888888888`
const tabs = `/workspaces/${workspace}/tools`
const api = fakeManagement({
  providers: { listProviders: mocks.providers, getTool: mocks.tool, getProvider: mocks.provider },
  policies: { listToolAccess: mocks.tools },
  privateTools: { listPrivateTools: mocks.privateTools },
  sharedTools: { listSharedTools: mocks.sharedTools },
  accounts: { listUserAccounts: mocks.userAccounts },
  activity: { summarizeActivity: mocks.summary },
})
const routers: ReturnType<typeof createMemoryRouter>[] = []

beforeEach(() => {
  vi.resetAllMocks()
  toolCount = TOOL_COUNT
  mocks.workspace.mockResolvedValue({
    api,
    workspace: {
      name: `workspaces/${workspace}`,
      path: `/workspaces/${workspace}`,
      effectiveRole: 'owner',
      state: 'active',
    },
  })
  mocks.providers.mockResolvedValue({
    providers: [
      {
        name: provider,
        displayName: 'GitHub',
        namespace: 'github',
        state: 1,
        credentialRoute: { kind: 1 },
        blockers: [],
        etag: 'test',
      },
    ],
    nextPageToken: '',
  })
  mocks.userAccounts.mockResolvedValue({ accounts: [] })
  mocks.summary.mockResolvedValue({})
  // The shared and the private group, which these tests leave empty.
  mocks.privateTools.mockResolvedValue({ privateProvider })
  mocks.sharedTools.mockResolvedValue({ sharedProvider })
  mocks.provider.mockImplementation(({ name }: { name: string }) => ({
    name,
    displayName: name === sharedProvider ? 'Shared' : 'Private',
    state: 1,
  }))
  mocks.tool.mockImplementation(({ relativePath }: { relativePath: string }) =>
    relativePath.startsWith('actions.tool')
      ? { summary: `Tool ${relativePath}`, description: 'The prose.' }
      : Promise.reject(new ConnectError('NOT_FOUND', Code.NotFound)),
  )
  // 1,229 tools span two pages of the loader's page size.
  mocks.tools.mockImplementation(
    ({
      parent,
      pageToken = '',
      pageSize,
    }: {
      parent: string
      pageToken: string
      pageSize: number
    }) => {
      if (parent === privateProvider || parent === sharedProvider)
        return Promise.resolve({ tools: [] })
      const start = Number(pageToken)
      const end = Math.min(start + pageSize, toolCount)
      return Promise.resolve({
        tools: Array.from({ length: end - start }, (_, i) => ({
          tool: `${provider}/tools/${Buffer.from(`actions/tool${start + i}`).toString('base64url')}`,
          relativePath: `actions.tool${start + i}`,
          accessState: 3,
          available: true,
          diagnostics: [],
          tags: ['actions'],
        })),
        nextPageToken: end < toolCount ? String(end) : '',
      })
    },
  )
})
afterEach(() => {
  for (const router of routers.splice(0)) router.dispose()
  vi.useRealTimers()
})

function find(entries: RouteConfigEntry[]): RouteConfigEntry[] {
  return entries.flatMap((entry) =>
    entry.file === 'routes/tools.tsx' ? [entry] : find(entry.children ?? []),
  )
}

async function convert(entry: RouteConfigEntry): Promise<RouteObject> {
  const module = entry.file === 'routes/tools.tsx' ? tools : await import('./tools-selection')
  return {
    id: entry.id ?? entry.file,
    path: entry.path,
    index: entry.index,
    loader: module.loader,
    shouldRevalidate: module.shouldRevalidate,
    children: entry.children && (await Promise.all(entry.children.map(convert))),
  } as RouteObject
}

async function makeRouter(entry = `${base}/tools/actions.tool0`) {
  const config = await routes
  const router = createMemoryRouter(await Promise.all(find(config).map(convert)), {
    initialEntries: [entry],
    getContext: () => authTestContext(null),
  })
  routers.push(router)
  await new Promise<void>((resolve) => {
    if (router.state.initialized) return resolve()
    const unsubscribe = router.subscribe((state) => {
      if (state.initialized) {
        unsubscribe()
        resolve()
      }
    })
  })
  return router
}

// Catches: the load going back to one read per hundred tools, or to a second
// catalog-sized set of policy reads.
it.each([
  [101, 1],
  [TOOL_COUNT, 2],
])('loads %i tools and their policies in %i reads', async (count, reads) => {
  toolCount = count
  const loaded = await tools.loader({
    request: new Request(`https://reef.test${tabs}`),
    context: authTestContext(null),
    params: { workspace },
  } as never)
  const listed = await loaded!.data.toolReads[providerId]!
  expect(listed).toHaveLength(count)
  expect(listed.every((tool: { policy: string }) => tool.policy === 'disabled')).toBe(true)
  expect(mocks.tools.mock.calls.filter(([call]) => call.parent === provider)).toHaveLength(reads)
})

const toolName = (key: string) => `${provider}/tools/${Buffer.from(key).toString('base64url')}`
const loadTree = async () =>
  (await tools.loader({
    request: new Request(`https://reef.test${tabs}`),
    context: authTestContext(null),
    params: { workspace },
  } as never))!.data

// Catches: a tool's calls credited to the tool that holds its Call Path now, a window
// other than the 30 days the column names, or a failed summary that blanks the catalog
// or shows zero calls.
it('counts calls by provider and Tool Key, and leaves them out when the summary is unavailable', async () => {
  toolCount = 2
  mocks.summary.mockResolvedValue({
    tools: [
      // Called when its path was `actions.tool1`, which another tool holds now.
      {
        tool: toolName('actions/tool0'),
        callPath: 'coral.providers.github.actions.tool1',
        calls: 5n,
        daily: [1n, 0n, 4n],
      },
    ],
  })
  const tree = await loadTree()
  expect(mocks.summary.mock.lastCall?.[0]).toMatchObject({
    workspace: `workspaces/${workspace}`,
    days: 30,
  })
  const toolCalls = await tree.toolCalls
  const usage = (key: string) => toolCalls?.tools[selectionKey(providerId, key)]
  expect(toolCalls?.days).toBe(30)
  expect([usage('actions/tool0'), usage('actions/tool1')]).toEqual([
    { calls: 5, daily: [1, 0, 4], callers: [] },
    undefined,
  ])

  mocks.summary.mockRejectedValue(new ConnectError('unavailable', Code.Unavailable))
  const unavailable = await loadTree()
  expect(await unavailable.toolCalls).toBeNull()
  expect(await unavailable.toolReads[providerId]).toHaveLength(2)
})

/** A read that settles only when the test says so. */
function held<T>() {
  let settle!: (value: T) => void
  const read = new Promise<T>((resolve) => {
    settle = resolve
  })
  return { read, settle }
}

// Catches: the page waiting for the slowest provider's tools or for a slow
// summary before it shows anything, as it did when Graph's 17,911 tools and a
// 10-second summary held the whole Tools page.
it('returns every group before any provider’s tools or the call counts arrive', async () => {
  const summary = held<object>()
  const firstPage = held<object>()
  mocks.summary.mockReturnValue(summary.read)
  const respond = mocks.tools.getMockImplementation()!
  mocks.tools.mockImplementation((request: { parent: string }) =>
    request.parent === provider ? firstPage.read : respond(request),
  )
  const tree = await loadTree()
  expect(tree.providers.map((group: { displayName: string }) => group.displayName)).toEqual([
    'GitHub',
    'Shared',
    'Private',
  ])
  const pending = Symbol('pending')
  const now = <T>(read: Promise<T>) => Promise.race([read, Promise.resolve(pending)])
  expect(await now(tree.toolReads[providerId]!)).toBe(pending)
  expect(await now(tree.toolCalls)).toBe(pending)
  summary.settle({})
  firstPage.settle({ tools: [], nextPageToken: '' })
  expect(await tree.toolReads[providerId]).toEqual([])
})

// Catches: the provider the address names waiting for the provider list, or
// its tools read twice.
it('starts reading the addressed provider’s tools before the provider list returns', async () => {
  const list = held<object>()
  const listed = await mocks.providers()
  mocks.providers.mockReturnValue(list.read)
  const loading = tools.loader({
    request: new Request(`https://reef.test${base}`),
    context: authTestContext(null),
    params: { workspace, provider: providerId },
  } as never)
  await vi.waitFor(() =>
    expect(mocks.tools.mock.calls.some(([call]) => call.parent === provider)).toBe(true),
  )
  list.settle(listed)
  const tree = (await loading)!.data
  expect(await tree.toolReads[providerId]).toHaveLength(TOOL_COUNT)
  expect(mocks.tools.mock.calls.filter(([call]) => call.parent === provider)).toHaveLength(2)
})

// Catches: an address that is not found leaving its provider's read running,
// or starting every other provider's read for a page that does not render.
it('ends the addressed provider’s read and reads no other provider when the address is not found', async () => {
  const missing = '22222222-2222-4222-8222-222222222222'
  const signals: (AbortSignal | undefined)[] = []
  const respond = mocks.tools.getMockImplementation()!
  mocks.tools.mockImplementation(
    (request: { parent: string; pageToken: string }, options?: { signal?: AbortSignal }) => {
      if (request.parent === privateProvider || request.parent === sharedProvider)
        return respond(request)
      signals.push(options?.signal)
      return new Promise(() => {})
    },
  )
  await expect(
    tools.loader({
      request: new Request(`https://reef.test${base}`),
      context: authTestContext(null),
      params: { workspace, provider: missing },
    } as never),
  ).rejects.toMatchObject({ status: 404 })
  // A read the loader started reaches the fake service after the client's own promise steps.
  await new Promise(setImmediate)
  expect(
    mocks.tools.mock.calls
      .map(([call]) => call.parent)
      .filter((parent) => parent !== privateProvider && parent !== sharedProvider),
  ).toEqual([`workspaces/${workspace}/providers/${missing}`])
  expect(signals[0]?.aborted).toBe(true)
})

// Catches: a provider read's deadline spent on the reads before it, so a slow
// provider list leaves every provider little time or none.
it('starts each provider read’s deadline with that read', async () => {
  const deadlines: AbortController[] = []
  const timeout = vi.spyOn(AbortSignal, 'timeout')
  onTestFinished(() => timeout.mockRestore())
  timeout.mockImplementation(() => {
    const deadline = new AbortController()
    deadlines.push(deadline)
    return deadline.signal
  })
  const list = held<object>()
  const listed = await mocks.providers()
  mocks.providers.mockReturnValue(list.read)
  const loading = tools.loader({
    request: new Request(`https://reef.test${tabs}`),
    context: authTestContext(null),
    params: { workspace },
  } as never)
  await vi.waitFor(() => expect(mocks.providers).toHaveBeenCalled())
  // The list is slow; a deadline that ran out now must not end a read that starts later.
  expect(deadlines).toHaveLength(0)
  list.settle(listed)
  const tree = (await loading)!.data
  expect(deadlines).toHaveLength(1)
  expect(await tree.toolReads[providerId]).toHaveLength(TOOL_COUNT)
})

// Catches: a failed later page showing a provider's first page as its whole
// catalog, or one provider's failure taking the page down with it.
it.each([Code.Unavailable, Code.PermissionDenied])(
  'fails only that provider’s tools when a later read fails with %s',
  async (code) => {
    const respond = mocks.tools.getMockImplementation()!
    mocks.tools.mockImplementation((request: { parent: string; pageToken: string }) =>
      request.parent === provider && request.pageToken
        ? Promise.reject(new ConnectError('failed', code))
        : respond(request),
    )
    const router = await makeRouter()
    expect(router.state.errors).toBeNull()
    const tree = router.state.loaderData.tools
    expect(tree.providers.map((group: { id: string }) => group.id)).toContain(providerId)
    await expect(tree.toolReads[providerId]).rejects.toMatchObject({ code })
  },
)

it('keeps the 1,229-tool tree out of tool navigation responses, but reauthorizes each click', async () => {
  const router = await makeRouter()
  expect(router.state.errors).toBeNull()
  const tree = router.state.loaderData.tools
  expect(await tree.toolReads[providerId]).toHaveLength(TOOL_COUNT)
  const initialAuthCalls = mocks.workspace.mock.calls.length
  await router.navigate(`${base}/tools/actions.tool1`)
  expect(router.state.errors).toBeNull()
  expect(router.state.loaderData.tools).toBe(tree)
  expect(mocks.workspace.mock.calls.length).toBeGreaterThan(initialAuthCalls)
  expect(JSON.stringify(router.state.loaderData['tools-provider-tool']).length).toBeLessThan(2000)
  expect(router.state.loaderData['tools-provider-tool'].selectedToolDetail).toEqual({
    kind: 'provider',
    relativePath: 'actions.tool1',
    summary: 'Tool actions.tool1',
    description: 'The prose.',
  })
  expect(mocks.tool.mock.lastCall?.[0]).toMatchObject({
    parent: provider,
    relativePath: 'actions.tool1',
  })

  mocks.workspace.mockRejectedValueOnce(new Response('Forbidden', { status: 403 }))
  await router.navigate(`${base}/tools/actions.tool2`)
  expect(router.state.errors).not.toBeNull()
})

it('reloads the catalog on an explicit refresh', async () => {
  const router = await makeRouter()
  expect(router.state.errors).toBeNull()
  const tree = router.state.loaderData.tools
  await router.revalidate()
  expect(router.state.loaderData.tools).not.toBe(tree)
})

function policyForm() {
  const form = new FormData()
  form.set('intent', 'policy')
  return form
}
const updated = { provider: providerId, tool: 'tool', status: 'updated' }

// Catches: a policy toggle reloading the whole catalog, or a result the page
// cannot apply leaving it to show what Coral did not save.
it.each([
  ['any other mutation', new FormData(), { error: null, message: 'Saved.' }, true],
  ['a saved policy', policyForm(), { error: null, tools: [updated], blockers: {} }, false],
  ['a policy without blockers', policyForm(), { error: null, tools: [updated] }, true],
  [
    'a policy partly saved',
    policyForm(),
    {
      error: null,
      blockers: {},
      tools: [updated, { ...updated, status: 'failed', reason: 'denied' }],
    },
    true,
  ],
  ['a rejected policy', policyForm(), { error: 'Denied.' }, true],
  ['a lost response', policyForm(), undefined, true],
])('after %s, reloads the catalog: %#', (_label, formData, actionResult, reloads) => {
  expect(
    tools.shouldRevalidate({
      currentUrl: new URL(`https://reef.test${base}/tools/actions.tool0`),
      nextUrl: new URL(`https://reef.test${base}/tools/actions.tool1`),
      formMethod: 'POST',
      formData,
      actionResult,
      defaultShouldRevalidate: true,
    } as never),
  ).toBe(reloads)
})

function decide(from: string, to: string) {
  return tools.shouldRevalidate({
    currentUrl: new URL(`https://reef.test${from}`),
    nextUrl: new URL(`https://reef.test${to}`),
    defaultShouldRevalidate: true,
  } as never)
}

// Catches: a policy saved during a navigation that only opens a tool waiting a
// load longer before a refresh replaces it, or one saved during a real reload
// replaced by that reload's older read.
/** A location of the page, as the router reports it. */
const at = (path: string) => {
  const url = new URL(`https://reef.test${path}`)
  return { pathname: url.pathname, search: url.search, hash: '', state: null, key: path }
}

type Under = { navigating?: string; revalidation?: 'loading'; fetcher?: string }
it.each<[string, Under, boolean]>([
  ['opening a tool', { navigating: `${base}/tools/actions.tool1` }, false],
  ['changing the query', { navigating: `${base}/tools/actions.tool0?q=x` }, true],
  ['Retry', { revalidation: 'loading' }, true],
  ['another change revalidating', { fetcher: 'removeSharedTool' }, true],
  ['a policy change the page patches', { fetcher: 'policy' }, false],
])('while %s, a load under way reads the catalog: %s', (_, under, reads) => {
  const data = new FormData()
  data.set('intent', under.fetcher ?? '')
  const patched = {
    error: null,
    blockers: {},
    tools: [{ provider: providerId, tool: 'actions.tool0', status: 'updated' }],
  }
  expect(
    tools.reloadsCatalog({
      location: at(`${base}/tools/actions.tool0`),
      navigation: (under.navigating
        ? { state: 'loading', location: at(under.navigating) }
        : { state: 'idle' }) as never,
      revalidation: under.revalidation ?? 'idle',
      fetchers: (under.fetcher
        ? [{ state: 'loading', formMethod: 'POST', formData: data, data: patched, key: 'f' }]
        : []) as never,
    }),
  ).toBe(reads)
})

// Catches: the parent loader re-fetching the whole catalog when the rail or a
// row only changes which provider or tool the address names.
it('reuses the tree across selection changes on the page, but not on leaving it', async () => {
  const router = await makeRouter()
  expect(router.state.errors).toBeNull()
  const tree = router.state.loaderData.tools
  const page = `${base.replace(/\/[^/]+$/, '')}`
  for (const next of [tabs, `${tabs}/private`, `${tabs}/shared`, base, tabs]) {
    await router.navigate(next)
    expect(router.state.errors).toBeNull()
    expect(router.state.loaderData.tools).toBe(tree)
  }
  expect(decide(tabs, `${page}/new`)).toBe(true)
  expect(decide(`${page}/new`, tabs)).toBe(true)
  expect(decide(tabs, tabs.replace('tools', 'agents'))).toBe(true)
  // An agent's private tool is a selection on the page, as your own is.
  expect(decide(`${tabs}/private`, `${tabs}/private/people.greet/agents/worker`)).toBe(false)
  expect(decide(`${tabs}/private/people.greet/agents/worker`, `${tabs}/shared/mail.remind`)).toBe(
    false,
  )
  // Another workspace's page holds another catalog.
  expect(decide(tabs, tabs.replace(workspace, workspace.replace('2', '3')))).toBe(true)
  // Settings is a page of its own; returning from it reloads the catalog.
  expect(decide(`${base}/settings`, base)).toBe(true)
})

// Catches: an address the catalog cannot name rendering a page.
it.each([
  `/workspaces/${workspace}/providers/not-a-uuid`,
  `/workspaces/${workspace}/providers/22222222-2222-4222-8222-222222222222`,
  `${base}/tools/missingTool`,
  `${tabs}/unknown`,
  `${tabs}/shared/missingTool`,
  `${tabs}/private/missingTool`,
  `${tabs}/private/missingTool/agents/worker`,
])('answers 404 for %s', async (path) => {
  const router = await makeRouter(path)
  const [error] = Object.values(router.state.errors ?? {})
  expect(isRouteErrorResponse(error) && error.status).toBe(404)
})

function toObjects(entries: RouteConfigEntry[]): RouteObject[] {
  return entries.map(
    (entry) =>
      ({
        path: entry.path,
        index: entry.index,
        children: entry.children && toObjects(entry.children),
      }) as RouteObject,
  )
}

// Catches: an organization-wide provider page coming back. Providers belong
// to one workspace, so no route serves them at the organization.
it.each([
  '/organization/providers',
  '/organization/providers/new',
  `/organization/providers/${providerId}`,
])('serves no page at %s', async (path) => {
  expect(matchRoutes(toObjects(await routes), path)).toBeNull()
})

// Catches: the page losing your account state, or folding it into Coral's
// provider blockers.
it('reads your own account apart from the provider blockers', async () => {
  const listed = await mocks.providers()
  mocks.providers.mockResolvedValue({
    ...listed,
    providers: [{ ...listed.providers[0], credentialRoute: { kind: CredentialRoute_Kind.CALLER } }],
  })
  mocks.userAccounts.mockResolvedValue({ accounts: [{ provider, account: {} }] })
  const router = await makeRouter()
  const [view] = router.state.loaderData.tools.providers
  expect(view.blockers).toEqual([])
  expect(view.personalAccountAction).toBe('Connect your account')
})

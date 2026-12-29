/** @vitest-environment happy-dom */
import { act, createRef, useLayoutEffect } from 'react'
import { createRoot } from 'react-dom/client'
import { createMemoryRouter, Outlet, RouterProvider, useLoaderData } from 'react-router'
import { createStore, Provider } from 'jotai'
import { renderToString } from 'react-dom/server'
import { afterEach, expect, it, vi } from 'vitest'
import type { ActivityPage, ActivityRow, ExecutionRow } from '@/views/activity/types'
import type { ActivityObservation } from './activity-live-types'
import { activityObservation, activityView, useActivityReader } from './activity-observation'
import { loadActivityPage } from './activity-page-fetch'
import { liveTarget } from '@/views/activity/navigation'
import { runRow, taskRow } from '@/views/activity/fixtures'

const page: ActivityPage = {
  rows: [],
  branches: {},
  expanded: [],
  hasBefore: false,
  hasAfter: false,
  anchorUnavailable: false,
  listUnavailable: false,
  agent: null,
  detail: null,
  unavailable: false,
  selected: null,
  selectedRow: null,
  listPath: '/activity',
}
/** One stream event that carries `value` as the observed page. */
const snapshot = (value: ActivityPage) =>
  new TextEncoder().encode(`data: ${JSON.stringify({ kind: 'page', page: value })}\n\n`)
afterEach(() => {
  vi.unstubAllGlobals()
  vi.useRealTimers()
})
it('aborts an unused subscription and ignores even a transport that delivers after cancellation', async () => {
  let controller!: ReadableStreamDefaultController<Uint8Array>
  let signal!: AbortSignal
  vi.stubGlobal(
    'fetch',
    vi.fn((_url, init) => {
      signal = init.signal
      return Promise.resolve(
        new Response(
          new ReadableStream({
            start(c) {
              controller = c
            },
          }),
          { headers: { 'Content-Type': 'text/event-stream' } },
        ),
      )
    }),
  )
  const store = createStore()
  const state = activityObservation(page, '/activity', '')
  const unmount = store.sub(state, () => {})
  await vi.waitFor(() => expect(controller).toBeDefined())
  await Promise.resolve()
  unmount()
  expect(signal.aborted).toBe(true)
  controller.enqueue(
    new TextEncoder().encode(
      `data: ${JSON.stringify({ kind: 'page', page: { ...page, hasAfter: true } })}\n\n`,
    ),
  )
  await new Promise((resolve) => setTimeout(resolve, 0))
  expect(store.get(state).page.hasAfter).toBe(false)
})
it('reconnects with the latest bounded viewport without hiding the current window during a scroll request', async () => {
  vi.useFakeTimers()
  let controller!: ReadableStreamDefaultController<Uint8Array>
  const requests: ActivityObservation[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn((_url, init) => {
      requests.push(JSON.parse(init.body))
      return Promise.resolve(
        new Response(
          new ReadableStream({
            start(c) {
              controller = c
              // Coral always answers a connection with its first snapshot.
              c.enqueue(snapshot(initial))
              init.signal.addEventListener(
                'abort',
                () => c.error(new DOMException('Canceled', 'AbortError')),
                { once: true },
              )
            },
          }),
          { headers: { 'Content-Type': 'text/event-stream' } },
        ),
      )
    }),
  )
  const initial = { ...page, expanded: ['run'] }
  const store = createStore()
  const state = activityObservation(initial, '/activity', '')
  const unmount = store.sub(state, () => {})
  try {
    await vi.waitFor(() => expect(requests).toHaveLength(1))
    const viewport = { offset: 125, anchor: 'run/events/150', preceding: 25 }
    store.set(state, { kind: 'viewport', parent: 'run', viewport })
    expect(store.get(state).connected).toBe(true)
    await vi.advanceTimersByTimeAsync(120)
    expect(requests).toHaveLength(2)
    expect(requests[1].window.branches.run).toEqual(viewport)
    controller.close()
    await vi.waitFor(() => expect(store.get(state).connected).toBe(false))
    await vi.advanceTimersByTimeAsync(2000)
    expect(requests).toHaveLength(3)
    expect(requests[2].window.branches.run).toEqual(viewport)
  } finally {
    unmount()
    await vi.advanceTimersByTimeAsync(0)
  }
})
// A snapshot answers the request that opened its connection. It must not put
// back the child offset that the reader has scrolled away from since.
it('requests the viewport a reader scrolls to before the first snapshot answers', async () => {
  vi.useFakeTimers()
  let controller!: ReadableStreamDefaultController<Uint8Array>
  const requests: ActivityObservation[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn((_url, init) => {
      requests.push(JSON.parse(init.body))
      return Promise.resolve(
        new Response(
          new ReadableStream({
            start(c) {
              controller = c
              init.signal.addEventListener(
                'abort',
                () => c.error(new DOMException('Canceled', 'AbortError')),
                { once: true },
              )
            },
          }),
          { headers: { 'Content-Type': 'text/event-stream' } },
        ),
      )
    }),
  )
  const initial: ActivityPage = {
    ...page,
    expanded: ['run'],
    branches: { run: { offset: 0, total: '300', rows: [], next: '', unavailable: false } },
  }
  const store = createStore()
  const state = activityObservation(initial, '/activity', '')
  const unmount = store.sub(state, () => {})
  try {
    await vi.waitFor(() => expect(controller).toBeDefined())
    const viewport = { offset: 125, anchor: 'run/events/150', preceding: 25 }
    store.set(state, { kind: 'viewport', parent: 'run', viewport })
    // The first snapshot reports the window the connection was opened with.
    controller.enqueue(snapshot(initial))
    await vi.advanceTimersByTimeAsync(120)
    expect(requests).toHaveLength(2)
    expect(requests[1].window.branches.run).toEqual(viewport)
  } finally {
    unmount()
    await vi.advanceTimersByTimeAsync(0)
  }
})
it('keeps history reading identities when observation reconnects', async () => {
  vi.useFakeTimers()
  const root = 'workspaces/w/runs/r'
  const initial: ActivityPage = {
    ...page,
    listPath: '/activity',
    rows: [
      {
        kind: 'run',
        name: root,
        workspace: 'workspaces/w',
        agent: '',
        actor: 'you',
        task: '',
        state: 'running',
        startedAt: '2026-01-01T00:00:00.000Z',
        endedAt: null,
        durationNanos: '1',
        requiresAction: true,
      },
    ],
  }
  const requests: ActivityObservation[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn((_url, init) => {
      requests.push(JSON.parse(init.body))
      return Promise.resolve(
        new Response(`data: ${JSON.stringify({ kind: 'page', page: initial })}\n\n`, {
          headers: { 'Content-Type': 'text/event-stream' },
        }),
      )
    }),
  )
  const store = createStore()
  const state = activityObservation(initial, '/activity', '')
  const unmount = store.sub(state, () => {})
  try {
    await vi.waitFor(() => expect(store.get(state).connected).toBe(false))
    expect(store.get(state).page.rows).toEqual([])
    expect(store.get(state).roots).toEqual([root])
    await vi.advanceTimersByTimeAsync(2000)
    expect(requests[1].window.roots).toEqual([root])
  } finally {
    unmount()
  }
})

it('does not interpret a later root page at local scroll top as the global live edge', () => {
  const store = createStore()
  const state = activityObservation({ ...page, hasBefore: true }, '/activity', '?after=older')
  store.set(state, { kind: 'root', atStart: true })
  expect(store.get(state).followRoot).toBe(false)
})
it('starts navigation observation with only fresh payload and the reauthorized anchored viewport', async () => {
  const requests: ActivityObservation[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn((_url, init) => {
      requests.push(JSON.parse(init.body))
      return new Promise(() => {})
    }),
  )
  const initial: ActivityPage = {
    ...page,
    hasBefore: true,
    expanded: ['run'],
    branches: { run: { rows: [], total: '0', next: '', offset: 126, unavailable: false } },
  }
  const store = createStore()
  const query = new URLSearchParams({
    'offset.run': '125',
    'anchor.run': 'run/events/150',
    'preceding.run': '25',
  })
  const state = activityObservation(initial, '/activity', query.toString())
  const unmount = store.sub(state, () => {})
  try {
    expect(store.get(state).page).toBe(initial)
    expect(requests[0].window).toEqual({
      roots: [],
      followRoot: false,
      branches: { run: { offset: 126, anchor: 'run/events/150', preceding: 25 } },
    })
  } finally {
    unmount()
  }
})
it('conceals rows, selectors and selected exact evidence on disconnect before reconnecting', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(() => Promise.reject(new Error('offline'))),
  )
  const run = {
    kind: 'run' as const,
    name: 'run',
    workspace: 'private-workspace',
    task: '',
    agent: '',
    actor: 'user',
    state: 'running' as const,
    startedAt: '1970-01-01T00:00:00.000Z',
    endedAt: null,
    durationNanos: '0',
    requiresAction: false,
  }
  const output = {
    kind: 'output' as const,
    name: 'run/events/2',
    workspace: run.workspace,
    run: run.name,
    agent: '',
    label: 'emission #2',
    eventKind: 'program.emitted',
    startedAt: run.startedAt,
  }
  const initial: ActivityPage = {
    ...page,
    rows: [run],
    branches: { run: { rows: [output], total: '1', next: '', unavailable: false } },
    expanded: [run.name],
    hasBefore: true,
    hasAfter: true,
    selected: output.name,
    selectedRow: output,
    detail: {
      kind: 'output',
      run: run.name,
      event: {
        kind: 'program.emitted',
        sequence: '2',
        occurredAt: output.startedAt,
        value: 'secret',
      },
    },
  }
  const store = createStore()
  const state = activityObservation(initial, '/activity', '')
  const unmount = store.sub(state, () => {})
  try {
    await vi.waitFor(() => expect(store.get(state).connected).toBe(false))
    // Only navigation state survives; nothing authorized by the lost connection does.
    expect(store.get(state).page).toEqual({
      ...initial,
      rows: [],
      branches: {},
      hasBefore: false,
      hasAfter: false,
      detail: null,
      selectedRow: null,
      unavailable: true,
      listUnavailable: true,
    })
  } finally {
    unmount()
  }
})

it('conceals the view and asks for sign in when the session ends', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(() =>
      Promise.resolve(
        new Response('event: sessionExpired\ndata: {"kind":"sessionExpired"}\n\n', {
          headers: { 'Content-Type': 'text/event-stream' },
        }),
      ),
    ),
  )
  const store = createStore()
  const state = activityObservation(
    { ...page, detail: { kind: 'run' } as ActivityPage['detail'] },
    '/activity',
    '',
  )
  const unmount = store.sub(state, () => {})
  try {
    await vi.waitFor(() => expect(store.get(state).sessionExpired).toBe(true))
    expect(store.get(state)).toMatchObject({ connected: false, page: { detail: null } })
  } finally {
    unmount()
  }
})

const parentRun: ExecutionRow = {
  name: 'workspaces/w/runs/r',
  workspace: 'workspaces/w',
  agent: '',
  actor: 'you',
  task: '',
  state: 'running',
  startedAt: '2026-01-01T00:00:00Z',
  endedAt: null,
  durationNanos: '1',
  requiresAction: true,
}
const invocation = {
  ...parentRun,
  name: 'workspaces/w/invocations/i',
  run: parentRun.name,
  provider: 'p',
  tool: 'call',
  callPath: 'p.call',
  state: 'pending' as const,
  outcome: 'unknown' as const,
  dispatchedAt: null,
  waitingNanos: '1',
  toolKind: 'provider' as const,
}
const first = 'workspaces/w/approvals/first'
const second = 'workspaces/w/approvals/second'
function review(name: string, resolved: boolean, initialRequest?: string): ActivityPage {
  return {
    rows: [],
    branches: {},
    expanded: [],
    hasBefore: false,
    hasAfter: false,
    anchorUnavailable: false,
    listUnavailable: false,
    agent: null,
    selected: invocation.name,
    selectedRow: { ...invocation, kind: 'invocation' },
    initialRequest,
    unavailable: false,
    listPath: '/activity',
    detail: {
      kind: 'invocation',
      invocation,
      arguments: '{}',
      result: { kind: 'unknown' },
      requests: [],
      requestUnavailable: false,
      request: {
        kind: 'approval',
        name,
        run: parentRun.name,
        invocation: invocation.name,
        provider: 'p',
        callPath: 'p.call',
        arguments: '{}',
        state: resolved && name === first ? 'approved' : 'pending',
        actionable: !resolved || name !== first,
        deadline: parentRun.startedAt,
        approver: '',
        decidedAt: null,
        comment: null,
      },
    },
  }
}
function Reader() {
  // These tests count the list's own reads. The waterfall's are activity-trace's to test.
  const reader = useActivityReader(useLoaderData<ActivityPage>(), { trace: false })
  return (
    <div role="status">
      {reader.page.detail?.kind === 'invocation' ? reader.page.detail.request?.name : 'unavailable'}
    </div>
  )
}
it.each([false, true])(
  'pins the exact tool review without repeating loaders (from Run: %s)',
  async (fromRun) => {
    const observations: URLSearchParams[] = []
    const streams: ReadableStreamDefaultController<Uint8Array>[] = []
    vi.stubGlobal(
      'fetch',
      vi.fn(async (_url, init: RequestInit) => {
        observations.push(new URLSearchParams(JSON.parse(init.body as string).search))
        return new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              streams.push(controller)
              init.signal!.addEventListener('abort', () => controller.close(), { once: true })
            },
          }),
          { headers: { 'Content-Type': 'text/event-stream' } },
        )
      }),
    )
    let parentReads = 0
    const reads: URL[] = []
    let resolved = false
    const router = createMemoryRouter(
      [
        {
          path: '/',
          element: <Outlet />,
          loader: () => {
            parentReads++
            return null
          },
          children: [
            {
              path: 'activity',
              element: <Reader />,
              loader: ({ request }) => {
                const url = new URL(request.url)
                reads.push(url)
                const explicit = url.searchParams.get('request')
                const name = explicit ?? (resolved ? second : first)
                return {
                  ...review(name, resolved, explicit ? undefined : name),
                  initialRecord:
                    url.searchParams.get('record') === parentRun.name ? invocation.name : undefined,
                }
              },
            },
          ],
        },
      ],
      {
        initialEntries: [
          `/activity?record=${fromRun ? parentRun.name : invocation.name}${fromRun ? `&request=${first}` : ''}`,
        ],
      },
    )
    const container = document.body.appendChild(document.createElement('div'))
    const root = createRoot(container)
    try {
      await act(async () => root.render(<RouterProvider router={router} />))
      await vi.waitFor(() =>
        expect(new URLSearchParams(router.state.location.search).get('request')).toBe(first),
      )
      expect(container.textContent).toBe(first)
      expect(reads).toHaveLength(1)
      expect(parentReads).toBe(1)
      expect(observations[0].get('request')).toBe(first)
      expect(observations[0].get('record')).toBe(invocation.name)
      expect(new URLSearchParams(router.state.location.search).get('record')).toBe(invocation.name)

      resolved = true
      await act(async () =>
        streams[0].enqueue(
          new TextEncoder().encode(
            `data: ${JSON.stringify({ kind: 'page', page: review(first, true) })}\n\n`,
          ),
        ),
      )
      expect(container.textContent).toBe(first)
      await act(async () => {
        await router.revalidate()
      })
      expect(reads).toHaveLength(2)
      expect(reads[1].searchParams.get('request')).toBe(first)
      expect(container.textContent).toBe(first)

      await act(async () => {
        await router.navigate(`/activity?record=${invocation.name}&request=${second}`)
      })
      expect(reads).toHaveLength(3)
      expect(parentReads).toBe(3)
      expect(container.textContent).toBe(second)
    } finally {
      await act(async () => root.unmount())
      router.dispose()
      container.remove()
      vi.unstubAllGlobals()
    }
  },
)

const revealTask = 'workspaces/work/tasks/t'
const revealRun = 'workspaces/work/runs/run'
const revealEvent = `${revealRun}/events/200`
const revealOutput = (name: string, position: number, eventKind = 'program.emitted') => ({
  kind: 'output' as const,
  name,
  position,
  workspace: 'workspaces/work',
  run: revealRun,
  label: `emission #${position + 1}`,
  eventKind,
  startedAt: '1970-01-01T00:00:00.000Z',
  agent: '',
})
const revealWindow = (...rows: ActivityRow[]) => ({
  [revealRun]: { rows, offset: 174, next: '', unavailable: false },
})
// A continuous reading URL: the Run is open at a sparse window anchored on an Event.
const revealReading = `anchor=${revealTask}&expand=${revealRun}&anchor.${revealRun}=${revealEvent}&offset.${revealRun}=174&preceding.${revealRun}=25`
// Catches: a direct link that leaves its record off screen, because the table reveals
// something else.
it.each<{
  name: string
  selected: string | null
  search: string
  branches: ActivityPage['branches']
  anchors: Record<string, string>
  revealed: string
}>([
  {
    name: 'an identity-only child anchor',
    selected: null,
    search: revealReading,
    branches: revealWindow(revealOutput(revealEvent, 199)),
    anchors: { [revealRun]: revealEvent },
    revealed: revealEvent,
  },
  {
    name: 'a selected Run',
    selected: revealRun,
    search: `${revealReading}&record=${revealRun}`,
    branches: revealWindow(revealOutput(revealEvent, 199)),
    anchors: { [revealRun]: revealEvent },
    revealed: revealRun,
  },
])(
  'reveals $name when its URL opens a new list',
  ({ selected, search, branches, anchors, revealed }) => {
    const initial: ActivityPage = {
      ...page,
      selected,
      branches,
      expanded: Object.keys(branches),
      anchors,
    }
    function Reveal() {
      return <output>{useActivityReader(initial).revealRecord}</output>
    }
    const router = createMemoryRouter([{ path: '/activity', element: <Reveal /> }], {
      initialEntries: [`/activity?${search}`],
    })
    try {
      // Server rendering runs no effects, so no observation connects.
      expect(
        renderToString(
          <Provider>
            <RouterProvider router={router} />
          </Provider>,
        ),
      ).toBe(`<output>${revealed}</output>`)
    } finally {
      router.dispose()
    }
  },
)

const listed = (n: number, state: ExecutionRow['state'] = 'succeeded') => ({
  ...parentRun,
  kind: 'run' as const,
  name: `workspaces/w/runs/r${n}`,
  state,
  requiresAction: false,
})
const shortNames = (value: ActivityPage) =>
  value.rows.map((row) => `${row.name.split('/').at(-1)}:${row.kind === 'run' ? row.state : ''}`)

// Catches: "Open the first page" still saying the page is unavailable, and not following.
it('drops an unavailable anchor when the first page joins the list', () => {
  const store = createStore()
  const missing = activityObservation(
    { ...page, anchorUnavailable: true },
    '/activity',
    '?anchor=gone',
  )
  const opened = store.get(
    activityObservation({ ...page, rows: [listed(1)] }, '/activity', '', store.get(missing)),
  )
  expect(opened.joined).toBe(true)
  expect(activityView(opened).anchorUnavailable).toBe(false)
  expect(opened.canFollowRoot).toBe(true)
})
it('away from the newest records, watches the running records and lets a snapshot add no arrival', async () => {
  vi.useFakeTimers()
  const streams: ReadableStreamDefaultController<Uint8Array>[] = []
  const requests: ActivityObservation[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn((_url, init) => {
      requests.push(JSON.parse(init.body))
      return Promise.resolve(
        new Response(
          new ReadableStream({
            start(c) {
              streams.push(c)
              c.enqueue(snapshot(initial))
              init.signal.addEventListener('abort', () => c.close(), { once: true })
            },
          }),
          { headers: { 'Content-Type': 'text/event-stream' } },
        ),
      )
    }),
  )
  const initial = { ...page, rows: [listed(1, 'running'), listed(2), listed(3)], hasAfter: true }
  const store = createStore()
  const state = activityObservation(initial, '/activity', '')
  const unmount = store.sub(state, () => {})
  try {
    await vi.waitFor(() => expect(requests).toHaveLength(1))
    expect(requests[0].window).toMatchObject({ followRoot: true })
    // Reading away from the newest records watches only the running one.
    store.set(state, { kind: 'root', atStart: false })
    await vi.advanceTimersByTimeAsync(120)
    expect(requests[1].window).toMatchObject({ followRoot: false, roots: [listed(1).name] })
    await act(async () =>
      streams[1].enqueue(
        new TextEncoder().encode(
          `data: ${JSON.stringify({ kind: 'page', page: { ...page, rows: [listed(0), listed(1, 'failed')] } })}\n\n`,
        ),
      ),
    )
    // The reader joins this snapshot as watched records: r1 updates, r0 does not arrive.
    const shown = shortNames(activityView(store.get(state)))
    expect(shown).toContain('r1:failed')
    expect(shown).not.toContain('r0:succeeded')
    // The ended Run leaves the window, so the stream reconnects without it.
    await vi.advanceTimersByTimeAsync(120)
    expect(requests.at(-1)!.window.roots).toEqual([])
  } finally {
    unmount()
    await vi.advanceTimersByTimeAsync(0)
  }
})

// Catches: page live mode resting on an old record while a new Task or Search arrives
// that a snapshot of only the records you watch never adds to the list.
it('away from the newest records, sends page live mode to a newer record the snapshot names', async () => {
  vi.useFakeTimers()
  const streams: ReadableStreamDefaultController<Uint8Array>[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn((_url, init) =>
      Promise.resolve(
        new Response(
          new ReadableStream({
            start(c) {
              streams.push(c)
              c.enqueue(snapshot(initial))
              init.signal.addEventListener('abort', () => c.close(), { once: true })
            },
          }),
          { headers: { 'Content-Type': 'text/event-stream' } },
        ),
      ),
    ),
  )
  // Page live mode shows the end of r1, which ended. Nothing runs.
  const initial = { ...page, rows: [listed(1), listed(2)], selected: listed(1).name }
  const store = createStore()
  const state = activityObservation(initial, '/activity', '?live=latest')
  const unmount = store.sub(state, () => {})
  try {
    await vi.waitFor(() => expect(streams).toHaveLength(1))
    store.set(state, { kind: 'root', atStart: false })
    await vi.advanceTimersByTimeAsync(120)
    await vi.waitFor(() => expect(streams).toHaveLength(2))
    const newer = 'workspaces/w/tasks/new'
    await act(async () =>
      streams[1].enqueue(snapshot({ ...page, rows: [listed(1)], liveLatest: { newest: newer } })),
    )
    const view = activityView(store.get(state))
    expect(view.rows.map((row) => row.name)).not.toContain(newer)
    expect(liveTarget(view, 'latest')).toEqual({ kind: 'newest' })
  } finally {
    unmount()
    await vi.advanceTimersByTimeAsync(0)
  }
})

/** A child window that holds only `row`. */
const oneChild = (row: ActivityRow) => ({
  rows: [{ ...row, position: 0 }],
  total: '1',
  next: '',
  unavailable: false,
  offset: 0,
})
// Catches: page live mode reopening a finished Run that the window of a Task still
// shows running, because a snapshot of only the records you watch never refreshed
// that window, while another Run runs.
it.each([
  { name: 'a Task the snapshot leaves out', ended: false },
  { name: 'a Task the snapshot says ended', ended: true },
])(
  'away from the newest records, passes a Run that a window the snapshot did not refresh says runs, in $name',
  async ({ ended }) => {
    vi.useFakeTimers()
    const streams: ReadableStreamDefaultController<Uint8Array>[] = []
    vi.stubGlobal(
      'fetch',
      vi.fn((_url, init) =>
        Promise.resolve(
          new Response(
            new ReadableStream({
              start(c) {
                streams.push(c)
                c.enqueue(snapshot(initial))
                init.signal.addEventListener('abort', () => c.close(), { once: true })
              },
            }),
            { headers: { 'Content-Type': 'text/event-stream' } },
          ),
        ),
      ),
    )
    const newer = taskRow('newer')
    const older = taskRow('older')
    const at = (minute: number) => new Date(Date.parse(older.startedAt) + minute * 60_000)
    const runs = (task: string, id: string, minute: number, state: ExecutionRow['state']) =>
      runRow(id, task, { state, endedAt: null, startedAt: at(minute).toISOString() })
    // `a`, submitted last, runs in the older Task. `b` runs in the newer one.
    const a = runs(older.name, 'a', 30, 'running')
    const b = runs(newer.name, 'b', 21, 'running')
    const initial: ActivityPage = {
      ...page,
      rows: [newer, older],
      expanded: [newer.name, older.name],
      branches: { [newer.name]: oneChild(b), [older.name]: oneChild(a) },
    }
    const store = createStore()
    const search = `?live=latest&expand=${newer.name}&expand=${older.name}`
    const state = activityObservation(initial, '/activity', search)
    const unmount = store.sub(state, () => {})
    const now = at(31).getTime()
    try {
      await vi.waitFor(() => expect(streams).toHaveLength(1))
      expect(liveTarget(activityView(store.get(state)), 'latest', now)).toMatchObject({
        run: a.name,
      })
      store.set(state, { kind: 'root', atStart: false })
      await vi.advanceTimersByTimeAsync(120)
      await vi.waitFor(() => expect(streams).toHaveLength(2))
      // `a` ended. The snapshot refreshes only the newer Task's window, so the older
      // Task's window still says `a` runs. The loader read every record.
      const olderEnded = { ...older, outcome: 'succeeded', endedAt: at(31).toISOString() }
      await act(async () =>
        streams[1].enqueue(
          snapshot({
            ...initial,
            rows: ended ? [newer, olderEnded] : [newer],
            branches: { [newer.name]: oneChild(b) },
            liveLatest: { running: { [newer.name]: b }, complete: true },
          }),
        ),
      )
      const view = activityView(store.get(state))
      expect(view.branches[older.name]?.rows.map((row) => row.name)).toEqual([a.name])
      expect(liveTarget(view, 'latest', now)).toEqual({
        kind: 'run',
        run: b.name,
        chain: [newer.name, b.name],
      })
    } finally {
      unmount()
      await vi.advanceTimersByTimeAsync(0)
    }
  },
)

it('loads older records through the Activity loader, keeps them on a failure, and keeps them across a navigation inside the list', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(() => new Promise(() => {})),
  )
  const reads: URLSearchParams[] = []
  let failing = true
  const latest = createRef<ReturnType<typeof useActivityReader>>()
  function ListReader() {
    const value = useActivityReader(useLoaderData<ActivityPage>())
    useLayoutEffect(() => {
      latest.current = value
    })
    return <output>{shortNames(value.page).join(' ')}</output>
  }
  const router = createMemoryRouter(
    [
      {
        path: '/activity',
        element: <ListReader />,
        loader: ({ request }) =>
          loadActivityPage(request, async () => {
            const query = new URL(request.url).searchParams
            reads.push(query)
            if (query.get('load') !== 'page')
              return {
                ...page,
                rows: [listed(1), listed(2)],
                hasAfter: true,
                selected: query.get('record'),
              }
            if (failing) throw new Error('offline')
            return { ...page, rows: [listed(3), listed(4)], hasBefore: true }
          }),
      },
    ],
    { initialEntries: ['/activity?expand=workspaces/w/runs/r9&tree=1&record=x'] },
  )
  const container = document.body.appendChild(document.createElement('div'))
  const root = createRoot(container)
  try {
    await act(async () => root.render(<RouterProvider router={router} />))
    expect(container.textContent).toBe('r1:succeeded r2:succeeded')
    await act(async () => latest.current!.list.older!.load())
    await vi.waitFor(() => expect(latest.current!.list.older?.failed).toBe(true))
    expect(container.textContent).toBe('r1:succeeded r2:succeeded')
    expect(Object.fromEntries(reads.at(-1)!)).toEqual({
      tree: '1',
      after: listed(2).name,
      load: 'page',
      expand: 'workspaces/w/runs/r9',
    })

    failing = false
    const loaded = latest.current!.list.count
    await act(async () => latest.current!.list.older!.load())
    await vi.waitFor(() => expect(latest.current!.list.older).toBeNull())
    expect(container.textContent).toBe('r1:succeeded r2:succeeded r3:succeeded r4:succeeded')
    expect(latest.current!.list.count - loaded).toBe(2)

    const before = latest.current!.windowKey
    await act(async () => {
      await router.navigate(latest.current!.navigation.recordHref(listed(3).name))
    })
    expect(latest.current!.page.selected).toBe(listed(3).name)
    expect(container.textContent).toBe('r1:succeeded r2:succeeded r3:succeeded r4:succeeded')
    expect(latest.current!.windowKey).toBe(before)
  } finally {
    await act(async () => root.unmount())
    router.dispose()
    container.remove()
  }
})

// Intent: every page of a filtered list is filtered (issue #2760). Catches: older records
// read without the filter, text too short to filter opening the list again, or another
// filter adding its records to the previous list.
it('reads each page of a filtered list with its filter, and opens a list per filter', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(() => new Promise(() => {})),
  )
  const reads: URLSearchParams[] = []
  const latest = createRef<ReturnType<typeof useActivityReader>>()
  function ListReader() {
    const value = useActivityReader(useLoaderData<ActivityPage>())
    useLayoutEffect(() => {
      latest.current = value
    })
    return <output>{shortNames(value.page).join(' ')}</output>
  }
  const router = createMemoryRouter(
    [
      {
        path: '/activity',
        element: <ListReader />,
        loader: ({ request }) =>
          loadActivityPage(request, async () => {
            const query = new URL(request.url).searchParams
            reads.push(query)
            if (query.get('load') === 'page')
              return { ...page, query: 'invoices', rows: [listed(3)], hasBefore: true }
            const typed = query.get('q') ?? ''
            return typed.length < 3
              ? { ...page, rows: [listed(1), listed(2)], hasAfter: true }
              : { ...page, query: typed, rows: [listed(2)], hasAfter: true }
          }),
      },
    ],
    { initialEntries: ['/activity'] },
  )
  const container = document.body.appendChild(document.createElement('div'))
  const root = createRoot(container)
  try {
    await act(async () => root.render(<RouterProvider router={router} />))
    const unfiltered = latest.current!.windowKey
    await act(async () => router.navigate('/activity?q=in'))
    expect(latest.current!.windowKey).toBe(unfiltered)

    await act(async () => router.navigate('/activity?q=invoices'))
    expect(latest.current!.windowKey).not.toBe(unfiltered)
    expect(container.textContent).toBe('r2:succeeded')
    await act(async () => latest.current!.list.older!.load())
    await vi.waitFor(() => expect(container.textContent).toBe('r2:succeeded r3:succeeded'))
    expect(reads.at(-1)!.get('q')).toBe('invoices')
    expect(reads.at(-1)!.get('after')).toBe(listed(2).name)
  } finally {
    await act(async () => root.unmount())
    router.dispose()
    container.remove()
  }
})

// Catches: a page the previous list still loads blocking the next list's first load,
// as when you open another workspace's Activity while a page loads.
it('loads a page for a new list while the previous list still loads one', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(() => new Promise(() => {})),
  )
  const latest = createRef<ReturnType<typeof useActivityReader>>()
  function ListReader() {
    const value = useActivityReader(useLoaderData<ActivityPage>())
    useLayoutEffect(() => {
      latest.current = value
    })
    return <output>{shortNames(value.page).join(' ')}</output>
  }
  const router = createMemoryRouter(
    [
      {
        path: '/:workspace/activity',
        element: <ListReader />,
        loader: ({ request, params }) =>
          loadActivityPage(request, async () => {
            const other = params.workspace === 'b'
            const listPath = `/${params.workspace}/activity`
            if (new URL(request.url).searchParams.get('load') !== 'page')
              return {
                ...page,
                listPath,
                rows: other ? [listed(5), listed(6)] : [listed(1), listed(2)],
                hasAfter: true,
              }
            // The first list's page never answers.
            return other
              ? { ...page, listPath, rows: [listed(7)], hasBefore: true }
              : new Promise<ActivityPage>(() => {})
          }),
      },
    ],
    { initialEntries: ['/a/activity'] },
  )
  const container = document.body.appendChild(document.createElement('div'))
  const root = createRoot(container)
  try {
    await act(async () => root.render(<RouterProvider router={router} />))
    await act(async () => latest.current!.list.older!.load())
    expect(latest.current!.list.older?.loading).toBe(true)

    await act(async () => {
      await router.navigate('/b/activity')
    })
    expect(container.textContent).toBe('r5:succeeded r6:succeeded')
    await act(async () => latest.current!.list.older!.load())
    await vi.waitFor(() =>
      expect(container.textContent).toBe('r5:succeeded r6:succeeded r7:succeeded'),
    )
  } finally {
    await act(async () => root.unmount())
    router.dispose()
    container.remove()
  }
})

it("loads more of an Agent's history through the Agent route", async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(() => new Promise(() => {})),
  )
  const agent = 'workspaces/w/agents/a'
  const paths: string[] = []
  const latest = createRef<ReturnType<typeof useActivityReader>>()
  function AgentReader() {
    // Only the list's page load counts here, not the waterfall's reads.
    const value = useActivityReader(useLoaderData<{ activity: ActivityPage }>().activity, {
      trace: false,
    })
    useLayoutEffect(() => {
      latest.current = value
    })
    return <output>{shortNames(value.page).join(' ')}</output>
  }
  const history = { ...page, agent, listPath: `/${agent}` }
  const router = createMemoryRouter(
    [
      {
        path: '/workspaces/:workspace/agents/:agent',
        element: <AgentReader />,
        loader: ({ request }) => {
          const url = new URL(request.url)
          paths.push(url.pathname)
          // The Agent route returns its history under `activity`, beside the Agent.
          return url.searchParams.get('load') === 'page'
            ? { mode: 'current', activity: { ...history, rows: [listed(3)] } }
            : { mode: 'current', activity: { ...history, rows: [listed(1)], hasAfter: true } }
        },
      },
    ],
    { initialEntries: [`/${agent}`] },
  )
  const container = document.body.appendChild(document.createElement('div'))
  const root = createRoot(container)
  try {
    await act(async () => root.render(<RouterProvider router={router} />))
    await act(async () => latest.current!.list.older!.load())
    await vi.waitFor(() => expect(container.textContent).toBe('r1:succeeded r3:succeeded'))
    expect(paths).toEqual([`/${agent}`, `/${agent}`])
  } finally {
    await act(async () => root.unmount())
    router.dispose()
    container.remove()
  }
})

// The stacked drawer layout (#3717): no task opens by itself, at any width.
// Catches: a waterfall read no one sees, a read that leaves the Agent's own route and
// scope, or the open waterfall changing by itself when a newer record arrives.
it.each([
  ['nothing on a wide screen until the address names a record', true, '', null],
  [
    'the record the address names, through the same route',
    false,
    '?tree=1&expand=workspaces/w/runs/r1',
    'r1',
  ],
  ['nothing on a narrow screen until the address names a record', false, '', null],
])('reads the waterfall of %s', async (_name, wide, search, expected) => {
  vi.stubGlobal(
    'fetch',
    vi.fn(() => new Promise(() => {})),
  )
  vi.stubGlobal('matchMedia', () => ({
    matches: wide,
    addEventListener() {},
    removeEventListener() {},
  }))
  const agent = 'workspaces/w/agents/a'
  const reads: { path: string; anchor: string | null }[] = []
  const latest = createRef<ReturnType<typeof useActivityReader>>()
  function AgentReader() {
    const value = useActivityReader(useLoaderData<{ activity: ActivityPage }>().activity)
    useLayoutEffect(() => {
      latest.current = value
    })
    return <output>{value.trace?.store.root.split('/').at(-1) ?? 'none'}</output>
  }
  const history = { ...page, agent, listPath: `/${agent}`, rows: [listed(2), listed(1)] }
  const router = createMemoryRouter(
    [
      {
        path: '/workspaces/:workspace/agents/:agent',
        element: <AgentReader />,
        loader: ({ request }) => {
          const url = new URL(request.url)
          if (url.searchParams.get('load') === 'page')
            reads.push({ path: url.pathname, anchor: url.searchParams.get('anchor') })
          return {
            mode: 'current',
            activity: { ...history, expanded: url.searchParams.getAll('expand') },
          }
        },
      },
    ],
    { initialEntries: [`/${agent}${search}`] },
  )
  const container = document.body.appendChild(document.createElement('div'))
  const root = createRoot(container)
  try {
    await act(async () => root.render(<RouterProvider router={router} />))
    expect(container.textContent).toBe(expected ?? 'none')
    if (!expected) return expect(reads).toEqual([])
    // Every read goes through the Agent's own route, which authorizes it in that scope.
    await vi.waitFor(() => expect(reads.length).toBeGreaterThan(0))
    expect(new Set(reads.map((read) => read.path))).toEqual(new Set([`/${agent}`]))
    expect(new Set(reads.map((read) => read.anchor))).toEqual(
      new Set([`workspaces/w/runs/${expected}`]),
    )
    // A newer record arrives: the waterfall you read stays the same record.
    history.rows = [listed(3), listed(2), listed(1)]
    await act(async () => {
      await router.revalidate()
    })
    expect(container.textContent).toBe(expected)
  } finally {
    await act(async () => root.unmount())
    router.dispose()
    container.remove()
  }
})

it('stays connected while scrolling past running records keeps changing the watched set', async () => {
  vi.useFakeTimers()
  let connections = 0
  vi.stubGlobal(
    'fetch',
    vi.fn((_url, init) => {
      connections++
      // Coral answers each connection with its first snapshot after 500 ms.
      return Promise.resolve(
        new Response(
          new ReadableStream({
            start(c) {
              const answer = setTimeout(
                () =>
                  c.enqueue(
                    new TextEncoder().encode(
                      `data: ${JSON.stringify({ kind: 'page', page: { ...page, rows: [] } })}\n\n`,
                    ),
                  ),
                500,
              )
              init.signal.addEventListener(
                'abort',
                () => {
                  clearTimeout(answer)
                  c.close()
                },
                { once: true },
              )
            },
          }),
          { headers: { 'Content-Type': 'text/event-stream' } },
        ),
      )
    }),
  )
  const rows = Array.from({ length: 200 }, (_, n) => listed(n, 'running'))
  const store = createStore()
  const state = activityObservation({ ...page, rows, hasAfter: true }, '/activity', '')
  const unmount = store.sub(state, () => {})
  try {
    store.set(state, { kind: 'root', atStart: false })
    // Each step brings other running records near the viewport.
    for (let step = 0; step < 100; step++) {
      store.set(state, { kind: 'visible', records: [rows[step]!.name] })
      await vi.advanceTimersByTimeAsync(200)
      expect({ step, connected: store.get(state).connected }).toEqual({ step, connected: true })
    }
    expect(connections).toBeGreaterThan(1)
  } finally {
    unmount()
    await vi.advanceTimersByTimeAsync(0)
  }
})

// Catches: an expanded standalone Run (`?expand=r2`, `selected = null`) that
// expires while away from the newest edge (`retained: true`) staying in
// `state.list.rows` after `receiveTrace` confirms `anchorUnavailable`, so a
// later snapshot restores it.
it('evicts a trace-confirmed missing standalone Run from both stores across retained snapshots', async () => {
  vi.useFakeTimers()
  const streams: ReadableStreamDefaultController<Uint8Array>[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn((_url, init) =>
      Promise.resolve(
        new Response(
          new ReadableStream({
            start(c) {
              streams.push(c)
              init?.signal?.addEventListener('abort', () => c.close(), { once: true })
            },
          }),
          { headers: { 'Content-Type': 'text/event-stream' } },
        ),
      ),
    ),
  )
  let r2Expired = false
  const r1 = listed(1)
  const r2 = listed(2, 'running')
  const r3 = listed(3)
  const latest = createRef<ReturnType<typeof useActivityReader>>()
  function ListReader() {
    const value = useActivityReader(useLoaderData<ActivityPage>())
    useLayoutEffect(() => {
      latest.current = value
    })
    return (
      <output>
        {shortNames(value.page).join(' ')}|{String(value.trace?.store.unavailable ?? false)}
      </output>
    )
  }
  const initialPage: ActivityPage = {
    ...page,
    listPath: '/workspaces/w/activity',
    rows: [r1, r2, r3],
    expanded: [r2.name],
    // `hasBefore: true` forces `followRoot = false`, so live snapshots merge with `retained: true`.
    hasBefore: true,
    hasAfter: true,
  }
  const router = createMemoryRouter(
    [
      {
        path: '/workspaces/w/activity',
        element: <ListReader />,
        loader: ({ request }) =>
          loadActivityPage(request, async () => {
            const query = new URL(request.url).searchParams
            if (query.get('anchor') === r2.name) {
              return r2Expired
                ? { ...initialPage, rows: [r3], branches: {}, anchorUnavailable: true }
                : {
                    ...initialPage,
                    rows: [r2, r3],
                    branches: { [r2.name]: { rows: [], total: '0', next: '', unavailable: false } },
                  }
            }
            return initialPage
          }),
      },
    ],
    { initialEntries: [`/workspaces/w/activity?expand=${encodeURIComponent(r2.name)}&tree=1`] },
  )
  const container = document.body.appendChild(document.createElement('div'))
  const root = createRoot(container)
  try {
    await act(async () => root.render(<RouterProvider router={router} />))
    await vi.waitFor(() => expect(latest.current?.trace?.store.branches[r2.name]).toBeDefined())
    expect(container.textContent).toBe('r1:succeeded r2:running r3:succeeded|false')

    // `r2` expires; a retained snapshot omits `r2` without setting `branches[r2].unavailable`,
    // which triggers the trace to refresh `?anchor=r2` and confirm `anchorUnavailable: true`.
    r2Expired = true
    await act(async () => {
      streams[0]!.enqueue(
        new TextEncoder().encode(
          `data: ${JSON.stringify({
            kind: 'page',
            page: { ...initialPage, rows: [r1], branches: {} },
          })}\n\n`,
        ),
      )
    })
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2500)
    })
    // First withhold saw `r2` still in the snapshot's merged list, so trace asks once more (`retry: true`);
    // advance one more refresh cycle so Coral's second answer confirms `r2` is gone for good.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2500)
    })
    await vi.waitFor(() =>
      expect({
        unavailable: latest.current?.trace?.store.unavailable,
        retry: latest.current?.trace?.store.retry,
      }).toEqual({ unavailable: true, retry: undefined }),
    )
    expect(container.textContent).toBe('r1:succeeded r3:succeeded|true')
    expect(latest.current?.trace?.store.rootRow).toBeNull()

    // Evicting `r2` drops it from `window.roots` and reconnects the stream;
    // another retained snapshot on the active stream must not restore `r2`.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(120)
    })
    await act(async () => {
      streams.at(-1)!.enqueue(
        new TextEncoder().encode(
          `data: ${JSON.stringify({
            kind: 'page',
            page: { ...initialPage, rows: [r1, r3], branches: {} },
          })}\n\n`,
        ),
      )
    })
    expect(container.textContent).toBe('r1:succeeded r3:succeeded|true')
    expect(latest.current?.trace?.store.unavailable).toBe(true)
    expect(latest.current?.trace?.store.rootRow).toBeNull()
  } finally {
    await act(async () => root.unmount())
    router.dispose()
    container.remove()
    await vi.advanceTimersByTimeAsync(0)
  }
})

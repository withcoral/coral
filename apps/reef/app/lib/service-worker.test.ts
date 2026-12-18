import { readFileSync } from 'node:fs'
import { runInNewContext } from 'node:vm'
import { expect, it, onTestFinished, vi } from 'vitest'

const origin = 'https://reef.example.test'
const navigate = origin + '/settings/notifications'
const approval = 'workspaces/work/approvals/1'

function worker(fetch?: (path: string, init: RequestInit) => Promise<Response>) {
  const handlers = new Map<string, (event: unknown) => void>()
  const showNotification = vi.fn(async (_title: string, _options: NotificationOptions) => {})
  const openWindow = vi.fn(async (_url: string) => {})
  const postMessage = vi.fn()
  const self = {
    location: { origin },
    registration: { showNotification },
    clients: { openWindow, matchAll: async () => [{ postMessage }] },
    addEventListener: (type: string, listener: (event: unknown) => void) =>
      handlers.set(type, listener),
  }
  // Without `fetch`, all display content must come from the supplied push.
  runInNewContext(readFileSync(new URL('../../public/sw.js', import.meta.url), 'utf8'), {
    self,
    URL,
    ...(fetch && { fetch, AbortSignal }),
  })
  async function dispatch(type: string, event: object) {
    const work: Promise<unknown>[] = []
    handlers.get(type)!({ ...event, waitUntil: (task: Promise<unknown>) => work.push(task) })
    await Promise.all(work)
  }
  /** Delivers Coral's push of `notification`. */
  const push = (notification: object, event: object = {}) =>
    dispatch('push', { ...event, data: { json: () => ({ web_push: 8030, notification }) } })
  return { dispatch, push, showNotification, openWindow, postMessage }
}

it('leaves a notification the browser already displays alone', async () => {
  const fetch = vi.fn()
  const { push, showNotification, postMessage } = worker(fetch)
  const notification = { title: 'Ledger', tag: 'work/approval/1', navigate }
  await push(notification, { notification })
  expect(fetch).not.toHaveBeenCalled()
  expect(showNotification).not.toHaveBeenCalled()
  expect(postMessage).not.toHaveBeenCalled()
})

it('displays the supplied notification offline and opens its Reef destination on click', async () => {
  const { dispatch, push, showNotification, openWindow } = worker()
  const icon = origin + '/notification-icon.png'
  const notification = { title: 'A test', body: 'Hello', tag: 'test', navigate, icon }
  await push(notification)
  expect(showNotification).toHaveBeenCalledExactlyOnceWith(
    'A test',
    expect.objectContaining({ body: 'Hello', tag: 'test', icon }),
  )
  expect(openWindow).not.toHaveBeenCalled()
  const close = vi.fn()
  await dispatch('notificationclick', {
    notification: { ...showNotification.mock.calls[0]![1], close },
  })
  expect(close).toHaveBeenCalledOnce()
  expect(openWindow).toHaveBeenCalledExactlyOnceWith(navigate)
})

it.each([
  ['approve', 'approved'],
  ['decline', 'declined'],
])('records %s without opening a window', async (action, state) => {
  const fetch = vi.fn(async () => Response.json({ state }))
  const { dispatch, openWindow } = worker(fetch)
  const close = vi.fn()
  await dispatch('notificationclick', {
    action,
    notification: { data: { navigate, approval }, close },
  })
  expect(fetch).toHaveBeenCalledExactlyOnceWith(
    '/notifications/decision',
    expect.objectContaining({
      method: 'POST',
      credentials: 'same-origin',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ name: approval, decision: action }),
    }),
  )
  expect(close).toHaveBeenCalledOnce()
  expect(openWindow).not.toHaveBeenCalled()
})

it.each([
  ['a click on the body', '', () => Response.json({ state: 'approved' })],
  ['a different decision', 'approve', () => Response.json({ state: 'declined' })],
  ['a refusal', 'decline', () => new Response(null, { status: 403 })],
  [
    'a failed send',
    'approve',
    () => {
      throw new TypeError('offline')
    },
  ],
])('opens the approval page for %s', async (_case, action, answer) => {
  const fetch = vi.fn(async () => answer())
  const { dispatch, openWindow } = worker(fetch)
  const close = vi.fn()
  const page = origin + '/' + approval
  await dispatch('notificationclick', {
    action,
    notification: { data: { navigate: page, approval }, close },
  })
  expect(fetch).toHaveBeenCalledTimes(action ? 1 : 0)
  expect(close).toHaveBeenCalledOnce()
  expect(openWindow).toHaveBeenCalledExactlyOnceWith(page)
})

it('never opens a foreign destination supplied to a notification click', async () => {
  const { dispatch, openWindow } = worker()
  await dispatch('notificationclick', {
    notification: { data: { navigate: 'https://other.test/' }, close: vi.fn() },
  })
  expect(openWindow).not.toHaveBeenCalled()
})

// A push service can deliver a push after its request left the queue. A browser
// can end the permission of a push that shows nothing, so the notification
// still shows, and says that the request needs no answer.
it.each([
  ['a request that left the queue', () => Response.json({ ids: ['work/approval/2'] }), true],
  ['a request that still waits', () => Response.json({ ids: ['work/approval/1'] }), false],
  ['a failed read', () => Response.json({ error: 'Unavailable' }, { status: 503 }), false],
  ['an answer without a list', () => Response.json({}), false],
  ['a redirect to sign-in', () => Response.redirect(origin + '/sign-in'), false],
  [
    'no answer',
    () => {
      throw new TypeError('offline')
    },
    false,
  ],
])('displays a push for %s', async (_case, answer, stale) => {
  const fetch = vi.fn(async (_path: string, _init: RequestInit) => answer())
  const { push, showNotification, postMessage } = worker(fetch)
  const notification = {
    title: 'Ledger',
    body: 'Charge',
    tag: 'work/approval/1',
    navigate,
    data: { approval },
  }
  await push(notification)
  // A page that lists notifications during display can break clicks in Chrome on macOS.
  expect(postMessage).not.toHaveBeenCalled()
  expect(fetch).toHaveBeenCalledExactlyOnceWith(
    '/notifications/web-push',
    expect.objectContaining({ credentials: 'same-origin', redirect: 'manual' }),
  )
  expect(showNotification).toHaveBeenCalledExactlyOnceWith(
    'Ledger',
    expect.objectContaining({
      body: stale ? "You don't need to answer this request now." : 'Charge',
      tag: 'work/approval/1',
      data: stale ? { navigate } : { navigate, approval },
    }),
  )
  expect(showNotification.mock.calls[0]![1]).toMatchObject({
    actions: stale
      ? []
      : [
          { action: 'approve', title: 'Approve' },
          { action: 'decline', title: 'Decline' },
        ],
  })
})

it('shows no actions for an older approval push without a resource name', async () => {
  const { push, showNotification } = worker()
  await push({ title: 'Ledger', tag: 'work/approval/1', navigate: origin + '/' + approval })
  expect(showNotification.mock.calls[0]![1]).toMatchObject({ actions: [] })
})

it('aborts a stalled queue read after three seconds and shows the original push', async () => {
  vi.useFakeTimers()
  // Node's AbortSignal.timeout uses a real timer even under fake timers.
  const timeout = vi.spyOn(AbortSignal, 'timeout').mockImplementation((delay) => {
    const controller = new AbortController()
    setTimeout(() => controller.abort(), delay)
    return controller.signal
  })
  onTestFinished(() => {
    timeout.mockRestore()
    vi.useRealTimers()
  })
  const fetch = vi.fn(
    (_path: string, { signal }: RequestInit) =>
      new Promise<Response>((_, reject) => {
        signal?.addEventListener('abort', () => reject(signal.reason))
      }),
  )
  const { push, showNotification } = worker(fetch)
  const notification = { title: 'Ledger', body: 'Charge', tag: 'work/approval/1', navigate }
  const shown = push(notification)
  const signal = fetch.mock.calls[0]?.[1].signal

  await vi.advanceTimersByTimeAsync(2999)
  expect(signal?.aborted).toBe(false)
  expect(showNotification).not.toHaveBeenCalled()
  await vi.advanceTimersByTimeAsync(1)
  expect(signal?.aborted).toBe(true)
  await shown
  expect(showNotification).toHaveBeenCalledExactlyOnceWith(
    'Ledger',
    expect.objectContaining({ body: 'Charge', tag: notification.tag, data: { navigate } }),
  )
})

it("asks for no queue before it displays Coral's test", async () => {
  const fetch = vi.fn(async () => Response.json({ ids: [] }))
  const { push, showNotification } = worker(fetch)
  const notification = { title: 'A test', body: 'Hello', tag: 'coral-test', navigate }
  await push(notification)
  expect(fetch).not.toHaveBeenCalled()
  expect(showNotification).toHaveBeenCalledExactlyOnceWith(
    'A test',
    expect.objectContaining({ body: 'Hello' }),
  )
})

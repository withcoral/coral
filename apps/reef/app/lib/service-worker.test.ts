import { readFileSync } from 'node:fs'
import { runInNewContext } from 'node:vm'
import { expect, it, vi } from 'vitest'

const origin = 'https://reef.example.test'
const navigate = origin + '/settings/notifications'

function worker() {
  const handlers = new Map<string, (event: unknown) => void>()
  const showNotification = vi.fn(async (_title: string, _options: NotificationOptions) => {})
  const openWindow = vi.fn(async (_url: string) => {})
  /** What the open pages heard, with what the browser showed by then. */
  const heard: { message: unknown; shown: number }[] = []
  const page = {
    postMessage: (message: unknown) =>
      void heard.push({ message, shown: showNotification.mock.calls.length }),
  }
  const self = {
    location: { origin },
    registration: { showNotification },
    clients: { openWindow, matchAll: async () => [page, page] },
    addEventListener: (type: string, listener: (event: unknown) => void) =>
      handlers.set(type, listener),
  }
  // No fetch API. All display content must come from the supplied push.
  runInNewContext(readFileSync(new URL('../../public/sw.js', import.meta.url), 'utf8'), {
    self,
    URL,
  })
  async function dispatch(type: string, event: object) {
    const work: Promise<unknown>[] = []
    handlers.get(type)!({ ...event, waitUntil: (task: Promise<unknown>) => work.push(task) })
    await Promise.all(work)
  }
  return { dispatch, showNotification, openWindow, heard }
}

// A push that arrives after its request left the queue stays on screen unless
// an open page hears of it and reads the queue again.
it('tells each open page of a push once its notification shows', async () => {
  const { dispatch, heard } = worker()
  const notification = { title: 'A test', tag: 'test', navigate }
  await dispatch('push', { data: { json: () => ({ web_push: 8030, notification }) } })
  const told = { message: { web_push: 8030 }, shown: 1 }
  expect(heard).toEqual([told, told])
})

it('displays the supplied notification offline and opens its Reef destination on click', async () => {
  const { dispatch, showNotification, openWindow } = worker()
  const icon = origin + '/notification-icon.png'
  const notification = { title: 'A test', body: 'Hello', tag: 'test', navigate, icon }
  await dispatch('push', { data: { json: () => ({ web_push: 8030, notification }) } })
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

it('never opens a foreign destination supplied to a notification click', async () => {
  const { dispatch, openWindow } = worker()
  await dispatch('notificationclick', {
    notification: { data: { navigate: 'https://other.test/' }, close: vi.fn() },
  })
  expect(openWindow).not.toHaveBeenCalled()
})

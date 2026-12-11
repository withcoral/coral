import { readFileSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { runInNewContext } from 'node:vm'
import { expect, it, vi } from 'vitest'

const swSource = readFileSync(fileURLToPath(new URL('../../public/sw.js', import.meta.url)), 'utf8')

function loadServiceWorker(
  clients: Array<{
    url: string
    focus?: ReturnType<typeof vi.fn>
    navigate?: ReturnType<typeof vi.fn>
  }> = [],
) {
  const listeners = new Map<string, (event: unknown) => void>()
  const showNotification = vi.fn(async () => undefined)
  const openWindow = vi.fn(async () => null)
  const matchAll = vi.fn(async () => clients)
  const fetchSpy = vi.fn(() => {
    throw new Error('Service Worker must never fetch')
  })

  const swSelf = {
    location: { origin: 'https://reef.example' },
    skipWaiting: vi.fn(),
    registration: { showNotification },
    clients: { claim: vi.fn(async () => undefined), matchAll, openWindow },
    addEventListener: (name: string, fn: (event: unknown) => void) => {
      listeners.set(name, fn)
    },
  }

  runInNewContext(swSource, { self: swSelf, URL, fetch: fetchSpy })
  return { listeners, showNotification, openWindow, matchAll, fetchSpy }
}

// Catches: Service Worker failing to render Declarative Web Push payload or calling fetch().
it('shows Declarative Web Push payload directly and fetches nothing', async () => {
  const sw = loadServiceWorker()
  const pending: Promise<unknown>[] = []
  const pushHandler = sw.listeners.get('push')
  expect(pushHandler).toBeDefined()

  pushHandler!({
    data: {
      json: () => ({
        web_push: 8030,
        notification: {
          title: 'Test notification',
          body: 'Notifications are working in this browser.',
          navigate: '/settings/notifications',
          tag: 'coral-test',
        },
      }),
    },
    waitUntil: (promise: Promise<unknown>) => pending.push(promise),
  })
  await Promise.all(pending)

  expect(sw.fetchSpy).not.toHaveBeenCalled()
  expect(sw.showNotification).toHaveBeenCalledExactlyOnceWith('Test notification', {
    body: 'Notifications are working in this browser.',
    tag: 'coral-test',
    data: { navigate: '/settings/notifications' },
  })
})

// Catches: clicking a notification opening an external origin or failing to navigate to the Reef path.
it('opens the same-origin navigate path on click and blocks external origins', async () => {
  const sw = loadServiceWorker()
  const clickHandler = sw.listeners.get('notificationclick')
  expect(clickHandler).toBeDefined()

  const close = vi.fn()
  const pending: Promise<unknown>[] = []
  clickHandler!({
    notification: { close, data: { navigate: '/settings/notifications' } },
    waitUntil: (promise: Promise<unknown>) => pending.push(promise),
  })
  await Promise.all(pending)
  expect(close).toHaveBeenCalledTimes(1)
  expect(sw.openWindow).toHaveBeenCalledExactlyOnceWith(
    'https://reef.example/settings/notifications',
  )

  for (const hostile of [
    'https://evil.example/phish',
    '//evil.example/phish',
    '/\\evil.example/phish',
    '/..//evil.example/phish',
  ]) {
    sw.openWindow.mockClear()
    const pendingExternal: Promise<unknown>[] = []
    clickHandler!({
      notification: { close, data: { navigate: hostile } },
      waitUntil: (promise: Promise<unknown>) => pendingExternal.push(promise),
    })
    await Promise.all(pendingExternal)
    expect(sw.openWindow).toHaveBeenCalledExactlyOnceWith('https://reef.example/')
  }
})

// Catches: notification click opening a duplicate tab instead of focusing and navigating an existing Reef window.
it('focuses and navigates an existing same-origin window on click', async () => {
  const navigate = vi.fn(async () => undefined)
  const existingClient = {
    url: 'https://reef.example/activity',
    navigate,
    focus: vi.fn(),
  }
  existingClient.focus.mockResolvedValue(existingClient)

  const sw = loadServiceWorker([existingClient])
  const clickHandler = sw.listeners.get('notificationclick')
  expect(clickHandler).toBeDefined()

  const close = vi.fn()
  const pending: Promise<unknown>[] = []
  clickHandler!({
    notification: { close, data: { navigate: '/settings/notifications' } },
    waitUntil: (promise: Promise<unknown>) => pending.push(promise),
  })
  await Promise.all(pending)

  expect(close).toHaveBeenCalledTimes(1)
  expect(existingClient.focus).toHaveBeenCalledTimes(1)
  expect(navigate).toHaveBeenCalledExactlyOnceWith('https://reef.example/settings/notifications')
  expect(sw.openWindow).not.toHaveBeenCalled()
})

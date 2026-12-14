// @vitest-environment happy-dom

import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import {
  disableNotifications,
  PushRefusal,
  sendTestNotification,
  signOutNotifications,
  enabledFor,
  enableNotifications,
  publicKey,
  renewNotifications,
} from './web-push'
import { key, stubPushBrowser, subscription } from './web-push.test-support'

const user = 'users/sam'
const csrf = 'csrf'
const { unsubscribe } = subscription
const requests: string[] = []
const resource = vi.fn(async (_path: string, { body }: RequestInit) => {
  const intent = (body as URLSearchParams).get('intent')!
  requests.push(intent)
  return intent === 'key'
    ? Response.json({ publicKey: 'BAEC' })
    : new Response(null, { status: 204 })
})

beforeEach(() => {
  stubPushBrowser()
  let queue = Promise.resolve()
  Object.assign(navigator, {
    locks: {
      request(_name: string, ...args: [() => Promise<void>] | [LockOptions, () => Promise<void>]) {
        const work = args.length === 1 ? args[0] : args[1]
        queue = queue.then(work, work)
        return queue
      },
    },
  })
  vi.stubGlobal('fetch', resource)
})
afterEach(() => {
  vi.useRealTimers()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  localStorage.clear()
  requests.length = 0
  resource.mockClear()
})

it('without browser locks, users can opt in and out but a page load cannot renew', async () => {
  Object.assign(navigator, { locks: undefined })
  await enableNotifications(user, csrf, key)
  expect(enabledFor(user)).toBe(true)
  await renewNotifications(user, csrf)
  await disableNotifications(csrf)
  expect(enabledFor(user)).toBe(false)
  expect(requests).toEqual(['register', 'remove'])
  expect(unsubscribe).toHaveBeenCalledOnce()
})

it('a renewal queued behind opt-out does not restore the subscription', async () => {
  await enableNotifications(user, csrf, key)
  await Promise.all([disableNotifications(csrf), renewNotifications(user, csrf)])
  expect(requests).toEqual(['register', 'key', 'remove'])
  expect(enabledFor(user)).toBe(false)
})

it('shares the key request when Settings opens during renewal and checks again later', async () => {
  await enableNotifications(user, csrf, key)
  const [, current] = await Promise.all([renewNotifications(user, csrf), publicKey(csrf)])
  expect(current).toEqual(key)
  expect(requests).toEqual(['register', 'key', 'renew'])
  await publicKey(csrf)
  expect(requests.at(-1)).toBe('key')
})

it('tests only the current subscription without registering or prompting', async () => {
  await enableNotifications(user, csrf, key)
  await sendTestNotification(user, csrf)
  expect(requests).toEqual(['register', 'test'])
  expect(Object.fromEntries(resource.mock.lastCall![1].body as URLSearchParams)).toEqual({
    csrf,
    intent: 'test',
    endpoint: subscription.endpoint,
  })
  await expect(sendTestNotification('users/other', csrf)).rejects.toThrow(PushRefusal)
  Object.assign(Notification, { permission: 'default' })
  await expect(sendTestNotification(user, csrf)).rejects.toThrow(PushRefusal)
  expect(requests).toEqual(['register', 'test'])
  expect(Notification.requestPermission).not.toHaveBeenCalled()
})

it('discards a gone subscription but keeps the browser opted in for a fresh one', async () => {
  await enableNotifications(user, csrf, key)
  resource.mockResolvedValueOnce(Response.json({ error: 'Expired' }, { status: 410 }))
  await expect(sendTestNotification(user, csrf)).rejects.toThrow('Expired')
  expect(unsubscribe).toHaveBeenCalledOnce()
  expect(enabledFor(user)).toBe(true)
})

it('sign-out stops later renewal even if the browser refuses to unsubscribe', async () => {
  await enableNotifications(user, csrf, key)
  unsubscribe.mockRejectedValueOnce(new Error('Browser busy'))
  await signOutNotifications(csrf)
  await renewNotifications(user, csrf)
  expect(enabledFor(user)).toBe(false)
  expect(requests).toEqual(['register', 'remove'])
})

it('sign-out removes this browser even if storage is blocked', async () => {
  await enableNotifications(user, csrf, key)
  vi.stubGlobal('localStorage', {
    removeItem() {
      throw new Error('Storage blocked')
    },
  })
  await signOutNotifications(csrf)
  expect(requests).toEqual(['register', 'remove'])
  expect(unsubscribe).toHaveBeenCalledOnce()
})

it('sign-out removes this browser even when another tab keeps the lock', async () => {
  await enableNotifications(user, csrf, key)
  vi.useFakeTimers()
  // Happy DOM's AbortSignal.timeout uses the window's real timer.
  vi.spyOn(AbortSignal, 'timeout').mockImplementation((delay) => {
    const controller = new AbortController()
    setTimeout(() => controller.abort(), delay)
    return controller.signal
  })
  Object.assign(navigator, {
    locks: {
      request: (_name: string, { signal }: LockOptions) =>
        new Promise((_, reject) => {
          signal?.addEventListener('abort', () => reject(signal.reason))
        }),
    },
  })
  const signedOut = signOutNotifications(csrf)
  await vi.advanceTimersByTimeAsync(3000)
  await signedOut
  expect(enabledFor(user)).toBe(false)
  expect(requests).toEqual(['register', 'remove'])
  expect(unsubscribe).toHaveBeenCalledOnce()
})

it('rolls back registration if the browser cannot save the switch', async () => {
  vi.spyOn(localStorage, 'setItem').mockImplementationOnce(() => {
    throw new Error('Storage full')
  })
  await expect(enableNotifications(user, csrf, key)).rejects.toThrow('Storage full')
  expect(enabledFor(user)).toBe(false)
  expect(requests).toEqual(['register', 'remove'])
})

it('a refused registration leaves the switch off and shows the server reason', async () => {
  resource.mockResolvedValueOnce(Response.json({ error: 'Push service refused.' }, { status: 400 }))
  await expect(enableNotifications(user, csrf, key)).rejects.toThrow('Push service refused.')
  expect(enabledFor(user)).toBe(false)
  expect(resource).toHaveBeenCalledTimes(1)
})

it('a signed-in load cannot transfer the browser or ask for permission', async () => {
  await enableNotifications(user, csrf, key)
  await renewNotifications('users/other', csrf)
  for (const permission of ['default', 'denied']) {
    Object.assign(Notification, { permission })
    await renewNotifications(user, csrf)
  }
  expect(requests).toEqual(['register'])
  expect(Notification.requestPermission).not.toHaveBeenCalled()
  expect(enabledFor(user)).toBe(true)
  Object.assign(Notification, { permission: 'granted' })
  await renewNotifications(user, csrf)
  expect(requests).toEqual(['register', 'key', 'renew'])
})

// @vitest-environment happy-dom

import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import {
  signOutNotifications,
  enabledFor,
  enableNotifications,
  publicKey,
  renewNotifications,
} from './web-push'

const key = new Uint8Array([4, 1, 2])
const user = 'users/sam'
const csrf = 'csrf'
const unsubscribe = vi.fn(async () => true)
const subscription = {
  endpoint: 'https://fcm.googleapis.com/send/browser',
  options: { applicationServerKey: key.buffer },
  toJSON: () => ({ keys: { auth: 'auth', p256dh: 'public' } }),
  unsubscribe,
}
const getSubscription = vi.fn(async () => subscription)
const registration = { pushManager: { getSubscription } }
const requests: string[] = []
const resource = vi.fn(async (_path: string, { body }: RequestInit) => {
  const intent = (body as URLSearchParams).get('intent')!
  requests.push(intent)
  return intent === 'key'
    ? Response.json({ publicKey: 'BAEC' })
    : new Response(null, { status: 204 })
})

beforeEach(() => {
  vi.stubGlobal('isSecureContext', true)
  vi.stubGlobal('Notification', { permission: 'granted', requestPermission: vi.fn() })
  vi.stubGlobal('PushManager', vi.fn())
  vi.stubGlobal('navigator', {
    serviceWorker: {
      register: async () => registration,
      ready: Promise.resolve(registration),
      getRegistration: async () => registration,
    },
  })
  vi.stubGlobal('fetch', resource)
})
afterEach(() => {
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  localStorage.clear()
  requests.length = 0
  resource.mockClear()
})

it('shares the key request when Settings opens during renewal and checks again later', async () => {
  await enableNotifications(user, csrf, key)
  const [current] = await Promise.all([publicKey(csrf), renewNotifications(user, csrf)])
  expect(current).toEqual(key)
  expect(requests).toEqual(['register', 'key', 'renew'])
  await publicKey(csrf)
  expect(requests.at(-1)).toBe('key')
})

it('sign-out stops later renewal even if the browser refuses to unsubscribe', async () => {
  await enableNotifications(user, csrf, key)
  unsubscribe.mockRejectedValueOnce(new Error('Browser busy'))
  await signOutNotifications(csrf)
  await renewNotifications(user, csrf)
  expect(enabledFor(user)).toBe(false)
  expect(requests).toEqual(['register', 'remove'])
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

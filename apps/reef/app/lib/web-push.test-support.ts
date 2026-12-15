import { vi } from 'vitest'

export const key = new Uint8Array([4, 1, 2])
export const subscription = {
  endpoint: 'https://fcm.googleapis.com/send/browser',
  options: { applicationServerKey: key.buffer },
  toJSON: () => ({ keys: { auth: 'auth', p256dh: 'public' } }),
  unsubscribe: vi.fn(async () => true),
}

export const getSubscription = vi.fn<() => Promise<typeof subscription | null>>(
  async () => subscription,
)
export const subscribe = vi.fn()
export const unregister = vi.fn(async () => true)
const registration = { pushManager: { getSubscription, subscribe }, unregister }
export const getRegistration = vi.fn<() => Promise<typeof registration | undefined>>(
  async () => registration,
)

export function stubPushBrowser() {
  subscription.unsubscribe.mockReset()
  vi.stubGlobal('isSecureContext', true)
  vi.stubGlobal('Notification', { permission: 'granted', requestPermission: vi.fn() })
  vi.stubGlobal('PushManager', vi.fn())
  vi.stubGlobal('navigator', {
    serviceWorker: {
      register: async () => registration,
      ready: Promise.resolve(registration),
      getRegistration,
    },
  })
}

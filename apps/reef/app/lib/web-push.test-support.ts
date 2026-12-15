import { vi } from 'vitest'

export const key = new Uint8Array([4, 1, 2])
export const subscription = {
  endpoint: 'https://fcm.googleapis.com/send/browser',
  options: { applicationServerKey: key.buffer },
  toJSON: () => ({ keys: { auth: 'auth', p256dh: 'public' } }),
  unsubscribe: vi.fn(async () => true),
}

export function stubPushBrowser() {
  subscription.unsubscribe.mockReset()
  const registration = { pushManager: { getSubscription: async () => subscription } }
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
}

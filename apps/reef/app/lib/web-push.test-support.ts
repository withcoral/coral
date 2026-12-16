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
/** The notifications this browser still shows. A test names them by tag. */
export const shown: { tag: string; close: () => void }[] = []
const registration = {
  pushManager: { getSubscription, subscribe },
  unregister,
  getNotifications: async () => [...shown],
}
export const getRegistration = vi.fn<() => Promise<typeof registration | undefined>>(
  async () => registration,
)

let worker = new EventTarget()
/** Delivers `data` to the page as a message from its Service Worker. */
export function workerSays(data: unknown) {
  worker.dispatchEvent(new MessageEvent('message', { data }))
}

export function stubPushBrowser() {
  subscription.unsubscribe.mockReset()
  shown.length = 0
  const messages = (worker = new EventTarget())
  vi.stubGlobal('isSecureContext', true)
  vi.stubGlobal('Notification', { permission: 'granted', requestPermission: vi.fn() })
  vi.stubGlobal('PushManager', vi.fn())
  vi.stubGlobal('navigator', {
    serviceWorker: {
      register: async () => registration,
      ready: Promise.resolve(registration),
      getRegistration,
      addEventListener: messages.addEventListener.bind(messages),
      removeEventListener: messages.removeEventListener.bind(messages),
    },
  })
}

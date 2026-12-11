import { vi } from 'vitest'
import { decodeBase64Url, encodeBase64Url, notifyBrowserNotificationStateChanged } from './web-push'

export const TEST_VAPID_KEY_A =
  'BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4'
export const TEST_VAPID_KEY_B =
  'BBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A'
export const TEST_PUSH_ENDPOINT_1 = 'https://fcm.googleapis.com/fcm/send/sub-1'
export const TEST_PUSH_ENDPOINT_2 = 'https://fcm.googleapis.com/fcm/send/sub-2'
export const TEST_PUSH_P256DH = TEST_VAPID_KEY_A
export const TEST_PUSH_AUTH = 'BTBZMqHH6r4Tts7J_aSIgg'

function FakePushManager() {}

export interface FakePushBrowserOptions {
  permission: NotificationPermission
  requestResult?: NotificationPermission
  existingVapidKey?: string
  existingEndpoint?: string
  subscribedEndpoint?: string
  /** When true, register() starts with an installing worker and no active worker until `activateServiceWorker()` is called. */
  startInstalling?: boolean
  /** When set, `pushManager.subscribe()` rejects with this error. */
  subscribeError?: Error
}

export interface FakePushBrowser {
  readonly permission: NotificationPermission
  requestPermission: ReturnType<typeof vi.fn<() => Promise<NotificationPermission>>>
  subscribe: ReturnType<
    typeof vi.fn<
      (options: {
        userVisibleOnly: boolean
        applicationServerKey: Uint8Array
      }) => Promise<PushSubscription>
    >
  >
  unsubscribe: ReturnType<typeof vi.fn<() => Promise<boolean>>>
  unregister: ReturnType<typeof vi.fn<() => Promise<boolean>>>
  getActiveSubscription: () => PushSubscription | null
  activateServiceWorker: () => void
  failServiceWorker: () => void
}

function makeFakeSubscription(
  endpoint: string,
  vapidKey: string,
  unsubscribe: ReturnType<typeof vi.fn<() => Promise<boolean>>>,
): PushSubscription {
  return {
    endpoint,
    expirationTime: null,
    options: { userVisibleOnly: true, applicationServerKey: decodeBase64Url(vapidKey).buffer },
    getKey: (name: PushEncryptionKeyName) =>
      name === 'p256dh'
        ? decodeBase64Url(TEST_PUSH_P256DH).buffer
        : decodeBase64Url(TEST_PUSH_AUTH).buffer,
    toJSON: () => ({
      endpoint,
      expirationTime: null,
      keys: { p256dh: TEST_PUSH_P256DH, auth: TEST_PUSH_AUTH },
    }),
    unsubscribe,
  } as unknown as PushSubscription
}

export function installFakePushBrowser(options: FakePushBrowserOptions): FakePushBrowser {
  let permission = options.permission
  const requestResult = options.requestResult ?? 'granted'
  const existingEndpoint = options.existingEndpoint ?? TEST_PUSH_ENDPOINT_1
  const subscribedEndpoint = options.subscribedEndpoint ?? TEST_PUSH_ENDPOINT_2
  let activeSub: PushSubscription | null = null

  const unsubscribe = vi.fn(async () => {
    activeSub = null
    return true
  })

  if (options.existingVapidKey) {
    activeSub = makeFakeSubscription(existingEndpoint, options.existingVapidKey, unsubscribe)
  }

  const stateListeners = new Set<() => void>()
  const pendingWorker = {
    state: (options.startInstalling ? 'installing' : 'activated') as ServiceWorkerState,
    addEventListener: (_type: string, listener: () => void) => {
      stateListeners.add(listener)
    },
    removeEventListener: (_type: string, listener: () => void) => {
      stateListeners.delete(listener)
    },
  }

  let registered = !options.startInstalling
  const unregister = vi.fn(async () => {
    registered = false
    return true
  })

  const registration: {
    active: unknown
    installing: unknown
    waiting: unknown
    unregister: ReturnType<typeof vi.fn<() => Promise<boolean>>>
    pushManager: {
      getSubscription: ReturnType<typeof vi.fn<() => Promise<PushSubscription | null>>>
      subscribe: FakePushBrowser['subscribe']
    }
  } = {
    active: options.startInstalling ? null : pendingWorker,
    installing: options.startInstalling ? pendingWorker : null,
    waiting: null,
    unregister,
    pushManager: {
      getSubscription: vi.fn(async () => activeSub),
      subscribe: vi.fn(async ({ applicationServerKey }) => {
        if (!registration.active) {
          throw new DOMException('Registration failed - no active Service Worker', 'AbortError')
        }
        if (options.subscribeError) {
          throw options.subscribeError
        }
        activeSub = makeFakeSubscription(
          subscribedEndpoint,
          encodeBase64Url(applicationServerKey),
          unsubscribe,
        )
        return activeSub
      }),
    },
  }

  const requestPermission = vi.fn(async () => {
    permission = requestResult
    return permission
  })

  Object.defineProperty(window, 'isSecureContext', { configurable: true, value: true })
  Object.defineProperty(window, 'PushManager', { configurable: true, value: FakePushManager })
  Object.defineProperty(globalThis, 'Notification', {
    configurable: true,
    value: {
      get permission() {
        return permission
      },
      requestPermission,
    },
  })
  Object.defineProperty(navigator, 'serviceWorker', {
    configurable: true,
    value: {
      getRegistration: vi.fn(async () => (registered ? registration : undefined)),
      register: vi.fn(async () => {
        registered = true
        return registration
      }),
    },
  })
  notifyBrowserNotificationStateChanged()

  return {
    get permission() {
      return permission
    },
    requestPermission,
    subscribe: registration.pushManager.subscribe,
    unsubscribe,
    unregister,
    getActiveSubscription: () => activeSub,
    activateServiceWorker: () => {
      pendingWorker.state = 'activated'
      registration.installing = null
      registration.active = pendingWorker
      for (const listener of stateListeners) listener()
    },
    failServiceWorker: () => {
      pendingWorker.state = 'redundant'
      registration.installing = null
      for (const listener of stateListeners) listener()
    },
  }
}

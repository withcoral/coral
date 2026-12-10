// Replaces the browser's PushManager and Notification permission boundary in a
// Playwright BrowserContext so Reel's Chromium receives a supplied subscription
// backed by Reel's fake push service instead of calling an unreachable vendor
// push service. Real HTTPS and ServiceWorkerRegistration stay browser code.
import type { BrowserContext } from 'playwright'

import type { SuppliedPushSubscription } from './push-service.ts'

export interface PushSubscriptionBoundaryOptions {
  /** Initial `Notification.permission` state. Defaults to `'granted'`. */
  permission?: NotificationPermission
  /** Result returned by `Notification.requestPermission()` when permission is `'default'`. Defaults to `'granted'`. */
  requestPermissionResult?: NotificationPermission
}

export interface RecordedBrowserSubscription {
  subscription: SuppliedPushSubscription
  applicationServerKey: Buffer | null
}

export interface SuppliedPushBoundary {
  /** The active subscription currently held by this browser context, or null. */
  current(): RecordedBrowserSubscription | null
  /** Every subscribe() call made by this browser context, oldest first. */
  subscriptions(): RecordedBrowserSubscription[]
  /** Current Notification permission state in this browser context. */
  permission(): NotificationPermission
}

interface StoredBrowserSubscription {
  subscription: SuppliedPushSubscription
  applicationServerKeyBase64Url: string | null
}

type BoundaryRequest =
  | { action: 'getSubscription' }
  | { action: 'permissionState' }
  | { action: 'requestPermission' }
  | {
      action: 'subscribe'
      userVisibleOnly: boolean
      applicationServerKeyBase64Url: string | null
    }
  | { action: 'unsubscribe' }

type BoundaryResponse =
  | StoredBrowserSubscription
  | null
  | boolean
  | NotificationPermission
  | 'prompt'
  | { state: StoredBrowserSubscription; permission: NotificationPermission }
  | { error: string; message: string; permission: NotificationPermission }

type BoundaryHandler = (request: BoundaryRequest) => BoundaryResponse

const handlers = new WeakMap<BrowserContext, BoundaryHandler>()
const exposed = new WeakSet<BrowserContext>()

function toRecorded(state: StoredBrowserSubscription): RecordedBrowserSubscription {
  return {
    subscription: { ...state.subscription },
    applicationServerKey: state.applicationServerKeyBase64Url
      ? Buffer.from(state.applicationServerKeyBase64Url, 'base64url')
      : null,
  }
}

/**
 * Installs Reel's PushManager test boundary on `context`, supplying
 * `subscriptionOrFactory` whenever a page calls `pushManager.subscribe()`.
 * Also controls `Notification.permission` / `Notification.requestPermission()`
 * because headless Chromium hardcodes notification permission to `denied`.
 * Call before navigating the page so the init script runs on the first load.
 */
export async function supplyPushSubscription(
  context: BrowserContext,
  subscriptionOrFactory: SuppliedPushSubscription | (() => SuppliedPushSubscription),
  options: PushSubscriptionBoundaryOptions = {},
): Promise<SuppliedPushBoundary> {
  let permission: NotificationPermission = options.permission ?? 'granted'
  const requestPermissionResult: NotificationPermission =
    options.requestPermissionResult ?? 'granted'

  if (permission === 'granted') {
    await context.grantPermissions(['notifications'])
  }

  let active: StoredBrowserSubscription | null = null
  const history: StoredBrowserSubscription[] = []

  const handler: BoundaryHandler = (request) => {
    if (request.action === 'getSubscription') return active
    if (request.action === 'permissionState') {
      return permission === 'default' ? 'prompt' : permission
    }
    if (request.action === 'requestPermission') {
      if (permission === 'default') permission = requestPermissionResult
      return permission
    }
    if (request.action === 'unsubscribe') {
      if (!active) return false
      active = null
      return true
    }
    if (permission === 'default') {
      permission = requestPermissionResult
    }
    if (permission !== 'granted') {
      return {
        error: 'NotAllowedError',
        message: 'Registration failed - permission denied',
        permission,
      }
    }
    if (!request.userVisibleOnly) {
      return {
        error: 'NotAllowedError',
        message: 'Registration failed - userVisibleOnly must be true',
        permission,
      }
    }
    if (active) {
      if (active.applicationServerKeyBase64Url === request.applicationServerKeyBase64Url) {
        return { state: active, permission }
      }
      return {
        error: 'InvalidStateError',
        message: 'A subscription with a different applicationServerKey already exists',
        permission,
      }
    }
    const subscription =
      typeof subscriptionOrFactory === 'function' ? subscriptionOrFactory() : subscriptionOrFactory
    active = {
      subscription,
      applicationServerKeyBase64Url: request.applicationServerKeyBase64Url,
    }
    history.push(active)
    return { state: active, permission }
  }

  handlers.set(context, handler)

  if (!exposed.has(context)) {
    exposed.add(context)
    await context.exposeFunction('reelPushBoundary', (request: BoundaryRequest) => {
      const currentHandler = handlers.get(context)
      if (!currentHandler) throw new Error('Reel push boundary is not installed')
      return currentHandler(request)
    })
  }

  await context.addInitScript((initialPermission: NotificationPermission) => {
    const PERMISSION_KEY = 'reelNotificationPermission'
    const globalObj = globalThis as typeof globalThis & {
      reelPushBoundary?: (request: BoundaryRequest) => Promise<BoundaryResponse>
      reelPushInstalled?: boolean
      reelPermission?: NotificationPermission
    }

    const readStoredPermission = (): NotificationPermission | null => {
      try {
        const stored = globalThis.localStorage?.getItem(PERMISSION_KEY)
        if (stored === 'granted' || stored === 'denied' || stored === 'default') return stored
      } catch {
        // Non-origin documents (e.g. about:blank) disallow localStorage.
      }
      return null
    }
    const writeStoredPermission = (value: NotificationPermission) => {
      try {
        globalThis.localStorage?.setItem(PERMISSION_KEY, value)
      } catch {
        // Ignore storage errors on opaque origins.
      }
    }

    globalObj.reelPermission = readStoredPermission() ?? initialPermission
    if (globalObj.reelPushInstalled) return
    globalObj.reelPushInstalled = true

    if (typeof Notification !== 'undefined') {
      Object.defineProperty(Notification, 'permission', {
        configurable: true,
        enumerable: true,
        get: () => globalObj.reelPermission ?? initialPermission,
      })
      Notification.requestPermission = async (callback?: NotificationPermissionCallback) => {
        const next = (await globalObj.reelPushBoundary!({
          action: 'requestPermission',
        })) as NotificationPermission
        globalObj.reelPermission = next
        writeStoredPermission(next)
        callback?.(next)
        return next
      }
    }

    if (typeof PushManager === 'undefined') return

    const codec = {
      decode(value: string): ArrayBuffer {
        const padded = value.replaceAll('-', '+').replaceAll('_', '/')
        const padLength = (4 - (padded.length % 4)) % 4
        const binary = atob(padded + '='.repeat(padLength))
        const bytes = new Uint8Array(binary.length)
        for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i)
        return bytes.buffer
      },
      encode(input: BufferSource | string | null | undefined): string | null {
        if (input == null) return null
        let bytes: Uint8Array
        if (typeof input === 'string') {
          bytes = new Uint8Array(codec.decode(input))
        } else if (ArrayBuffer.isView(input)) {
          bytes = new Uint8Array(input.buffer, input.byteOffset, input.byteLength)
        } else {
          bytes = new Uint8Array(input)
        }
        let binary = ''
        for (const byte of bytes) binary += String.fromCharCode(byte)
        return btoa(binary).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '')
      },
    }

    const buildSubscription = (state: StoredBrowserSubscription) => {
      const { subscription, applicationServerKeyBase64Url } = state
      return {
        endpoint: subscription.endpoint,
        expirationTime: null,
        options: {
          userVisibleOnly: true,
          applicationServerKey: applicationServerKeyBase64Url
            ? codec.decode(applicationServerKeyBase64Url)
            : null,
        },
        getKey(name: PushEncryptionKeyName): ArrayBuffer | null {
          if (name === 'p256dh') return codec.decode(subscription.p256dh)
          if (name === 'auth') return codec.decode(subscription.auth)
          return null
        },
        toJSON() {
          return {
            endpoint: subscription.endpoint,
            expirationTime: null,
            keys: {
              p256dh: subscription.p256dh,
              auth: subscription.auth,
            },
          }
        },
        async unsubscribe(): Promise<boolean> {
          return (await globalObj.reelPushBoundary!({ action: 'unsubscribe' })) as boolean
        },
      }
    }

    PushManager.prototype.permissionState = async function permissionState() {
      return (await globalObj.reelPushBoundary!({
        action: 'permissionState',
      })) as PermissionState
    }

    PushManager.prototype.getSubscription = async function getSubscription() {
      const state = (await globalObj.reelPushBoundary!({
        action: 'getSubscription',
      })) as StoredBrowserSubscription | null
      return state ? (buildSubscription(state) as unknown as PushSubscription) : null
    }

    PushManager.prototype.subscribe = async function subscribe(
      subscribeOptions?: PushSubscriptionOptionsInit,
    ) {
      const result = (await globalObj.reelPushBoundary!({
        action: 'subscribe',
        userVisibleOnly: Boolean(subscribeOptions?.userVisibleOnly),
        applicationServerKeyBase64Url: codec.encode(subscribeOptions?.applicationServerKey),
      })) as {
        state?: StoredBrowserSubscription
        error?: string
        message?: string
        permission?: NotificationPermission
      }
      if (result.permission) {
        globalObj.reelPermission = result.permission
        writeStoredPermission(result.permission)
      }
      if (result.error) {
        throw new DOMException(result.message ?? result.error, result.error)
      }
      return buildSubscription(result.state!) as unknown as PushSubscription
    }
  }, permission)

  return {
    current: () => (active ? toRecorded(active) : null),
    subscriptions: () => history.map(toRecorded),
    permission: () => permission,
  }
}

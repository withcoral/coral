// Replaces the browser's PushManager and Notification permission boundary in a
// Playwright BrowserContext so Reel's Chromium receives a supplied subscription
// backed by Reel's fake push service instead of calling an unreachable vendor
// push service. Real HTTPS and ServiceWorkerRegistration stay browser code.
import { randomUUID } from 'node:crypto'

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
  /** Every subscription successfully created by this browser context, oldest first. */
  subscriptions(): RecordedBrowserSubscription[]
  /** Current Notification permission state in this browser context. */
  permission(): NotificationPermission
}

export interface StoredBrowserSubscription {
  id: number
  subscription: SuppliedPushSubscription
  applicationServerKeyBase64Url: string | null
}

export type SubscribeBoundaryResult =
  | { ok: true; state: StoredBrowserSubscription; permission: NotificationPermission }
  | { ok: false; error: string; message: string; permission: NotificationPermission }

export type BoundaryRequest =
  | { action: 'getSubscription' }
  | { action: 'permissionState' }
  | { action: 'requestPermission' }
  | {
      action: 'subscribe'
      userVisibleOnly: boolean
      applicationServerKeyBase64Url: string | null
    }
  | { action: 'unsubscribe'; id: number }

export interface BoundaryResponseByAction {
  getSubscription: StoredBrowserSubscription | null
  permissionState: PermissionState
  requestPermission: NotificationPermission
  subscribe: SubscribeBoundaryResult
  unsubscribe: boolean
}

type AnyBoundaryResponse = BoundaryResponseByAction[keyof BoundaryResponseByAction]

export type BoundaryHandler = <T extends BoundaryRequest>(
  request: T,
) => BoundaryResponseByAction[T['action']]

type AsyncBoundaryBridge = <T extends BoundaryRequest>(
  request: T,
) => Promise<BoundaryResponseByAction[T['action']]>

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
 * Pure state machine behind Reel's PushManager and Notification permission
 * boundary. Exported separately from Playwright wiring so its permission,
 * subscription, and error transitions are unit-tested directly.
 */
export function createPushBoundaryHandler(
  subscriptionOrFactory: SuppliedPushSubscription | (() => SuppliedPushSubscription),
  options: PushSubscriptionBoundaryOptions = {},
): { handler: BoundaryHandler; boundary: SuppliedPushBoundary } {
  let permission: NotificationPermission = options.permission ?? 'granted'
  const requestPermissionResult: NotificationPermission =
    options.requestPermissionResult ?? 'granted'

  let nextId = 0
  let active: StoredBrowserSubscription | null = null
  const history: StoredBrowserSubscription[] = []

  function dispatch(request: BoundaryRequest): AnyBoundaryResponse {
    switch (request.action) {
      case 'getSubscription':
        return active
      case 'permissionState':
        return permission === 'default' ? 'prompt' : permission
      case 'requestPermission':
        if (permission === 'default') permission = requestPermissionResult
        return permission
      case 'unsubscribe':
        if (!active || active.id !== request.id) return false
        active = null
        return true
      case 'subscribe': {
        if (permission === 'default') {
          permission = requestPermissionResult
        }
        if (permission !== 'granted') {
          return {
            ok: false,
            error: 'NotAllowedError',
            message: 'Registration failed - permission denied',
            permission,
          }
        }
        if (!request.userVisibleOnly) {
          return {
            ok: false,
            error: 'NotAllowedError',
            message: 'Registration failed - userVisibleOnly must be true',
            permission,
          }
        }
        if (active) {
          if (active.applicationServerKeyBase64Url === request.applicationServerKeyBase64Url) {
            return { ok: true, state: active, permission }
          }
          return {
            ok: false,
            error: 'InvalidStateError',
            message: 'A subscription with a different applicationServerKey already exists',
            permission,
          }
        }
        const subscription =
          typeof subscriptionOrFactory === 'function'
            ? subscriptionOrFactory()
            : subscriptionOrFactory
        active = {
          id: ++nextId,
          subscription,
          applicationServerKeyBase64Url: request.applicationServerKeyBase64Url,
        }
        history.push(active)
        return { ok: true, state: active, permission }
      }
    }
  }

  return {
    handler: dispatch as BoundaryHandler,
    boundary: {
      current: () => (active ? toRecorded(active) : null),
      subscriptions: () => history.map(toRecorded),
      permission: () => permission,
    },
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
  const initialPermission: NotificationPermission = options.permission ?? 'granted'
  if (initialPermission === 'granted') {
    await context.grantPermissions(['notifications'])
  }

  const { handler, boundary } = createPushBoundaryHandler(subscriptionOrFactory, options)

  handlers.set(context, handler)

  if (!exposed.has(context)) {
    exposed.add(context)
    await context.exposeFunction('reelPushBoundary', (request: BoundaryRequest) => {
      const currentHandler = handlers.get(context)
      if (!currentHandler) throw new Error('Reel push boundary is not installed')
      return currentHandler(request)
    })
  }

  const installToken = randomUUID()

  await context.addInitScript(
    ({
      installToken: token,
      initialPermission: configuredPermission,
    }: {
      installToken: string
      initialPermission: NotificationPermission
    }) => {
      const PERMISSION_KEY = 'reelNotificationPermission'
      const globalObj = globalThis as typeof globalThis & {
        reelPushBoundary?: AsyncBoundaryBridge
        reelPushInstalled?: boolean
        reelPermission?: NotificationPermission
        reelPermissionToken?: string
      }

      const readStoredPermission = (expectedToken: string): NotificationPermission | null => {
        try {
          const raw = globalThis.localStorage?.getItem(PERMISSION_KEY)
          if (!raw) return null
          const parsed = JSON.parse(raw) as { token?: unknown; permission?: unknown }
          if (
            parsed.token === expectedToken &&
            (parsed.permission === 'granted' ||
              parsed.permission === 'denied' ||
              parsed.permission === 'default')
          ) {
            return parsed.permission
          }
        } catch {
          // Non-origin documents (e.g. about:blank) disallow localStorage, and
          // entries from older installations or formats are ignored.
        }
        return null
      }
      const writeStoredPermission = (value: NotificationPermission) => {
        try {
          globalThis.localStorage?.setItem(
            PERMISSION_KEY,
            JSON.stringify({ token: globalObj.reelPermissionToken, permission: value }),
          )
        } catch {
          // Ignore storage errors on opaque origins.
        }
      }

      globalObj.reelPermissionToken = token
      globalObj.reelPermission = readStoredPermission(token) ?? configuredPermission
      if (globalObj.reelPushInstalled) return
      globalObj.reelPushInstalled = true

      const callBoundary: AsyncBoundaryBridge = (request) => globalObj.reelPushBoundary!(request)

      if (typeof Notification !== 'undefined') {
        Object.defineProperty(Notification, 'permission', {
          configurable: true,
          enumerable: true,
          get: () => globalObj.reelPermission ?? 'default',
        })
        Notification.requestPermission = async (callback?: NotificationPermissionCallback) => {
          const next = await callBoundary({ action: 'requestPermission' })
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
        const { id, subscription, applicationServerKeyBase64Url } = state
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
          unsubscribe(): Promise<boolean> {
            return callBoundary({ action: 'unsubscribe', id })
          },
        }
      }

      PushManager.prototype.permissionState = function permissionState() {
        return callBoundary({ action: 'permissionState' })
      }

      PushManager.prototype.getSubscription = async function getSubscription() {
        const state = await callBoundary({ action: 'getSubscription' })
        return state ? (buildSubscription(state) as unknown as PushSubscription) : null
      }

      PushManager.prototype.subscribe = async function subscribe(
        subscribeOptions?: PushSubscriptionOptionsInit,
      ) {
        const result = await callBoundary({
          action: 'subscribe',
          userVisibleOnly: Boolean(subscribeOptions?.userVisibleOnly),
          applicationServerKeyBase64Url: codec.encode(subscribeOptions?.applicationServerKey),
        })
        globalObj.reelPermission = result.permission
        writeStoredPermission(result.permission)
        if (!result.ok) {
          throw new DOMException(result.message, result.error)
        }
        return buildSubscription(result.state) as unknown as PushSubscription
      }
    },
    { installToken, initialPermission },
  )

  return boundary
}

/**
 * Browser-side Web Push subscription controller and state.
 *
 * The switch state ("on" vs "off") belongs to this browser (`localStorage`).
 * Only the User and sign-out turn it off.
 */
import { useSyncExternalStore } from 'react'

export const BROWSER_NOTIFICATIONS_STORAGE_KEY = 'coral:notifications:browser'
export const SERVICE_WORKER_PATH = '/sw.js'
export const WEB_PUSH_RESOURCE_PATH = '/notifications/web-push'

export interface PushSubscriptionPayload {
  endpoint: string
  p256dh: string
  auth: string
}

export interface BrowserNotificationSnapshot {
  supported: boolean
  permission: NotificationPermission
  enabled: boolean
}

export type PrepareSubscriptionResult =
  | { ok: true; payload: PushSubscriptionPayload }
  | {
      ok: false
      reason: 'unsupported' | 'denied' | 'dismissed' | 'browser-error'
      message?: string
    }

export type PrepareTestResult =
  | { ok: true; endpoint: string; payloadToSave?: PushSubscriptionPayload }
  | { ok: false; message: string }

const SERVER_SNAPSHOT: BrowserNotificationSnapshot = {
  supported: true,
  permission: 'default',
  enabled: false,
}

const listeners = new Set<() => void>()
let cachedSnapshot: BrowserNotificationSnapshot = SERVER_SNAPSHOT

function computeSnapshot(): BrowserNotificationSnapshot {
  const supported = getBrowserPushSupport()
  const permission = supported ? getNotificationPermission() : 'denied'
  const enabled = supported ? isBrowserNotificationsEnabled() : false
  if (
    cachedSnapshot.supported === supported &&
    cachedSnapshot.permission === permission &&
    cachedSnapshot.enabled === enabled
  ) {
    return cachedSnapshot
  }
  cachedSnapshot = { supported, permission, enabled }
  return cachedSnapshot
}

/** Notifies React subscribers after browser storage or Notification.permission changes. */
export function notifyBrowserNotificationStateChanged(): void {
  computeSnapshot()
  for (const listener of listeners) listener()
}

function onNotificationStorageEvent(event: StorageEvent): void {
  if (event.key === null || event.key === BROWSER_NOTIFICATIONS_STORAGE_KEY) {
    notifyBrowserNotificationStateChanged()
  }
}

function subscribeBrowserNotificationState(listener: () => void): () => void {
  const wasEmpty = listeners.size === 0
  listeners.add(listener)
  if (wasEmpty && typeof window !== 'undefined') {
    window.addEventListener('storage', onNotificationStorageEvent)
  }
  return () => {
    listeners.delete(listener)
    if (listeners.size === 0 && typeof window !== 'undefined') {
      window.removeEventListener('storage', onNotificationStorageEvent)
    }
  }
}

/** Subscribes a route component to this browser's notification support, permission, and switch state. */
export function useBrowserNotificationState(): BrowserNotificationSnapshot {
  return useSyncExternalStore(
    subscribeBrowserNotificationState,
    computeSnapshot,
    () => SERVER_SNAPSHOT,
  )
}

/** Reads whether this browser's notifications switch is turned on. */
export function isBrowserNotificationsEnabled(): boolean {
  if (typeof window === 'undefined') return false
  try {
    return window.localStorage.getItem(BROWSER_NOTIFICATIONS_STORAGE_KEY) === 'on'
  } catch {
    return false
  }
}

/** Persists this browser's notifications switch state and notifies subscribers. */
export function setBrowserNotificationsEnabled(enabled: boolean): void {
  if (typeof window === 'undefined') return
  try {
    if (enabled) window.localStorage.setItem(BROWSER_NOTIFICATIONS_STORAGE_KEY, 'on')
    else window.localStorage.removeItem(BROWSER_NOTIFICATIONS_STORAGE_KEY)
  } catch {
    // Ignore storage failures in restricted browser modes.
  }
  notifyBrowserNotificationStateChanged()
}

/** Clears this browser's switch state on sign-out. */
export function clearBrowserNotificationsEnabled(): void {
  setBrowserNotificationsEnabled(false)
}

/** Reports whether this browser and context support Web Push. */
export function getBrowserPushSupport(): boolean {
  return (
    typeof window !== 'undefined' &&
    Boolean(window.isSecureContext) &&
    'serviceWorker' in navigator &&
    'PushManager' in window &&
    'Notification' in window
  )
}

/** Reads the current browser Notification permission without prompting. */
export function getNotificationPermission(): NotificationPermission {
  if (typeof Notification === 'undefined') return 'denied'
  return Notification.permission
}

export function decodeBase64Url(value: string): Uint8Array<ArrayBuffer> {
  const padded = value.replaceAll('-', '+').replaceAll('_', '/')
  const pad = (4 - (padded.length % 4)) % 4
  const binary = atob(padded + '='.repeat(pad))
  const buffer = new ArrayBuffer(binary.length)
  const bytes = new Uint8Array(buffer)
  for (let i = 0; i < binary.length; i += 1) bytes[i] = binary.charCodeAt(i)
  return bytes
}

export function encodeBase64Url(input: ArrayBuffer | Uint8Array): string {
  const bytes = input instanceof Uint8Array ? input : new Uint8Array(input)
  let binary = ''
  for (const byte of bytes) binary += String.fromCharCode(byte)
  return btoa(binary).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '')
}

export function extractSubscriptionPayload(
  subscription: PushSubscription,
): PushSubscriptionPayload | null {
  const json = typeof subscription.toJSON === 'function' ? subscription.toJSON() : undefined
  let p256dh = json?.keys?.p256dh
  let auth = json?.keys?.auth
  if (!p256dh && typeof subscription.getKey === 'function') {
    const key = subscription.getKey('p256dh')
    if (key) p256dh = encodeBase64Url(key)
  }
  if (!auth && typeof subscription.getKey === 'function') {
    const key = subscription.getKey('auth')
    if (key) auth = encodeBase64Url(key)
  }
  if (!subscription.endpoint || !p256dh || !auth) return null
  return { endpoint: subscription.endpoint, p256dh, auth }
}

export function applicationServerKeyMatches(
  subscription: PushSubscription,
  expectedVapidPublicKey: string,
): boolean {
  const key = subscription.options?.applicationServerKey
  if (!key) return false
  return encodeBase64Url(key) === expectedVapidPublicKey
}

async function waitForActiveServiceWorker(
  registration: ServiceWorkerRegistration,
): Promise<ServiceWorkerRegistration> {
  if (registration.active) return registration
  const pending = registration.installing ?? registration.waiting
  if (!pending) return registration
  if (pending.state === 'activated') return registration
  if (pending.state === 'redundant') {
    throw new Error('Service worker failed to activate.')
  }
  await new Promise<void>((resolve, reject) => {
    const onStateChange = () => {
      if (pending.state === 'activated' || registration.active) {
        pending.removeEventListener('statechange', onStateChange)
        resolve()
      } else if (pending.state === 'redundant') {
        pending.removeEventListener('statechange', onStateChange)
        reject(new Error('Service worker failed to activate.'))
      }
    }
    pending.addEventListener('statechange', onStateChange)
  })
  return registration
}

async function ensureServiceWorkerRegistration(): Promise<ServiceWorkerRegistration> {
  const registration = await navigator.serviceWorker.register(SERVICE_WORKER_PATH)
  return waitForActiveServiceWorker(registration)
}

async function unregisterServiceWorkerQuietly(
  registration: ServiceWorkerRegistration | undefined,
): Promise<void> {
  if (!registration || typeof registration.unregister !== 'function') return
  try {
    await registration.unregister()
  } catch {
    // Ignore cleanup errors when rolling back a failed or removed registration.
  }
}

async function subscribeWithVapidKey(
  registration: ServiceWorkerRegistration,
  vapidPublicKey: string,
): Promise<PushSubscription> {
  const existing = await registration.pushManager.getSubscription()
  if (existing && applicationServerKeyMatches(existing, vapidPublicKey)) {
    return existing
  }
  if (existing) {
    await existing.unsubscribe()
  }
  return registration.pushManager.subscribe({
    userVisibleOnly: true,
    applicationServerKey: decodeBase64Url(vapidPublicKey),
  })
}

async function subscribeAndExtractPayload(
  vapidPublicKey: string,
): Promise<PushSubscriptionPayload | null> {
  let registration: ServiceWorkerRegistration | undefined
  try {
    registration = await ensureServiceWorkerRegistration()
    const subscription = await subscribeWithVapidKey(registration, vapidPublicKey)
    const payload = extractSubscriptionPayload(subscription)
    if (!payload) {
      await unregisterServiceWorkerQuietly(registration)
      return null
    }
    return payload
  } catch (error) {
    await unregisterServiceWorkerQuietly(registration)
    throw error
  }
}

/**
 * Requests browser permission if still `'default'` (never prompting when already
 * `'granted'`), registers the Service Worker, and returns this browser's
 * PushSubscription payload ready to save with Coral.
 */
export async function prepareBrowserSubscription(
  vapidPublicKey: string,
): Promise<PrepareSubscriptionResult> {
  if (!getBrowserPushSupport()) {
    notifyBrowserNotificationStateChanged()
    return { ok: false, reason: 'unsupported' }
  }

  let permission = getNotificationPermission()
  if (permission === 'denied') {
    notifyBrowserNotificationStateChanged()
    return { ok: false, reason: 'denied' }
  }
  if (permission === 'default') {
    permission = await Notification.requestPermission()
    notifyBrowserNotificationStateChanged()
    if (permission === 'denied') {
      return { ok: false, reason: 'denied' }
    }
    if (permission !== 'granted') {
      return { ok: false, reason: 'dismissed' }
    }
  }

  try {
    const payload = await subscribeAndExtractPayload(vapidPublicKey)
    if (!payload) {
      return {
        ok: false,
        reason: 'browser-error',
        message: 'This browser returned an incomplete push subscription.',
      }
    }
    return { ok: true, payload }
  } catch (error) {
    console.error('Coral Web Push subscription failed:', error)
    notifyBrowserNotificationStateChanged()
    if (error instanceof Error && error.name === 'NotAllowedError') {
      return { ok: false, reason: 'denied' }
    }
    return {
      ok: false,
      reason: 'browser-error',
      message: 'This browser could not create a push subscription.',
    }
  }
}

/** Reads this browser's active push subscription endpoint, if any. */
export async function getActivePushEndpoint(): Promise<string | null> {
  if (!getBrowserPushSupport()) return null
  try {
    const registration = await navigator.serviceWorker.getRegistration(SERVICE_WORKER_PATH)
    const subscription = await registration?.pushManager.getSubscription()
    return subscription?.endpoint ?? null
  } catch {
    return null
  }
}

/** Unsubscribes this browser's active PushSubscription and unregisters Reef's Service Worker. */
export async function unsubscribeBrowserPush(): Promise<void> {
  if (!getBrowserPushSupport()) return
  let registration: ServiceWorkerRegistration | undefined
  try {
    registration = await navigator.serviceWorker.getRegistration(SERVICE_WORKER_PATH)
    const subscription = await registration?.pushManager.getSubscription()
    if (subscription) await subscription.unsubscribe()
  } catch {
    // Ignore browser cleanup failures once Coral has removed or refused the row.
  } finally {
    await unregisterServiceWorkerQuietly(registration)
  }
}

/**
 * Ensures this browser has an active subscription matching `vapidPublicKey`
 * before sending a test notification. If the browser had to re-subscribe
 * (for example after a VAPID key replacement), returns `payloadToSave` so the
 * caller saves it before sending the test.
 */
export async function prepareSubscriptionForTest(
  vapidPublicKey: string,
): Promise<PrepareTestResult> {
  if (!getBrowserPushSupport()) {
    return { ok: false, message: 'This browser cannot show Coral notifications.' }
  }
  try {
    const existingRegistration = await navigator.serviceWorker.getRegistration(SERVICE_WORKER_PATH)
    const existing = await existingRegistration?.pushManager.getSubscription()
    if (existing && applicationServerKeyMatches(existing, vapidPublicKey)) {
      return { ok: true, endpoint: existing.endpoint }
    }
    if (getNotificationPermission() !== 'granted') {
      return { ok: false, message: 'Turn on notifications to send a test.' }
    }
    const payload = await subscribeAndExtractPayload(vapidPublicKey)
    if (!payload) {
      return { ok: false, message: 'This browser returned an incomplete push subscription.' }
    }
    return { ok: true, endpoint: payload.endpoint, payloadToSave: payload }
  } catch {
    return { ok: false, message: 'Coral could not send the test notification.' }
  }
}

/**
 * Runs on a signed-in page load: when the browser switch is on and notification
 * permission is granted, ensures Coral holds this browser's current subscription,
 * renews its last-seen mark, and re-subscribes if Coral's VAPID public key
 * changed — never prompting the user.
 */
export async function syncWebPushOnSignedInLoad(options: {
  available: boolean
  vapidPublicKey: string | null
  save: (payload: PushSubscriptionPayload) => Promise<void> | void
}): Promise<'skipped' | 'synced' | 'failed'> {
  if (!options.available || !options.vapidPublicKey) return 'skipped'
  if (!getBrowserPushSupport()) return 'skipped'
  if (!isBrowserNotificationsEnabled()) return 'skipped'
  if (getNotificationPermission() !== 'granted') return 'skipped'

  try {
    const payload = await subscribeAndExtractPayload(options.vapidPublicKey)
    if (!payload) return 'failed'
    await options.save(payload)
    return 'synced'
  } catch {
    return 'failed'
  }
}

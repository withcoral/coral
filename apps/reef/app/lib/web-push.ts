// The switch belongs to one browser profile. Remember who opted in so that
// signing in as someone else after session expiry cannot transfer it silently.
// The endpoint and keys stay in the browser's PushManager.
const preference = 'coral:notifications:browser'

// Either answer to the offer lasts for the browser, whoever signs in next.
const offer = 'coral:notifications:offer'

function lacksWebPush() {
  return (
    !navigator.serviceWorker ||
    !window.PushManager ||
    !window.Notification ||
    typeof Notification.requestPermission !== 'function'
  )
}

/** Where an iPhone or iPad stands with Web Push, or nothing on another system. */
function appleMobile() {
  const agent = navigator.userAgent ?? ''
  // An iPad that asks for desktop sites calls itself a Mac. Only it has touch.
  const desktopSite = /Macintosh/.test(agent) && navigator.maxTouchPoints > 1
  if (!/iPhone|iPad|iPod/.test(agent) && !desktopSite) return
  // Some browsers on such an iPad name no version. Take those as current.
  const version = (desktopSite ? /Version\/(\d+)\.(\d+)/ : /OS (\d+)_(\d+)/).exec(agent)
  const [major, minor] = version ? [Number(version[1]), Number(version[2])] : [Infinity, 0]
  if (major < 16 || (major === 16 && minor < 4)) return 'old'
  const installed =
    (navigator as { standalone?: boolean }).standalone === true ||
    window.matchMedia?.('(display-mode: standalone)').matches
  return installed ? 'installed' : 'tab'
}

/** True on an iPhone or iPad that gets Web Push only from its Home Screen. */
export function needsHomeScreen() {
  return window.isSecureContext && lacksWebPush() && appleMobile() === 'tab'
}

export function unavailableReason() {
  if (!window.isSecureContext) return 'Notifications require a secure connection.'
  if (lacksWebPush()) {
    const apple = appleMobile()
    if (apple === 'tab') return 'Add Coral to your Home Screen to get notifications.'
    if (apple === 'old') return 'Notifications require iOS or iPadOS 16.4 or later.'
    return 'This browser does not support Web Push.'
  }
  try {
    localStorage.getItem(preference)
  } catch {
    return 'Allow site storage to use notifications.'
  }
}

export function enabledFor(user: string) {
  return localStorage.getItem(preference) === user
}

const changes = new EventTarget()
function changed() {
  changes.dispatchEvent(new Event('change'))
}

/** Calls `listener` when this browser's switch, permission or offer may have
 * changed, in this tab or another. Returns the function that stops it. */
export function onBrowserChange(listener: () => void) {
  changes.addEventListener('change', listener)
  window.addEventListener('storage', listener)
  window.addEventListener('focus', listener)
  return () => {
    changes.removeEventListener('change', listener)
    window.removeEventListener('storage', listener)
    window.removeEventListener('focus', listener)
  }
}

/** True while this browser can still ask `user` once to turn notifications on. */
export function offersNotifications(user: string) {
  return (
    !unavailableReason() &&
    Notification.permission !== 'denied' &&
    !enabledFor(user) &&
    !localStorage.getItem(offer)
  )
}

/** Records an answer to the offer, so this browser never asks again. */
export function answerOffer() {
  localStorage.setItem(offer, 'answered')
  changed()
}

export class PushRefusal extends Error {
  constructor(
    message: string,
    readonly status?: number,
  ) {
    super(message)
  }
}

// A background renewal must neither navigate on session expiry nor revalidate
// the open page. Only this private resource action receives the subscription.
async function post(
  csrf: string,
  intent: 'key' | 'register' | 'renew' | 'remove' | 'test' | 'current',
  fields: Record<string, string> = {},
) {
  // oxlint-disable-next-line no-restricted-globals -- This resource POST must reject redirects, including sign-in.
  const response = await fetch('/notifications/web-push', {
    method: 'POST',
    redirect: 'error',
    body: new URLSearchParams({ csrf, intent, ...fields }),
    signal: AbortSignal.timeout(intent === 'test' ? 20_000 : 10_000),
  })
  if (!response.ok) {
    const { error } = await response.json()
    throw new PushRefusal(error, response.status)
  }
  return response
}

// Settings and page-load renewal can start together. A later load must see key changes.
const pendingKeys = new Map<string, Promise<Uint8Array<ArrayBuffer>>>()

export function publicKey(csrf: string) {
  const pending = pendingKeys.get(csrf)
  if (pending) return pending
  const request = fetchKey(csrf).finally(() => pendingKeys.delete(csrf))
  pendingKeys.set(csrf, request)
  return request
}

async function fetchKey(csrf: string) {
  const { publicKey: encoded } = await (await post(csrf, 'key')).json()
  return Uint8Array.from(atob(encoded.replaceAll('-', '+').replaceAll('_', '/')), (c) =>
    c.charCodeAt(0),
  )
}

function exclusive(work: () => Promise<void>) {
  return navigator.locks ? navigator.locks.request(preference, work) : work()
}

async function subscribe(pushManager: PushManager, key: Uint8Array<ArrayBuffer>) {
  try {
    return await pushManager.subscribe({ userVisibleOnly: true, applicationServerKey: key })
  } catch (error) {
    // A browser can grant permission and expose PushManager without a working push service.
    if (
      error instanceof DOMException &&
      (error.name === 'AbortError' || error.name === 'NotSupportedError')
    )
      throw new PushRefusal('Web Push is unavailable in this browser. Try another browser.')
    throw error
  }
}

async function saveSubscription(
  pushManager: PushManager,
  csrf: string,
  key: Uint8Array<ArrayBuffer>,
  intent: 'register' | 'renew',
) {
  let subscription = await pushManager.getSubscription()
  if (subscription) {
    const current = subscription.options.applicationServerKey
    const bytes = current && new Uint8Array(current)
    if (bytes?.length !== key.length || !key.every((value, i) => value === bytes[i])) {
      await post(csrf, 'remove', { endpoint: subscription.endpoint })
      await subscription.unsubscribe()
      subscription = null
    }
  }
  if (Notification.permission !== 'granted') return
  const selected = subscription ?? (await subscribe(pushManager, key))
  try {
    const { keys } = selected.toJSON()
    if (!keys?.auth || !keys.p256dh) throw new Error('Missing notification keys')
    await post(csrf, intent, {
      endpoint: selected.endpoint,
      auth: keys.auth,
      p256dh: keys.p256dh,
    })
    return selected
  } catch (error) {
    if (!subscription) await selected.unsubscribe().catch(() => {})
    throw error
  }
}

async function save(
  user: string,
  csrf: string,
  key: Uint8Array<ArrayBuffer>,
  intent: 'register' | 'renew',
) {
  const previous = await navigator.serviceWorker.getRegistration('/')
  const worker = await navigator.serviceWorker.register('/sw.js')
  let saved = false
  try {
    await navigator.serviceWorker.ready
    const subscription = await saveSubscription(worker.pushManager, csrf, key, intent)
    if (!subscription) return
    if (intent === 'register') {
      try {
        localStorage.setItem(preference, user)
      } catch (error) {
        await stopDelivery(csrf, subscription)
        throw error
      }
    }
    saved = true
  } finally {
    if (!saved && !previous) await worker.unregister().catch(() => {})
  }
}

/** Turns this browser's switch on. Without `key`, reads Coral's current one. */
export async function enableNotifications(
  user: string,
  csrf: string,
  key?: Uint8Array<ArrayBuffer>,
) {
  try {
    // Ask directly in the click handler, before waiting for the key, worker or lock.
    if (Notification.permission === 'default') await Notification.requestPermission()
    if (Notification.permission !== 'granted') return
    const current = key ?? (await publicKey(csrf))
    await exclusive(() => save(user, csrf, current, 'register'))
  } finally {
    changed()
  }
}

export async function renewNotifications(user: string, csrf: string) {
  // Without a cross-tab lock, a late renewal could undo an explicit opt-out.
  if (!navigator.locks) return
  if (unavailableReason() || !enabledFor(user) || Notification.permission !== 'granted') return
  const key = await publicKey(csrf)
  await exclusive(async () => {
    if (enabledFor(user) && Notification.permission === 'granted')
      await save(user, csrf, key, 'renew')
  })
}

async function stopDelivery(csrf: string, subscription: PushSubscription) {
  await Promise.allSettled([
    post(csrf, 'remove', { endpoint: subscription.endpoint }),
    subscription.unsubscribe(),
  ])
}

async function currentSubscription() {
  const registration = await navigator.serviceWorker?.getRegistration('/')
  return registration?.pushManager.getSubscription()
}

export async function sendTestNotification(user: string, csrf: string) {
  const subscription = await currentSubscription()
  if (!subscription || !enabledFor(user) || Notification.permission !== 'granted')
    throw new PushRefusal('Check your browser notification settings. Reload the page.')
  try {
    await post(csrf, 'test', { endpoint: subscription.endpoint })
  } catch (error) {
    if (error instanceof PushRefusal && error.status === 410) {
      // Leave the switch on. The next page load can request a fresh endpoint.
      await exclusive(async () => {
        if (enabledFor(user) && (await currentSubscription())?.endpoint === subscription.endpoint)
          await subscription.unsubscribe().catch(() => {})
      })
    }
    throw error
  }
}

// Coral's test push stands for no request, so no queue read can call it stale.
const TEST_TAG = 'coral-test'

/** Closes this browser's notifications of requests that left `user`'s queue.
 * Only a complete read of the current requests can call one stale: a failed
 * read rejects and closes nothing. */
export async function closeStaleNotifications(user: string, csrf: string) {
  // Another person's notifications stay. This queue says nothing about them.
  if (unavailableReason() || !enabledFor(user)) return
  const registration = await navigator.serviceWorker.getRegistration('/')
  // List before the read, so a push that arrives during it is never judged.
  const shown = (await registration?.getNotifications())?.filter(
    ({ tag }) => tag && tag !== TEST_TAG,
  )
  if (!shown?.length) return
  const { ids } = await (await post(csrf, 'current')).json()
  if (!Array.isArray(ids) || !ids.every((id) => typeof id === 'string'))
    throw new Error('Invalid notification list')
  const current = new Set<string>(ids)
  // The browser can pass to another person during the read.
  if (!enabledFor(user)) return
  for (const notification of shown) if (!current.has(notification.tag)) notification.close()
}

/** Calls `listener` each time this browser's Service Worker shows a push, and
 * returns the function that stops it. A push can arrive after its request left
 * the queue, when no queue change is left to say so. */
export function onPush(listener: () => void) {
  const worker = navigator.serviceWorker
  if (!worker) return () => {}
  const heard = ({ data }: MessageEvent) => {
    if (data?.web_push === 8030) listener()
  }
  worker.addEventListener('message', heard)
  return () => worker.removeEventListener('message', heard)
}

export function disableNotifications(csrf: string) {
  return exclusive(async () => {
    const subscription = await currentSubscription()
    if (subscription) await post(csrf, 'remove', { endpoint: subscription.endpoint })
    localStorage.removeItem(preference)
    changed()
    // Coral has already stopped delivery even if the push service is down.
    await subscription?.unsubscribe().catch(() => {})
  })
}

function clearPreferenceOnSignOut() {
  try {
    localStorage.removeItem(preference)
  } catch {
    // Blocked site storage must not prevent either unsubscribe attempt.
  }
}

// Give a renewal a chance to finish first, but reserve time for removal
// while the session is still live, even if the other tab is suspended.
export async function signOutNotifications(csrf: string) {
  clearPreferenceOnSignOut()
  const deadline = AbortSignal.timeout(3000)
  const remove = async () => {
    // An opt-in in another tab may have finished while sign-out waited.
    clearPreferenceOnSignOut()
    const subscription = await currentSubscription()
    if (!subscription || deadline.aborted) return
    await stopDelivery(csrf, subscription)
  }
  const signal = AbortSignal.timeout(1000)
  const cleanup = navigator.locks
    ? navigator.locks.request(preference, { signal }, remove).catch((error) => {
        if (error !== signal.reason) throw error
        return remove()
      })
    : remove()
  await Promise.race([
    cleanup,
    new Promise<void>((resolve) =>
      deadline.addEventListener('abort', () => resolve(), { once: true }),
    ),
  ])
}

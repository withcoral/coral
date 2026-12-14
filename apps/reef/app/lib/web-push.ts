// The switch belongs to one browser profile. Remember who opted in so that
// signing in as someone else after session expiry cannot transfer it silently.
// The endpoint and keys stay in the browser's PushManager.
const preference = 'coral:notifications:browser'

export function unavailableReason() {
  if (!window.isSecureContext) return 'Notifications require a secure connection.'
  if (
    !navigator.serviceWorker ||
    !window.PushManager ||
    !window.Notification ||
    typeof Notification.requestPermission !== 'function'
  )
    return 'This browser does not support notifications.'
  try {
    localStorage.getItem(preference)
  } catch {
    return 'Allow site storage to use notifications.'
  }
}

export function enabledFor(user: string) {
  return localStorage.getItem(preference) === user
}

export class PushRefusal extends Error {}

// A background renewal must neither navigate on session expiry nor revalidate
// the open page. Only this private resource action receives the subscription.
async function post(
  csrf: string,
  intent: 'key' | 'register' | 'renew' | 'remove',
  fields: Record<string, string> = {},
) {
  // oxlint-disable-next-line no-restricted-globals -- This resource POST must reject redirects, including sign-in.
  const response = await fetch('/notifications/web-push', {
    method: 'POST',
    redirect: 'error',
    body: new URLSearchParams({ csrf, intent, ...fields }),
    signal: AbortSignal.timeout(10000),
  })
  if (!response.ok) {
    const { error } = await response.json()
    throw new PushRefusal(error)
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

// A page opening in another tab must finish renewing before opt-out removes
// the registration. Recheck the switch after acquiring the browser lock.
function exclusive(work: () => Promise<void>) {
  return navigator.locks ? navigator.locks.request(preference, work) : work()
}

async function save(csrf: string, key: Uint8Array<ArrayBuffer>, intent: 'register' | 'renew') {
  await navigator.serviceWorker.register('/sw.js')
  const { pushManager } = await navigator.serviceWorker.ready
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
  subscription ??= await pushManager.subscribe({ userVisibleOnly: true, applicationServerKey: key })
  const { keys } = subscription.toJSON()
  if (!keys?.auth || !keys.p256dh) throw new Error('Missing notification keys')
  await post(csrf, intent, {
    endpoint: subscription.endpoint,
    auth: keys.auth,
    p256dh: keys.p256dh,
  })
  return subscription
}

export async function enableNotifications(
  user: string,
  csrf: string,
  key: Uint8Array<ArrayBuffer>,
) {
  // Ask directly in the click handler, before waiting for the worker or lock.
  if (Notification.permission === 'default') await Notification.requestPermission()
  if (Notification.permission !== 'granted') return
  await exclusive(async () => {
    const subscription = await save(csrf, key, 'register')
    if (!subscription) return
    try {
      localStorage.setItem(preference, user)
    } catch (error) {
      await stopDelivery(csrf, subscription)
      throw error
    }
  })
}

export async function renewNotifications(user: string, csrf: string) {
  if (unavailableReason() || !enabledFor(user) || Notification.permission !== 'granted') return
  const key = await publicKey(csrf)
  await exclusive(async () => {
    if (enabledFor(user) && Notification.permission === 'granted') await save(csrf, key, 'renew')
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

export function disableNotifications(csrf: string) {
  return exclusive(async () => {
    const subscription = await currentSubscription()
    if (subscription) await post(csrf, 'remove', { endpoint: subscription.endpoint })
    localStorage.removeItem(preference)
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

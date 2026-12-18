// The browser requires an active Service Worker for PushManager. This worker
// leaves page requests alone and reads no activity stream. It checks the queue
// before display and sends decisions from notification buttons.
self.addEventListener('install', (event) => event.waitUntil(self.skipWaiting()))

function reefDestination(value) {
  if (typeof value !== 'string' || !URL.canParse(value)) return
  const url = new URL(value)
  if (url.origin === self.location.origin && url.protocol === 'https:') return url.href
}

const APPROVAL_ACTIONS = [
  { action: 'approve', title: 'Approve' },
  { action: 'decline', title: 'Decline' },
]
const TEST_TAG = 'coral-test'
// A browser can end its permission to receive pushes when a push shows nothing,
// so a push for a request that left the queue still shows, and says so.
const STALE_BODY = "You don't need to answer this request now."

/** Whether the request `tag` left the signed-in person's queue. Only a complete
 * answer can say so: offline, signed out or slow, the notification shows as sent. */
async function stale(tag) {
  if (!tag || tag === TEST_TAG) return false
  try {
    const response = await fetch('/notifications/web-push', {
      credentials: 'same-origin',
      redirect: 'manual',
      cache: 'no-store',
      signal: AbortSignal.timeout(3000),
    })
    if (!response.ok) return false
    const { ids } = await response.json()
    return Array.isArray(ids) && ids.every((id) => typeof id === 'string') && !ids.includes(tag)
  } catch {
    return false
  }
}

async function display(event) {
  // A declarative browser already has a notification to display.
  if (event.notification || !event.data) return
  const payload = event.data.json()
  if (payload?.web_push !== 8030) return
  const notification = payload.notification
  const navigate = reefDestination(notification?.navigate)
  if (!navigate || !notification.title) return
  const { title, tag } = notification
  const icon = reefDestination(notification.icon)
  const departed = await stale(tag)
  const approval = departed ? undefined : notification.data?.approval
  return self.registration.showNotification(title, {
    body: departed ? STALE_BODY : notification.body,
    tag,
    icon,
    data: approval ? { navigate, approval } : { navigate },
    actions: approval ? APPROVAL_ACTIONS : [],
  })
}

self.addEventListener('push', (event) => {
  event.waitUntil(display(event))
})

async function click(navigate, name, decision) {
  if (name && APPROVAL_ACTIONS.some(({ action }) => action === decision)) {
    try {
      const response = await fetch('/notifications/decision', {
        method: 'POST',
        credentials: 'same-origin',
        redirect: 'manual',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ name, decision }),
      })
      if (response.ok) {
        const { state } = await response.json()
        if (state === (decision === 'approve' ? 'approved' : 'declined')) return
      }
    } catch {
      // The approval page can show whether the decision reached Coral.
    }
  }
  return self.clients.openWindow(navigate)
}

self.addEventListener('notificationclick', (event) => {
  const data = event.notification.data
  const navigate = reefDestination(data?.navigate)
  event.notification.close()
  if (navigate) event.waitUntil(click(navigate, data.approval, event.action))
})

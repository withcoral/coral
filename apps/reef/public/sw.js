// The browser requires an active Service Worker for PushManager. This worker
// leaves page requests alone and reads no activity stream.
self.addEventListener('install', (event) => event.waitUntil(self.skipWaiting()))

function reefDestination(value) {
  if (typeof value !== 'string' || !URL.canParse(value)) return
  const url = new URL(value)
  if (url.origin === self.location.origin && url.protocol === 'https:') return url.href
}

function display(event) {
  // A declarative browser already has a notification to display.
  if (event.notification || !event.data) return
  const payload = event.data.json()
  if (payload?.web_push !== 8030) return
  const notification = payload.notification
  const navigate = reefDestination(notification?.navigate)
  if (!navigate || !notification.title) return
  const { title, body, tag } = notification
  const icon = reefDestination(notification.icon)
  return self.registration.showNotification(title, { body, tag, icon, data: { navigate } })
}

// A push service can deliver a push after its request left the queue. Only an
// open page can read the queue, so tell each one once the notification shows.
async function announce() {
  const pages = await self.clients.matchAll({ type: 'window', includeUncontrolled: true })
  for (const page of pages) page.postMessage({ web_push: 8030 })
}

self.addEventListener('push', (event) => {
  event.waitUntil(Promise.resolve(display(event)).then(announce))
})

self.addEventListener('notificationclick', (event) => {
  const navigate = reefDestination(event.notification.data?.navigate)
  event.notification.close()
  if (navigate) event.waitUntil(self.clients.openWindow(navigate))
})

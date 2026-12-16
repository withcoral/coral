// The browser requires an active Service Worker for PushManager. This worker
// leaves page requests alone and reads no activity stream.
self.addEventListener('install', (event) => event.waitUntil(self.skipWaiting()))

function reefDestination(value) {
  if (typeof value !== 'string' || !URL.canParse(value)) return
  const url = new URL(value)
  if (url.origin === self.location.origin && url.protocol === 'https:') return url.href
}

self.addEventListener('push', (event) => {
  // A declarative browser already has a notification to display.
  if (event.notification || !event.data) return
  const payload = event.data.json()
  if (payload?.web_push !== 8030) return
  const notification = payload.notification
  const navigate = reefDestination(notification?.navigate)
  if (!navigate || !notification.title) return
  const { title, body, tag } = notification
  const icon = reefDestination(notification.icon)
  event.waitUntil(self.registration.showNotification(title, { body, tag, icon, data: { navigate } }))
})

self.addEventListener('notificationclick', (event) => {
  const navigate = reefDestination(event.notification.data?.navigate)
  event.notification.close()
  if (navigate) event.waitUntil(self.clients.openWindow(navigate))
})

// Reef Service Worker for Web Push fallback (ADR 0048).
// Shows Declarative Web Push payloads on browsers that do not handle them
// natively, and fetches nothing.

self.addEventListener('install', () => {
  self.skipWaiting()
})

self.addEventListener('activate', (event) => {
  event.waitUntil(self.clients.claim())
})

function safeNavigatePath(value) {
  if (typeof value !== 'string' || !value.startsWith('/')) {
    return '/'
  }
  try {
    const parsed = new URL(value, self.location.origin)
    if (parsed.origin !== self.location.origin) return '/'
    const path = `${parsed.pathname}${parsed.search}${parsed.hash}`
    return /^\/(?![/\\])/.test(path) ? path : '/'
  } catch {
    return '/'
  }
}

self.addEventListener('push', (event) => {
  if (!event.data) return
  let payload
  try {
    payload = event.data.json()
  } catch {
    return
  }
  const notification = payload?.notification
  if (!notification || typeof notification.title !== 'string' || !notification.title) return
  const options = {
    body: typeof notification.body === 'string' ? notification.body : undefined,
    tag: typeof notification.tag === 'string' ? notification.tag : undefined,
    data: { navigate: safeNavigatePath(notification.navigate) },
  }
  event.waitUntil(self.registration.showNotification(notification.title, options))
})

self.addEventListener('notificationclick', (event) => {
  event.notification.close()
  const path = safeNavigatePath(event.notification.data?.navigate)
  const targetUrl = new URL(path, self.location.origin).href
  event.waitUntil(
    self.clients.matchAll({ type: 'window', includeUncontrolled: true }).then((clients) => {
      for (const client of clients) {
        if (client.url.startsWith(self.location.origin) && 'focus' in client) {
          return client.focus().then((focused) => {
            if (focused && 'navigate' in focused) return focused.navigate(targetUrl)
            return focused
          })
        }
      }
      return self.clients.openWindow(targetUrl)
    }),
  )
})

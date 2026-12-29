import { expect, it } from 'vitest'
import { loader as appearance } from './settings-appearance'
import { loader as notifications } from './settings-notifications'

// Catches: a test notification, which opens /settings/notifications, or a bookmark of
// the former pages landing on a page that no longer exists.
it.each([
  ['/settings/appearance', '/settings/preferences', appearance],
  ['/settings/notifications', '/settings/preferences#notifications', notifications],
])('%s opens %s', (_, location, loader) => {
  const response = loader()
  expect(response.status).toBe(302)
  expect(response.headers.get('Location')).toBe(location)
})

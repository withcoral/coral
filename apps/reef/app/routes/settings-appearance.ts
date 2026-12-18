import { redirect } from 'react-router'
import { settingsPath } from '@/components/settings/settings-nav'

// Appearance is a group of Preferences now. Bookmarks still open this address.
export function loader() {
  return redirect(settingsPath.preferences)
}

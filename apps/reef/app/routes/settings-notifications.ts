import { redirect } from 'react-router'
import { settingsPath } from '@/components/settings/settings-nav'

// Notifications is a group of Preferences now. Test notifications, including those
// that an older Coral sends, and bookmarks still open this address.
export function loader() {
  return redirect(`${settingsPath.preferences}#notifications`)
}

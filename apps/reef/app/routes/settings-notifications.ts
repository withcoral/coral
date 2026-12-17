import { redirect } from 'react-router'
import { settingsPath } from '@/components/settings/settings-nav'

// Test notifications and existing bookmarks open this address.
export function loader() {
  return redirect(`${settingsPath.preferences}#notifications`)
}

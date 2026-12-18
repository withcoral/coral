import { SettingsPage } from '@/components/settings/settings-page'

import { Appearance } from './appearance'
import { type NotificationProps, Notifications } from './notifications'

/** Your own settings for this browser. Each group keeps its own description and docs. */
export function PreferencesPage(props: NotificationProps) {
  return (
    <SettingsPage title="Preferences">
      <Appearance />
      <Notifications {...props} />
    </SettingsPage>
  )
}

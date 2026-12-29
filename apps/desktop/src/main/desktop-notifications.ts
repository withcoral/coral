import { dialog, Notification } from 'electron'
import type { MenuCheckbox } from './background'
import { readDesktopFile, updateDesktopFile } from './desktop-file'
import { followNotifications } from './notification-stream'
import { createNotifications } from './notifications'

/** The switch belongs to the profile. The current list survives a Reef restart. */
export async function desktopNotifications({
  desktopFile,
  open,
  onChange,
  onWaiting,
  log,
}: {
  desktopFile: string
  open: (url: string) => void
  onChange: () => void
  /** The count for Coral's icon. It is zero while notifications are off. */
  onWaiting: (count: number) => void
  log: (message: string) => void
}) {
  let enabled = await readDesktopFile(desktopFile).then(
    (file) => file.notifications !== false,
    () => true,
  )
  let saving: Promise<void> | undefined
  let reef: string | null = null
  let disconnect: (() => void) | undefined
  let failed = false
  const notifications = createNotifications({
    reef: () => reef,
    open,
    create: (options) => {
      if (!Notification.isSupported()) throw new Error('Notifications unavailable')
      return new Notification(options)
    },
    failed: () => {
      if (failed) return
      failed = true
      onChange()
    },
    waiting: (count) => onWaiting(enabled ? count : 0),
  })

  function setReef(origin: string | null) {
    disconnect?.()
    reef = origin
    disconnect = enabled && reef ? followNotifications(reef, notifications) : undefined
    if (reef) notifications.openPending()
  }

  function toggle() {
    enabled = !enabled
    saving = updateDesktopFile(desktopFile, { notifications: enabled }).catch((error: unknown) =>
      log(`notifications: could not save setting: ${String(error)}`),
    )
    setReef(reef)
    if (!enabled) {
      notifications.stop()
      onWaiting(0)
    }
    onChange()
  }

  return {
    setReef,
    stop(quitting: boolean) {
      setReef(null)
      if (quitting) notifications.stop()
      return saving
    },
    setting: (): MenuCheckbox => ({ label: 'Show notifications', checked: enabled, click: toggle }),
    help: () => (failed ? showNotificationHelp : undefined),
  }
}

function showNotificationHelp() {
  void dialog.showMessageBox({
    type: 'info',
    message: "Coral couldn't show a notification",
    detail:
      'To get Coral alerts, allow notifications for Coral in system settings and turn off Do Not Disturb.',
    buttons: ['OK'],
  })
}

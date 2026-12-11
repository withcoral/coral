import { useState } from 'react'
import { data, useFetcher } from 'react-router'
import type { Route } from './+types/settings-notifications'
import type { WebPushActionResult } from './notifications-web-push'
import { formContext, management, managementFailure, privateHeaders } from '@/lib/management.server'
import { loadWebPushSettings } from '@/lib/notifications.server'
import {
  WEB_PUSH_RESOURCE_PATH,
  getActivePushEndpoint,
  prepareBrowserSubscription,
  prepareSubscriptionForTest,
  setBrowserNotificationsEnabled,
  useBrowserNotificationState,
} from '@/lib/web-push'
import { NotificationsPage } from '@/views/notifications/notifications-page'

export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

export async function loader({ context }: Route.LoaderArgs) {
  try {
    const webPush = await loadWebPushSettings(management(context))
    return data({ webPush, form: formContext(context) }, { headers: privateHeaders })
  } catch (error) {
    managementFailure(error)
  }
}

export default function SettingsNotificationsRoute({ loaderData }: Route.ComponentProps) {
  const { webPush, form } = loaderData
  const browser = useBrowserNotificationState()
  const toggleFetcher = useFetcher<WebPushActionResult>()
  const testFetcher = useFetcher<WebPushActionResult>()
  const [preparing, setPreparing] = useState(false)
  const [localError, setLocalError] = useState<string | undefined>(undefined)
  const [lastAction, setLastAction] = useState<'toggle' | 'test' | null>(null)

  const toggleBusy = toggleFetcher.state !== 'idle'
  const testBusy = testFetcher.state !== 'idle'
  const busy = preparing || toggleBusy || testBusy

  const activeResult = lastAction === 'test' ? testFetcher.data : toggleFetcher.data
  const serverError = activeResult && !activeResult.ok ? activeResult.error : undefined
  const error = localError ?? serverError
  const testSent =
    lastAction === 'test' &&
    !testBusy &&
    !localError &&
    Boolean(testFetcher.data?.ok && testFetcher.data.intent === 'test')

  const handleToggle = async (next: boolean) => {
    if (!webPush.available || !webPush.vapidPublicKey) return
    setLocalError(undefined)
    setLastAction('toggle')
    if (next) {
      setPreparing(true)
      try {
        const prepared = await prepareBrowserSubscription(webPush.vapidPublicKey)
        if (!prepared.ok) {
          if (prepared.reason === 'browser-error') {
            setLocalError(prepared.message ?? 'Coral could not turn notifications on.')
          }
          return
        }
        await toggleFetcher.submit(
          {
            csrf: form.csrf,
            intent: 'save',
            endpoint: prepared.payload.endpoint,
            p256dh: prepared.payload.p256dh,
            auth: prepared.payload.auth,
          },
          { method: 'post', action: WEB_PUSH_RESOURCE_PATH },
        )
      } finally {
        setPreparing(false)
      }
      return
    }

    setPreparing(true)
    try {
      const endpoint = await getActivePushEndpoint()
      if (!endpoint) {
        setBrowserNotificationsEnabled(false)
        return
      }
      await toggleFetcher.submit(
        { csrf: form.csrf, intent: 'remove', endpoint },
        { method: 'post', action: WEB_PUSH_RESOURCE_PATH },
      )
    } finally {
      setPreparing(false)
    }
  }

  const handleSendTest = async () => {
    if (!webPush.available || !webPush.vapidPublicKey) return
    setLocalError(undefined)
    setLastAction('test')
    setPreparing(true)
    try {
      const prepared = await prepareSubscriptionForTest(webPush.vapidPublicKey)
      if (!prepared.ok) {
        setLocalError(prepared.message)
        return
      }
      const fields: Record<string, string> = {
        csrf: form.csrf,
        intent: 'test',
        endpoint: prepared.endpoint,
      }
      if (prepared.payloadToSave) {
        fields.p256dh = prepared.payloadToSave.p256dh
        fields.auth = prepared.payloadToSave.auth
      }
      await testFetcher.submit(fields, { method: 'post', action: WEB_PUSH_RESOURCE_PATH })
    } finally {
      setPreparing(false)
    }
  }

  return (
    <NotificationsPage
      deploymentAvailable={webPush.available}
      browserSupported={browser.supported}
      permission={browser.permission}
      enabled={browser.enabled}
      busy={busy}
      sendingTest={testBusy}
      testSent={testSent}
      error={error}
      onToggle={(next) => {
        void handleToggle(next)
      }}
      onSendTest={() => {
        void handleSendTest()
      }}
    />
  )
}

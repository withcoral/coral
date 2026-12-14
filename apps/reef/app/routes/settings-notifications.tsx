import { useCallback, useEffect, useEffectEvent, useState } from 'react'
import { useRouteLoaderData } from 'react-router'
import type { loader } from './app-shell'
import {
  disableNotifications,
  enabledFor,
  enableNotifications,
  publicKey,
  PushRefusal,
  unavailableReason,
} from '@/lib/web-push'
import { NotificationsPage } from '@/views/notifications/notifications-page'

export default function SettingsNotifications() {
  const { auth, currentUser } = useRouteLoaderData<typeof loader>('routes/app-shell')!
  const csrf = auth.mode === 'required' ? auth.csrfToken : undefined
  const [support, setSupport] = useState<string | Uint8Array<ArrayBuffer>>(
    'Checking notification support…',
  )
  const [browser, setBrowser] = useState({ enabled: false, blocked: false })
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string>()

  const checkKey = useEffectEvent(async () => {
    if (!currentUser || !csrf) return 'Notifications require a signed-in browser.'
    const reason = unavailableReason()
    if (reason) return reason
    try {
      return await publicKey(csrf)
    } catch (failure) {
      return failure instanceof PushRefusal
        ? failure.message
        : 'Cannot check notifications. Reload the page.'
    }
  })

  const refresh = useCallback(() => {
    if (!currentUser || unavailableReason()) return
    setBrowser({ enabled: enabledFor(currentUser), blocked: Notification.permission === 'denied' })
  }, [currentUser])

  useEffect(() => {
    let active = true
    void checkKey().then((result) => {
      if (!active) return
      if (typeof result !== 'string') refresh()
      setSupport(result)
    })
    window.addEventListener('storage', refresh)
    window.addEventListener('focus', refresh)
    return () => {
      active = false
      window.removeEventListener('storage', refresh)
      window.removeEventListener('focus', refresh)
    }
  }, [refresh])

  async function choose(next: boolean) {
    if (!currentUser || !csrf || typeof support === 'string' || busy) return
    setBusy(true)
    setError(undefined)
    try {
      if (next) await enableNotifications(currentUser, csrf, support)
      else await disableNotifications(csrf)
    } catch (failure) {
      setError(
        failure instanceof PushRefusal
          ? failure.message
          : 'Cannot change notifications. Try again.',
      )
    } finally {
      refresh()
      setBusy(false)
    }
  }

  return (
    <NotificationsPage
      enabled={browser.enabled}
      blocked={browser.blocked}
      busy={busy}
      unavailable={typeof support === 'string' ? support : undefined}
      error={error}
      onChoose={choose}
    />
  )
}

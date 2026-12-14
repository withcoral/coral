import { useEffect, useEffectEvent, useState } from 'react'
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
  const [unavailable, setUnavailable] = useState<string | undefined>(
    'Checking notification support…',
  )
  const [key, setKey] = useState<Uint8Array<ArrayBuffer>>()
  const [enabled, setEnabled] = useState(false)
  const [blocked, setBlocked] = useState(false)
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

  useEffect(() => {
    let active = true
    const refresh = () => {
      if (!currentUser || unavailableReason()) return
      setEnabled(enabledFor(currentUser))
      setBlocked(Notification.permission === 'denied')
    }
    void checkKey().then((result) => {
      if (!active) return
      if (typeof result === 'string') setUnavailable(result)
      else {
        refresh()
        setKey(result)
        setUnavailable(undefined)
      }
    })
    window.addEventListener('storage', refresh)
    window.addEventListener('focus', refresh)
    return () => {
      active = false
      window.removeEventListener('storage', refresh)
      window.removeEventListener('focus', refresh)
    }
  }, [currentUser])

  async function choose(next: boolean) {
    if (!currentUser || !csrf || !key || busy) return
    setBusy(true)
    setError(undefined)
    try {
      if (next) await enableNotifications(currentUser, csrf, key)
      else await disableNotifications(csrf)
      setEnabled(enabledFor(currentUser))
    } catch (failure) {
      setError(
        failure instanceof PushRefusal
          ? failure.message
          : 'Cannot change notifications. Try again.',
      )
    } finally {
      setBlocked(Notification.permission === 'denied')
      setBusy(false)
    }
  }

  return (
    <NotificationsPage
      enabled={enabled}
      blocked={blocked}
      busy={busy}
      unavailable={unavailable}
      error={error}
      onChoose={choose}
    />
  )
}

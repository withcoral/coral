import { useCallback, useEffect, useEffectEvent, useState } from 'react'
import { useRouteLoaderData } from 'react-router'
import type { loader } from './app-shell'
import {
  disableNotifications,
  enabledFor,
  enableNotifications,
  publicKey,
  PushRefusal,
  sendTestNotification,
  unavailableReason,
} from '@/lib/web-push'
import { NotificationsPage } from '@/views/notifications/notifications-page'

type Support = { unavailable: string } | { key: Uint8Array<ArrayBuffer> } | { keyError: string }

export default function SettingsNotifications() {
  const { auth, currentUser } = useRouteLoaderData<typeof loader>('routes/app-shell')!
  const csrf = auth.mode === 'required' ? auth.csrfToken : undefined
  const [support, setSupport] = useState<Support>({ unavailable: 'Checking notification support…' })
  const [browser, setBrowser] = useState({ enabled: false, blocked: false })
  const [status, setStatus] = useState<'change' | 'test' | 'accepted'>()
  const [error, setError] = useState<string>()

  const checkKey = useEffectEvent(async (): Promise<Support> => {
    if (!currentUser || !csrf) return { unavailable: 'Notifications require a signed-in browser.' }
    const reason = unavailableReason()
    if (reason) return { unavailable: reason }
    try {
      return { key: await publicKey(csrf) }
    } catch (failure) {
      return {
        keyError:
          failure instanceof PushRefusal
            ? failure.message
            : 'Cannot check notifications. Reload the page.',
      }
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
      if (!('unavailable' in result)) refresh()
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

  async function choose(action: 'enable' | 'disable' | 'test') {
    if (!currentUser || !csrf || status === 'change' || status === 'test') return
    setStatus(action === 'test' ? 'test' : 'change')
    setError(undefined)
    try {
      if (action === 'test') await sendTestNotification(currentUser, csrf)
      else if (action === 'disable') await disableNotifications(csrf)
      else if ('key' in support) await enableNotifications(currentUser, csrf, support.key)
      setStatus(action === 'test' ? 'accepted' : undefined)
    } catch (failure) {
      setStatus(undefined)
      setError(
        failure instanceof PushRefusal
          ? failure.message
          : action === 'test'
            ? 'Cannot confirm the test result.'
            : 'Cannot change notifications. Try again.',
      )
    } finally {
      refresh()
    }
  }

  return (
    <NotificationsPage
      enabled={browser.enabled}
      blocked={browser.blocked}
      status={status}
      onTest={() => choose('test')}
      unavailable={
        'unavailable' in support
          ? support.unavailable
          : 'keyError' in support && !browser.enabled
            ? support.keyError
            : undefined
      }
      error={error}
      onChoose={(on) => choose(on ? 'enable' : 'disable')}
    />
  )
}

import { useCallback, useEffect, useEffectEvent, useState } from 'react'
import { useRouteLoaderData } from 'react-router'
import type { loader } from './app-shell'
import {
  disableNotifications,
  enabledFor,
  enableNotifications,
  onBrowserChange,
  publicKey,
  PushRefusal,
  sendTestNotification,
  unavailability,
} from '@/lib/web-push'
import { NotificationsPage } from '@/views/preferences/notifications-page'
import { addToast } from '@/wax/components/toast'

type Support =
  | { unavailable: string; homeScreenGuide?: boolean }
  | { key: Uint8Array<ArrayBuffer> }
  | { keyError: string }

export default function SettingsNotifications() {
  const { auth, currentUser } = useRouteLoaderData<typeof loader>('routes/app-shell')!
  const csrf = auth.mode === 'required' ? auth.csrfToken : undefined
  const [support, setSupport] = useState<Support>({ unavailable: 'Checking notification support…' })
  const [browser, setBrowser] = useState({ enabled: false, blocked: false })
  const [status, setStatus] = useState<'change' | 'test'>()
  const [error, setError] = useState<string>()

  const checkKey = useEffectEvent(async (): Promise<Support> => {
    // With sign-in off, nobody can sign in. The desktop app has its own switch.
    if (auth.mode !== 'required')
      return {
        unavailable: 'Use Show notifications in the desktop app menu to get notifications.',
      }
    if (!currentUser || !csrf) return { unavailable: 'Notifications require a signed-in browser.' }
    const unavailable = unavailability()
    if (unavailable) return unavailable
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
    if (!currentUser || unavailability()) return
    setBrowser({ enabled: enabledFor(currentUser), blocked: Notification.permission === 'denied' })
  }, [currentUser])

  useEffect(() => {
    let active = true
    void checkKey().then((result) => {
      if (!active) return
      if (!('unavailable' in result)) refresh()
      setSupport(result)
    })
    const stop = onBrowserChange(refresh)
    return () => {
      active = false
      stop()
    }
  }, [refresh])

  const ready =
    currentUser && csrf && !('unavailable' in support) && status !== 'change' && status !== 'test'

  async function toggleNotifications(enabled: boolean) {
    if (!ready) return
    setStatus('change')
    setError(undefined)
    try {
      if (!enabled) await disableNotifications(csrf)
      else if ('key' in support) await enableNotifications(currentUser, csrf, support.key)
    } catch (failure) {
      setError(
        failure instanceof PushRefusal
          ? failure.message
          : 'Cannot change notifications. Try again.',
      )
    } finally {
      setStatus(undefined)
      refresh()
    }
  }

  async function sendTest() {
    if (!ready) return
    setStatus('test')
    setError(undefined)
    try {
      await sendTestNotification(currentUser, csrf)
      // A page cannot see that the system blocks the browser, so the toast says where to look.
      addToast('success', {
        title: 'Test notification sent.',
        description:
          'If you do not see it, allow notifications for your browser in your system settings.',
      })
    } catch (failure) {
      setError(failure instanceof PushRefusal ? failure.message : 'Cannot confirm the test result.')
    } finally {
      setStatus(undefined)
      refresh()
    }
  }

  return (
    <NotificationsPage
      enabled={browser.enabled}
      blocked={browser.blocked}
      status={status}
      onTest={sendTest}
      homeScreenGuide={'unavailable' in support && support.homeScreenGuide}
      unavailable={
        'unavailable' in support
          ? support.unavailable
          : 'keyError' in support && !browser.enabled
            ? support.keyError
            : undefined
      }
      error={error}
      onChoose={toggleNotifications}
    />
  )
}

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
import { PreferencesPage } from '@/views/preferences/preferences-page'
import { addToast } from '@/wax/components/toast'

type Support =
  | { unavailable: string; homeScreenGuide?: boolean }
  | { key: Uint8Array<ArrayBuffer> }
  | { keyError: string }

export default function SettingsPreferences() {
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
        unavailable: 'To get notifications, turn on Show notifications in the desktop app menu.',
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
            : "Couldn't check notification settings. Reload the page to try again.",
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
          : "Couldn't update notification settings. Try again.",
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
        title: 'Test notification sent',
        description: "If it doesn't appear, allow browser notifications in your system settings.",
      })
    } catch (failure) {
      setError(
        failure instanceof PushRefusal
          ? failure.message
          : "Couldn't confirm whether the test notification was sent. Try again.",
      )
    } finally {
      setStatus(undefined)
      refresh()
    }
  }

  return (
    <PreferencesPage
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

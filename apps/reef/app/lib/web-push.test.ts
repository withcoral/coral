// @vitest-environment happy-dom

import { act, renderHook } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import {
  BROWSER_NOTIFICATIONS_STORAGE_KEY,
  encodeBase64Url,
  prepareBrowserSubscription,
  prepareSubscriptionForTest,
  setBrowserNotificationsEnabled,
  syncWebPushOnSignedInLoad,
  unsubscribeBrowserPush,
  useBrowserNotificationState,
} from './web-push'
import {
  TEST_PUSH_AUTH,
  TEST_PUSH_ENDPOINT_1,
  TEST_PUSH_ENDPOINT_2,
  TEST_PUSH_P256DH,
  TEST_VAPID_KEY_A,
  TEST_VAPID_KEY_B,
  installFakePushBrowser,
} from './web-push.test-support'

beforeEach(() => {
  localStorage.clear()
})

afterEach(() => {
  localStorage.clear()
  vi.restoreAllMocks()
})

// Catches: signed-in page load failing to renew last-seen / re-record an existing subscription,
// or prompting when permission is already granted.
it('re-records the active subscription with Coral and renews last-seen with no prompt', async () => {
  const browser = installFakePushBrowser({
    permission: 'granted',
    existingVapidKey: TEST_VAPID_KEY_A,
  })
  setBrowserNotificationsEnabled(true)
  const save = vi.fn(async () => undefined)

  const outcome = await syncWebPushOnSignedInLoad({
    available: true,
    vapidPublicKey: TEST_VAPID_KEY_A,
    save,
  })
  expect(outcome).toBe('synced')
  expect(browser.requestPermission).not.toHaveBeenCalled()
  expect(browser.subscribe).not.toHaveBeenCalled()
  expect(save).toHaveBeenCalledExactlyOnceWith({
    endpoint: TEST_PUSH_ENDPOINT_1,
    p256dh: TEST_PUSH_P256DH,
    auth: TEST_PUSH_AUTH,
  })
})

// Catches: browser keeping a subscription signed for a replaced VAPID key after key rotation.
it('unsubscribes and subscribes again when Coral VAPID public key differs', async () => {
  const browser = installFakePushBrowser({
    permission: 'granted',
    existingVapidKey: TEST_VAPID_KEY_A,
  })
  setBrowserNotificationsEnabled(true)
  const save = vi.fn(async () => undefined)

  const outcome = await syncWebPushOnSignedInLoad({
    available: true,
    vapidPublicKey: TEST_VAPID_KEY_B,
    save,
  })
  expect(outcome).toBe('synced')
  expect(browser.requestPermission).not.toHaveBeenCalled()
  expect(browser.unsubscribe).toHaveBeenCalledTimes(1)
  expect(browser.subscribe).toHaveBeenCalledTimes(1)
  expect(encodeBase64Url(browser.subscribe.mock.calls[0][0].applicationServerKey)).toBe(
    TEST_VAPID_KEY_B,
  )
  expect(save).toHaveBeenCalledExactlyOnceWith({
    endpoint: TEST_PUSH_ENDPOINT_2,
    p256dh: TEST_PUSH_P256DH,
    auth: TEST_PUSH_AUTH,
  })
})

// Catches: calling pushManager.subscribe() before a newly registered Service Worker activates,
// which fails in real browsers with AbortError ("no active Service Worker").
it('waits for an installing Service Worker to activate before subscribing', async () => {
  const browser = installFakePushBrowser({
    permission: 'granted',
    startInstalling: true,
  })

  const pending = prepareBrowserSubscription(TEST_VAPID_KEY_A)
  await Promise.resolve()
  await Promise.resolve()
  expect(browser.subscribe).not.toHaveBeenCalled()

  browser.activateServiceWorker()
  const result = await pending
  expect(result).toEqual({
    ok: true,
    payload: {
      endpoint: TEST_PUSH_ENDPOINT_2,
      p256dh: TEST_PUSH_P256DH,
      auth: TEST_PUSH_AUTH,
    },
  })
  expect(browser.subscribe).toHaveBeenCalledTimes(1)
})

// Catches: hanging indefinitely when a newly registered Service Worker becomes redundant.
it('reports a browser error when an installing Service Worker becomes redundant', async () => {
  const browser = installFakePushBrowser({
    permission: 'granted',
    startInstalling: true,
  })

  const pending = prepareBrowserSubscription(TEST_VAPID_KEY_A)
  await Promise.resolve()
  await Promise.resolve()
  browser.failServiceWorker()

  const result = await pending
  expect(result).toEqual({
    ok: false,
    reason: 'browser-error',
    message: 'This browser could not create a push subscription.',
  })
  expect(browser.subscribe).not.toHaveBeenCalled()
})

// Catches: leaving /sw.js registered in the browser after pushManager.subscribe() fails
// (for example on browsers whose push service is unavailable or disabled).
it('unregisters the Service Worker when push subscription creation fails', async () => {
  const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {})
  const browser = installFakePushBrowser({
    permission: 'granted',
    subscribeError: new DOMException('Registration failed - push service error', 'AbortError'),
  })

  const result = await prepareBrowserSubscription(TEST_VAPID_KEY_A)
  expect(result).toEqual({
    ok: false,
    reason: 'browser-error',
    message: 'This browser could not create a push subscription.',
  })
  expect(browser.unregister).toHaveBeenCalledTimes(1)
  expect(errorSpy).toHaveBeenCalledTimes(1)
})

// Catches: page-load sync prompting or subscribing when the switch is off or permission is not granted.
it.each<[string, boolean, NotificationPermission]>([
  ['switch is off', false, 'granted'],
  ['permission is default', true, 'default'],
  ['permission is denied', true, 'denied'],
])('skips sync and never prompts when %s', async (_label, switchOn, permission) => {
  const browser = installFakePushBrowser({ permission })
  setBrowserNotificationsEnabled(switchOn)
  const save = vi.fn(async () => undefined)

  const outcome = await syncWebPushOnSignedInLoad({
    available: true,
    vapidPublicKey: TEST_VAPID_KEY_A,
    save,
  })
  expect(outcome).toBe('skipped')
  expect(browser.requestPermission).not.toHaveBeenCalled()
  expect(browser.subscribe).not.toHaveBeenCalled()
  expect(save).not.toHaveBeenCalled()
})

// Catches: unmounting one useBrowserNotificationState consumer removing the shared storage listener for others.
it('keeps cross-tab storage updates active while another hook consumer remains mounted', () => {
  installFakePushBrowser({ permission: 'granted' })
  const first = renderHook(() => useBrowserNotificationState())
  const second = renderHook(() => useBrowserNotificationState())

  first.unmount()
  expect(second.result.current.enabled).toBe(false)

  act(() => {
    window.localStorage.setItem(BROWSER_NOTIFICATIONS_STORAGE_KEY, 'on')
    window.dispatchEvent(
      new StorageEvent('storage', { key: BROWSER_NOTIFICATIONS_STORAGE_KEY, newValue: 'on' }),
    )
  })
  expect(second.result.current.enabled).toBe(true)
  second.unmount()
})

// Catches: unsubscribe() rejection skipping Service Worker unregistration when turning notifications off.
it('still unregisters the Service Worker if PushSubscription.unsubscribe rejects', async () => {
  const browser = installFakePushBrowser({
    permission: 'granted',
    existingVapidKey: TEST_VAPID_KEY_A,
  })
  browser.unsubscribe.mockRejectedValueOnce(new Error('browser push error'))

  await unsubscribeBrowserPush()
  expect(browser.unregister).toHaveBeenCalledTimes(1)
})

// Catches: leaving /sw.js registered when test preparation or page-load sync fails during push subscription.
it('unregisters the Service Worker when test prep or page-load sync fails to subscribe', async () => {
  const subscribeError = new DOMException('push service unavailable', 'AbortError')

  const testBrowser = installFakePushBrowser({
    permission: 'granted',
    existingVapidKey: TEST_VAPID_KEY_A,
    subscribeError,
  })
  const testResult = await prepareSubscriptionForTest(TEST_VAPID_KEY_B)
  expect(testResult.ok).toBe(false)
  expect(testBrowser.unregister).toHaveBeenCalledTimes(1)

  const syncBrowser = installFakePushBrowser({
    permission: 'granted',
    startInstalling: false,
    subscribeError,
  })
  setBrowserNotificationsEnabled(true)
  const syncOutcome = await syncWebPushOnSignedInLoad({
    available: true,
    vapidPublicKey: TEST_VAPID_KEY_A,
    save: vi.fn(),
  })
  expect(syncOutcome).toBe('failed')
  expect(syncBrowser.unregister).toHaveBeenCalledTimes(1)
})

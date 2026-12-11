// @vitest-environment happy-dom

import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import {
  BROWSER_NOTIFICATIONS_STORAGE_KEY,
  WEB_PUSH_RESOURCE_PATH,
  encodeBase64Url,
  notifyBrowserNotificationStateChanged,
} from '@/lib/web-push'
import { TEST_VAPID_KEY_A, installFakePushBrowser } from '@/lib/web-push.test-support'
import { renderRoute } from '@/test-support/route'
import { clientAction as notificationsClientAction } from './notifications-web-push'
import SettingsNotificationsRoute from './settings-notifications'

function renderPage(available = true, saveOk = true) {
  const submittedIntents: string[] = []
  const props = {
    loaderData: {
      webPush: available
        ? { available: true, vapidPublicKey: TEST_VAPID_KEY_A }
        : { available: false, vapidPublicKey: null },
      form: { csrf: 'csrf-token', requestId: 'req-1' },
    },
  } as unknown as Parameters<typeof SettingsNotificationsRoute>[0]
  renderRoute(<SettingsNotificationsRoute {...props} />, {
    entry: '/settings/notifications',
    routes: [
      {
        path: WEB_PUSH_RESOURCE_PATH,
        action: async ({ request }) => {
          const form = await request.clone().formData()
          const intent = String(form.get('intent') ?? '')
          submittedIntents.push(intent)
          return notificationsClientAction({
            request,
            serverAction: async () =>
              intent === 'save' && !saveOk
                ? { ok: false, error: 'Coral does not allow this browser push service host.' }
                : { ok: true, intent },
          } as unknown as Parameters<typeof notificationsClientAction>[0])
        },
      },
    ],
  })
  return { submittedIntents }
}

beforeEach(() => {
  localStorage.clear()
  notifyBrowserNotificationStateChanged()
})

afterEach(() => {
  localStorage.clear()
  notifyBrowserNotificationStateChanged()
  vi.restoreAllMocks()
})

// Catches: browser permission prompt opening on page load instead of on switch toggle,
// or Send a test staying disabled after turning notifications on.
it('prompts only after turning the switch on, subscribes, enables Send a test, and turns off cleanly', async () => {
  const browser = installFakePushBrowser({ permission: 'default', requestResult: 'granted' })
  const { submittedIntents } = renderPage(true)

  const toggle = screen.getByRole('switch', { name: 'Notifications in this browser' })
  const testButton = screen.getByRole('button', { name: 'Send a test' })
  expect(toggle).not.toBeChecked()
  expect(testButton).toBeDisabled()
  expect(browser.requestPermission).not.toHaveBeenCalled()

  await userEvent.click(toggle)
  await waitFor(() => expect(toggle).toBeChecked())
  expect(browser.requestPermission).toHaveBeenCalledTimes(1)
  expect(browser.subscribe).toHaveBeenCalledTimes(1)
  expect(encodeBase64Url(browser.subscribe.mock.calls[0][0].applicationServerKey)).toBe(
    TEST_VAPID_KEY_A,
  )
  expect(localStorage.getItem(BROWSER_NOTIFICATIONS_STORAGE_KEY)).toBe('on')
  expect(testButton).toBeEnabled()

  await userEvent.click(testButton)
  expect(await screen.findByText('Test notification sent.')).toBeInTheDocument()

  await userEvent.click(toggle)
  await waitFor(() => expect(toggle).not.toBeChecked())
  expect(browser.unsubscribe).toHaveBeenCalledTimes(1)
  expect(browser.unregister).toHaveBeenCalledTimes(1)
  expect(localStorage.getItem(BROWSER_NOTIFICATIONS_STORAGE_KEY)).toBeNull()
  expect(submittedIntents).toEqual(['save', 'test', 'remove'])
})

// Catches: leaving PushSubscription and Service Worker registered when Coral refuses to save.
it('cleans up browser subscription and Service Worker when Coral refuses save', async () => {
  const browser = installFakePushBrowser({ permission: 'granted' })
  renderPage(true, false)

  const toggle = screen.getByRole('switch', { name: 'Notifications in this browser' })
  await userEvent.click(toggle)
  expect(
    await screen.findByText('Coral does not allow this browser push service host.'),
  ).toBeInTheDocument()
  expect(toggle).not.toBeChecked()
  expect(browser.unsubscribe).toHaveBeenCalledTimes(1)
  expect(browser.unregister).toHaveBeenCalledTimes(1)
  expect(localStorage.getItem(BROWSER_NOTIFICATIONS_STORAGE_KEY)).toBeNull()
})

// Catches: prompting again when the browser already granted notification permission.
it('turns on with no permission prompt when the browser already allows notifications', async () => {
  const browser = installFakePushBrowser({ permission: 'granted' })
  renderPage(true)

  const toggle = screen.getByRole('switch', { name: 'Notifications in this browser' })
  await userEvent.click(toggle)
  await waitFor(() => expect(toggle).toBeChecked())
  expect(browser.requestPermission).not.toHaveBeenCalled()
  expect(browser.subscribe).toHaveBeenCalledTimes(1)
  expect(screen.getByRole('button', { name: 'Send a test' })).toBeEnabled()
})

// Catches: switch turning on or saving a subscription after the user refuses permission.
it('keeps the switch off and shows the blocked warning when permission is refused', async () => {
  const browser = installFakePushBrowser({ permission: 'default', requestResult: 'denied' })
  const { submittedIntents } = renderPage(true)

  const toggle = screen.getByRole('switch', { name: 'Notifications in this browser' })
  await userEvent.click(toggle)
  await waitFor(() => expect(toggle).toHaveAttribute('aria-disabled', 'true'))
  expect(toggle).not.toBeChecked()
  expect(screen.getByText('This browser blocks notifications.')).toBeInTheDocument()
  expect(
    screen.getByText('Allow notifications in your browser settings to send a test.'),
  ).toBeInTheDocument()
  expect(screen.getByRole('button', { name: 'Send a test' })).toBeDisabled()
  expect(browser.subscribe).not.toHaveBeenCalled()
  expect(submittedIntents).toEqual([])
  expect(localStorage.getItem(BROWSER_NOTIFICATIONS_STORAGE_KEY)).toBeNull()
})

// Catches: Reef failing or rendering broken controls against an older Coral or web_push = false.
it('shows notifications as unavailable when Coral does not offer Web Push', () => {
  installFakePushBrowser({ permission: 'granted' })
  renderPage(false)

  expect(
    screen.getByText('Browser notifications are not available in this deployment.'),
  ).toBeInTheDocument()
  expect(screen.queryByRole('switch')).toBeNull()
  expect(screen.queryByRole('button', { name: 'Send a test' })).toBeNull()
})

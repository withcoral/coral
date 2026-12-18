// @vitest-environment happy-dom

import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { createRoutesStub } from 'react-router'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import SettingsNotifications from './settings-notifications'
import { enabledFor, enableNotifications } from '@/lib/web-push'
import { key, stubPushBrowser, subscription } from '@/lib/web-push.test-support'
import { ToastContainer } from '@/wax/components/toast'

const currentUser = 'users/sam'
const Stub = createRoutesStub([
  {
    id: 'routes/app-shell',
    path: '/',
    HydrateFallback: () => null,
    loader: () => ({ currentUser, auth: { mode: 'required', csrfToken: 'csrf' } }),
    Component: SettingsNotifications,
  },
])

beforeEach(stubPushBrowser)
afterEach(() => {
  vi.unstubAllGlobals()
  localStorage.clear()
})

it('names the desktop switch, and asks for no key, where sign-in is off', async () => {
  const resource = vi.fn()
  vi.stubGlobal('fetch', resource)
  const SignInOff = createRoutesStub([
    {
      id: 'routes/app-shell',
      path: '/',
      HydrateFallback: () => null,
      loader: () => ({ currentUser: null, auth: { mode: 'disabled' } }),
      Component: SettingsNotifications,
    },
  ])
  render(<SignInOff />)
  expect(
    await screen.findByText('Use Show notifications in the desktop app menu to get notifications.'),
  ).toBeVisible()
  expect(screen.queryByRole('switch')).toBeNull()
  expect(resource).not.toHaveBeenCalled()
})

it('lets a user turn notifications off after the public key request fails', async () => {
  const user = userEvent.setup()
  const failure = 'Browser notifications are unavailable.'
  const resource = vi.fn(async (_path: string, { body }: RequestInit) =>
    (body as URLSearchParams).get('intent') === 'key'
      ? Response.json({ error: failure }, { status: 503 })
      : new Response(null, { status: 204 }),
  )
  vi.stubGlobal('fetch', resource)
  await enableNotifications(currentUser, 'csrf', key)
  render(<Stub />)
  const toggle = await screen.findByRole('switch', { name: 'Notifications in this browser' })
  expect(toggle).toBeChecked()
  await user.click(toggle)
  expect(await screen.findByText(failure)).toBeVisible()
  expect(screen.queryByRole('switch')).toBeNull()
  expect(enabledFor(currentUser)).toBe(false)
  expect(resource).toHaveBeenLastCalledWith(
    '/notifications/web-push',
    expect.objectContaining({
      body: new URLSearchParams({
        csrf: 'csrf',
        intent: 'remove',
        endpoint: subscription.endpoint,
      }),
    }),
  )
  expect(subscription.unsubscribe).toHaveBeenCalledOnce()
})

it('shows a refused opt-in, keeps the switch off and lets the user try again', async () => {
  const user = userEvent.setup()
  const refusal = 'Your organization does not allow this push service.'
  vi.stubGlobal(
    'fetch',
    vi
      .fn()
      .mockResolvedValueOnce(Response.json({ publicKey: 'BAEC' }))
      .mockResolvedValueOnce(Response.json({ error: refusal }, { status: 400 }))
      .mockResolvedValueOnce(new Response(null, { status: 204 })),
  )
  render(<Stub />)
  const toggle = await screen.findByRole('switch', { name: 'Notifications in this browser' })
  await user.click(toggle)
  expect(await screen.findByRole('alert')).toHaveTextContent(refusal)
  expect(toggle).not.toBeChecked()
  await user.click(toggle)
  await waitFor(() => expect(toggle).toBeChecked())
  expect(screen.queryByText(refusal)).not.toBeInTheDocument()
})

// Catches: an accepted test that moves the page, or one that does not say where to look
// when the system blocks the browser, which the page cannot see.
it('confirms an accepted test in a toast and adds nothing to the page', async () => {
  const user = userEvent.setup()
  vi.stubGlobal(
    'fetch',
    vi.fn(async (_path: string, { body }: RequestInit) =>
      (body as URLSearchParams).get('intent') === 'key'
        ? Response.json({ publicKey: 'BAEC' })
        : new Response(null, { status: 204 }),
    ),
  )
  await enableNotifications(currentUser, 'csrf', key)
  const { container } = render(<Stub />)
  render(<ToastContainer />)
  const send = await screen.findByRole('button', { name: 'Send a test' })
  const page = container.textContent
  await user.click(send)
  expect(await screen.findByText('Test notification sent.')).toBeVisible()
  expect(
    screen.getByText(
      'If you do not see it, allow notifications for your browser in your system settings.',
    ),
  ).toBeVisible()
  // The toast renders outside the page, so the page reads as it did before the test.
  await waitFor(() => expect(send).not.toHaveAttribute('aria-busy', 'true'))
  expect(container.textContent).toBe(page)
})

// @vitest-environment happy-dom

import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { createRoutesStub } from 'react-router'
import { afterEach, expect, it, vi } from 'vitest'
import SettingsNotifications from './settings-notifications'
import { stubPushBrowser } from '@/lib/web-push.test-support'

afterEach(() => {
  vi.unstubAllGlobals()
  localStorage.clear()
})

it('shows a refused opt-in, keeps the switch off and lets the user try again', async () => {
  const user = userEvent.setup()
  stubPushBrowser()
  const refusal = 'Your organization does not allow this push service.'
  vi.stubGlobal(
    'fetch',
    vi
      .fn()
      .mockResolvedValueOnce(Response.json({ publicKey: 'BAEC' }))
      .mockResolvedValueOnce(Response.json({ error: refusal }, { status: 400 }))
      .mockResolvedValueOnce(new Response(null, { status: 204 })),
  )
  const Stub = createRoutesStub([
    {
      id: 'routes/app-shell',
      path: '/',
      HydrateFallback: () => null,
      loader: () => ({ currentUser: 'users/sam', auth: { mode: 'required', csrfToken: 'csrf' } }),
      Component: SettingsNotifications,
    },
  ])
  render(<Stub />)
  const toggle = await screen.findByRole('switch', { name: 'Notifications in this browser' })
  await user.click(toggle)
  expect(await screen.findByRole('alert')).toHaveTextContent(refusal)
  expect(toggle).not.toBeChecked()
  await user.click(toggle)
  await waitFor(() => expect(toggle).toBeChecked())
  expect(screen.queryByText(refusal)).not.toBeInTheDocument()
})

// @vitest-environment happy-dom

import { act, cleanup, render, screen, waitFor } from '@testing-library/react'
import { createMemoryRouter, RouterProvider } from 'react-router'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import AppShell from './app-shell'
import {
  disableNotifications,
  enabledFor,
  enableNotifications,
  publicKey,
  PushRefusal,
  signOutNotifications,
} from '@/lib/web-push'
import { stubPushBrowser } from '@/lib/web-push.test-support'

// The shell's live counts need a server; these tests are about its offer.
vi.mock('@/lib/activity-stream', () => ({ subscribeActivityStream: () => ({ close() {} }) }))

const user = 'users/sam'
/** Opens a signed-in page as `currentUser`, and returns the function that leaves it. */
function open(currentUser = user) {
  const loaderData = {
    actionCounts: null,
    auth: { mode: 'required', csrfToken: 'csrf' },
    currentUser,
    workspaces: [],
    form: { csrf: 'csrf', requestId: 'request' },
  }
  const props = { loaderData } as unknown as Parameters<typeof AppShell>[0]
  const router = createMemoryRouter([
    { id: 'routes/app-shell', path: '/', Component: () => <AppShell {...props} /> },
  ])
  const view = render(<RouterProvider router={router} />)
  return () => {
    view.unmount()
    router.dispose()
  }
}
let keyAnswer: () => Response
const intents: string[] = []
const permission = (state: NotificationPermission) => {
  const browser = {
    permission: state,
    requestPermission: vi.fn(async () => (browser.permission = 'granted')),
  }
  vi.stubGlobal('Notification', browser)
  return browser.requestPermission
}
const turnOn = () => screen.findByRole('button', { name: 'Turn on' })
const gone = () =>
  waitFor(() => expect(screen.queryByRole('button', { name: 'Turn on' })).toBeNull())

beforeEach(() => {
  stubPushBrowser()
  intents.length = 0
  keyAnswer = () => Response.json({ publicKey: 'BAEC' })
  vi.stubGlobal(
    'fetch',
    vi.fn(async (_path: string, { body }: RequestInit) => {
      const intent = (body as URLSearchParams).get('intent')!
      intents.push(intent)
      return intent === 'key' ? keyAnswer() : new Response(null, { status: 204 })
    }),
  )
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  localStorage.clear()
})

it('remembers "Not now" across sign-ins without opening the permission prompt', async () => {
  const prompt = permission('default')
  const leave = open()
  await turnOn()
  await userEvent.click(screen.getByRole('button', { name: 'Not now' }))
  await gone()
  expect(prompt).not.toHaveBeenCalled()
  expect(enabledFor(user)).toBe(false)
  expect(intents).toEqual(['key'])

  leave()
  await signOutNotifications('csrf')
  open('users/mira')
  await gone()
})

it('"Turn on" opts this browser in and never offers again, even with the switch off', async () => {
  const prompt = permission('default')
  open()
  await userEvent.click(await turnOn())
  await waitFor(() => expect(enabledFor(user)).toBe(true))
  expect(prompt).toHaveBeenCalledOnce()
  expect(intents).toContain('register')
  await gone()
  await disableNotifications('csrf')
  await gone()
})

it('"Turn on" counts as an answer when the person dismisses the browser prompt', async () => {
  const prompt = permission('default')
  prompt.mockImplementation(async () => 'default')
  open()
  await userEvent.click(await turnOn())
  await gone()
  expect(enabledFor(user)).toBe(false)
  expect(intents).not.toContain('register')
})

it('"Not now" hides the bar even when the browser cannot store the answer', async () => {
  permission('default')
  open()
  await turnOn()
  vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
    throw new DOMException('full', 'QuotaExceededError')
  })
  await userEvent.click(screen.getByRole('button', { name: 'Not now' }))
  await gone()
})

it('offers nothing when the deployment turns Web Push off', async () => {
  permission('default')
  keyAnswer = () => Response.json({ error: 'unavailable' }, { status: 503 })
  open()
  await waitFor(() => expect(intents).toEqual(['key']))
  // Only the refused key request could still show the bar. The bar waits for
  // this same request, and it hears the refusal first.
  await act(() => expect(publicKey('csrf')).rejects.toBeInstanceOf(PushRefusal))
  expect(screen.queryByRole('button', { name: 'Turn on' })).toBeNull()
})

it('hides in this tab when the switch turns on elsewhere on the page', async () => {
  permission('granted')
  open()
  await turnOn()
  await enableNotifications(user, 'csrf', new Uint8Array([4, 1, 2]))
  await gone()
})

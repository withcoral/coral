// @vitest-environment happy-dom

import { render, screen, waitFor, within } from '@testing-library/react'
import { createMemoryRouter, Outlet, RouterProvider } from 'react-router'
import { afterEach, expect, onTestFinished, test, vi } from 'vitest'
import {
  WEB_PUSH_RESOURCE_PATH,
  encodeBase64Url,
  notifyBrowserNotificationStateChanged,
  setBrowserNotificationsEnabled,
} from '@/lib/web-push'
import {
  TEST_PUSH_AUTH,
  TEST_PUSH_ENDPOINT_2,
  TEST_PUSH_P256DH,
  TEST_VAPID_KEY_A,
  TEST_VAPID_KEY_B,
  installFakePushBrowser,
} from '@/lib/web-push.test-support'
import { PageLayout } from '@/wax/components/page-layout'
import AppShell from './app-shell'

// The shell's live counts need a server; these tests are about its navigation.
vi.mock('@/lib/activity-stream', () => ({ subscribeActivityStream: () => ({ close() {} }) }))

const ops = {
  path: '/workspaces/ops',
  displayName: 'Operations',
  effectiveRole: 'owner',
  mcpEndpoint: 'https://coral.example.com/mcp/ops',
  etag: 'etag',
  state: 'active',
}
const shell = {
  actionCounts: null,
  organizationOwner: true,
  consoleUrl: null,
  newerRelease: undefined,
  auth: { mode: 'disabled' as const },
  webPush: { available: false, vapidPublicKey: null },
  userName: undefined,
  userEmail: undefined,
  workspaces: [ops],
  form: { csrf: 'test-csrf', requestId: 'test-request' },
}

function Page() {
  return <PageLayout breadcrumbs={[{ id: 'current', type: 'text', text: 'Page' }]}>page</PageLayout>
}
const inWorkspace = { loader: () => ({ workspace: ops }), Component: Page }

/** The shell around the app's two kinds of page, as `routes.ts` nests them. */
function open(
  entry: string,
  options?: {
    loaderData?: typeof shell | Record<string, unknown>
    onWebPushPost?: (fields: Record<string, string>) => void
  },
) {
  const shellProps = {
    loaderData: options?.loaderData ?? shell,
  } as unknown as Parameters<typeof AppShell>[0]
  const router = createMemoryRouter(
    [
      {
        id: 'routes/app-shell',
        Component: () => <AppShell {...shellProps} />,
        children: [
          { path: 'workspaces/:workspace/tools', ...inWorkspace },
          {
            // The settings layout marks its pages, whatever their path.
            handle: { area: 'settings' },
            Component: Outlet,
            children: [
              { path: 'organization/workspaces', Component: Page },
              { path: 'usage-data', Component: Page },
            ],
          },
          {
            path: WEB_PUSH_RESOURCE_PATH.slice(1),
            action: async ({ request }) => {
              const form = await request.formData()
              const fields: Record<string, string> = {}
              for (const [key, value] of form.entries()) fields[key] = String(value)
              options?.onWebPushPost?.(fields)
              return { ok: true, intent: fields.intent }
            },
          },
        ],
      },
    ],
    { initialEntries: [entry] },
  )
  onTestFinished(() => router.dispose())
  render(<RouterProvider router={router} />)
}

afterEach(() => {
  localStorage.clear()
  notifyBrowserNotificationStateChanged()
})

const sidebar = () => within(screen.getByRole('navigation', { name: 'Coral' }))
// Catches: a page of the organization's settings showing the workspace's
// switcher and pages, or a work page showing the settings nav. The route's place
// under the settings layout decides, not its path.
test.each([
  ['/workspaces/ops/tools', false],
  ['/organization/workspaces', true],
  ['/usage-data', true],
])('at %s the sidebar shows the settings nav: %s', async (entry, settings) => {
  open(entry)
  await screen.findByText('page')
  expect(sidebar().queryByRole('link', { name: 'Back to workspace' }) !== null).toBe(settings)
  expect(sidebar().queryByRole('button', { name: /^Workspace/ }) === null).toBe(settings)
})

// Catches: signed-in AppShell load failing to silently rotate a stale VAPID subscription
// and submit it to Coral with the CSRF token and zero permission prompt.
test('re-subscribes and saves on signed-in load when Coral VAPID key changed', async () => {
  const browser = installFakePushBrowser({
    permission: 'granted',
    existingVapidKey: TEST_VAPID_KEY_A,
  })
  setBrowserNotificationsEnabled(true)

  const posted: Record<string, string>[] = []
  open('/workspaces/ops/tools', {
    loaderData: {
      ...shell,
      auth: { mode: 'required' as const, csrfToken: 'signed-in-csrf' },
      webPush: { available: true, vapidPublicKey: TEST_VAPID_KEY_B },
    },
    onWebPushPost: (fields) => posted.push(fields),
  })

  await waitFor(() => expect(posted).toHaveLength(1))
  expect(browser.requestPermission).not.toHaveBeenCalled()
  expect(browser.unsubscribe).toHaveBeenCalledTimes(1)
  expect(browser.subscribe).toHaveBeenCalledTimes(1)
  expect(encodeBase64Url(browser.subscribe.mock.calls[0][0].applicationServerKey)).toBe(
    TEST_VAPID_KEY_B,
  )
  expect(posted[0]).toEqual({
    csrf: 'signed-in-csrf',
    intent: 'save',
    endpoint: TEST_PUSH_ENDPOINT_2,
    p256dh: TEST_PUSH_P256DH,
    auth: TEST_PUSH_AUTH,
  })
})

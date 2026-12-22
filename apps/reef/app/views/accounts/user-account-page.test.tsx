/** @vitest-environment happy-dom */
import { expect, it } from 'vitest'
import { screen } from '@testing-library/react'
import { markupRoute, renderRoute } from '@/test-support/route'
import { workspaceView } from '@/views/providers/fixtures'
import { UserAccountPage } from './user-account-page'
import type { UserAccountView } from './types'

const view: UserAccountView = {
  workspace: { ...workspaceView, effectiveRole: 'member' },
  providerName: 'Linear',
  path: '/workspaces/w/accounts/p?returnTo=%2Fworkspaces%2Fw%2Fruns%2Fr',
  returnTo: '/workspaces/w/runs/r',
  accountsPath: '/workspaces/w/accounts',
  state: 'not_connected',
  scopes: ['read'],
  canConnect: true,
  canDisconnect: false,
  oauth: true,
  credentialFields: [{ name: 'token', label: 'Token', description: '', sensitive: true }],
  form: { csrf: 'test', requestId: 'test-request' },
}
const connected: Partial<UserAccountView> = {
  state: 'connected',
  canDisconnect: true,
  account: {
    id: 'account',
    canManage: true,
    state: 'ready',
    grantedScope: 'read write',
    connectedAt: '2026-09-24T12:00:00.000Z',
    configuredByUser: 'u',
  },
}
function render(changes: Partial<UserAccountView>) {
  return markupRoute(<UserAccountPage view={{ ...view, ...changes }} />)
}

it('signs in to the provider with one button and keeps the run to return to', () => {
  const html = render({})
  expect(html).toContain('To connect, sign in to Linear.')
  expect(html).toContain('>Connect<')
  expect(html).toContain('name="intent" value="connect"')
  expect(html).not.toContain('name="credential.token"')
  expect(render({ oauth: false })).toContain('name="intent" value="secret"')
  expect(html).toContain('href="/workspaces/w/runs/r"')
  expect(html).toContain('This connection requests 1 permission.')
  expect(html).toContain('>read<')
})

it('manages a connected account here: the reported grant, reconnect, and disconnect', () => {
  // The grant leaves out "admin", but services name scopes in their own ways.
  renderRoute(
    <UserAccountPage view={{ ...view, ...connected, scopes: ['read', 'admin'], returnTo: null }} />,
  )
  expect(screen.getByText('This connection requests 2 permissions.')).toBeInTheDocument()
  expect(screen.getByText('Granted permissions')).toBeInTheDocument()
  expect(screen.getByText('read write')).toBeInTheDocument()
  expect(screen.queryByText('Not granted')).toBeNull()
  expect(screen.queryByText(/Configured by Coral user/)).toBeNull()
  expect(screen.getByRole('button', { name: 'Reconnect' })).toBeInTheDocument()
  expect(screen.getByRole('button', { name: 'Disconnect' })).toBeInTheDocument()
  expect(screen.queryByText('Account connected.')).toBeNull()
})

it('does not offer the Accounts page twice as a run to return to', () => {
  const html = render({ state: 'needs_reconnect', returnTo: view.accountsPath })
  expect(html).toContain('>Reconnect<')
  expect(html).not.toContain('Back to run')
})

it('removes credentials that need reconnecting and replays a repeated connect', () => {
  const html = render({
    ...connected,
    state: 'needs_reconnect',
    account: { ...connected.account!, state: 'reconnect' },
  })
  expect(html).toContain('This account needs to be reconnected. To reconnect, sign in to Linear.')
  expect(html).toContain('>Reconnect<')
  expect(html).toContain('>Disconnect<')
  expect(html).toContain('name="requestId" value="test-request"')
})

it.each([
  ['OAuth explains an empty request', true, true],
  ['a secret keeps quiet', false, false],
])('with no requested permissions, %s', (_, oauth, shown) => {
  const html = render({
    ...connected,
    oauth,
    scopes: [],
    account: { ...connected.account!, grantedScope: '' },
  })
  expect(
    html.includes(
      'No specific permissions are requested. Linear controls what this account can access.',
    ),
  ).toBe(shown)
})

// Catches: a provider's settings sending you here with a button that says it
// returns to a run.
it.each([
  ['a run', '/workspaces/w/runs/r', 'Back to run'],
  ['provider settings', '/workspaces/w/providers/p/settings', 'Back to settings'],
])('names the way back to %s', (_, returnTo, label) => {
  const html = render({ returnTo })
  expect(html).toContain(`>${label}<`)
  expect(html).toContain(`href="${returnTo}"`)
})

// Catches: a secret reconnect leaving this page for a separate connection page.
it.each([
  ['a secret in a dialog', false, 'dialog'],
  ['OAuth in one click', true, null],
])('reconnects %s', (_, oauth, popup) => {
  renderRoute(<UserAccountPage view={{ ...view, ...connected, oauth }} />)
  const reconnect = screen.getByRole('button', { name: 'Reconnect' })
  expect(reconnect.getAttribute('aria-haspopup')).toBe(popup)
  expect(reconnect.closest('form') !== null).toBe(oauth)
})

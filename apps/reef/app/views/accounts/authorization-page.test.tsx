/** @vitest-environment happy-dom */

import { screen } from '@testing-library/react'
import { expect, it } from 'vitest'
import { renderRoute } from '@/test-support/route'
import { AuthorizationPage } from './authorization-page'
import type { AuthorizationView } from './types'

const view: AuthorizationView = {
  secretStores: [],
  savedReferences: {},
  providerName: 'GitHub',
  scope: 'user',
  path: '/workspaces/w/account-authorizations/original?returnTo=%2Fworkspaces%2Fw%2Factivity%3Frequest%3Doriginal',
  returnTo: '/workspaces/w/activity?request=original',
  parents: [],
  state: 'pending',
  oauth: false,
  grantedScope: '',
  credentialFields: [{ name: 'token', label: 'Token', description: '', sensitive: true }],
  form: { csrf: 'test', requestId: 'test-request' },
}

it.each([false, true])(
  'offers only the main action and Cancel while the connection is open (OAuth: %s)',
  (oauth) => {
    // Catches: a way back that leaves the connection open behind you.
    renderRoute(<AuthorizationPage view={{ ...view, oauth }} />)
    if (!oauth) expect(screen.getByText('Enter the credentials from GitHub.')).toBeInTheDocument()
    const submit = screen.getByRole<HTMLButtonElement>('button', {
      name: oauth ? 'Continue to sign in' : 'Connect account',
    })
    const cancel = screen.getByRole<HTMLButtonElement>('button', { name: 'Cancel' })
    expect(submit.form).toHaveAttribute('action', view.path)
    expect(cancel.form).toHaveAttribute('action', view.path)
    expect(new FormData(cancel.form!).get('intent')).toBe('cancel')
    expect(screen.queryByRole('link', { name: 'Check connection' })).toBeNull()
    expect(screen.queryByRole('link', { name: 'Return to run' })).toBeNull()
  },
)

it.each(['succeeded', 'failed', 'expired', 'canceled'] as const)(
  'offers the original Run after authorization is %s, not a new request',
  (state) => {
    renderRoute(<AuthorizationPage view={{ ...view, state }} />)
    expect(screen.getByRole('link', { name: 'Return to run' })).toHaveAttribute(
      'href',
      view.returnTo,
    )
    expect(screen.queryByRole('link', { name: 'Try again' })).toBeNull()
    expect(screen.queryByText(/start another connection/)).toBeNull()
    expect(screen.queryByRole('button')).toBeNull()
    if (state === 'succeeded') {
      expect(screen.getByText('Account connected.')).toBeInTheDocument()
      expect(screen.getByText(/Your run may still need approval/)).toBeInTheDocument()
    }
  },
)

it('keeps direct account settings entry usable without inventing a Run', () => {
  const returnTo = '/workspaces/w/activity'
  renderRoute(<AuthorizationPage view={{ ...view, state: 'succeeded', returnTo }} />)
  expect(screen.getByRole('link', { name: 'Back to activity' })).toHaveAttribute('href', returnTo)
  expect(screen.queryByRole('link', { name: 'Return to run' })).toBeNull()
  expect(screen.queryByText(/Your run may still need approval/)).toBeNull()
})

// Catches: a connection started outside a run offering "Return to run".
it.each([
  ['settings', '/workspaces/w/providers/p/settings', 'Return to settings'],
  ['Accounts', '/workspaces/w/accounts', 'Return to accounts'],
  ['your account page', '/workspaces/w/accounts/p', 'Return to account'],
])('names %s, not a run, as the way back', (_, returnTo, label) => {
  renderRoute(<AuthorizationPage view={{ ...view, state: 'expired', returnTo }} />)
  expect(screen.getByRole('link', { name: label }).getAttribute('href')).toBe(returnTo)
  expect(screen.queryByText(/your run/)).toBeNull()
})

it.each(['failed', 'expired', 'canceled'] as const)(
  'offers another attempt from your account page after a %s sign-in',
  (state) => {
    const retryPath = '/workspaces/w/accounts/p'
    renderRoute(<AuthorizationPage view={{ ...view, state, retryPath }} />)
    expect(screen.getByRole('link', { name: 'Try again' })).toHaveAttribute('href', retryPath)
  },
)

it.each([
  ['a device sign-in', 'ABCD-EFGH', 'Open sign-in page', '_blank'],
  ['a redirect sign-in', undefined, 'Continue to sign in', null],
] as const)('keeps this page open during %s', (_name, userCode, action, target) => {
  // Only a device sign-in never returns here, so only it opens in a new tab.
  renderRoute(<AuthorizationPage view={{ ...view, oauth: true, userCode }} />)
  const button = screen.getByRole<HTMLButtonElement>('button', { name: action })
  expect(button.form!.getAttribute('target')).toBe(target)
  expect(button.form!.getAttribute('rel')).toBe(target ? 'noopener' : null)
})

it.each([
  ['an issued code', 'ABCD-EFGH', true],
  ['a code still on its way', '', false],
] as const)('offers the device sign-in only for %s', (_name, userCode, ready) => {
  // Without a code there is nothing to copy and nothing to enter on the sign-in page.
  renderRoute(<AuthorizationPage view={{ ...view, oauth: true, userCode }} />)
  expect(
    screen.getByRole<HTMLButtonElement>('button', { name: 'Copy sign-in code' }).disabled,
  ).toBe(!ready)
  expect(
    screen.getByRole<HTMLButtonElement>('button', { name: 'Open sign-in page' }).disabled,
  ).toBe(!ready)
})

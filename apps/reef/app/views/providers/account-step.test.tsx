/** @vitest-environment happy-dom */

import { fireEvent, screen } from '@testing-library/react'
import { act } from 'react'
import { describe, expect, it } from 'vitest'

import { LocalDeploymentContext } from '@/lib/deployment'
import {
  parseAttempt,
  reconcileAttempt,
  type CreationAttempt,
} from '@/lib/provider-publication-attempt/model'
import { markupRoute, renderRoute } from '@/test-support/route'
import { AccountStep } from './account-step'
import type { ConfigurationReviewView, SetupView, StepperResult } from './types'

const review: ConfigurationReviewView = {
  revision: '1',
  confirmed: true,
  authenticationMethods: ['none', 'bearer', 'oauth'],
  discoveryAuthorizationRequired: false,
  automaticClientAvailable: false,
  issuer: '',
  resource: '',
  differences: [],
  interruptsAccess: null,
  updating: false,
  values: {
    displayName: 'Example',
    authentication: 'none',
    headers: [],
    parameters: [],
    basic: {
      username: { source: 'literal', value: '' },
      password: { source: 'literal', value: '' },
    },
    credentialFields: {},
    authorizationUrl: '',
    tokenUrl: '',
    scopes: [],
    servers: [],
  },
  authenticationStatus: 'explicit_anonymous',
  documentDisplayName: 'Example',
  servers: [],
  destinations: {},
  tools: [],
  unavailableTools: [],
  toolCount: 0,
  diagnostic: '',
  readable: true,
  errors: {},
}
const setup: SetupView = {
  id: '11111111-1111-4111-8111-111111111111',
  kind: 'openapi',
  state: 'ready',
  credentialMethod: 'none',
  credentialFields: [],
  authorized: false,
  grantedScope: '',
  authorization: null,
  discoveryFailure: '',
  expiresAt: '',
  sourceLabel: 'Uploaded document',
  sourceHost: '',
  serverName: '',
  configuration: review,
  allowedRoutes: ['none'],
  connectAvailable: false,
  connectLaterAvailable: false,
}
/** What Coral says of a source that takes a credential a person can give. */
const credentialed = {
  allowedRoutes: ['caller', 'fixed'] as SetupView['allowedRoutes'],
  connectAvailable: true,
  connectLaterAvailable: true,
}
const held = {
  ...credentialed,
  credentialMethod: 'bearer' as const,
  authorized: true,
  provisionalGrantId: '33333333-3333-4333-8333-333333333333',
}
const attempt: CreationAttempt = {
  state: 'draft',
  kind: 'workspace',
  setupId: setup.id,
  configure: false,
  toolsAccepted: true,
  account: null,
  namespace: 'example',
}

function render(
  over: Partial<SetupView> = {},
  over2: Partial<CreationAttempt> = {},
  local = false,
  result?: StepperResult,
) {
  return markupRoute(
    <LocalDeploymentContext value={local}>
      <AccountStep
        attempt={{ ...attempt, ...over2 } as CreationAttempt}
        setup={{ ...setup, ...over }}
        basePath="/workspaces/demo/providers/new"
        form={{ csrf: 'test-csrf', requestId: '22222222-2222-4222-8222-222222222222' }}
        pending={false}
        callbackUrl="https://coral.test/callback"
        backPath="/workspaces/demo/providers/new?setup=1"
        result={result}
      />
    </LocalDeploymentContext>,
  )
}

describe('the account step', () => {
  // Catches: a local deployment, where nobody else can sign in, describing
  // accounts that other people share or connect.
  it.each([
    ['a credential-free provider', {}, 'you and your agents can use it'],
    [
      'no sign-in in hand',
      { ...credentialed, credentialMethod: 'bearer' as const },
      'You connect one for each agent that uses it',
    ],
    ['a sign-in in hand', held, 'You and your agents call the provider with the account'],
  ])('speaks only of you and your agents locally, with %s', (_, over, expected) => {
    const html = render(over, {}, true)
    expect(html).toContain(expected)
    expect(html).not.toMatch(/everyone|other people/i)
  })

  it('shows a credential-free provider its one answer, and adds it', () => {
    const html = render()
    expect(html).toContain('No account needed')
    expect(html).toContain('everyone in this workspace can use it')
    // The one answer is an option, not a sentence, and nothing else is offered.
    expect(html).toContain('aria-checked="true"')
    expect(html).not.toContain('One shared account')
    expect(html).toContain('Add provider')
  })

  it('keeps the sign-in in hand by default, and adds the provider from this page', () => {
    const html = render(held)
    // The answer that needs no sign-in commits the grant from this page.
    expect(html).toContain('name="accountGrant" value="33333333-3333-4333-8333-333333333333"')
    expect(html).toContain('Add provider')
    expect(html).not.toContain('>Next<')
  })

  it('keeps a sign-in the person just completed rather than discarding it', () => {
    // A returning OAuth callback names the route but carries no grant of its
    // own. Deriving the answer from the route alone gave the sign-in away.
    const html = render(held, { account: 'caller' })
    expect(html).toContain('name="accountGrant" value="33333333-3333-4333-8333-333333333333"')
    expect(html).toContain('Add provider')
    // Signing in again for an individual account must not move it onto the shared route.
    expect(html).toContain('value="own-connect"')
    expect(html).toContain('name="account" value="caller"')
  })

  it('drops the outcomes that need a sign-in in hand when there is none', () => {
    const html = render({ ...credentialed, credentialMethod: 'bearer' })
    expect(html).toContain('Connect an account')
    expect(html).toContain('Connect now')
    expect(html).toContain(
      'Everyone, including you, connects an account when they first use the provider.',
    )
    // Nothing to keep, nothing to replace, and nothing to discard.
    expect(html).not.toContain('Use this account')
    expect(html).not.toContain('Connect now with this account')
    expect(html).not.toContain('Connect now with another account')
    expect(html).not.toContain('You sign in again')
    expect(html).not.toContain('Coral discards this sign-in')
    // Shared use is the default, and it needs a credential before it can add.
    expect(html).toContain('Connect the shared account')
    expect(html).not.toContain('Add provider')
  })

  // Catches: a refused shared credential reopening on keeping a discovery token as
  // your own account, so Add provider would do what nobody chose.
  it('stays on connecting the shared account after Coral refuses its credential', () => {
    const html = render(held, {}, false, {
      error: 'The secret store has no entry at this path. Check the path.',
      credential: null,
      connecting: 'fixed',
    })
    expect(html).toContain('The secret store has no entry at this path.')
    expect(html).toContain('Connect the shared account')
    expect(html).not.toContain('Add provider')
  })

  // Catches: offering to keep a sign-in with references as your own account, which
  // Coral refuses at the last step.
  it('keeps a sign-in that names a secret store for the shared account only', () => {
    const html = render({ ...held, holdsSecretReferences: true })
    expect(html).toContain('Use this account')
    expect(html).not.toContain('Connect now with this account')
  })

  // Catches: saying you signed in after you typed an API key, and asking you to
  // sign in again to replace it.
  it('says the account was connected, not signed in to, after typed credentials', () => {
    const html = render(held)
    expect(html).toContain('Use this account')
    expect(html).toContain('the account you connected.')
    expect(html).toContain('You enter other credentials.')
    expect(html).not.toContain('signed in')
    expect(html).not.toContain('You sign in')
  })

  // Catches: offering an individual-account add that Coral would refuse,
  // because nobody could sign in to the provider afterwards.
  it('offers to connect later only when Coral says each person can', () => {
    const oauth = { ...credentialed, credentialMethod: 'oauth' as const }
    expect(render(oauth)).toContain('Connect later')
    expect(render({ ...oauth, connectLaterAvailable: false })).not.toContain('Connect later')
  })

  it('states the committed answer when the attempt is being retried', () => {
    const html = render(held, {
      state: 'frozen',
      requestId: '44444444-4444-4444-8444-444444444444',
      configurationRevision: '1',
      account: 'caller',
      accountGrant: held.provisionalGrantId,
    } as Partial<CreationAttempt>)
    expect(html).toContain('You keep this sign-in for your account')
    expect(html).not.toContain('Whose account does it use?')
  })
})

// A device sign-in in flight, started from the account question.
const devicePublish = {
  requestId: '22222222-2222-4222-8222-222222222222',
  namespace: 'example',
  route: 'caller' as const,
}
const device: Partial<SetupView> = {
  ...credentialed,
  credentialMethod: 'device',
  authorization: {
    userCode: 'ABCD-EFGH',
    state: 'pending',
    requestedScopes: [],
    bootstrap: 'manual',
    failure: '',
    clientId: 'client',
    expiresAt: '',
    publish: devicePublish,
  },
}
const deviceDone: Partial<SetupView> = {
  ...device,
  ...held,
  credentialMethod: 'device',
  authorization: { ...device.authorization!, state: 'succeeded' },
}

it.each([
  // Starting the sign-in reloads the page before any account is in hand.
  ['a device sign-in in flight', { ...device.authorization! }, 'Connect now'],
  // Against an older Coral server during a rolling upgrade, publish is absent.
  [
    'a device sign-in in flight on an older Coral server',
    { ...device.authorization!, publish: undefined },
    'Connect now',
  ],
  // A failed sign-in keeps the answer, so the person can see the error and retry.
  [
    'a failed device sign-in',
    { ...device.authorization!, state: 'failed' as const, failure: 'access_denied' },
    'Connect now',
  ],
  // Without an open or failed sign-in on the ready Setup, caller connects later.
  ['an answer to connect later', null, 'Connect later'],
] as const)('keeps the right answer on reload after %s', (_case, authorization, chosen) => {
  renderRoute(() => (
    <AccountStep
      attempt={{ ...attempt, account: 'caller' }}
      setup={{
        ...setup,
        ...device,
        authorization,
      }}
      basePath="/workspaces/demo/providers/new"
      form={{ csrf: 'test-csrf', requestId: '22222222-2222-4222-8222-222222222222' }}
      pending={false}
      callbackUrl="https://coral.test/callback"
      backPath="/workspaces/demo/providers/new?setup=1"
    />
  ))
  // The sign-in code dialog covers the step, so the answer sits behind it.
  expect(
    screen.getByRole('radio', { name: chosen, hidden: true }).getAttribute('aria-checked'),
  ).toBe('true')
})

// Catches: an in-flight OAuth or device sign-in leaving the account radios
// editable, so switching to "Connect now" or "Connect later" misleads the owner
// while Coral settles or resumes the already-committed shared-account route.
it('locks the account choice and offers Start over while an OAuth sign-in is pending', () => {
  renderRoute(() => (
    <AccountStep
      attempt={{ ...attempt, account: 'fixed' }}
      setup={{
        ...setup,
        ...credentialed,
        credentialMethod: 'oauth',
        authorization: {
          ...device.authorization!,
          userCode: undefined,
          publish: { ...devicePublish, route: 'fixed' },
        },
      }}
      basePath="/workspaces/demo/providers/new"
      form={{ csrf: 'test-csrf', requestId: '22222222-2222-4222-8222-222222222222' }}
      pending={false}
      callbackUrl="https://coral.test/callback"
      backPath="/workspaces/demo/providers/new?setup=1"
    />
  ))

  const shared = screen.getByRole('radio', { name: 'Connect an account' })
  const ownNow = screen.getByRole('radio', { name: 'Connect now' })
  const ownLater = screen.getByRole('radio', { name: 'Connect later' })
  expect(shared.getAttribute('aria-checked')).toBe('true')
  expect(shared.getAttribute('aria-disabled')).toBe('true')
  expect(ownNow.getAttribute('aria-disabled')).toBe('true')
  expect(ownLater.getAttribute('aria-disabled')).toBe('true')

  fireEvent.click(ownNow)
  fireEvent.click(ownLater)
  expect(shared.getAttribute('aria-checked')).toBe('true')

  const resume = screen.getByRole('button', { name: 'Continue sign-in' }).closest('form')
  expect(resume).not.toBeNull()
  const resumeFields = new FormData(resume!)
  expect(resumeFields.get('intent')).toBe('oauth-resume')
  expect(resumeFields.get('account')).toBe('fixed')

  const startOver = screen.getByRole('button', { name: 'Start over' }).closest('form')
  expect(startOver).not.toBeNull()
  expect(new FormData(startOver!).get('intent')).toBe('cancel')
})

// A Setup with a completed discovery OAuth grant.
const discoveryOAuthDone: Partial<SetupView> = {
  ...held,
  credentialMethod: 'oauth',
  authorization: {
    ...deviceDone.authorization!,
    userCode: undefined,
    publish: undefined,
  },
}

// Catches: a malicious Program that prepared a setup directing an owner who
// completed discovery OAuth to ?setup=<id>&account=fixed&toolsAccepted=1&returnFromConnect=1,
// causing AccountStep to auto-submit PublishProvider with the owner's CSRF token
// and share the discovery grant with the workspace.
it.each([
  ['a forged shared-account return link', 'account=fixed&toolsAccepted=1&returnFromConnect=1'],
  ['a forged own-account return link', 'account=caller&toolsAccepted=1&returnFromConnect=1'],
  [
    'a forged link that also names the grant',
    `account=fixed&accountGrant=${held.provisionalGrantId}&toolsAccepted=1&returnFromConnect=1`,
  ],
] as const)('never auto-submits on %s', async (_, query) => {
  const submissions: FormData[] = []
  const programSetup: SetupView = {
    ...setup,
    ...discoveryOAuthDone,
    request: { namespace: 'weather', route: 'caller' },
  }
  const forged = reconcileAttempt(
    parseAttempt('workspace', new URLSearchParams(`setup=${setup.id}&${query}`)),
    programSetup,
  )
  const { router } = renderRoute(
    () => (
      <AccountStep
        attempt={forged}
        setup={programSetup}
        basePath="/workspaces/demo/providers/new"
        form={{ csrf: 'test-csrf', requestId: '22222222-2222-4222-8222-222222222222' }}
        pending={false}
        callbackUrl="https://coral.test/callback"
        backPath="/workspaces/demo/providers/new?setup=1"
      />
    ),
    {
      routes: [
        {
          path: '/workspaces/demo/providers/new',
          action: async ({ request }) => {
            submissions.push(await request.formData())
            return null
          },
        },
      ],
    },
  )
  await act(() => router.navigate('/?settled'))
  expect(submissions).toEqual([])
  expect(screen.getByRole('radiogroup', { name: 'Whose account does it use?' })).toBeTruthy()
  expect(screen.getByRole('button', { name: 'Add provider' })).toBeTruthy()
})

it('submits the reconciled namespace when starting sign-in from a Program setup link', () => {
  const programSetup: SetupView = {
    ...setup,
    ...credentialed,
    credentialMethod: 'oauth',
    request: { namespace: 'weather', route: 'caller' },
  }
  const reconciled = reconcileAttempt(
    parseAttempt('workspace', new URLSearchParams(`setup=${setup.id}&toolsAccepted=1`)),
    programSetup,
  )
  renderRoute(
    <AccountStep
      attempt={reconciled}
      setup={programSetup}
      basePath="/workspaces/demo/providers/new"
      form={{ csrf: 'test-csrf', requestId: '22222222-2222-4222-8222-222222222222' }}
      pending={false}
      callbackUrl="https://coral.test/callback"
      backPath="/workspaces/demo/providers/new?setup=1"
    />,
  )
  const submit = screen.getByRole<HTMLButtonElement>('button', { name: 'Sign in and add provider' })
  const submitted = new FormData(submit.form!)
  expect(submitted.get('intent')).toBe('oauth-start')
  expect(submitted.get('namespace')).toBe('weather')
  expect(submitted.get('account')).toBe('caller')
  expect(submitted.get('requestId')).toBe('22222222-2222-4222-8222-222222222222')
  fireEvent.click(screen.getByRole('radio', { name: 'Connect an account' }))
  fireEvent.click(screen.getByRole('button', { name: 'Sign in' }))
  const sharedSubmit = screen.getByRole('button', { name: 'Sign in and add provider' })
  const sharedForm = document.getElementById(sharedSubmit.getAttribute('form')!) as HTMLFormElement
  expect(new FormData(sharedForm).get('account')).toBe('fixed')
  expect(new FormData(sharedForm).get('namespace')).toBe('weather')
})

// Catches: a step reached with no OAuth application Coral can set up letting
// the sign-in button send a form that Reef rejects.
it.each([
  // The shared account confirms in a dialog before it signs in.
  ['the shared account', 'fixed', 'Sign in with Gmail'],
  ['your own account', 'caller', 'Sign in and add provider'],
] as const)(
  'starts no sign-in to %s until configuration names an application',
  (_, account, label) => {
    renderRoute(
      <AccountStep
        attempt={{ ...attempt, account }}
        setup={{
          ...setup,
          ...credentialed,
          // Coral says no sign-in can start, now or later.
          connectAvailable: false,
          connectLaterAvailable: false,
          credentialMethod: 'oauth',
          serverName: 'Gmail',
        }}
        basePath="/workspaces/demo/providers/new"
        form={{ csrf: 'test-csrf', requestId: '22222222-2222-4222-8222-222222222222' }}
        pending={false}
        callbackUrl="https://coral.test/callback"
        backPath="/workspaces/demo/providers/new?setup=1"
      />,
    )
    expect(screen.getByRole('button', { name: label })).toBeDisabled()
  },
)

it('opens a device sign-in in a new tab, so this page stays to pick up the result', () => {
  renderRoute(
    <AccountStep
      attempt={{ ...attempt, account: 'caller' }}
      setup={{ ...setup, ...device }}
      basePath="/workspaces/demo/providers/new"
      form={{ csrf: 'test-csrf', requestId: '22222222-2222-4222-8222-222222222222' }}
      pending={false}
      callbackUrl="https://coral.test/callback"
      backPath="/workspaces/demo/providers/new?setup=1"
    />,
  )
  // The service opens in a new tab, so this page is still here to revalidate.
  const resume = screen.getByRole<HTMLButtonElement>('button', { name: 'Open sign-in page' })
  expect(resume.form!.getAttribute('target')).toBe('_blank')
})

// Catches: a failed publication (either from a POST action or recorded on a
// consumed Setup after background OAuth) bringing back the account question
// instead of showing the failure and Start over.
it.each([
  [
    'an action failure',
    discoveryOAuthDone,
    { failed: 'A provider already uses this namespace.', error: null, credential: null },
  ],
  [
    'a consumed Setup publication failure',
    {
      ...discoveryOAuthDone,
      state: 'consumed' as const,
      authorized: false,
      publicationResult: {
        outcome: 'failed' as const,
        provider: '',
        diagnostic: 'A provider already uses this namespace.',
      },
    },
    undefined,
  ],
] as const)('shows Start over without the account question after %s', (_, over, result) => {
  const html = render(over, { account: 'fixed' }, false, result)
  expect(html).not.toContain('Whose account does it use?')
  expect(html).toContain('Not added')
  expect(html).toContain('A provider already uses this namespace.')
  expect(html).toContain('Start over')
})

/** @vitest-environment happy-dom */

import { screen } from '@testing-library/react'
import { act } from 'react'
import { describe, expect, it, vi } from 'vitest'

import { LocalDeploymentContext } from '@/lib/deployment'
import type { CreationAttempt } from '@/lib/provider-publication-attempt/model'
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

// A device sign-in in flight, and what the page reads once it finishes in the other tab.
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
  ['a device sign-in in flight', 'pending', true, 'Connect now'],
  // A failed sign-in keeps the answer, so the person can see the error and retry.
  ['a failed device sign-in', 'failed', true, 'Connect now'],
  // Choosing to connect later after starting a sign-in leaves it pending.
  // The later answer wins over the sign-in it abandoned.
  ['a sign-in abandoned for a later answer', 'pending', false, 'Connect later'],
] as const)(
  'keeps the right answer on reload after %s',
  (_case, state, returnFromConnect, chosen) => {
    renderRoute(() => (
      <AccountStep
        attempt={{ ...attempt, account: 'caller', returnFromConnect }}
        setup={{ ...setup, ...device, authorization: { ...device.authorization!, state } }}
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
  },
)

// A redirect sign-in returns through its callback with the account in hand.
const redirectDone: Partial<SetupView> = {
  ...held,
  credentialMethod: 'oauth',
  authorization: { ...deviceDone.authorization!, userCode: undefined },
}
// A Setup that a Program's addProvider call prepared.
const programSetup: Partial<SetupView> = {
  ...redirectDone,
  request: { namespace: 'weather', route: 'caller' },
}

// The return from a connect started at the question, and a save from it, which
// names the grant it saved.
const returned = { returnFromConnect: true }
const saved = { ...returned, accountGrant: held.provisionalGrantId }

it.each([
  // The device sign-in lands while this page revalidates in the first tab.
  ['a device sign-in for your own account', 'caller', returned, device, deviceDone, true],
  ['a device sign-in for the shared account', 'fixed', returned, device, deviceDone, true],
  // The redirect callback reloads this step with the account already in hand.
  ['a redirect sign-in', 'caller', returned, redirectDone, redirectDone, true],
  // A save from the question answers it as a sign-in does.
  ['a saved credential', 'fixed', saved, held, held, true],
  // A token entered to read the tools answered nothing, even when a link or a
  // revisited configuration carries the return.
  ['a discovery save', 'fixed', returned, held, held, false],
  // Add provider is unavailable, so the sign-in cannot send it either.
  [
    'a sign-in with an invalid namespace',
    'caller',
    returned,
    redirectDone,
    redirectDone,
    false,
    true,
  ],
  // "Sign in and add provider" was the answer, whoever prepared the Setup.
  ["a sign-in for a Program's Setup", 'caller', returned, programSetup, programSetup, true],
  // Without the return, keeping a sign-in in hand is still a choice to make.
  ['a visit with a sign-in in hand', 'caller', {}, redirectDone, redirectDone, false],
] as const)(
  'adds the provider after %s only when that answered the question and Add provider is available',
  async (_case, account, back, before, after, adds, disabled: boolean = false) => {
    const submissions: FormData[] = []
    // What the page showed when the add went out.
    const shown: { status: boolean; question: boolean }[] = []
    const { router } = renderRoute(
      (location) => (
        <AccountStep
          attempt={{ ...attempt, account, ...back }}
          setup={{ ...setup, ...(location.search ? after : before) }}
          basePath="/workspaces/demo/providers/new"
          form={{ csrf: 'test-csrf', requestId: '22222222-2222-4222-8222-222222222222' }}
          pending={false}
          disabled={disabled}
          callbackUrl="https://coral.test/callback"
          backPath="/workspaces/demo/providers/new?setup=1"
        />
      ),
      {
        routes: [
          {
            path: '/workspaces/demo/providers/new',
            action: async ({ request }) => {
              shown.push({
                status: screen.queryByText('Adding Example…') !== null,
                question:
                  screen.queryByRole('radiogroup', { name: 'Whose account does it use?' }) !== null,
              })
              submissions.push(await request.formData())
              return null
            },
          },
        ],
      },
    )
    await act(() => router.navigate('/?done'))
    if (!adds) {
      expect(screen.getByRole('button', { name: 'Add provider' })).toBeTruthy()
      expect(submissions).toEqual([])
      return
    }
    await vi.waitFor(() => expect(submissions).toHaveLength(1))
    // The step showed the add in place of the question it already asked.
    expect(shown).toEqual([{ status: true, question: false }])
    const sent = submissions[0]!
    expect(sent.get('intent')).toBe('publish')
    expect(sent.get('account')).toBe(account)
    expect(sent.get('accountGrant')).toBe(held.provisionalGrantId)
  },
)

// Catches: a failed publication returning to this step with no OAuth application
// Coral can set up, and the sign-in button then sending a form that Reef rejects.
// Otherwise attemptProgress sends such a Setup to configuration, not here.
it.each([
  // The shared account confirms in a dialog before it signs in.
  ['the shared account', 'fixed', 'Sign in with Gmail'],
  ['your own account', 'caller', 'Sign in and add provider'],
] as const)(
  'starts no sign-in to %s until configuration names an application',
  (_, account, label) => {
    renderRoute(
      <AccountStep
        attempt={{ ...attempt, account, returnFromConnect: true }}
        setup={{
          ...setup,
          ...credentialed,
          // Coral says no sign-in can start.
          connectAvailable: false,
          credentialMethod: 'oauth',
          serverName: 'Gmail',
        }}
        basePath="/workspaces/demo/providers/new"
        form={{ csrf: 'test-csrf', requestId: '22222222-2222-4222-8222-222222222222' }}
        result={{ error: null, credential: null, failed: 'publication_failed' }}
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
      attempt={{ ...attempt, account: 'caller', returnFromConnect: true }}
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

// Catches: an automatic add that fails bringing back the question it answered,
// or hiding the reason behind the status.
it.each([
  [
    'Coral refuses the provider',
    { failed: 'A provider already uses this namespace.', error: null, credential: null },
    'A provider already uses this namespace.',
    'Start over',
  ],
  [
    'Coral cannot be reached',
    { error: 'Coral could not add the provider.', credential: null },
    'Coral could not add the provider.',
    'Add provider',
  ],
] as const)('keeps the question answered when %s after a sign-in', (_, result, reason, action) => {
  const html = render(redirectDone, { account: 'fixed', returnFromConnect: true }, false, result)
  expect(html).not.toContain('Whose account does it use?')
  expect(html).not.toContain('Adding Example')
  expect(html).toContain(reason)
  expect(html).toContain(action)
})

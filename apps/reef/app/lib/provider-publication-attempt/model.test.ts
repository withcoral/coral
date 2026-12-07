import { describe, expect, it } from 'vitest'

import type { ConfigurationReviewView } from '@/views/providers/types'

import {
  acceptTools,
  accountStep,
  attemptParams,
  attemptProgress,
  InvalidAttempt,
  parseAttempt,
  reconcileAttempt,
  reviseAttempt,
  savesDirectly,
} from './model'

describe('recipe in an attempt URL', () => {
  it('keeps a recipe id through a round trip', () => {
    const attempt = parseAttempt('workspace', new URLSearchParams({ recipe: 'gitlab_self_hosted' }))
    expect(attempt.recipe).toBe('gitlab_self_hosted')
    expect(parseAttempt('workspace', attemptParams(attempt)).recipe).toBe('gitlab_self_hosted')
  })

  it('leaves the recipe out when the URL has none', () => {
    expect(parseAttempt('workspace', new URLSearchParams()).recipe).toBeUndefined()
  })

  // A recipe id reaches the library lookup and the next URL, so only recipe ids may pass.
  it.each(['GitHub', '1password', 'git-hub', '../github', `a${'b'.repeat(64)}`])(
    'rejects %s, which is not a recipe id',
    (recipe) => {
      expect(() => parseAttempt('workspace', new URLSearchParams({ recipe }))).toThrow(
        InvalidAttempt,
      )
    },
  )

  it('rejects a repeated recipe', () => {
    const params = new URLSearchParams([
      ['recipe', 'github'],
      ['recipe', 'stripe'],
    ])
    expect(() => parseAttempt('workspace', params)).toThrow(InvalidAttempt)
  })
})

/** A protected MCP server's Setup, awaiting a sign-in to read its tools. */
const mcpSetup: import('@/views/providers/types').SetupView = {
  id: '11111111-1111-4111-8111-111111111111',
  kind: 'mcp',
  state: 'awaiting_authorization',
  credentialMethod: 'oauth',
  credentialFields: [],
  authorized: false,
  grantedScope: '',
  authorization: null,
  discoveryFailure: '',
  expiresAt: '',
  sourceLabel: 'https://example.test/mcp',
  sourceHost: 'example.test',
  serverName: 'example.test',
  allowedRoutes: ['caller', 'fixed'],
  connectAvailable: true,
  connectLaterAvailable: true,
}

describe('attemptProgress', () => {
  const setup = mcpSetup

  it('discovers protected tools before asking workspace account use', () => {
    const attempt = parseAttempt('workspace', new URLSearchParams({ setup: setup.id }))
    const ready = { ...setup, state: 'ready' as const, authorized: true }
    expect(attemptProgress(attempt, setup).stage).toBe('discovery')
    expect(
      attemptProgress(attempt, { ...setup, state: 'awaiting_discovery', authorized: true }).stage,
    ).toBe('discovery')
    expect(attemptProgress(attempt, ready).stage).toBe('tools')
    expect(attemptProgress(acceptTools(attempt), ready).stage).toBe('account')
  })

  it.each(['fixed', 'caller'])('publishes only after the explicit %s account choice', (account) => {
    const attempt = parseAttempt(
      'workspace',
      new URLSearchParams({
        setup: setup.id,
        account,
        accountGrant: '33333333-3333-4333-8333-333333333333',
        toolsAccepted: '1',
      }),
    )
    expect(attemptProgress(attempt, { ...setup, state: 'ready', authorized: true }).stage).toBe(
      'publish',
    )
  })

  it('requires authorization for a shared account but lets callers connect later', () => {
    const attempt = parseAttempt(
      'workspace',
      new URLSearchParams({ setup: setup.id, account: 'fixed', toolsAccepted: '1' }),
    )
    expect(attemptProgress(attempt, { ...setup, state: 'ready' }).stage).toBe('account')
    expect(
      attemptProgress({ ...attempt, account: 'caller' }, { ...setup, state: 'ready' }).stage,
    ).toBe('publish')
  })

  it('does not promote a discovery grant by accepting tools', () => {
    const attempt = parseAttempt(
      'workspace',
      new URLSearchParams({ setup: setup.id, account: 'fixed' }),
    )
    const ready = { ...setup, state: 'ready' as const, authorized: true }
    expect(attemptProgress(attempt, ready).stage).toBe('tools')
    expect(attemptProgress(acceptTools(attempt), ready).stage).toBe('account')
  })

  it('ignores a forged returnFromConnect parameter and keeps discovery grants unpromoted', () => {
    const attempt = parseAttempt(
      'workspace',
      new URLSearchParams({
        setup: setup.id,
        account: 'fixed',
        toolsAccepted: '1',
        returnFromConnect: '1',
      }),
    )
    expect('returnFromConnect' in attempt).toBe(false)
    expect(attemptParams(attempt).has('returnFromConnect')).toBe(false)
    expect(attemptProgress(attempt, { ...setup, state: 'ready', authorized: true }).stage).toBe(
      'account',
    )
  })

  it('surfaces a failed setup publication on an active attempt instead of ending as consumed', () => {
    const attempt = acceptTools(parseAttempt('workspace', new URLSearchParams({ setup: setup.id })))
    expect(
      attemptProgress(attempt, {
        ...setup,
        state: 'consumed',
        publicationResult: {
          outcome: 'failed',
          provider: '',
          diagnostic: 'A provider already uses this namespace.',
        },
      }),
    ).toMatchObject({
      stage: 'publish',
      ended: null,
      canRevise: false,
    })
  })

  // Catches: the agent's setup link skipping the tools, landing on
  // configuration, or losing the namespace and route it asked for.
  it.each([
    ['an OAuth MCP source, shared', 'fixed', {}, 'discovery', 'discovery'],
    ['an OAuth MCP source, separate', 'caller', {}, 'discovery', 'discovery'],
    [
      'an OAuth MCP source after sign-in',
      'caller',
      { state: 'ready' as const, authorized: true },
      'tools',
      'account',
    ],
    [
      'a shared credential',
      'fixed',
      { kind: 'openapi' as const, state: 'ready' as const, credentialMethod: 'bearer' as const },
      'tools',
      'account',
    ],
  ])("opens the agent's link for %s at the tools", (_, route, over, stage, next) => {
    // The link Coral returns when an addProvider call needs sign-in names
    // only the Setup, which holds the namespace and route the Program asked for.
    const requested = {
      ...setup,
      ...over,
      request: { namespace: 'weather', route: route as 'fixed' | 'caller' },
    }
    const attempt = reconcileAttempt(
      parseAttempt('workspace', new URLSearchParams({ setup: setup.id })),
      requested,
    )
    expect(attempt).toMatchObject({ namespace: 'weather', account: null })
    expect(attemptProgress(attempt, requested).stage).toBe(stage)
    expect(attemptProgress(acceptTools(attempt), requested).stage).toBe(next)
  })

  it("keeps a namespace the person chose over the Program's", () => {
    const requested = { ...setup, request: { namespace: 'weather', route: 'fixed' as const } }
    const attempt = parseAttempt(
      'workspace',
      new URLSearchParams({ setup: setup.id, namespace: 'forecast' }),
    )
    expect(reconcileAttempt(attempt, requested)).toMatchObject({ namespace: 'forecast' })
  })

  // Catches: the agent's link for a configuration confirmed without an OAuth
  // application, where Coral says no sign-in can start, passing the one step
  // that asks for a client ID and reaching a sign-in that cannot start.
  it.each([
    ['an MCP sign-in Coral cannot start', {}, false, 'configuration'],
    [
      'an API sign-in Coral cannot start',
      { kind: 'openapi' as const, state: 'ready' as const },
      false,
      'configuration',
    ],
    ['an MCP sign-in Coral can start', {}, true, 'discovery'],
    [
      'an API sign-in Coral can start',
      { kind: 'openapi' as const, state: 'ready' as const },
      true,
      'tools',
    ],
  ])("opens the agent's link for %s", (_, over, connectAvailable, stage) => {
    const attempt = parseAttempt('workspace', new URLSearchParams({ setup: setup.id }))
    const configuration = { revision: '1', confirmed: true } as ConfigurationReviewView
    const request = { namespace: 'weather', route: 'fixed' as const }
    expect(
      attemptProgress(attempt, { ...setup, ...over, configuration, request, connectAvailable })
        .stage,
    ).toBe(stage)
  })

  it('discovers an update without asking a creation-only account question', () => {
    const attempt = parseAttempt('update', new URLSearchParams({ setup: setup.id }), 'etag')
    expect(attemptProgress(attempt, setup).stage).toBe('discovery')
    expect(attemptProgress(attempt, { ...setup, state: 'ready', authorized: true }).stage).toBe(
      'publish',
    )
  })

  it('replays a consumed publication with the frozen account choice', () => {
    const attempt = parseAttempt(
      'workspace',
      new URLSearchParams({
        setup: setup.id,
        account: 'fixed',
        accountGrant: '33333333-3333-4333-8333-333333333333',
        requestId: '22222222-2222-4222-8222-222222222222',
        configurationRevision: '1',
      }),
    )
    expect(attemptProgress(attempt, { ...setup, state: 'consumed' })).toMatchObject({
      stage: 'publish',
      account: 'fixed',
      replaying: true,
      canRevise: false,
      ended: null,
    })
  })

  it.each(['expired', 'canceled', 'consumed'] as const)(
    'ends a draft attempt whose Setup is %s',
    (state) => {
      const attempt = parseAttempt('workspace', new URLSearchParams({ setup: setup.id }))
      expect(attemptProgress(attempt, { ...setup, state })).toMatchObject({
        stage: 'terminal',
        ended: state,
      })
    },
  )
})

describe('accepting the listed tools', () => {
  const setupId = '11111111-1111-4111-8111-111111111111'
  const ready: import('@/views/providers/types').SetupView = {
    id: setupId,
    kind: 'openapi',
    state: 'ready',
    credentialMethod: 'bearer',
    credentialFields: [],
    authorized: true,
    grantedScope: '',
    authorization: null,
    discoveryFailure: '',
    expiresAt: '',
    sourceLabel: 'https://api.example.test/openapi.json',
    sourceHost: 'api.example.test',
    serverName: 'api.example.test',
    allowedRoutes: ['caller', 'fixed'],
    connectAvailable: true,
    connectLaterAvailable: true,
  }
  const draft = () => parseAttempt('workspace', new URLSearchParams({ setup: setupId }))

  it('keeps the acceptance through a URL round trip', () => {
    const accepted = acceptTools(draft())
    expect(accepted.toolsAccepted).toBe(true)
    expect(attemptParams(accepted).get('toolsAccepted')).toBe('1')
    const returned = parseAttempt('workspace', attemptParams(accepted))
    expect(returned.state === 'draft' && returned.toolsAccepted).toBe(true)
    expect(attemptProgress(returned, ready).stage).toBe('account')
  })

  it('leaves the parameter out of an attempt that has not accepted the list', () => {
    expect(attemptParams(draft()).has('toolsAccepted')).toBe(false)
  })

  it('rejects any value other than the accepted marker', () => {
    expect(() =>
      parseAttempt('workspace', new URLSearchParams({ setup: setupId, toolsAccepted: 'yes' })),
    ).toThrow(InvalidAttempt)
  })

  it('relists the tools when configuration reopens, and keeps them otherwise', () => {
    const accepted = acceptTools(draft())
    expect(reviseAttempt(accepted, 'configuration').toolsAccepted).toBe(false)
    expect(reviseAttempt(accepted, 'account').toolsAccepted).toBe(true)
    expect(reviseAttempt(accepted).toolsAccepted).toBe(true)
  })

  // A frozen attempt reached Review, which only an accepted draft can reach.
  // Reconciling a stale revision used to send it back to the tools step.
  it('keeps the acceptance when a frozen attempt is revised', () => {
    const frozen = parseAttempt(
      'workspace',
      new URLSearchParams({
        setup: setupId,
        account: 'caller',
        requestId: '22222222-2222-4222-8222-222222222222',
        configurationRevision: '1',
      }),
    )
    const revised = reviseAttempt(frozen)
    expect(revised.toolsAccepted).toBe(true)
    expect(attemptProgress(revised, ready).stage).toBe('publish')
  })

  it('never asks an update to accept a list it cannot act on', () => {
    const attempt = parseAttempt('update', new URLSearchParams({ setup: setupId }), 'etag')
    expect(attempt.state === 'draft' && attempt.toolsAccepted).toBe(false)
    expect(attemptProgress(attempt, ready).stage).toBe('publish')
  })
})

/** A Setup a Program's addProvider call prepared, asking for `route`. */
const requested = (route: 'fixed' | 'caller') => ({ request: { namespace: 'weather', route } })

const pendingPublish = (
  route: 'fixed' | 'caller' | null,
  state: 'pending' | 'failed' | 'succeeded' = 'pending',
) => ({
  authorization: {
    state,
    requestedScopes: [],
    bootstrap: 'manual' as const,
    failure: state === 'failed' ? 'access_denied' : '',
    clientId: 'client',
    expiresAt: '',
    publish: {
      requestId: '22222222-2222-4222-8222-222222222222',
      namespace: 'weather',
      route,
    },
  },
})

describe('accountStep', () => {
  const grant = '33333333-3333-4333-8333-333333333333'
  const setup = { ...mcpSetup, state: 'ready' as const }
  const held = { authorized: true, provisionalGrantId: grant }
  // Catches: an unfinished sign-in from the account question losing the
  // connect option on reload, a discovery sign-in reopening as an answered
  // connect, or the question opening on an outcome nobody chose.
  it.each([
    ['nothing chosen yet', '', {}, false, 'shared-connect'],
    ['nothing chosen, a sign-in in hand', '', held, false, 'own-keep'],
    ['a shared account', 'account=fixed', {}, false, 'shared-connect'],
    ['a shared account in hand', 'account=fixed', held, false, 'shared-keep'],
    ['own accounts, later', 'account=caller', {}, false, 'own-later'],
    [
      'own accounts, connect sign-in pending',
      'account=caller',
      pendingPublish('caller'),
      true,
      'own-connect',
    ],
    [
      'own accounts, connect sign-in pending against an older Coral without publish',
      'account=caller',
      {
        authorization: {
          ...pendingPublish('caller').authorization,
          publish: undefined,
        },
      },
      true,
      'own-connect',
    ],
    [
      'own accounts, connect sign-in failed',
      'account=caller',
      pendingPublish('caller', 'failed'),
      true,
      'own-connect',
    ],
    [
      'shared account, connect sign-in pending',
      'account=fixed',
      pendingPublish('fixed'),
      true,
      'shared-connect',
    ],
    ["the Program's shared account", '', requested('fixed'), false, 'shared-connect'],
    [
      "the Program's shared account in hand",
      '',
      { ...requested('fixed'), ...held },
      false,
      'shared-keep',
    ],
    ["the Program's own accounts", '', requested('caller'), false, 'own-connect'],
    [
      "a Program's route this Reef does not know, with discovery grant",
      'account=caller',
      { request: { namespace: 'weather', route: null }, ...held },
      false,
      'own-keep',
    ],
    [
      "forged returnFromConnect on the Program's shared account",
      'account=fixed&returnFromConnect=1',
      { ...requested('fixed'), ...held },
      false,
      'shared-keep',
    ],
  ] as const)('for %s', (_, query, over, reopens, plan) => {
    const attempt = parseAttempt('workspace', new URLSearchParams(`setup=${setup.id}&${query}`))
    expect(accountStep(attempt, { ...setup, ...over })).toEqual({
      reopens,
      plan,
    })
  })
})

// Catches: Reef deciding from the credential method which routes suit a
// source, or whether a sign-in can start, where Coral already decided.
describe("Coral's route and Connect decisions", () => {
  const confirmed = { revision: '1', confirmed: true } as ConfigurationReviewView
  const ready = { ...mcpSetup, state: 'ready' as const, configuration: confirmed }
  const accepted = (query: string) =>
    acceptTools(parseAttempt('workspace', new URLSearchParams(`setup=${ready.id}&${query}`)))

  it('takes no account only when Coral allows no other route', () => {
    const free = { ...ready, credentialMethod: 'none' as const, allowedRoutes: ['none' as const] }
    expect(attemptProgress(accepted(''), free)).toMatchObject({
      account: 'none',
      credentialFree: true,
    })
    // The method alone does not say the source takes no credential.
    const credentialed = { ...free, allowedRoutes: ['caller' as const, 'fixed' as const] }
    expect(attemptProgress(accepted(''), credentialed)).toMatchObject({
      account: null,
      credentialFree: false,
    })
  })

  it('adds a provider whose accounts connect later only when Coral says they can', () => {
    const later = accepted('account=caller')
    expect(attemptProgress(later, ready).stage).toBe('publish')
    const unavailable = { ...ready, connectLaterAvailable: false }
    expect(attemptProgress(later, unavailable).stage).toBe('account')
    expect(accountStep(later, unavailable).plan).toBe('own-connect')
  })

  it('saves an edit directly only under a route Coral allows', () => {
    const edited = { ...ready, configuration: { ...confirmed, interruptsAccess: false } }
    expect(savesDirectly(edited, 'caller')).toBe(true)
    expect(savesDirectly({ ...edited, allowedRoutes: ['none'] }, 'caller')).toBe(false)
  })
})

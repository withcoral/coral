import type { MessageInitShape } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import { beforeEach, expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { hostedRuntimeConfig, requiredAuthConfig } from '@/auth/test-config'
import { csrfTokenForRequest } from '@/auth/csrf.server'
import {
  CloudBillingSchema,
  CloudCollectionMethod,
  CloudPlan,
  CloudSubscriptionState,
} from '@/generated/coral/management/v1/cloud_pb'
import { CloudExecutionsPausedReason } from '@/generated/coral/management/v1/edition_pb'
import { fakeManagementTransport } from '@/lib/management.test-support'
import { action, loader } from './organization-billing'

const coral = vi.hoisted(() => ({ transport: undefined as unknown }))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => coral.transport,
}))

let billing: MessageInitShape<typeof CloudBillingSchema>
let portalUrl = 'https://billing.stripe.com/p/session/test_123'
const getBilling = vi.fn()
const switchPlan = vi.fn()
const setSpendLimit = vi.fn()
const createPortal = vi.fn()

beforeEach(() => {
  vi.resetAllMocks()
  portalUrl = 'https://billing.stripe.com/p/session/test_123'
  billing = {
    plan: CloudPlan.TEAM,
    features: [],
    scheduledPlan: CloudPlan.UNSPECIFIED,
    state: CloudSubscriptionState.TRIALING,
    trialEndsAt: '2026-12-24T00:00:00Z',
    currentPeriodStart: '2026-12-10T00:00:00Z',
    currentPeriodEnd: '2027-01-10T00:00:00Z',
    selfServe: true,
    collectionMethod: CloudCollectionMethod.CHARGE_AUTOMATICALLY,
    executions: {
      used: 1200n,
      included: 25000n,
      estimatedOverageCents: 0n,
    },
    executionsPausedReason: CloudExecutionsPausedReason.UNSPECIFIED,
  }
  coral.transport = fakeManagementTransport({
    cloud: {
      getCloudBilling: () => {
        getBilling()
        return billing
      },
      switchCloudPlan: (request) => {
        switchPlan(request.plan)
        return {
          ...billing,
          plan: request.plan,
          scheduledPlan:
            billing.plan === CloudPlan.ENTERPRISE && request.plan === CloudPlan.TEAM
              ? CloudPlan.TEAM
              : CloudPlan.UNSPECIFIED,
        }
      },
      setCloudSpendLimit: (request) => {
        setSpendLimit(request.monthlySpendLimitCents)
        return {
          ...billing,
          monthlySpendLimitCents: request.monthlySpendLimitCents,
        }
      },
      createCloudBillingPortalSession: (request) => {
        createPortal(request.returnUrl)
        return { url: portalUrl }
      },
    },
  })
})

const origin = 'http://127.0.0.1:3000'
const url = `${origin}/organization/billing`
const load = () => loader(authRouteTestArgs(new Request(url), {}, null))
const post = (fields: Record<string, string>) => {
  const form = new FormData()
  for (const [key, value] of Object.entries(fields)) form.set(key, value)
  return action(
    authRouteTestArgs(
      new Request(url, { method: 'POST', headers: { origin }, body: form }),
      {},
      null,
    ),
  )
}

// Catches: self-hosted or Desktop installs exposing `/organization/billing` as
// an outage instead of 404 Not Found when `CloudService` is unregistered.
it('returns 404 when [cloud] is unset on Coral', async () => {
  coral.transport = fakeManagementTransport({})
  const failure: unknown = await load().catch((error: unknown) => error)
  expect(failure).toBeInstanceOf(Response)
  const response = failure as Response
  expect(response.status).toBe(404)
  expect(await response.text()).toBe('This item does not exist.')
})

// Catches: non-Owner Organization Members accessing Billing & Usage.
it('returns 403 when Coral denies a non-owner member', async () => {
  coral.transport = fakeManagementTransport({
    cloud: {
      getCloudBilling: () => {
        throw new ConnectError('PERMISSION_DENIED', Code.PermissionDenied)
      },
    },
  })
  const failure: unknown = await load().catch((error: unknown) => error)
  expect(failure).toMatchObject({ status: 403 })
})

it('projects current plan, trial state, usage, and optional spend limit', async () => {
  vi.useFakeTimers()
  vi.setSystemTime(new Date('2026-12-10T12:00:00Z'))
  try {
    billing.monthlySpendLimitCents = 15000n
    billing.executionsPausedReason = CloudExecutionsPausedReason.SPEND_LIMIT_REACHED
    const result = await load()
    expect(result.data.view).toEqual({
      plan: 'team',
      scheduledPlan: null,
      state: 'trialing',
      trialEndsAt: '2026-12-24T00:00:00Z',
      trialDaysLeft: 14,
      currentPeriodStart: '2026-12-10T00:00:00Z',
      currentPeriodEnd: '2027-01-10T00:00:00Z',
      selfServe: true,
      collectionMethod: 'charge_automatically',
      executions: {
        used: 1200,
        included: 25000,
        estimatedOverageCents: 0,
      },
      monthlySpendLimitCents: 15000,
      executionsPausedReason: 'spend_limit_reached',
    })
  } finally {
    vi.useRealTimers()
  }
})

it('switches between Team and Enterprise plans and rejects unknown plan values', async () => {
  const upgraded = await post({ intent: 'switchPlan', plan: 'enterprise' })
  expect(upgraded).toMatchObject({
    data: { error: null, message: 'Updated plan to Enterprise.' },
  })
  expect(switchPlan).toHaveBeenCalledExactlyOnceWith(CloudPlan.ENTERPRISE)

  billing.plan = CloudPlan.ENTERPRISE
  const downgraded = await post({ intent: 'switchPlan', plan: 'team' })
  expect(downgraded).toMatchObject({
    data: {
      error: null,
      message: 'Scheduled switch to Team at the end of this billing period.',
    },
  })
  expect(switchPlan).toHaveBeenLastCalledWith(CloudPlan.TEAM)

  await expect(post({ intent: 'switchPlan', plan: 'pro' })).rejects.toMatchObject({ status: 400 })
})

it('validates plan minimum spend limits without a second getCloudBilling round-trip, sets cents, and clears the spend limit', async () => {
  // Team requires >= $99.
  const tooLowTeam = await post({
    intent: 'setSpendLimit',
    limitMode: 'set',
    plan: 'team',
    dollars: '98',
  })
  expect(tooLowTeam).toMatchObject({
    data: { error: 'Enter a monthly spend limit of at least $99.' },
    init: { status: 400 },
  })
  expect(setSpendLimit).not.toHaveBeenCalled()

  // Malformed comma grouping (`99,00`) is rejected rather than parsed as $9,900.
  const malformedComma = await post({
    intent: 'setSpendLimit',
    limitMode: 'set',
    plan: 'team',
    dollars: '99,00',
  })
  expect(malformedComma).toMatchObject({
    data: { error: 'Enter a monthly spend limit of at least $99.' },
    init: { status: 400 },
  })
  expect(setSpendLimit).not.toHaveBeenCalled()

  // Enterprise requires >= $499.
  billing.plan = CloudPlan.ENTERPRISE
  const tooLowEnterprise = await post({
    intent: 'setSpendLimit',
    limitMode: 'set',
    plan: 'enterprise',
    dollars: '250',
  })
  expect(tooLowEnterprise).toMatchObject({
    data: { error: 'Enter a monthly spend limit of at least $499.' },
    init: { status: 400 },
  })
  expect(setSpendLimit).not.toHaveBeenCalled()

  // Valid Enterprise limit ($650.50 -> 65050n) makes zero extra getCloudBilling calls.
  const saved = await post({
    intent: 'setSpendLimit',
    limitMode: 'set',
    plan: 'enterprise',
    dollars: '650.50',
  })
  expect(saved).toMatchObject({
    data: { error: null, message: 'Saved monthly spend limit.' },
  })
  expect(setSpendLimit).toHaveBeenCalledExactlyOnceWith(65050n)
  expect(getBilling).not.toHaveBeenCalled()

  // Clear limit -> undefined.
  const cleared = await post({ intent: 'setSpendLimit', limitMode: 'clear' })
  expect(cleared).toMatchObject({
    data: { error: null, message: 'Removed monthly spend limit.' },
  })
  expect(setSpendLimit).toHaveBeenLastCalledWith(undefined)
})

it.each([
  ['switchPlan', { intent: 'switchPlan', plan: 'enterprise' }],
  ['setSpendLimit', { intent: 'setSpendLimit', limitMode: 'clear' }],
  ['openPortal', { intent: 'openPortal' }],
] as const)('returns 404 Not found when %s hits an unmanaged Coral Instance', async (_, fields) => {
  coral.transport = fakeManagementTransport({})
  const failure: unknown = await post(fields).catch((error: unknown) => error)
  expect(failure).toBeInstanceOf(Response)
  const response = failure as Response
  expect(response.status).toBe(404)
  expect(await response.text()).toBe('Not found')
})

it('opens a Stripe Billing Portal session locked to the Organization Host in local and auth-required modes', async () => {
  const response = await post({ intent: 'openPortal' })
  expect(response).toBeInstanceOf(Response)
  const redirectResponse = response as Response
  expect(redirectResponse.status).toBe(302)
  expect(redirectResponse.headers.get('location')).toBe(
    'https://billing.stripe.com/p/session/test_123',
  )
  expect(redirectResponse.headers.get('referrer-policy')).toBe('no-referrer')
  expect(createPortal).toHaveBeenCalledExactlyOnceWith(`${origin}/organization/billing`)

  const publicOrigin = new URL(requiredAuthConfig.publicUrl).origin
  const proxiedUrl = 'http://internal-reef:3000/organization/billing'
  const issuedCsrf = await csrfTokenForRequest(
    new Request(`${publicOrigin}/organization/billing`),
    requiredAuthConfig,
    { handle: 'coral_ws_test-session' },
  )
  const form = new FormData()
  form.set('csrf', issuedCsrf.token)
  form.set('intent', 'openPortal')
  const hostedResponse = await action(
    authRouteTestArgs(
      new Request(proxiedUrl, {
        method: 'POST',
        headers: {
          origin: publicOrigin,
          cookie: `${issuedCsrf.setCookie!.split(';')[0]}; ${requiredAuthConfig.cookieName}=coral_ws_test-session`,
        },
        body: form,
      }),
      {},
      'test-coral-token',
      hostedRuntimeConfig,
    ),
  )
  expect(hostedResponse).toBeInstanceOf(Response)
  expect(createPortal).toHaveBeenLastCalledWith(`${publicOrigin}/organization/billing`)
})

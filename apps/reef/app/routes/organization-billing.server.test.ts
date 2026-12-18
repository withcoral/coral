import type { MessageInitShape } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import { beforeEach, expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { hostedRuntimeConfig, requiredAuthConfig } from '@/auth/test-config'
import { csrfTokenForRequest } from '@/auth/csrf.server'
import {
  CloudBillingSchema,
  CloudCollectionMethod,
  CloudSubscriptionState,
} from '@/generated/coral/management/v1/cloud_pb'
import { CloudExecutionsPausedReason } from '@/generated/coral/management/v1/edition_pb'
import { fakeManagementTransport } from '@/lib/management.test-support'
import { action, loader } from './organization-billing'

const coral = vi.hoisted(() => ({ transport: undefined as unknown }))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => coral.transport,
}))

const research = {
  name: 'Research',
  price: '£270',
  cadence: '/ year',
  allowance: '15,000 runs',
  lead: 'Includes',
  highlights: ['Sample reports'],
  current: true,
  contactSales: false,
}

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
    display: { plans: [research], portalLabel: 'Manage card & invoices' },
    state: CloudSubscriptionState.TRIALING,
    trialEndsAt: '2026-12-24T00:00:00Z',
    currentPeriodStart: '2026-12-10T00:00:00Z',
    currentPeriodEnd: '2027-01-10T00:00:00Z',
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
        switchPlan(request.changeId)
        return billing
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
      plans: [{ ...research, change: null }],
      scheduledChange: null,
      overageRate: null,
      portalLabel: 'Manage card & invoices',
      canSetSpendLimit: false,
      state: 'trialing',
      trialEndsAt: '2026-12-24T00:00:00Z',
      trialDaysLeft: 14,
      currentPeriodStart: '2026-12-10T00:00:00Z',
      currentPeriodEnd: '2027-01-10T00:00:00Z',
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

it('refuses missing or ambiguous current terms', async () => {
  for (const display of [undefined, { plans: [] }, { plans: [research, research] }]) {
    billing.display = display
    await expect(load()).rejects.toMatchObject({ status: 503 })
  }
})

it('preserves unknown usage terms instead of quoting a zero overage', async () => {
  billing.executions = { used: 15000n }
  expect((await load()).data.view.executions).toEqual({
    used: 15000,
    included: null,
    estimatedOverageCents: null,
  })
})

it('uses the offered terms even for a Plan unknown to Reef and submits only the change ID', async () => {
  billing.display = {
    plans: [
      {
        ...research,
        comparison: {
          period: 'Yearly',
          savings: 'Save £30',
          name: 'Research',
          price: '£22.50',
          unit: 'per month',
          billing: '£270 billed yearly',
        },
        change: {
          id: 'opaque_411',
          label: 'Keep Research',
          confirmation: 'Keep your current terms.',
          primary: false,
        },
      },
    ],
    scheduledChange: 'Switches in March.',
    overageRate: '$2 per 1,000 runs',
    portalLabel: 'View invoices',
    canSetSpendLimit: true,
  }
  expect((await load()).data.view).toMatchObject(billing.display)
  const updated = await post({ intent: 'switchPlan', changeId: 'opaque_411' })
  expect(updated).toMatchObject({ data: { error: null, message: 'Updated subscription.' } })
  expect(switchPlan).toHaveBeenCalledExactlyOnceWith('opaque_411')
  await expect(post({ intent: 'switchPlan', changeId: '' })).rejects.toMatchObject({ status: 400 })
  await expect(post({ intent: 'switchPlan', plan: 'enterprise' })).rejects.toMatchObject({
    status: 400,
  })
})

it('validates $0+ monthly overage limits without an extra getCloudBilling round-trip, sets cents, and clears the limit', async () => {
  // Invalid inputs (negative, malformed comma grouping, >2 decimal places, > MAX_SAFE_INTEGER) fail with 400.
  for (const invalidDollars of ['', '-1', '99,00', '1.999', '90071992547409.92']) {
    const rejected = await post({
      intent: 'setSpendLimit',
      limitMode: 'set',
      dollars: invalidDollars,
    })
    expect(rejected).toMatchObject({
      data: { error: 'Enter a monthly overage limit of $0 or more.' },
      init: { status: 400 },
    })
  }
  expect(setSpendLimit).not.toHaveBeenCalled()

  // Valid $0..=MAX_SAFE_INTEGER overage limits convert to exact cents without float rounding.
  const validCases: Array<[string, bigint]> = [
    ['0', 0n],
    ['$0.00', 0n],
    ['25', 2500n],
    ['1,000', 100000n],
    ['650.50', 65050n],
    ['250,000', 25000000n],
    ['90071992547409.91', BigInt(Number.MAX_SAFE_INTEGER)],
  ]
  for (const [dollars, expectedCents] of validCases) {
    const saved = await post({
      intent: 'setSpendLimit',
      limitMode: 'set',
      dollars,
    })
    expect(saved).toMatchObject({
      data: { error: null },
    })
    expect(setSpendLimit).toHaveBeenLastCalledWith(expectedCents)
  }
  expect(getBilling).not.toHaveBeenCalled()

  // Clear limit -> undefined.
  const cleared = await post({ intent: 'setSpendLimit', limitMode: 'clear' })
  expect(cleared).toMatchObject({
    data: { error: null },
  })
  expect(setSpendLimit).toHaveBeenLastCalledWith(undefined)
})

it.each([
  ['switchPlan', { intent: 'switchPlan', changeId: 'opaque_411' }],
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

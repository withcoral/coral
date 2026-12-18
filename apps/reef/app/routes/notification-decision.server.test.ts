import { Code, ConnectError } from '@connectrpc/connect'
import { beforeEach, expect, it, vi } from 'vitest'
import { authRouteTestArgs, publicRouteTestArgs } from '@/auth/server-context.test-helper'
import { hostedRuntimeConfig, requiredAuthConfig } from '@/auth/test-config'
import { fakeManagementTransport } from '@/lib/management.test-support'
import { middleware } from './_protected'
import { action } from './notification-decision'

const decideApproval = vi.hoisted(() => vi.fn((_request: unknown) => ({ state: 'declined' })))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => fakeManagementTransport({ activity: { decideApproval } }),
}))

const origin = requiredAuthConfig.publicUrl
const name = 'workspaces/work/approvals/1'
function post(site: string | null = 'same-origin', from = origin, decision = 'decline') {
  const headers = new Headers({ origin: from, 'content-type': 'application/json' })
  if (site) headers.set('sec-fetch-site', site)
  return new Request(origin + '/notifications/decision', {
    method: 'POST',
    headers,
    body: JSON.stringify({ name, decision }),
  })
}

beforeEach(() => {
  decideApproval.mockClear()
})

it('sends the decision without a comment and returns the recorded state', async () => {
  const response = await action(authRouteTestArgs(post(), {}, 'token', hostedRuntimeConfig))
  expect(await response.json()).toEqual({ state: 'declined' })
  expect(decideApproval).toHaveBeenCalledExactlyOnceWith(
    expect.objectContaining({ name, decision: 'decline' }),
    expect.anything(),
  )
  expect(decideApproval.mock.calls[0]![0]).not.toHaveProperty('comment')
})

it('retries a decision when a concurrent write prevented Coral from recording it', async () => {
  decideApproval.mockRejectedValueOnce(
    new ConnectError('RUN_REQUEST_NOT_YET_RECORDED', Code.Unavailable),
  )
  const response = await action(authRouteTestArgs(post(), {}, 'token', hostedRuntimeConfig))
  expect(await response.json()).toEqual({ state: 'declined' })
})

it.each([
  ['no Fetch Metadata', post(null), 403],
  ['another site', post('cross-site'), 403],
  ['a sibling origin', post('same-site'), 403],
  ['another Origin', post('same-origin', 'https://other.example.test'), 403],
  ['an unknown decision', post('same-origin', origin, 'cancel'), 400],
] as const)('refuses %s before sending a decision', async (_case, request, status) => {
  await expect(
    action(authRouteTestArgs(request, {}, 'token', hostedRuntimeConfig)),
  ).rejects.toMatchObject({ status })
  expect(decideApproval).not.toHaveBeenCalled()
})

it('requires a session even for a same-origin worker', async () => {
  const args = publicRouteTestArgs(post(), hostedRuntimeConfig)
  await expect(middleware[0]!(args as never, (() => action(args)) as never)).rejects.toMatchObject({
    status: 303,
  })
  expect(decideApproval).not.toHaveBeenCalled()
})

it('refuses a local request with sign-in disabled', async () => {
  await expect(action(authRouteTestArgs(post(), {}, null))).rejects.toMatchObject({ status: 404 })
  expect(decideApproval).not.toHaveBeenCalled()
})

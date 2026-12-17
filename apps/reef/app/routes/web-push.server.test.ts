import { createHash } from 'node:crypto'
import { Code } from '@connectrpc/connect'
import { expect, it, vi } from 'vitest'
import { csrfTokenForRequest } from '@/auth/csrf.server'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { hostedRuntimeConfig, requiredAuthConfig } from '@/auth/test-config'
import { coralRefusal, fakeManagementTransport } from '@/lib/management.test-support'
import { action, loader } from './web-push'

const coral = vi.hoisted(() => ({ transport: undefined as unknown }))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => coral.transport,
}))

const origin = requiredAuthConfig.publicUrl
const url = origin + '/notifications/web-push'
const browser = {
  endpoint: 'https://fcm.googleapis.com/send/secret',
  p256dh: 'BLn9b-VR0ca83knDNZ32dCHGyjJp-1riX9ZTN40MqV8K_LpQmLqxC_DoHvqvFXO_nGdAB4W9dogZb_sM-uV4JbY',
  auth: '_ordMnz7uTCmrpBTeUV4Bw',
}
async function post(intent: string, fields: Record<string, string> = {}) {
  const { token, setCookie } = await csrfTokenForRequest(new Request(url), requiredAuthConfig, {
    handle: 'coral_ws_test-session',
  })
  return action(
    authRouteTestArgs(
      new Request(url, {
        method: 'POST',
        headers: { origin, cookie: setCookie!.split(';')[0]! },
        body: new URLSearchParams({ intent, csrf: token, ...fields }),
      }),
      {},
      'token',
      hostedRuntimeConfig,
    ),
  )
}

it('passes a supplied browser subscription to Coral and returns only the public key or success', async () => {
  const register = vi.fn(() => ({}))
  const remove = vi.fn(() => ({}))
  coral.transport = fakeManagementTransport({
    activity: {
      getWebPushKey: () => ({ publicKey: 'server-key' }),
      registerWebPush: register,
      removeWebPush: remove,
    },
  })
  expect(await (await post('key')).json()).toEqual({ publicKey: 'server-key' })
  expect((await post('register', { ...browser, webSessionDigest: 'untrusted' })).status).toBe(204)
  expect(register).toHaveBeenCalledWith(
    expect.objectContaining({
      subscription: expect.objectContaining(browser),
      webSessionDigest: createHash('sha256').update('coral_ws_test-session').digest('base64url'),
    }),
    expect.anything(),
  )
  expect((await post('remove', browser)).status).toBe(204)
  expect(remove).toHaveBeenCalledWith(
    expect.objectContaining({ endpoint: browser.endpoint }),
    expect.anything(),
  )
})

it('a page load only renews and never falls back to registration', async () => {
  const register = vi.fn(() => ({}))
  const renew = vi.fn(() => ({}))
  coral.transport = fakeManagementTransport({
    activity: { registerWebPush: register, renewWebPush: renew },
  })
  expect((await post('renew', { ...browser, webSessionDigest: 'untrusted' })).status).toBe(204)
  expect(renew).toHaveBeenCalledWith(
    expect.objectContaining({
      subscription: expect.objectContaining(browser),
      webSessionDigest: createHash('sha256').update('coral_ws_test-session').digest('base64url'),
    }),
    expect.anything(),
  )
  expect(register).not.toHaveBeenCalled()
})

it('selects a saved subscription for one test and sends no browser keys', async () => {
  const send = vi.fn((_request: unknown) => ({}))
  coral.transport = fakeManagementTransport({ activity: { sendWebPushTest: send } })
  expect((await post('test', browser)).status).toBe(204)
  expect(send).toHaveBeenCalledExactlyOnceWith(
    expect.objectContaining({ endpoint: browser.endpoint }),
    expect.anything(),
  )
  const request = send.mock.calls[0]![0]
  expect(request).not.toHaveProperty('auth')
  expect(request).not.toHaveProperty('p256dh')
})

it.each(['key', 'register', 'renew', 'remove', 'test', 'current'])(
  'handles an older Coral without %s',
  async (intent) => {
    coral.transport = fakeManagementTransport({ activity: {} })
    const response = await post(intent, browser)
    expect(response.status).toBe(503)
    expect(await response.json()).toEqual({ error: 'Browser notifications are unavailable.' })
  },
)

it.each([
  ['WEB_PUSH_GONE', 410, 'This subscription has expired. Reload the page.'],
  ['WEB_PUSH_NOT_REGISTERED', 409, 'Turn notifications off. Then turn them on again.'],
  ['WEB_PUSH_REFUSED', 502, 'The push service cannot accept the test notification.'],
  ['WEB_PUSH_UNCONFIRMED', 502, 'No confirmation from the push service.'],
] as const)('reports %s without claiming delivery', async (reason, status, error) => {
  coral.transport = fakeManagementTransport({
    activity: {
      sendWebPushTest() {
        throw coralRefusal(Code.Unavailable, reason)
      },
    },
  })
  const response = await post('test', browser)
  expect(response.status).toBe(status)
  expect(await response.json()).toEqual({ error })
})

it.each([
  {
    reason: 'WEB_PUSH_DISABLED',
    code: Code.FailedPrecondition,
    status: 503,
    error: 'Browser notifications are unavailable.',
  },
  {
    reason: 'WEB_PUSH_HOST_NOT_ALLOWED',
    code: Code.InvalidArgument,
    status: 400,
    error: 'Your organization does not allow this push service.',
  },
  {
    reason: 'INVALID_WEB_PUSH_ENDPOINT',
    code: Code.InvalidArgument,
    status: 400,
    error: 'The push service needs a valid HTTPS address.',
  },
  {
    reason: 'INVALID_WEB_PUSH_KEYS',
    code: Code.InvalidArgument,
    status: 400,
    error: 'The browser notification keys are invalid.',
  },
])(
  'explains $reason without exposing the endpoint or keys',
  async ({ reason, code, status, error }) => {
    coral.transport = fakeManagementTransport({
      activity: {
        registerWebPush() {
          throw coralRefusal(code, reason)
        },
      },
    })
    const response = await post('register', browser)
    expect(response.status).toBe(status)
    expect(await response.json()).toEqual({ error })
  },
)

it('names the current requests and none of their text', async () => {
  coral.transport = fakeManagementTransport({
    activity: {
      async *readRequiredActionNotifications() {
        yield { id: 'work/approval/1', title: 'Billing needs approval', body: 'Ledger' }
        yield { id: 'work/connection/2', title: 'Connect your Ledger account' }
      },
    },
  })
  const response = await post('current')
  expect(response.status).toBe(200)
  expect(await response.json()).toEqual({ ids: ['work/approval/1', 'work/connection/2'] })
})

it.each([
  {
    case: 'a read that fails after its first request',
    status: 503,
    activity: {
      async *readRequiredActionNotifications() {
        yield { id: 'work/approval/1' }
        throw coralRefusal(Code.Unavailable, 'UNAVAILABLE')
      },
    },
  },
  {
    case: 'an older Coral whose first page is not the whole queue',
    status: 503,
    activity: {
      browseRequiredActions: () => ({
        actions: [{ notification: { id: 'work/approval/1' } }],
        actionCount: 2n,
      }),
    },
  },
])('names no request after $case', async ({ activity, status }) => {
  coral.transport = fakeManagementTransport({ activity })
  const response = await post('current')
  expect(response.status).toBe(status)
  expect(await response.json()).not.toHaveProperty('ids')
})

it('rejects an unknown notification intent', async () => {
  coral.transport = fakeManagementTransport({ activity: {} })
  const response = await post('unknown', browser)
  expect(response.status).toBe(400)
  expect(await response.json()).toEqual({ error: 'Invalid notification request.' })
})

it('rejects local deployments and hosted requests without a CSRF token', async () => {
  const req = new Request(url, {
    method: 'POST',
    headers: { origin },
    body: new URLSearchParams({ intent: 'key' }),
  })
  await expect(action(authRouteTestArgs(req.clone(), {}, null))).rejects.toMatchObject({
    status: 404,
  })
  await expect(
    action(authRouteTestArgs(req.clone(), {}, 'token', hostedRuntimeConfig)),
  ).rejects.toMatchObject({ status: 403 })
})

// The Service Worker holds no CSRF token, so it reads the queue with a GET.
const read = () => loader(authRouteTestArgs(new Request(url), {}, 'token', hostedRuntimeConfig))

it('names the current requests to the Service Worker, and none of their text', async () => {
  coral.transport = fakeManagementTransport({
    activity: {
      async *readRequiredActionNotifications() {
        yield { id: 'work/approval/1', title: 'Billing needs approval', body: 'Ledger' }
      },
    },
  })
  const response = await read()
  expect(response.status).toBe(200)
  expect(response.headers.get('cache-control')).toBe('no-store')
  expect(await response.json()).toEqual({ ids: ['work/approval/1'] })
})

it('names no request to the Service Worker after a read that fails', async () => {
  coral.transport = fakeManagementTransport({
    activity: {
      async *readRequiredActionNotifications() {
        yield { id: 'work/approval/1' }
        throw coralRefusal(Code.Unavailable, 'UNAVAILABLE')
      },
    },
  })
  const response = await read()
  expect(response.status).toBe(503)
  expect(await response.json()).not.toHaveProperty('ids')
})

it('has no queue for the Service Worker of a local deployment', async () => {
  await expect(loader(authRouteTestArgs(new Request(url), {}, null))).rejects.toMatchObject({
    status: 404,
  })
})

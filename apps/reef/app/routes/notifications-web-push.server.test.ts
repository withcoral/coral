import { Code } from '@connectrpc/connect'
import { beforeEach, expect, it, vi } from 'vitest'
import { csrfTokenForRequest } from '@/auth/csrf.server'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { hostedRuntimeConfig, requiredAuthConfig } from '@/auth/test-config'
import { coralRefusal, fakeManagementTransport } from '@/lib/management.test-support'
import { action } from './notifications-web-push'

const coral = vi.hoisted(() => ({ transport: undefined as unknown }))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => coral.transport,
}))

const origin = 'http://127.0.0.1:3000'
const url = `${origin}/notifications/web-push`
const saveSpy = vi.fn()
const removeSpy = vi.fn()
const testSpy = vi.fn()

beforeEach(() => {
  vi.resetAllMocks()
  coral.transport = fakeManagementTransport({
    notifications: {
      saveWebPushSubscription: (req) => {
        saveSpy(req.endpoint, req.p256dh, req.auth)
        return { subscriptionId: 'sub-1', endpoint: req.endpoint }
      },
      removeWebPushSubscription: (req) => {
        removeSpy(req.endpoint)
        return { removed: true }
      },
      sendTestWebPushNotification: (req) => {
        testSpy(req.endpoint)
        return {}
      },
    },
  })
})

async function post(fields: Record<string, string>) {
  const form = new FormData()
  for (const [key, value] of Object.entries(fields)) form.set(key, value)
  const response = await action(
    authRouteTestArgs(
      new Request(url, { method: 'POST', headers: { origin }, body: form }),
      {},
      null,
    ),
  )
  return { status: response.status, body: (await response.json()) as Record<string, unknown> }
}

// Catches: subscription save/remove/test failing to cross the resource route to Coral.
it('forwards save, remove, and test intents to Coral', async () => {
  const saved = await post({
    intent: 'save',
    endpoint: 'https://fcm.googleapis.com/fcm/send/a',
    p256dh: 'pub-key',
    auth: 'auth-secret',
  })
  expect(saved).toEqual({ status: 200, body: { ok: true, intent: 'save' } })
  expect(saveSpy).toHaveBeenCalledExactlyOnceWith(
    'https://fcm.googleapis.com/fcm/send/a',
    'pub-key',
    'auth-secret',
  )

  const tested = await post({
    intent: 'test',
    endpoint: 'https://fcm.googleapis.com/fcm/send/a',
  })
  expect(tested).toEqual({ status: 200, body: { ok: true, intent: 'test' } })
  expect(testSpy).toHaveBeenCalledExactlyOnceWith('https://fcm.googleapis.com/fcm/send/a')

  const removed = await post({
    intent: 'remove',
    endpoint: 'https://fcm.googleapis.com/fcm/send/a',
  })
  expect(removed).toEqual({ status: 200, body: { ok: true, intent: 'remove' } })
  expect(removeSpy).toHaveBeenCalledExactlyOnceWith('https://fcm.googleapis.com/fcm/send/a')
})

// Catches: disallowed push host refusal losing its clear reason on the way to Reef.
it('surfaces Coral refusal reasons for disallowed push hosts and disabled Web Push', async () => {
  coral.transport = fakeManagementTransport({
    notifications: {
      saveWebPushSubscription: () => {
        throw coralRefusal(Code.InvalidArgument, 'PUSH_HOST_NOT_ALLOWED')
      },
      sendTestWebPushNotification: () => {
        throw coralRefusal(Code.FailedPrecondition, 'WEB_PUSH_UNAVAILABLE')
      },
    },
  })

  const disallowed = await post({
    intent: 'save',
    endpoint: 'https://evil.example/push',
    p256dh: 'k',
    auth: 'a',
  })
  expect(disallowed).toEqual({
    status: 400,
    body: { ok: false, error: 'Coral does not allow this browser push service host.' },
  })

  const disabled = await post({
    intent: 'test',
    endpoint: 'https://fcm.googleapis.com/fcm/send/a',
  })
  expect(disabled).toEqual({
    status: 409,
    body: { ok: false, error: 'Browser notifications are not available in this deployment.' },
  })
})

// Catches: ADR 0046 regression when a mutation hits an older Coral lacking NotificationService.
it('maps UNIMPLEMENTED from an older Coral to the unavailable message', async () => {
  coral.transport = fakeManagementTransport({})
  const result = await post({
    intent: 'save',
    endpoint: 'https://fcm.googleapis.com/fcm/send/a',
    p256dh: 'k',
    auth: 'a',
  })
  expect(result).toEqual({
    status: 409,
    body: { ok: false, error: 'Browser notifications are not available in this deployment.' },
  })
})

// Catches: unknown intents reaching Coral.
it('rejects unknown intents with 400', async () => {
  const form = new FormData()
  form.set('intent', 'unknown')
  await expect(
    action(
      authRouteTestArgs(
        new Request(url, { method: 'POST', headers: { origin }, body: form }),
        {},
        null,
      ),
    ),
  ).rejects.toMatchObject({ status: 400 })
})

// Catches: browser Web Push mutations bypassing CSRF protection in authenticated deployments.
it('enforces CSRF tokens in authenticated mode before calling NotificationService', async () => {
  const publicOrigin = new URL(requiredAuthConfig.publicUrl).origin
  const hostedUrl = `${publicOrigin}/notifications/web-push`
  const session = {
    accessToken: 'test-coral-token',
    expiresAt: 4_102_444_800,
    handle: 'coral_ws_test-session',
    sessionExpiresAt: 4_102_444_800,
  }
  const { setCookie, token } = await csrfTokenForRequest(
    new Request(hostedUrl),
    requiredAuthConfig,
    session,
  )
  const csrfCookie = setCookie!.split(';', 1)[0]!

  const postHosted = (fields: Record<string, string>, cookie?: string) => {
    const form = new FormData()
    for (const [key, value] of Object.entries(fields)) form.set(key, value)
    const headers: Record<string, string> = { origin: publicOrigin }
    if (cookie) headers.cookie = cookie
    return action(
      authRouteTestArgs(
        new Request(hostedUrl, { method: 'POST', headers, body: form }),
        {},
        session.accessToken,
        hostedRuntimeConfig,
      ),
    )
  }

  for (const invalid of [
    postHosted({ intent: 'remove', endpoint: 'https://fcm.googleapis.com/fcm/send/a' }),
    postHosted(
      { intent: 'remove', endpoint: 'https://fcm.googleapis.com/fcm/send/a', csrf: 'wrong-token' },
      csrfCookie,
    ),
  ]) {
    await expect(invalid).rejects.toMatchObject({ status: 403 })
  }
  expect(removeSpy).not.toHaveBeenCalled()

  const valid = await postHosted(
    { intent: 'remove', endpoint: 'https://fcm.googleapis.com/fcm/send/a', csrf: token },
    csrfCookie,
  )
  expect(valid.status).toBe(200)
  expect(removeSpy).toHaveBeenCalledExactlyOnceWith('https://fcm.googleapis.com/fcm/send/a')
})

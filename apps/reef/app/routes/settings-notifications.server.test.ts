import { Code, ConnectError } from '@connectrpc/connect'
import { beforeEach, expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { fakeManagementTransport } from '@/lib/management.test-support'
import { loader } from './settings-notifications'

const coral = vi.hoisted(() => ({ transport: undefined as unknown }))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => coral.transport,
}))

const url = 'https://reef.example/settings/notifications'
const load = () => loader(authRouteTestArgs(new Request(url), {}, null))

beforeEach(() => {
  vi.resetAllMocks()
})

// Catches: VAPID public key not reaching the Notifications page when Web Push is enabled.
it('returns availability and VAPID public key when Coral offers Web Push', async () => {
  coral.transport = fakeManagementTransport({
    notifications: {
      getWebPushSettings: () => ({ available: true, vapidPublicKey: 'vapid-pub-123' }),
    },
  })
  const result = await load()
  expect(result.data.webPush).toEqual({ available: true, vapidPublicKey: 'vapid-pub-123' })
})

// Catches: Coral reporting Web Push unavailable exposing a broken switch.
it('reports unavailable when Coral reports Web Push disabled', async () => {
  coral.transport = fakeManagementTransport({
    notifications: {
      getWebPushSettings: () => ({ available: false, vapidPublicKey: '' }),
    },
  })
  const result = await load()
  expect(result.data.webPush).toEqual({ available: false, vapidPublicKey: null })
})

// Catches: ADR 0046 regression where Reef crashes against a Coral one release back
// that lacks NotificationService.
it('treats UNIMPLEMENTED from an older Coral as notifications unavailable without failing', async () => {
  coral.transport = fakeManagementTransport({})
  const result = await load()
  expect(result.data.webPush).toEqual({ available: false, vapidPublicKey: null })
})

// Catches: real auth or outage errors being swallowed as unavailable.
it.each<[Code, number]>([
  [Code.PermissionDenied, 403],
  [Code.Unavailable, 503],
])('propagates Coral %s errors as HTTP %i through managementFailure', async (code, status) => {
  coral.transport = fakeManagementTransport({
    notifications: {
      getWebPushSettings: () => {
        throw new ConnectError('coral error', code)
      },
    },
  })
  const failure: unknown = await load().catch((error: unknown) => error)
  expect(failure).toMatchObject({ status })
})

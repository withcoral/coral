import { expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { hostedRuntimeConfig, requiredAuthConfig } from '@/auth/test-config'
import { streamEvents } from '@/lib/activity-events'
import { activityChanges } from '@/lib/activity-stream.test-support'
import { fakeManagementTransport, type ManagementHandlers } from '@/lib/management.test-support'
import { action } from './activity-notifications'

it('refuses the local notification stream even for a signed-in user on a hosted deployment', async () => {
  const origin = requiredAuthConfig.publicUrl
  const request = new Request(`${origin}/activity/notifications`, {
    method: 'POST',
    headers: { origin },
  })
  await expect(async () =>
    action(authRouteTestArgs(request, {}, 'token', hostedRuntimeConfig)),
  ).rejects.toMatchObject({ status: 404 })
})

const coral = vi.hoisted(() => ({ transport: undefined as unknown }))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => coral.transport,
}))

function observe(activity: ManagementHandlers['activity'], signal?: AbortSignal) {
  coral.transport = fakeManagementTransport({ activity })
  const origin = 'http://127.0.0.1:5173'
  const request = new Request(`${origin}/activity/notifications`, {
    method: 'POST',
    headers: { origin },
    signal,
  })
  return streamEvents(action(authRouteTestArgs(request, {}, null)))
}

const first = {
  id: 'alpha/approval/1',
  title: 'Agent needs approval',
  body: 'Mail: mail.send · Alpha',
  actionPath: '/workspaces/alpha/approvals/1',
  delaySeconds: 0n,
}
const second = {
  id: 'beta/connection/2',
  title: 'Connect your Mail account',
  body: 'Beta',
  actionPath: '/workspaces/beta/accounts/mail',
  delaySeconds: 10n,
}

it('finishes one snapshot before reading a change that arrived during it', async () => {
  const changes = activityChanges()
  let changed = false
  const events = observe({
    watchActivity: changes.watch,
    async *readRequiredActionNotifications() {
      if (changed) {
        yield second
        return
      }
      yield first
      changed = true
      changes.emit()
      yield second
    },
  })
  try {
    expect((await events.next()).value).toEqual({
      kind: 'notifications',
      notifications: [
        { ...first, delaySeconds: 0 },
        { ...second, delaySeconds: 10 },
      ],
    })
    expect((await events.next()).value).toEqual({
      kind: 'notifications',
      notifications: [{ ...second, delaySeconds: 10 }],
    })
  } finally {
    await events.return(undefined)
  }
})

it('discards a partial snapshot on stream failure', async () => {
  const changes = activityChanges()
  let refreshing = false
  const events = observe({
    watchActivity: changes.watch,
    async *readRequiredActionNotifications() {
      yield first
      if (refreshing) throw new Error('lost the snapshot')
      yield second
    },
  })
  try {
    expect((await events.next()).value).toMatchObject({ kind: 'notifications' })
    refreshing = true
    changes.emit()
    expect((await events.next()).value).toEqual({ kind: 'unavailable' })
    expect((await events.next()).done).toBe(true)
  } finally {
    await events.return(undefined)
  }
})

it.each(['complete', 'partial', 'no summaries'] as const)(
  'uses an older Coral queue only when one page is complete (%s)',
  async (page) => {
    const changes = activityChanges()
    const events = observe({
      watchActivity: changes.watch,
      browseRequiredActions: () => ({
        actionCount: page === 'partial' ? 2n : 1n,
        actions: [
          page === 'no summaries' ? {} : { notification: first, run: { intent: 'Private goal' } },
        ],
        nextAfter: page === 'partial' ? 'more' : '',
      }),
    })
    try {
      expect((await events.next()).value).toEqual(
        page === 'complete'
          ? { kind: 'notifications', notifications: [{ ...first, delaySeconds: 0 }] }
          : { kind: 'unavailable' },
      )
    } finally {
      await events.return(undefined)
    }
  },
)

it('cancels the snapshot when the local reader disconnects mid-read', async () => {
  const changes = activityChanges()
  const controller = new AbortController()
  let started!: () => void
  const reading = new Promise<void>((resolve) => {
    started = resolve
  })
  const events = observe(
    {
      watchActivity: changes.watch,
      async *readRequiredActionNotifications(_, { signal }) {
        yield first
        const aborted = new Promise<void>((resolve) =>
          signal.addEventListener('abort', () => resolve(), { once: true }),
        )
        started()
        await aborted
      },
    },
    controller.signal,
  )
  const result = events.next()
  await reading
  controller.abort()
  expect((await result).done).toBe(true)
})

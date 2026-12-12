import { expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { hostedRuntimeConfig, requiredAuthConfig } from '@/auth/test-config'
import { streamEvents } from '@/lib/activity-stream'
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

function observe(activity: ManagementHandlers['activity']) {
  coral.transport = fakeManagementTransport({ activity })
  const origin = 'http://127.0.0.1:5173'
  const request = new Request(`${origin}/activity/notifications`, {
    method: 'POST',
    headers: { origin },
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
  actionPath: '/workspaces/beta/providers/mail/accounts',
  delaySeconds: 10n,
}

it('sends one complete list across workspaces with only the safe fields from Coral', async () => {
  const changes = activityChanges()
  const events = observe({
    watchActivity: changes.watch,
    browseRequiredActions: ({ after, workspace }) => {
      if (workspace) throw new Error('Restricted to one workspace')
      return after === 'page2'
        ? { actionCount: 2n, setRevision: 'both', actions: [{ notification: second }] }
        : {
            actionCount: 2n,
            setRevision: 'both',
            actions: [{ notification: first, run: { intent: 'Private goal' } }],
            nextAfter: 'page2',
          }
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
  } finally {
    await events.return(undefined)
  }
})

it.each([
  'failed page',
  'missing summary',
  'empty continuation',
  'short list',
  'duplicate',
  'changed total',
  'repeated page shift',
  'missing first revision',
  'missing continuation revision',
] as const)('ends the stream without publishing removals on a %s', async (fault) => {
  const changes = activityChanges()
  let refreshing = false
  const events = observe({
    watchActivity: changes.watch,
    browseRequiredActions: ({ after }) => {
      if (!refreshing)
        return { actionCount: 2n, actions: [{ notification: first }, { notification: second }] }
      if (fault === 'short list') return { actionCount: 2n, actions: [{ notification: first }] }
      const page = { actionCount: 2n, setRevision: 'first-and-second' }
      if (!after)
        return {
          ...page,
          setRevision: fault === 'missing first revision' ? '' : page.setRevision,
          actions: [{ notification: first }],
          nextAfter: 'next',
        }
      switch (fault) {
        case 'failed page':
          throw new Error('read failed')
        case 'missing summary':
          return { ...page, actions: [{}] }
        case 'empty continuation':
          return { ...page, actions: [], nextAfter: 'more' }
        case 'duplicate':
          return { ...page, actions: [{ notification: first }] }
        case 'changed total':
          return { ...page, actionCount: 3n, actions: [{ notification: second }] }
        case 'missing first revision':
        case 'missing continuation revision':
          return { actionCount: 2n, actions: [{ notification: second }] }
        case 'repeated page shift':
          // On every scan, the second request moves ahead of the cursor
          // and a third replaces the first. Both scans miss the second.
          return {
            actionCount: 2n,
            setRevision: 'second-and-third',
            actions: [{ notification: { ...second, id: 'beta/connection/3' } }],
          }
      }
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

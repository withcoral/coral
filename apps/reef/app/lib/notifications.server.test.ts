import { expect, it, vi } from 'vitest'
import { LEASE_MS } from './activity-events'
import { fakeManagement } from './management.test-support'
import { currentNotifications } from './notifications.server'

it('keeps the Desktop lease alive while waiting for the first notification', async () => {
  vi.useFakeTimers()
  const { activity } = fakeManagement({
    activity: {
      async *readRequiredActionNotifications() {
        await new Promise((resolve) => setTimeout(resolve, LEASE_MS + 1000))
        yield { id: 'work/approval/1' }
      },
    },
  })
  const snapshot = currentNotifications(activity, new AbortController().signal)
  try {
    for (let elapsed = 0; elapsed < LEASE_MS; elapsed += 5000) {
      const next = snapshot.next()
      await vi.advanceTimersByTimeAsync(5000)
      expect(await next).toEqual({ done: false, value: { kind: 'heartbeat' } })
    }
    const completed = snapshot.next()
    await vi.advanceTimersByTimeAsync(1000)
    expect(await completed).toMatchObject({
      done: true,
      value: { kind: 'notifications', notifications: [{ id: 'work/approval/1' }] },
    })
  } finally {
    vi.useRealTimers()
  }
})

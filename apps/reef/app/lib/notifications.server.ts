import { Code, ConnectError } from '@connectrpc/connect'
import type { ActivityRequiredActionNotification } from '@/generated/coral/management/v1/activity_pb'
import { type ActivityNotification, type ActivityNotificationsValue } from './activity-events'
import { STREAM_LIFETIME_MS, withHeartbeats } from './activity-stream.server'
import type { ManagementApi } from './management.server'

/** Each stream is one snapshot. Only its successful end can remove requests. */
export async function readSnapshot(activity: ManagementApi['activity'], signal: AbortSignal) {
  const notifications: ActivityNotification[] = []
  function append(item: ActivityRequiredActionNotification | undefined) {
    if (!item?.id) throw new Error('Missing notification summary')
    const { id, title, body, actionPath, delaySeconds } = item
    notifications.push({ id, title, body, actionPath, delaySeconds: Number(delaySeconds) })
  }
  try {
    // A read can outlast the routine reconnect. Bound a stalled call even
    // while our own heartbeats are keeping Desktop connected.
    const snapshot = activity.readRequiredActionNotifications(
      {},
      { signal, timeoutMs: 2 * STREAM_LIFETIME_MS },
    )
    for await (const item of snapshot) append(item)
  } catch (error) {
    if (
      notifications.length ||
      !(error instanceof ConnectError) ||
      error.code !== Code.Unimplemented
    )
      throw error
    // An older Coral can only confirm a complete list in a single queue read.
    const page = await activity.browseRequiredActions({ pageSize: 100 }, { signal })
    if (page.nextAfter || BigInt(page.actions.length) !== page.actionCount)
      throw new Error('Incomplete notification list', { cause: error })
    for (const action of page.actions) append(action.notification)
  }
  return notifications
}

/** Coral releases its snapshot before sending anything. Keep Desktop's lease
 * alive during that read, without publishing any part of an unfinished list. */
export function currentNotifications(
  activity: ManagementApi['activity'],
  signal: AbortSignal,
): AsyncGenerator<{ kind: 'heartbeat' }, ActivityNotificationsValue> {
  return withHeartbeats(
    readSnapshot(activity, signal).then((notifications) => ({
      kind: 'notifications' as const,
      notifications,
    })),
  )
}

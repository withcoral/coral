import { isDeepStrictEqual } from 'node:util'
import type { ActivityNotification } from './activity-live-types'
import type { ManagementApi } from './management.server'

/** Each page has its own snapshot. A request can move ahead of the cursor
 * while another takes its place, even when the count stays the same. Confirm
 * a paged list before publishing it. Any failed read ends the stream so the
 * reader keeps its last complete list until it reconnects. */
export async function currentNotifications(
  activity: ManagementApi['activity'],
  signal: AbortSignal,
) {
  const { notifications, paged } = await readList(activity, signal)
  if (paged) {
    const confirmation = await readList(activity, signal)
    if (!isDeepStrictEqual(notifications, confirmation.notifications))
      throw new Error('Required actions changed between pages')
  }
  return notifications
}

async function readList(activity: ManagementApi['activity'], signal: AbortSignal) {
  const notifications: ActivityNotification[] = []
  const ids = new Set<string>()
  let after = ''
  let total: bigint | undefined
  for (;;) {
    const page = await activity.browseRequiredActions({ after, pageSize: 100 }, { signal })
    total ??= page.actionCount
    if (page.actionCount !== total || (page.nextAfter && page.actions.length === 0))
      throw new Error('Inconsistent required actions page')
    for (const { notification } of page.actions) {
      // An older Coral can serve the queue without notification summaries.
      if (!notification?.id || ids.has(notification.id))
        throw new Error('Missing or duplicate notification')
      const { id, title, body, actionPath, delaySeconds } = notification
      ids.add(id)
      notifications.push({ id, title, body, actionPath, delaySeconds: Number(delaySeconds) })
    }
    if (!page.nextAfter) break
    if (BigInt(notifications.length) >= total || page.nextAfter === after)
      throw new Error('Invalid required actions cursor')
    after = page.nextAfter
  }
  if (BigInt(notifications.length) !== total) throw new Error('Incomplete notification list')
  return { notifications, paged: after !== '' }
}

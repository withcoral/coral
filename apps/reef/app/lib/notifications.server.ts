import type { ActivityNotification } from './activity-live-types'
import type { ManagementApi } from './management.server'

/** Each page has its own snapshot. A matching revision puts every page in
 * the same request set. Distinct IDs and the total then prove full coverage
 * even when a request changes position. */
export async function currentNotifications(
  activity: ManagementApi['activity'],
  signal: AbortSignal,
) {
  const notifications: ActivityNotification[] = []
  const ids = new Set<string>()
  let after = ''
  let total: bigint | undefined
  let revision: string | undefined
  for (;;) {
    const page = await activity.browseRequiredActions({ after, pageSize: 100 }, { signal })
    revision ??= page.setRevision
    if (page.setRevision !== revision || (page.nextAfter && !revision))
      throw new Error('Cannot confirm the required action set across pages')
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
  return notifications
}

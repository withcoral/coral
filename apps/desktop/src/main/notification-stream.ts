import {
  LEASE_MS,
  RETRY_MS,
  streamEvents,
  type ActivityNotification,
  type ActivityNotificationsValue,
} from '../../../reef/app/lib/activity-events'

function isNotification(item: ActivityNotification) {
  return (
    item &&
    typeof item.id === 'string' &&
    item.id.length > 0 &&
    typeof item.title === 'string' &&
    typeof item.body === 'string' &&
    typeof item.actionPath === 'string' &&
    Number.isSafeInteger(item.delaySeconds) &&
    item.delaySeconds >= 0
  )
}

/** Only a complete list resumes display. Stopping, even during a retry,
 * leaves the previous list with its owner until Reef is available again. */
export function followNotifications(
  reef: string,
  notifications: { replace(list: ActivityNotification[]): void; pause(): void },
) {
  let stopped = false
  let attempt: AbortController
  let timer: NodeJS.Timeout

  async function connect() {
    attempt = new AbortController()
    const renew = () => {
      clearTimeout(timer)
      timer = setTimeout(() => attempt.abort(), LEASE_MS)
    }
    renew()
    let delay = RETRY_MS
    try {
      const response = await fetch(new URL('/activity/notifications', reef), {
        method: 'POST',
        headers: { Origin: reef },
        redirect: 'error',
        signal: attempt.signal,
      })
      for await (const event of streamEvents<ActivityNotificationsValue>(response)) {
        attempt.signal.throwIfAborted()
        renew()
        if (event.kind === 'heartbeat') continue
        if (event.kind === 'reconnect') {
          delay = 0
          break
        }
        if (
          event.kind !== 'notifications' ||
          !Array.isArray(event.notifications) ||
          !event.notifications.every(isNotification)
        )
          break
        notifications.replace(event.notifications)
      }
    } catch {
      // A failed read, a lost connection and a malformed event all pause display.
    } finally {
      attempt.abort()
      if (!stopped) {
        clearTimeout(timer)
        notifications.pause()
        timer = setTimeout(() => void connect(), delay)
      }
    }
  }

  void connect()
  return () => {
    stopped = true
    clearTimeout(timer)
    attempt.abort()
    notifications.pause()
  }
}

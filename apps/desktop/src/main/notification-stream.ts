import type { ActionNotification } from './notifications'

// As in Reef, three missed five-second heartbeats mean a lost connection.
const LEASE_MS = 15_000
const RETRY_MS = 2000

/** Reef writes a single JSON data line per event. Only the blank line
 * completes it, even if the connection ends with valid JSON. */
async function* events(response: Response) {
  if (
    !response.ok ||
    !response.headers.get('content-type')?.startsWith('text/event-stream') ||
    !response.body
  )
    throw new Error('Notification stream unavailable')
  const decoder = new TextDecoder()
  let pending = ''
  for await (const chunk of response.body) {
    pending += decoder.decode(chunk, { stream: true })
    let end: number
    while ((end = pending.indexOf('\n\n')) !== -1) {
      const data = pending
        .slice(0, end)
        .split('\n')
        .find((line) => line.startsWith('data:'))
      pending = pending.slice(end + 2)
      if (!data) throw new Error('Missing notification event')
      yield JSON.parse(data.slice(5))
    }
  }
}

function isNotification(item: ActionNotification) {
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
  notifications: { replace(list: ActionNotification[]): void; pause(): void },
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
      for await (const event of events(response)) {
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

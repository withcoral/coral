// Reef and Electron read the same events. Keep this file independent of the browser and Reef's UI.
/** Coral heartbeats every 5 seconds. Three missed heartbeats end the authorized view. */
export const LEASE_MS = 15_000
export const RETRY_MS = 2000

export interface ActivityNotification {
  id: string
  title: string
  body: string
  actionPath: string
  delaySeconds: number
}
export type ActivityNotificationsValue = {
  kind: 'notifications'
  notifications: ActivityNotification[]
}
/** One stream's server-sent events. A stream carries only its own value kind. */
export type ActivityStreamEvent<Value extends { kind: string }> =
  | Value
  | { kind: 'heartbeat' }
  | { kind: 'unavailable' }
  // The stream reached its lifetime bound; the browser replaces it at once.
  | { kind: 'reconnect' }
  // The browser session no longer authorizes observation; the reader must sign in again.
  | { kind: 'sessionExpired' }

/** A blank line completes an SSE event. Never publish a truncated final frame. */
export async function* streamEvents<Value extends { kind: string }>(
  response: Response,
): AsyncGenerator<ActivityStreamEvent<Value>> {
  if (
    !response.ok ||
    !response.headers.get('content-type')?.startsWith('text/event-stream') ||
    !response.body
  )
    throw new Error('Activity unavailable')
  const reader = response.body.getReader()
  const decoder = new TextDecoder()
  let pending = ''
  let data: string[] = []
  try {
    while (true) {
      const { value, done } = await reader.read()
      if (done) return
      pending += decoder.decode(value, { stream: true })
      let end: number
      while ((end = pending.indexOf('\n')) >= 0) {
        const line = pending.slice(0, end).replace(/\r$/, '')
        pending = pending.slice(end + 1)
        if (line === '') {
          if (data.length) yield JSON.parse(data.join('\n')) as ActivityStreamEvent<Value>
          data = []
        } else if (line === 'data' || line.startsWith('data:')) {
          data.push(line.slice(5).replace(/^ /, ''))
        }
      }
    }
  } finally {
    await reader.cancel()
  }
}

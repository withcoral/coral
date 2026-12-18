import type { ActivityNotification } from '../../../reef/app/lib/activity-events'
import { navigationDecision } from './content-policy'

interface NativeNotification {
  show(): void
  close(): void
  once(event: 'click' | 'failed', listener: () => void): void
}

type Display =
  | { kind: 'pending' }
  | { kind: 'active'; native: NativeNotification }
  // A failed or withdrawn attempt counts until the request leaves the list.
  | { kind: 'finished' }

interface Entry {
  firstSeen: number
  request: ActivityNotification
  display: Display
}

export function createNotifications(deps: {
  create: (options: { title: string; body: string }) => NativeNotification
  open: (url: string) => void
  reef: () => string | null
  failed: () => void
  /** The count of requests that wait after their notification was due. */
  waiting: (count: number) => void
}) {
  const current = new Map<string, Entry>()
  // The single window follows the last click, even while Reef restarts.
  let pendingPath: string | undefined

  function openPending() {
    const reef = deps.reef()
    if (!reef || !pendingPath) return
    const url = URL.parse(pendingPath, reef)
    pendingPath = undefined
    if (url && navigationDecision(url.href, reef) === 'allow') deps.open(url.href)
  }

  function showConfirmed(connectedAt: number) {
    let next = Infinity
    for (const entry of current.values()) {
      if (entry.display.kind !== 'pending') continue
      const { title, body, delaySeconds } = entry.request
      const due = entry.firstSeen + delaySeconds * 1000
      // A list can take longer to read than the delay. Only a stream opened
      // after the delay can confirm a pending request. Agent requests are immediate.
      if (delaySeconds > 0 && due > connectedAt) {
        next = Math.min(next, due)
        continue
      }
      const failed = () => {
        entry.display = { kind: 'finished' }
        deps.failed()
      }
      try {
        const native = deps.create({ title, body })
        entry.display = { kind: 'active', native }
        native.once('failed', failed)
        native.once('click', () => {
          const { actionPath } = entry.request
          if (!actionPath.startsWith('/')) return
          pendingPath = actionPath
          openPending()
        })
        native.show()
      } catch {
        failed()
      }
    }
    return next
  }

  function close(entry: Entry) {
    if (entry.display.kind !== 'active') return
    try {
      entry.display.native.close()
    } catch {
      // Some platforms cannot withdraw a delivered notification.
    }
    entry.display = { kind: 'finished' }
  }

  function stop() {
    for (const entry of current.values()) close(entry)
  }

  /** Return the time until the next pending request needs a fresh list. */
  function replace(list: ActivityNotification[], connectedAt: number) {
    const now = Date.now()
    const ids = new Set(list.map(({ id }) => id))
    for (const [id, entry] of current) {
      if (ids.has(id)) continue
      current.delete(id)
      close(entry)
    }
    for (const request of list) {
      const entry = current.get(request.id)
      if (entry) entry.request = request
      else current.set(request.id, { request, firstSeen: now, display: { kind: 'pending' } })
    }
    const next = showConfirmed(connectedAt)
    let waiting = 0
    for (const { display } of current.values()) if (display.kind !== 'pending') waiting += 1
    deps.waiting(waiting)
    return next === Infinity ? undefined : Math.max(0, next - now)
  }

  return { replace, stop, openPending }
}

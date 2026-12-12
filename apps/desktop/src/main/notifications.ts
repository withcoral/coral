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
}) {
  const current = new Map<string, Entry>()
  let timer: NodeJS.Timeout | undefined
  // The single window follows the last click, even while Reef restarts.
  let pendingPath: string | undefined

  function openPending() {
    const reef = deps.reef()
    if (!reef || !pendingPath) return
    const url = URL.parse(pendingPath, reef)
    pendingPath = undefined
    if (url && navigationDecision(url.href, reef) === 'allow') deps.open(url.href)
  }

  function showDue(now: number) {
    let next = Infinity
    for (const entry of current.values()) {
      if (entry.display.kind !== 'pending') continue
      const { title, body, delaySeconds } = entry.request
      const due = entry.firstSeen + delaySeconds * 1000
      if (due > now) {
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
    if (next < Infinity) timer = setTimeout(() => showDue(Date.now()), next - now)
  }

  function pause() {
    clearTimeout(timer)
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
    pause()
    for (const entry of current.values()) close(entry)
  }

  function replace(list: ActivityNotification[]) {
    pause()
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
    showDue(now)
  }

  return { replace, pause, stop, openPending }
}

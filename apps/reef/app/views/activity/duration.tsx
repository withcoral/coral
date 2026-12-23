import { Elapsed } from '@/wax/components/elapsed'
import type { ActivityRow } from './types'

/**
 * A duration in the unit that reads best: milliseconds under a second, tenths of a second
 * under ten seconds, whole seconds under a minute, then minutes and seconds, hours and
 * minutes, or days and hours. Each unit rounds down, so it never shows time that has not
 * passed yet. A counting duration ticks once a second, so it starts in whole seconds. The
 * exact nanoseconds stay with the caller.
 */
export function duration(nanos: string | number, { counting = false } = {}) {
  const ms = Math.max(0, Number(nanos) / 1_000_000)
  if (!counting && ms < 1) return ms === 0 ? '0ms' : '<1ms'
  if (!counting && ms < 1000) return `${Math.floor(ms)}ms`
  if (!counting && ms < 10_000) return `${(Math.floor(ms / 100) / 10).toFixed(1)}s`
  if (ms < 60_000) return `${Math.floor(ms / 1000)}s`
  if (ms < 3_600_000) return `${Math.floor(ms / 60_000)}m ${Math.floor(ms / 1000) % 60}s`
  if (ms < 86_400_000) return `${Math.floor(ms / 3_600_000)}h ${Math.floor(ms / 60_000) % 60}m`
  return `${Math.floor(ms / 86_400_000)}d ${Math.floor(ms / 3_600_000) % 24}h`
}

/**
 * A duration for a chart's axis and exact readings, from milliseconds: whole milliseconds
 * under a second, hundredths of a second under ten seconds, tenths under a minute, then as
 * `duration` reads.
 */
export function preciseDuration(milliseconds: number) {
  const ms = Math.max(0, milliseconds)
  if (ms < 1000) return `${Math.round(ms)}ms`
  if (ms < 60_000) return `${(ms / 1000).toFixed(ms < 10_000 ? 2 : 1)}s`
  return duration(ms * 1_000_000)
}

/**
 * A tick's time from the start of the axis. It keeps its minutes after a day, which `duration`
 * drops, or every tick of a view inside one hour would read the same.
 */
export function axisOffset(milliseconds: number) {
  const days = Math.floor(milliseconds / 86_400_000)
  if (days < 1) return preciseDuration(milliseconds)
  const minutes = Math.floor(milliseconds / 60_000)
  return `${days}d ${Math.floor(minutes / 60) % 24}h ${minutes % 60}m`
}

/**
 * How long `row` took, in nanoseconds: what Coral measured, else from its start to its end.
 * Null for an Event, and for a record with neither.
 */
export function recordNanos(row: ActivityRow): number | null {
  if ('durationNanos' in row) return Number(row.durationNanos)
  const end = row.kind === 'task' ? row.endedAt : row.kind === 'tool' ? row.completedAt : null
  return end ? Math.max(0, Date.parse(end) - Date.parse(row.startedAt)) * 1_000_000 : null
}

/**
 * Milliseconds from an open Task's start to its latest recorded activity. Null for any other
 * record, for a Task that has recorded nothing since it started, and for a server that does
 * not say.
 */
export function openTaskElapsed(row: ActivityRow): number | null {
  if (row.kind !== 'task' || row.endedAt || !row.lastActivityAt) return null
  const span = Date.parse(row.lastActivityAt) - Date.parse(row.startedAt)
  return span > 0 ? span : null
}

/** A duration that counts up while its work runs. */
export function ElapsedDuration({
  milliseconds,
  running,
}: {
  milliseconds: number
  running: boolean
}) {
  return (
    <Elapsed milliseconds={milliseconds} running={running}>
      {(value) => duration(value * 1_000_000, { counting: running })}
    </Elapsed>
  )
}

/**
 * The duration of a record that Coral times by its start and end alone, such as a Task. With
 * no recorded end, it says why instead of counting from the clock.
 */
export function RecordedDuration({
  startedAt,
  endedAt,
  ongoing,
}: {
  startedAt: string
  endedAt: string | null
  /** Coral's record says the work goes on. */
  ongoing: boolean
}) {
  if (!endedAt) return ongoing ? 'In progress' : 'End time unknown'
  return duration(Math.max(0, Date.parse(endedAt) - Date.parse(startedAt)) * 1_000_000)
}

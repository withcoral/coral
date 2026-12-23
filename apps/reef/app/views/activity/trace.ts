import {
  missingWindows,
  traceChildren,
  traceReadable,
  traceRecord,
  type ActivityTraceStore,
} from '@/lib/activity-trace'
import type { Interval } from '@/wax/components/timeline'
import { expandable, recordParents, type ActivityStop } from './navigation'
import { rowStatus } from './record'
import type { ActivityPage, ActivityRow } from './types'

/** A record with a place of its own in a waterfall: everything but a Run's Events. */
export type SpanRow = Exclude<ActivityRow, { kind: 'output' }>
/** A Run's Event. A waterfall shows it as a mark on its Run. */
export type EventRow = Extract<ActivityRow, { kind: 'output' }>
type CallRow = Extract<ActivityRow, { kind: 'invocation' }>
type RunRow = Extract<ActivityRow, { kind: 'run' }>

/**
 * How a record's interval ends. `ongoing` only when Coral's record says the work goes on:
 * a missing end alone is `unknown`, never evidence of work.
 */
export type SpanEnd = { kind: 'ended'; at: number } | { kind: 'ongoing' } | { kind: 'unknown' }

const at = (instant: string) => Date.parse(instant)

/** The instant Coral recorded `row` ending, if any. */
export function recordEnd(row: SpanRow): string | null {
  return row.kind === 'tool' ? row.completedAt : row.endedAt
}

/** Coral's record says the work goes on. */
export function isOngoing(row: SpanRow) {
  switch (row.kind) {
    case 'task':
      return !row.endedAt && row.outcome === 'open'
    case 'run':
      return row.state === 'running'
    case 'invocation':
      return row.state === 'pending' || row.state === 'dispatching'
    case 'tool':
      return false
  }
}

/**
 * When `row` starts and how it ends, in epoch milliseconds. A Run starts when Coral
 * accepted it and a tool call when Coral admitted it, so both include their waiting.
 */
export function spanOf(row: SpanRow): { start: number; end: SpanEnd } {
  const end = recordEnd(row)
  return {
    start: at(row.startedAt),
    end: end
      ? { kind: 'ended', at: Math.max(at(end), at(row.startedAt)) }
      : isOngoing(row)
        ? { kind: 'ongoing' }
        : { kind: 'unknown' },
  }
}

/**
 * The part of a tool call spent before Coral sent it upstream, from its start. `to` is
 * null while it still waits. Undefined when it never waited.
 */
export function waitOf(row: CallRow): { from: number; to: number | null } | undefined {
  const from = at(row.startedAt)
  if (row.dispatchedAt) {
    const to = at(row.dispatchedAt)
    return to > from ? { from, to } : undefined
  }
  if (row.state === 'pending') return { from, to: null }
  // A call that ended without ever being sent waited all its life.
  return row.endedAt && at(row.endedAt) > from ? { from, to: at(row.endedAt) } : undefined
}

/**
 * What a tool call that still waits is waiting for, as its Run's pending requests say.
 * Null when the Run names none for this tool, and always for a wait that is over: no row
 * says what a settled wait was for.
 */
export function pendingWaitReason(
  row: CallRow,
  run: RunRow | undefined,
): 'approval' | 'account_connection' | null {
  if (row.state === 'ended' || !row.requiresAction) return null
  const kinds = new Set(
    (run?.actionPage?.actions ?? [])
      .filter((action) => action.callPath === row.callPath)
      .map((action) => action.kind),
  )
  // Two kinds for one tool do not say which this call waits on.
  return kinds.size === 1 ? [...kinds][0]! : null
}

/** The Events a waterfall marks on a Run: what the Program wrote, and a cancellation. */
export const isMarked = (row: EventRow) =>
  row.eventKind !== 'run.started' && row.eventKind !== 'run.ended'

export interface WaterfallRecord {
  kind: 'record'
  row: SpanRow
  depth: number
  /** Enclosing records, nearest first. */
  parents: string[]
  /** It has children to show or hide. */
  expandable: boolean
  expanded: boolean
  start: number
  end: SpanEnd
  wait?: { from: number; to: number | null }
  /** Run Events drawn here, in the order Coral recorded them. */
  marks: { row: EventRow; at: number; owner?: string }[]
}

/** Whether `row` shows the record `name`: as the row itself, or as a mark on it. */
export const showsRecord =
  (name: string) =>
  (row: WaterfallRow): row is WaterfallRecord =>
    row.kind === 'record' &&
    (row.row.name === name || row.marks.some((mark) => mark.row.name === name))

/** Children the trace does not hold: not read yet, or not readable. */
export interface WaterfallGap {
  kind: 'gap'
  key: string
  parent: string
  depth: number
  parents: string[]
  /**
   * Ordinals [from, to) among the parent's children. Both 0 for an unavailable history, and
   * for children no read has counted yet.
   */
  from: number
  to: number
  reason: 'unloaded' | 'unavailable'
}

export type WaterfallRow = WaterfallRecord | WaterfallGap

export interface Waterfall {
  rows: WaterfallRow[]
  /** The axis, in epoch milliseconds. It covers every known record, also one that outlives its Task. */
  from: number
  to: number
  /** When Coral worked: every tool call and Run, joined. The rest is time between them. */
  busy: Interval[]
  /** A Run or a tool call goes on, so the axis ends now and grows. */
  ongoing: boolean
}

/** A record's interval as far as it is known at `now`. An unknown end has no length. */
function knownInterval(start: number, end: SpanEnd, now: number): Interval {
  return {
    from: start,
    to: end.kind === 'ended' ? end.at : end.kind === 'ongoing' ? Math.max(now, start) : start,
  }
}

/**
 * Lays out everything the trace holds under its root: each record on one row, in Coral's
 * order, with a Run's Events drawn after the preceding call and the calls a tool's body made under
 * that tool's call. `collapsed` records hide their children. Children the trace does not
 * hold show as a gap where they belong.
 */
export function waterfall(
  store: ActivityTraceStore,
  collapsed: ReadonlySet<string>,
  now: number,
): Waterfall {
  const rows: WaterfallRow[] = []
  const instants: number[] = []
  const busy: Interval[] = []
  let ongoing = false
  const gaps = (parent: string, depth: number, parents: string[]) => {
    const branch = store.branches[parent]
    // No read has returned these children yet, so nothing says how many they are. Children
    // nested deeper than a request can open are not readable at all.
    if (!branch)
      return [
        {
          kind: 'gap' as const,
          key: `${parent}#unread`,
          parent,
          depth,
          parents,
          from: 0,
          to: 0,
          reason: traceReadable(store, parent) ? ('unloaded' as const) : ('unavailable' as const),
        },
      ]
    const list: WaterfallGap[] = missingWindows(branch).map(({ from, to }) => ({
      kind: 'gap',
      key: `${parent}#${from}`,
      parent,
      depth,
      parents,
      from,
      to,
      reason: 'unloaded',
    }))
    if (branch?.unavailable)
      list.push({
        kind: 'gap',
        key: `${parent}#unavailable`,
        parent,
        depth,
        parents,
        from: branch.total,
        to: branch.total,
        reason: 'unavailable',
      })
    return list
  }
  const visit = (
    row: SpanRow,
    depth: number,
    parents: string[],
    shown: boolean,
    trailingMarks?: WaterfallRecord['marks'],
  ) => {
    const holds = expandable(row)
    const children = holds ? traceChildren(store, row.name) : []
    const span = spanOf(row)
    // An open Task is a goal, not work: only a Run or a tool call runs the axis to now.
    const interval = knownInterval(span.start, span.end, row.kind === 'task' ? span.start : now)
    instants.push(interval.from, interval.to)
    if (row.kind !== 'task') {
      busy.push(interval)
      if (span.end.kind === 'ongoing') ongoing = true
    }
    const events = children.filter((child): child is EventRow => child.kind === 'output')
    for (const event of events) instants.push(at(event.startedAt))
    const nested = children.filter((child): child is SpanRow => child.kind !== 'output')
    const inside = holds ? [row.name, ...parents] : parents
    const missing = holds ? gaps(row.name, depth + 1, inside) : []
    const expanded = holds && !collapsed.has(row.name)
    const marks: WaterfallRecord['marks'] = []
    const marksByCall = events.length ? new Map<string, WaterfallRecord['marks']>() : undefined
    if (marksByCall) {
      let preceding: string | undefined
      let previousPosition: number | undefined
      for (const child of children) {
        // A missing part of the Run can contain a closer preceding call.
        if (
          previousPosition !== undefined &&
          child.position !== undefined &&
          child.position > previousPosition + 1
        )
          preceding = undefined
        previousPosition = child.position
        if (child.kind === 'invocation') preceding = child.name
        if (child.kind !== 'output' || !isMarked(child)) continue
        const mark = { row: child, at: at(child.startedAt) }
        if (!expanded || !preceding) marks.push(mark)
        else {
          const attached = marksByCall.get(preceding) ?? []
          attached.push({ ...mark, owner: preceding })
          marksByCall.set(preceding, attached)
        }
      }
    }
    const firstRow = rows.length
    if (shown)
      rows.push({
        kind: 'record',
        row,
        depth,
        parents,
        expandable: holds && (nested.length > 0 || missing.length > 0),
        expanded,
        ...span,
        ...(row.kind === 'invocation' && waitOf(row) && { wait: waitOf(row) }),
        marks,
      })
    // Children and gaps interleave in Coral's order.
    const pending = [...missing]
    for (const child of nested) {
      while (pending.length && pending[0]!.to <= (child.position ?? Infinity)) {
        const gap = pending.shift()!
        if (shown && expanded) rows.push(gap)
      }
      visit(child, depth + 1, inside, shown && expanded, marksByCall?.get(child.name))
    }
    if (shown && expanded) rows.push(...pending)
    if (shown && trailingMarks?.length) {
      // Events after a tool call follow its children and share the group's last visible track.
      for (let index = rows.length - 1; index >= firstRow; index--) {
        const last = rows[index]!
        if (last.kind !== 'record') continue
        for (const mark of trailingMarks) last.marks.push(mark)
        break
      }
    }
  }
  if (store.rootRow && store.rootRow.kind !== 'output') visit(store.rootRow, 0, [], true)
  // An open Task's latest recorded activity bounds its axis before every Run window loads.
  if (store.rootRow?.kind === 'task' && !store.rootRow.endedAt && store.rootRow.lastActivityAt) {
    instants.push(at(store.rootRow.lastActivityAt))
  }
  // The selected record counts before its window loads. It has no row to count it above.
  const selected = store.selectedRow
  if (
    selected &&
    (selected.kind === 'run' || selected.kind === 'invocation' || selected.kind === 'tool') &&
    !rows.some(showsRecord(selected.name))
  ) {
    const span = spanOf(selected)
    const interval = knownInterval(span.start, span.end, now)
    instants.push(interval.from, interval.to)
    if (span.end.kind === 'ongoing') ongoing = true
  }
  const known = instants.filter((value) => Number.isFinite(value))
  // One at a time: a long history has more instants than a call takes arguments.
  const from = known.reduce((least, value) => Math.min(least, value), known[0] ?? now)
  const last = known.reduce((most, value) => Math.max(most, value), known[0] ?? now)
  // An axis of no length would divide by zero wherever it is drawn.
  return { rows, from, to: Math.max(last, from + 1), busy, ongoing }
}

/** A stretch of one lane of the overview in which records of one kind worked. */
export interface OverviewSpan {
  lane: number
  kind: Exclude<SpanRow['kind'], 'task'>
  /** Epoch milliseconds. */
  from: number
  to: number
  /** A record in it failed. */
  failed: boolean
  /** The recorded outcome proves success, not merely completion. */
  succeeded: boolean
  /** How its last record ends. An open end reaches the end of the overview. */
  end: SpanEnd['kind']
}

/** What an overview draws, counted, so it can also say it in words. */
export interface OverviewCounts {
  /** Top-level Runs. */
  runs: number
  /** Top-level records that are not Runs, such as a tool call or a search. */
  others: number
  failed: number
  ongoing: number
  unknownEnds: number
}

/** The most lanes an overview draws. Its strip has room for no more thin lines. */
const OVERVIEW_LANES = 8

/** Whether Coral's record of `row` says it failed. */
export const recordFailed = (row: SpanRow) => rowStatus(row)?.tone === 'error'

/**
 * Top-level operations in a few lanes. A Task only frames them, and nested calls and
 * Runs do not repeat their enclosing operation. With more records than lanes,
 * neighbours share a lane, but different outcomes never merge into one colour.
 * Records of one kind closer than `join` on the axis show as one span. `axis` places an instant
 * on that axis; a folded axis draws a long gap short. A span never covers
 * a stretch longer than `join` in which none of its records worked. A Task only frames the
 * others, so it has no span. An open end reaches `end`. A success with no recorded end
 * joins nothing, so it stays a point at its start.
 */
export function overview(
  rows: readonly WaterfallRow[],
  end: number,
  join = 0,
  axis: (time: number) => number = (time) => time,
): { lanes: number; spans: OverviewSpan[]; counts: OverviewCounts } {
  const operations = recordRows(rows).filter((record) => record.row.kind !== 'task')
  const names = new Set(operations.map((record) => record.row.name))
  const records = operations.filter((record) => !record.parents.some((name) => names.has(name)))
  const lanes = Math.min(records.length, OVERVIEW_LANES)
  const counts: OverviewCounts = { runs: 0, others: 0, failed: 0, ongoing: 0, unknownEnds: 0 }
  const groups = new Map<string, OverviewSpan[]>()
  records.forEach((record, index) => {
    const kind = record.row.kind as OverviewSpan['kind']
    const lane = Math.floor((index * lanes) / records.length)
    const failed = recordFailed(record.row)
    const succeeded = rowStatus(record.row)?.tone === 'success'
    if (kind === 'run') counts.runs += 1
    else counts.others += 1
    if (failed) counts.failed += 1
    if (record.end.kind === 'ongoing') counts.ongoing += 1
    if (record.end.kind === 'unknown') counts.unknownEnds += 1
    const span = {
      lane,
      kind,
      ...knownInterval(record.start, record.end, end),
      failed,
      succeeded,
      end: record.end.kind,
    }
    const key = `${lane}:${kind}:${failed}:${succeeded}:${record.end.kind}`
    const group = groups.get(key)
    if (group) group.push(span)
    else groups.set(key, [span])
  })
  const spans: OverviewSpan[] = []
  for (const group of groups.values()) {
    // Rows are in Coral's order, not in time: a later row can start before an earlier one.
    let last: OverviewSpan | undefined
    for (const span of group.toSorted((a, b) => a.from - b.from)) {
      // A success with no recorded end stays a point at its start: a join would draw a
      // duration that nothing recorded.
      const point = span.succeeded && span.end === 'unknown'
      if (last && !point && records.length > lanes && axis(span.from) <= axis(last.to) + join) {
        if (span.to >= last.to) {
          last.to = span.to
          last.end = span.end
        }
        last.failed ||= span.failed
        continue
      }
      last = { ...span }
      spans.push(last)
    }
  }
  return { lanes, spans, counts }
}

/**
 * Where ↑ and ↓ go: each row followed by its marks. A missing part of the trace
 * remains a boundary so navigation can ask for it before moving farther.
 */
export function waterfallStops(rows: readonly WaterfallRow[]): ActivityStop[] {
  const stops: ActivityStop[] = []
  for (const row of rows) {
    if (row.kind === 'gap') {
      stops.push({ kind: 'boundary', gap: row })
      continue
    }
    stops.push({ kind: 'record', row: row.row, parents: row.parents, expanded: row.expanded })
    for (const mark of row.marks) {
      stops.push({
        kind: 'record',
        row: mark.row,
        parents: [row.row.name, ...row.parents],
        expanded: false,
        host: row.row.name,
        owner: mark.owner,
      })
    }
  }
  return stops
}

/**
 * The records that enclose `row`, nearest first. A record names only the tool call whose
 * body made it, so the calls around that one come from the trace, as far as it holds them.
 */
export function enclosingRecords(store: ActivityTraceStore | null, row: ActivityRow): string[] {
  const [nearest, ...rest] = recordParents(row)
  if (row.kind !== 'invocation' || !row.parent || !store || !nearest) return recordParents(row)
  const calls = [nearest]
  for (let depth = 0; depth < 64; depth++) {
    const holder = traceRecord(store, calls.at(-1)!)
    if (holder?.kind !== 'invocation' || !holder.parent) break
    calls.push(holder.parent.invocation)
  }
  return [...calls, ...rest]
}

/** The record rows of a waterfall, which Space and the marks act on. */
export const recordRows = (rows: readonly WaterfallRow[]) =>
  rows.filter((row): row is WaterfallRecord => row.kind === 'record')

/** The top-level record `row` sits under: its Task, else its Run, else itself. */
export function rootOf(row: ActivityRow): string {
  if (row.kind === 'task') return row.name
  const task = row.task ?? ''
  if (task) return task
  return row.kind === 'invocation' || row.kind === 'output' ? row.run : row.name
}

/** Whether `name` is a Workspace Task resource name (`workspaces/{w}/tasks/{t}`). */
export const isTaskName = (name: string) => /^workspaces\/[^/]+\/tasks\/[^/]+$/.test(name)

/**
 * The top-level record whose waterfall shows: the one the selected record sits under,
 * else the top-level record that was expanded last. Null when the address names neither,
 * or when a non-Task selection is unavailable (so no unrelated expanded root takes its place).
 */
export function openRoot(page: ActivityPage): string | null {
  if (page.selectedRow) return rootOf(page.selectedRow)
  if (page.unavailable && page.selected) {
    return isTaskName(page.selected) && page.expanded.includes(page.selected) ? page.selected : null
  }
  const listed = new Set(page.rows.map((row) => row.name))
  const children = new Set(
    Object.values(page.branches).flatMap((branch) => branch.rows.map((row) => row.name)),
  )
  const tasks = page.expanded.some(isTaskName)
  return (
    page.expanded.findLast(
      (name) =>
        isTaskName(name) ||
        listed.has(name) ||
        // A Run the list does not hold is top-level only when no Task is open with it.
        (!children.has(name) && !tasks),
    ) ?? null
  )
}

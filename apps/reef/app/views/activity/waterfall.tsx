import {
  memo,
  useContext,
  useEffect,
  useEffectEvent,
  useImperativeHandle,
  useMemo,
  useRef,
  useState,
  type ComponentProps,
  type MouseEvent,
  type ReactNode,
  type Ref,
  type RefObject,
} from 'react'
import { Link } from 'react-router'
import type { ActivityTraceReader } from '@/lib/activity-trace-reader'
import { openTrace, traceProgress, traceRuns, type ActivityTraceStore } from '@/lib/activity-trace'
import { Button, Typography } from '@/wax/components'
import { FindControls } from '@/wax/components/find-controls'
import { Icon } from '@/wax/components/icon'
import { SegmentedControl } from '@/wax/components/segmented-control'
import { SkeletonText } from '@/wax/components/skeleton'
import { Tooltip } from '@/wax/components/tooltip'
import * as Table from '@/wax/components/table'
import * as Timeline from '@/wax/components/timeline'
import { filterQuery, type FilterQuery } from '@/wax/utils/filter-query'
import { visuallyHidden } from '@/wax/components/visually-hidden.css'
import { ProviderMarksContext } from './call-tool'
import { ContextImpact, describeContextImpact } from './context-impact'
import { contextColumn } from './task-activity.css'
import { preciseDuration } from './duration'
import { TimeBreakdown, useTimeSummary } from './time-breakdown'
import { RecordLabel, recordIcon, rowDuration, rowLabel, rowStatus } from './record'
import { RecordTooltip } from './record-tooltip'
import { findRecords, findStatus, foundLabel, matchFrom, stepMatch } from './record-find'
import {
  overview,
  pendingWaitReason,
  recordFailed,
  waterfall,
  type EventRow,
  type OverviewCounts,
  type OverviewSpan,
  type SpanEnd,
  type WaterfallGap,
  type WaterfallRecord,
  type WaterfallRow,
} from './trace'
import { selectedTime, useRecordReveal } from './record-reveal'
import { useVirtualWaterfall, type VirtualWaterfallItem } from './virtual-waterfall'
import type { ActivityRow } from './types'
import * as styles from './waterfall.css'

/** How the axis spends its width: on the time Coral worked, or on the clock. */
type TimeMode = 'call' | 'wall'
const timeModes = [
  { value: 'call', label: 'Call time' },
  { value: 'wall', label: 'Wall time' },
] as const

const NONE: ReadonlySet<string> = new Set()
/** What the waterfall lays out while no top-level record is open: nothing. */
const NO_TRACE = openTrace('')
const utcClock = (time: number) => new Date(time).toISOString().slice(11, 23)

/** The current time, read again each second while `ticking`, so work in progress grows. */
function useNow(ticking: boolean) {
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    if (!ticking) return
    const timer = setInterval(() => setNow(Date.now()), 1000)
    return () => clearInterval(timer)
  }, [ticking])
  return now
}

const starts = {
  task: 'Start',
  tool: 'Start',
  run: 'Start (acceptance)',
  invocation: 'Start (admission)',
} as const

/** A record's exact timing, as its bar says it on hover. */
function timingTitle({ row, start, end, wait }: WaterfallRecord) {
  const parts = [`${starts[row.kind]}: ${utcClock(start)} UTC.`]
  if (end.kind === 'ended') {
    const nanos =
      'durationNanos' in row ? ` (${BigInt(row.durationNanos).toLocaleString('en-US')} ns)` : ''
    parts.push(
      `End: ${utcClock(end.at)} UTC.`,
      `Duration: ${preciseDuration(end.at - start)}${nanos}.`,
    )
  } else parts.push(end.kind === 'ongoing' ? 'In progress.' : 'No recorded end.')
  if (wait)
    parts.push(
      wait.to === null
        ? 'It waits before dispatch.'
        : `Wait before dispatch: ${preciseDuration(wait.to - wait.from)}.`,
    )
  return parts.join(' ')
}

/** A mark's exact time, and the context bytes its Event sent, as it says them on hover. */
function markTitle(row: EventRow, at: number) {
  const impact =
    row.contextImpactBytes === undefined
      ? ''
      : ` · ${describeContextImpact(BigInt(row.contextImpactBytes), false).meaning}`
  return `${row.label} at ${utcClock(at)} UTC${impact}`
}

const waitReasons = {
  approval: 'Waiting for approval',
  account_connection: 'Waiting for account connection',
} as const

/** A plain left click; other clicks keep the link's own behaviour, such as a new tab. */
const plainClick = (event: MouseEvent) =>
  event.button === 0 && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey

/** How a row opens its record: the address its link shows, and the pick a plain click makes. */
export interface RecordOpener {
  href: (row: ActivityRow) => string
  select: (row: ActivityRow) => void
}

/** What every row shares. It changes only when you change how the waterfall shows. */
interface RowContext {
  root: string
  marks: boolean
  open: RecordOpener
  toggle: (name: string) => void
  fit: (record: WaterfallRecord) => void
}

const barColors = { task: 'neutral', tool: 'green', run: 'purple', invocation: 'blue' } as const
type BranchBand = ComponentProps<typeof Timeline.BranchBand> & { name: string }

interface RecordRowProps {
  record: WaterfallRecord
  parents: readonly ActivityRow[]
  context: RowContext
  scale: Timeline.TimeScale
  /** Where the record's bar starts and ends on the axis. */
  from: number
  to: number
  bands?: readonly BranchBand[]
  selected: boolean
  /** The Event of this Run that is selected. The Run's row then holds the selection. */
  mark: string | null
  activeMark: string | null
  active: boolean
  /** The Find that matched this row, when one did. */
  find?: FilterQuery
  /** What a call that still waits is waiting for, when its Run says. */
  reason: ReturnType<typeof pendingWaitReason>
}

/** Where a row sits in the virtual list, and the ref that measures its real height. */
interface VirtualPlace {
  index: number
  measure: Ref<HTMLDivElement>
}

/**
 * Whether a row shows the same thing. A read lays every record out again, and the clock
 * moves the axis of work in progress, so a row renders again only when its own record,
 * its place on the axis or its part in the selection changed. A long Run then costs one
 * row for each step of the keys, not all of them.
 */
function sameRecordRow(a: RecordRowProps, b: RecordRowProps) {
  const [before, after] = [a.record, b.record]
  if (
    a.parents.length !== b.parents.length ||
    a.parents.some((parent, index) => parent !== b.parents[index]) ||
    before.row !== after.row ||
    before.depth !== after.depth ||
    before.expandable !== after.expandable ||
    before.expanded !== after.expanded ||
    before.end.kind !== after.end.kind ||
    before.marks.length !== after.marks.length ||
    before.marks.some((mark, index) => mark.row !== after.marks[index]!.row)
  )
    return false
  if (
    a.context !== b.context ||
    a.bands !== b.bands ||
    a.selected !== b.selected ||
    a.mark !== b.mark ||
    a.activeMark !== b.activeMark ||
    a.active !== b.active ||
    a.find !== b.find ||
    a.reason !== b.reason ||
    a.from !== b.from ||
    a.to !== b.to
  )
    return false
  // Only a wait and the marks read the scale for more than the bar's own ends.
  return a.scale === b.scale || (!after.wait && !after.marks.length)
}

/** What a record's row is, whether it is a plain row or heads the records under it. */
function recordRow({
  record,
  parents,
  context,
  selected,
  mark,
  active,
  find,
  bands,
}: RecordRowProps) {
  const { row } = record
  return {
    className: bands?.some((band) => !band.outlineOnly) ? styles.enclosureRow : undefined,
    recordKey: row.name,
    'aria-level': record.depth + 1,
    selected: selected || mark !== null,
    active,
    found: find !== undefined,
    status: rowStatus(row),
    tooltip: <RecordTooltip row={row} parents={parents} />,
    tooltipAnchor: '[data-record-tooltip-anchor]',
    onClick: (event: MouseEvent<HTMLDivElement>) => {
      if (event.defaultPrevented || window.getSelection()?.toString()) return
      if ((event.target as HTMLElement).closest('a,button,input,select')) return
      // Focus rests on the clicked row, as a click on its link leaves it.
      event.currentTarget.querySelector<HTMLElement>('a[href]')?.focus({ preventScroll: true })
      context.open.select(row)
    },
    onDoubleClick: (event: MouseEvent<HTMLDivElement>) => {
      if ((event.target as HTMLElement).closest('button,[data-timeline-mark]')) return
      context.fit(record)
    },
  } satisfies Table.RowProps
}

const RecordRowView = memo(
  function RecordRowView({ index, measure, ...props }: RecordRowProps & VirtualPlace) {
    return (
      <Table.Row {...recordRow(props)} data-index={index} ref={measure}>
        <RecordCells {...props} />
      </Table.Row>
    )
  },
  (a, b) => a.index === b.index && a.measure === b.measure && sameRecordRow(a, b),
)

/**
 * A tool call with the calls its body made under it. Its row heads them and pins while
 * they scroll, so you always see which call made the rows you read.
 */
function CallGroup({
  children,
  index,
  measure,
  ...props
}: RecordRowProps & VirtualPlace & { children: ReactNode }) {
  const row = recordRow(props)
  return (
    <Table.Group
      index={index}
      label={rowLabel(props.record.row)}
      heading={<RecordCells {...props} />}
      headingRow={{ ...row, ref: measure }}
      headingClassName={row.className}
    >
      {children}
    </Table.Group>
  )
}

const RecordCells = memo(function RecordCells({
  record,
  context,
  scale,
  from,
  to,
  bands,
  selected,
  mark: selectedMark,
  activeMark,
  reason,
  find,
}: RecordRowProps) {
  const providers = useContext(ProviderMarksContext)
  const { row, end, wait } = record
  const { open } = context
  const failed = recordFailed(row)
  const found = find && foundLabel(find, row, providers)
  return (
    <>
      <Table.Cell className={styles.nameCell}>
        <span className={styles.tooltipAnchor} data-record-tooltip-anchor="" aria-hidden />
        <Table.Record
          depth={record.depth}
          // The table is one Tab stop; its keys reach the records.
          tabbable={false}
          icon={recordIcon(row, providers)}
          expanded={record.expanded}
          onToggle={
            record.expandable && row.name !== context.root
              ? () => context.toggle(row.name)
              : undefined
          }
          marker={row.kind === 'invocation' && row.requiresAction ? 'needs action' : undefined}
        >
          <Link
            to={open.href(row)}
            data-record-link
            tabIndex={-1}
            preventScrollReset
            onClick={(event) => {
              if (!plainClick(event)) return
              event.preventDefault()
              // Safari does not focus a clicked link; focus rests on the picked row everywhere.
              event.currentTarget.focus({ preventScroll: true })
              open.select(row)
            }}
          >
            <RecordLabel
              row={row}
              showTitle={false}
              found={find && found ? { text: found, query: find } : undefined}
            />
          </Link>
        </Table.Record>
      </Table.Cell>
      <Table.Cell className={bands?.length ? styles.bandedCell : undefined}>
        <Timeline.Track className={`${styles.trackCell} ${Timeline.bandedTrack}`}>
          {bands?.map(({ name, ...band }) => (
            <Timeline.BranchBand key={name} {...band} />
          ))}
          {/* A bar says its timing on hover; this says it to a reader of the row. */}
          <span className={visuallyHidden}>{timingTitle(record)}</span>
          <Timeline.Bar
            from={from}
            to={to}
            end={end.kind}
            color={failed ? 'red' : end.kind === 'unknown' ? 'amber' : barColors[row.kind]}
            thin={row.kind === 'task'}
            selected={selected}
            after={
              (failed || end.kind === 'unknown' || reason || wait?.to === null) && (
                <>
                  {failed && <Icon name="CircleX" size="14" color="error" />}
                  {end.kind === 'unknown' && <Icon name="CircleQuestionMark" size="14" />}
                  {wait?.to === null && (
                    <>
                      <Icon name="Hourglass" size="14" />
                      <Typography.BodySmall>
                        {reason ? waitReasons[reason] : 'Waiting'}
                      </Typography.BodySmall>
                    </>
                  )}
                </>
              )
            }
          />
          {wait && (
            <Timeline.Bar
              wait
              from={scale.toAxis(wait.from)}
              to={wait.to === null ? scale.extent : scale.toAxis(wait.to)}
              end={wait.to === null ? 'ongoing' : 'ended'}
            />
          )}
          {record.marks.map((mark) => {
            const current = mark.row.name === selectedMark || mark.row.name === activeMark
            if (!context.marks && !current) return null
            return (
              <Timeline.Mark
                key={mark.row.name}
                at={scale.toAxis(mark.at)}
                shape={
                  mark.row.eventKind === 'program.emitted'
                    ? 'diamond'
                    : mark.row.eventKind === 'program.logged'
                      ? 'circle'
                      : 'triangle'
                }
                label={mark.row.label}
                title=""
                description={markTitle(mark.row, mark.at)}
                current={current}
                href={open.href(mark.row)}
                onClick={(event) => {
                  event.stopPropagation()
                  if (!plainClick(event)) return
                  event.preventDefault()
                  open.select(mark.row)
                }}
              />
            )
          })}
        </Timeline.Track>
      </Table.Cell>
      <Table.Cell mono>{rowDuration(row)}</Table.Cell>
      <Table.Cell>
        <ContextImpact
          bytes={row.contextImpactBytes}
          partial={row.kind === 'task' && row.contextImpactPartial}
          showTitle={false}
        />
      </Table.Cell>
    </>
  )
}, sameRecordRow)

/** Where a record's bar ends on the axis: an open end reaches the axis's end. */
function endAxis(scale: Timeline.TimeScale, start: number, end: SpanEnd) {
  if (end.kind === 'ended') return scale.toAxis(end.at)
  return end.kind === 'ongoing' ? scale.extent : scale.toAxis(start)
}

/**
 * Children the trace does not hold. In view, it asks the reader for the ones next to the
 * rows you read: its first ones when you come from above, its last from below.
 */
function GapRow({
  gap,
  reader,
  port,
  index,
  measure,
}: VirtualPlace & {
  gap: WaterfallGap
  reader?: ActivityTraceReader
  /** The table's scroll port, which says where in view the gap is. */
  port: RefObject<HTMLDivElement | null>
}) {
  const cell = useRef<HTMLDivElement>(null)
  const prefer = reader?.prefer
  const { parent, from, to, reason } = gap
  useEffect(() => {
    const element = cell.current
    if (!element || !prefer || reason !== 'unloaded') return
    if (typeof IntersectionObserver === 'undefined') return
    const observer = new IntersectionObserver(
      ([entry]) => {
        if (!entry?.isIntersecting) return
        const view = entry.rootBounds ?? entry.boundingClientRect
        const below = entry.boundingClientRect.top > view.top + view.height / 2
        prefer([{ parent, at: below ? from : Math.max(from, to - 1) }])
      },
      { root: port.current },
    )
    observer.observe(element)
    return () => observer.disconnect()
  }, [prefer, port, parent, from, to, reason])
  const count = to - from
  const loading = Boolean(reader) && reason === 'unloaded'
  return (
    <Table.Row aria-level={gap.depth + 1} data-index={index} ref={measure}>
      <Table.Cell fullWidth={!loading} ref={cell}>
        <Table.Record depth={gap.depth}>
          {reason === 'unavailable' ? (
            'This history is unavailable.'
          ) : (
            // The line above the table says that records load. A record whose children no
            // read has counted yet says it again only to a reader of its rows.
            <span
              className={loading ? visuallyHidden : undefined}
              role={reader && count > 0 ? 'status' : undefined}
            >
              {reader
                ? count === 0
                  ? 'Loading records…'
                  : count === 1
                    ? 'Loading 1 record…'
                    : `Loading ${count.toLocaleString('en-US')} records…`
                : count === 0
                  ? 'Not loaded.'
                  : `Not loaded: ${count === 1 ? '1 record' : `${count.toLocaleString('en-US')} records`}.`}
            </span>
          )}
          {loading && (
            <span className={styles.loadingSkeleton} aria-hidden>
              <SkeletonText variant="bodySmall" width="min(180px, 100%)" />
            </span>
          )}
        </Table.Record>
      </Table.Cell>
      {loading && (
        <>
          <Table.Cell>
            <span className={styles.loadingSkeleton} aria-hidden>
              <SkeletonText variant="bodySmall" width="70%" />
            </span>
          </Table.Cell>
          <Table.Cell>
            <span className={styles.loadingSkeleton} aria-hidden>
              <SkeletonText variant="bodySmall" width="40px" />
            </span>
          </Table.Cell>
          <Table.Cell>
            <span className={styles.loadingSkeleton} aria-hidden>
              <SkeletonText variant="bodySmall" width="48px" />
            </span>
          </Table.Cell>
        </>
      )}
    </Table.Row>
  )
}

/** The span of time the timeline shows, in words. It reads the view, so it is always true. */
function RangeLabel({ controller }: { controller: Timeline.TimelineController }) {
  const { scale, view } = Timeline.useTimelineView(controller)
  const [from, to] = [scale.toTime(view.from), scale.toTime(view.to)]
  return <Typography.BodySmall className={styles.range}>{rangeText(from, to)}</Typography.BodySmall>
}

/** "14:00:01.200 – 14:00:09.800 UTC · 8.60s". */
export const rangeText = (from: number, to: number) =>
  `${utcClock(from)} – ${utcClock(to)} UTC · ${preciseDuration(to - from)}`

export interface WaterfallProps {
  /** Null while no top-level record is open: the table then holds no record. */
  store: ActivityTraceStore | null
  /** Reads what the trace does not hold yet. Absent, the waterfall shows what `store` holds. */
  reader?: ActivityTraceReader
  /** The rows to show, as `waterfall` lays them out for the records you collapsed. */
  rows: readonly WaterfallRow[]
  selected: string | null
  /** The Run whose Event is selected. Its row shows the selection the Event has no row for. */
  holder: string | null
  /** The record the keyboard cursor rests on, while focus is in the table. */
  active: string | null
  /** Logical keyboard target even while focus is outside the table. */
  cursor?: string
  open: RecordOpener
  toggle: (name: string) => void
  /** Collapses, or expands, every group of the waterfall at once. */
  foldAll: (collapse: boolean) => void
  /**
   * Takes you to a record Find matched: opens the records around it and moves the cursor
   * there. With `follow`, open details move to it too. Answers false when the review asks
   * about an unsent comment first.
   */
  goTo: (record: WaterfallRecord, follow: boolean) => boolean
  /** A group is collapsed, so Expand all has work. */
  canExpand: boolean
  /** A group in view is open, so Collapse all has work. */
  canCollapse: boolean
  /** The record to bring into view once, when its row is there: a selection, or a key's move. */
  reveal?: string
  /** The records are concealed for now, so the reading position waits for them. */
  paused?: boolean
  tableRef: React.Ref<HTMLDivElement>
  /** Where the single-pane flow goes back to: the root list. */
  listHref: string
  /** A Task's own header above its waterfall, when a Task is open. */
  header?: ReactNode
}

/**
 * One top-level record on a time axis: every record under it on a row of its own, with a
 * Run's Events as marks on the Run. Above it, where its time went, the controls of the axis
 * and its overview.
 * The table stays the same element whatever record is open, or none, so focus in it stays.
 */
export function Waterfall({
  store: opened,
  reader,
  rows,
  selected,
  holder,
  active,
  cursor,
  open,
  toggle,
  foldAll,
  goTo,
  canExpand,
  canCollapse,
  reveal,
  paused,
  tableRef,
  listHref,
  header,
}: WaterfallProps) {
  const store = opened ?? NO_TRACE
  const [mode, setMode] = useState<TimeMode>('call')
  const [marks, setMarks] = useState(true)
  const [ticking, setTicking] = useState(false)
  const now = useNow(ticking)
  // Every record counts for the axis, also the ones a collapsed record hides.
  const timing = useMemo(() => waterfall(store, NONE, now), [store, now])
  const recordsByName = useMemo(
    () =>
      new Map(
        timing.rows.flatMap((record) =>
          record.kind === 'record' ? [[record.row.name, record.row] as const] : [],
        ),
      ),
    [timing.rows],
  )
  if (timing.ongoing !== ticking) setTicking(timing.ongoing)
  // The axis only grows during a visit, so no bar jumps when a window loads.
  const [bounds, setBounds] = useState({ root: store.root, from: timing.from, to: timing.to })
  const known = bounds.root === store.root ? bounds : timing
  const from = Math.min(known.from, timing.from)
  const to = Math.max(known.to, timing.to)
  if (bounds.root !== store.root || bounds.from !== from || bounds.to !== to)
    setBounds({ root: store.root, from, to })
  const scale = useMemo(
    () =>
      mode === 'call'
        ? Timeline.foldedScale({ from, to }, timing.busy)
        : Timeline.wallScale({ from, to }),
    [mode, from, to, timing.busy],
  )
  const selection = selectedTime(timing.rows, selected ?? active, to)
  const controller = Timeline.useTimeline(scale, selection)
  // From the trace alone, so the clock of work in progress renders no row again for it.
  const runs = useMemo(
    () => new Map(traceRuns(store).map((run) => [run.name, run] as const)),
    [store],
  )
  // The latest scale, for an action that reads it when you act.
  const fitting = useRef({ scale, controller })
  useEffect(() => {
    fitting.current = { scale, controller }
  })
  const context = useMemo<RowContext>(
    () => ({
      root: store.root,
      marks,
      open,
      toggle,
      fit: ({ start, end }) =>
        fitting.current.controller.focus({
          from: start,
          to:
            end.kind === 'ended'
              ? end.at
              : end.kind === 'ongoing'
                ? fitting.current.scale.to
                : start,
        }),
    }),
    [marks, open, store.root, toggle],
  )
  const revealRow = useRecordReveal({
    controller,
    rows,
    axisEnd: to,
    selected,
    holder,
    active,
    reveal,
    paused,
  })
  const port = useRef<HTMLDivElement>(null)
  const bandsByRow = useMemo(() => {
    const parents = new Map<string, { band: Omit<BranchBand, 'bottom'>; last?: string }>()
    for (const item of rows) {
      if (item.kind !== 'record') continue
      const { row } = item
      for (const name of item.parents) {
        const parent = parents.get(name)
        if (parent) parent.last = row.name
      }
      if ((row.kind === 'run' || row.kind === 'invocation') && item.expanded) {
        parents.set(row.name, {
          band: {
            name: row.name,
            variant: 'fill',
            from: scale.toAxis(item.start),
            to: endAxis(scale, item.start, item.end),
            end: item.end.kind,
            color: recordFailed(row)
              ? 'red'
              : item.end.kind === 'unknown'
                ? 'amber'
                : barColors[row.kind],
          },
        })
      }
    }
    const result = new Map<string, BranchBand[]>()
    for (const item of rows) {
      if (item.kind !== 'record') continue
      const name = item.row.name
      const ancestors = item.parents.flatMap((id) => {
        const parent = parents.get(id)
        return parent ? [parent] : []
      })
      const bands = ancestors
        .toReversed()
        .map(({ band, last }) => ({ ...band, bottom: last === name }))
      const own = parents.get(name)
      if (own?.last) bands.push({ ...own.band, top: true, bottom: false })
      if (bands.length) result.set(name, bands)
    }
    return result
  }, [rows, scale])
  // A Task at the root heads the waterfall from the header above it.
  const taskHeads = Boolean(header) && store.rootRow?.kind === 'task'
  // Only the rows near the view mount. A call that heads others mounts while any of them do.
  const { items, virtual, scrollToRecord, isRecordVisible } = useVirtualWaterfall({
    rows,
    taskHeads,
    port,
    reveal: revealRow,
    paused,
    estimateSize: estimateRowHeight,
  })

  // Find's text stays while you move between top-level records.
  const providers = useContext(ProviderMarksContext)
  const [findText, setFindText] = useState('')
  const query = useMemo(() => filterQuery(findText), [findText])
  // Over every record of the trace, also the ones a collapsed record hides.
  const matches = useMemo(
    () => findRecords(timing.rows, query, providers),
    [timing.rows, query, providers],
  )
  const matched = useMemo(() => new Set(matches.map((match) => match.row.name)), [matches])
  // The current match is the one the table's cursor rests on, which is the open record
  // while details show.
  const currentAt = matches.findIndex((match) => match.row.name === cursor)
  const currentMatch = matches[currentAt]?.row.name
  // A match to bring into view, once the records around it have opened.
  const [jump, setJump] = useState<{ name: string } | null>(null)
  const goToMatch = (match: WaterfallRecord | undefined, follow: boolean) => {
    if (match && goTo(match, follow)) setJump({ name: match.row.name })
  }
  const showJump = useEffectEvent((name: string) => {
    const time = selectedTime(timing.rows, name, to)
    if (time) {
      const { view } = controller.get()
      const next = Timeline.revealView(view, scale.extent, {
        from: scale.toAxis(time.from),
        to: scale.toAxis(time.to),
      })
      if (next.from !== view.from || next.to !== view.to) controller.setView(next)
    }
    // Also a match you are on, after you scrolled away from it.
    scrollToRecord(name, { reveal: true })
  })
  useEffect(() => {
    if (jump) showJump(jump.name)
  }, [jump])

  const revealCursor = useEffectEvent(() => {
    if (paused || !cursor) return
    // Marks use their containing row. Activity already resolves collapsed cursors;
    // focus neither expands groups nor selects a different record.
    const host = rows.find(
      (row) =>
        row.kind === 'record' &&
        (row.row.name === cursor || row.marks.some((mark) => mark.row.name === cursor)),
    )
    if (host?.kind === 'record') scrollToRecord(host.row.name, { reveal: true })
  })
  // Only the focus transition caused by this Tab is reveal intent. Focus restored by
  // dialogs, reconnects or history (and pointer focus) must keep the reading position.
  useEffect(() => {
    const table = port.current
    if (!table) return
    const document = table.ownerDocument
    let tab: KeyboardEvent | undefined
    let expiry: ReturnType<typeof setTimeout>
    const clear = () => {
      tab = undefined
      clearTimeout(expiry)
    }
    const keydown = (event: KeyboardEvent) => {
      clear()
      if (!event.isTrusted || event.key !== 'Tab' || event.altKey || event.ctrlKey || event.metaKey)
        return
      tab = event
      // Native sequential focus happens in this key's default action, not a later task.
      expiry = setTimeout(clear, 0)
    }
    const focus = (event: FocusEvent) => {
      const intent = tab
      clear()
      if (
        !intent ||
        intent.defaultPrevented ||
        event.target !== table ||
        event.relatedTarget !== intent.target ||
        (intent.target instanceof Node && table.contains(intent.target))
      )
        return
      revealCursor()
    }
    document.addEventListener('keydown', keydown)
    document.addEventListener('focusin', focus)
    document.addEventListener('pointerdown', clear, true)
    return () => {
      clear()
      document.removeEventListener('keydown', keydown)
      document.removeEventListener('focusin', focus)
      document.removeEventListener('pointerdown', clear, true)
    }
  }, [])

  const [minimapHint, setMinimapHint] = useState<{ id: number; root: string } | null>(null)
  const hintNumber = useRef(0)
  useEffect(() => {
    if (!minimapHint) return
    const dismiss = () => setMinimapHint(null)
    const timer = setTimeout(dismiss, styles.minimapHintDuration)
    const element = port.current
    element?.addEventListener('scroll', dismiss, { passive: true })
    return () => {
      clearTimeout(timer)
      element?.removeEventListener('scroll', dismiss)
    }
  }, [minimapHint])
  const recordAtTime = ({ scale: viewScale, view }: Timeline.TimelineView) => {
    let covering: WaterfallRecord | undefined
    let upcoming: WaterfallRecord | undefined
    let previous: WaterfallRecord | undefined
    for (const record of rows) {
      if (record.kind !== 'record' || record.row.kind === 'task') continue
      const start = viewScale.toAxis(record.start)
      if (start <= view.from) {
        if (!previous || record.start > previous.start) previous = record
        if (
          endAxis(viewScale, record.start, record.end) >= view.from &&
          (!covering || record.start > covering.start)
        )
          covering = record
      } else if (!upcoming || record.start < upcoming.start) upcoming = record
    }
    return covering ?? upcoming ?? previous
  }
  const onMinimapCommit = (
    state: Timeline.TimelineView,
    interaction: Timeline.MinimapInteraction,
  ) => {
    setMinimapHint(null)
    const anchor = recordAtTime(state)
    if (!anchor) return
    if (interaction === 'drag') {
      // Panning time never moves the reader's vertical position, including on release.
      if (!isRecordVisible(anchor.row.name))
        setMinimapHint({ id: ++hintNumber.current, root: store.root })
      return
    }
    scrollToRecord(anchor.row.name, { keepVisible: true })
  }
  const renderItem = (item: VirtualWaterfallItem): ReactNode => {
    const { row } = item
    const place = { index: item.index, measure: virtual.measureRow }
    if (row.kind === 'gap')
      return <GapRow key={row.key} gap={row} reader={reader} port={port} {...place} />
    const props = {
      record: row,
      parents: row.parents.flatMap((name) => {
        const parent = recordsByName.get(name)
        return parent ? [parent] : []
      }),
      context,
      scale,
      from: scale.toAxis(row.start),
      to: endAxis(scale, row.start, row.end),
      bands: bandsByRow?.get(row.row.name),
      selected: row.row.name === selected,
      mark: row.row.name === holder ? selected : null,
      activeMark: row.marks.some((mark) => mark.row.name === active) ? active : null,
      active: row.row.name === active || row.row.name === currentMatch,
      find: matched.has(row.row.name) ? query : undefined,
      reason:
        row.row.kind === 'invocation' && row.wait?.to === null
          ? pendingWaitReason(row.row, runs.get(row.row.run))
          : null,
    }
    if (row.row.kind !== 'invocation' || !row.expandable || !row.expanded)
      return <RecordRowView key={row.row.name} {...props} {...place} />
    return (
      <CallGroup key={row.row.name} {...props} {...place}>
        <Table.VirtualGroups groups={item.children} virtual={virtual}>
          {renderItem}
        </Table.VirtualGroups>
      </CallGroup>
    )
  }
  useImperativeHandle(tableRef, () => port.current!)
  const progress = traceProgress(store)
  // The status line says that records load. The breakdown then does not say it again.
  const loadingShown =
    !store.failed && Boolean(reader) && !progress.complete && !progress.unavailable
  const root = store.rootRow
  // The axis and the breakdown need a record that Coral returned.
  const shown = opened !== null && !store.unavailable
  const timeSummary = useTimeSummary(store, now)
  return (
    <Timeline.Root controller={controller} className={styles.pane} data-activity-waterfall="">
      {opened && (
        <div className={styles.heading} key="heading">
          <Button.InternalLink
            to={listHref}
            variant="secondary"
            size="x-small"
            className={styles.back}
            preventScrollReset
          >
            Back to list
          </Button.InternalLink>
          {!header && (
            <Typography.HeadingSmall as="h2" truncate className={styles.title}>
              {root ? rowLabel(root) : 'Timeline'}
            </Typography.HeadingSmall>
          )}
        </div>
      )}
      {opened && header}
      {shown && (
        <div className={styles.breakdown} key="breakdown">
          <TimeBreakdown
            root={store.root}
            summary={timeSummary}
            rootRow={root ?? undefined}
            announced={loadingShown}
          />
        </div>
      )}
      {shown && (
        <div className={styles.toolbar} key="toolbar" role="group" aria-label="Timeline controls">
          <SegmentedControl
            label="Time axis"
            size="small"
            options={timeModes}
            value={mode}
            onChange={setMode}
          />
          <Tooltip content={marks ? 'Hide the marks.' : 'Show the marks.'} side="bottom">
            <Button.TextButton
              size="22"
              variant="secondary"
              // The icon's shape shows the state too, not the pressed fill alone.
              icon={marks ? 'Eye' : 'EyeOff'}
              aria-pressed={marks}
              onClick={() => setMarks((value) => !value)}
            >
              Marks
            </Button.TextButton>
          </Tooltip>
          <span className={styles.zoom} role="group" aria-label="Zoom">
            <Button.IconButton
              name="Minus"
              size="22"
              variant="bare"
              tooltipText="Zoom out"
              onClick={() => controller.zoom(1.5)}
            />
            <Button.IconButton
              name="Plus"
              size="22"
              variant="bare"
              tooltipText="Zoom in"
              onClick={() => controller.zoom(1 / 1.5)}
            />
            <Button.IconButton
              name="Maximize2"
              size="22"
              variant="bare"
              tooltipText="Fit the whole timeline"
              onClick={() => controller.fit()}
            />
            <Button.IconButton
              name="ScanSearch"
              size="22"
              variant="bare"
              tooltipText="Zoom to the selected record"
              disabled={!selection}
              focusableWhenDisabled
              onClick={() => selection && controller.focus(selection)}
            />
          </span>
          <RangeLabel controller={controller} />
        </div>
      )}
      {shown && (
        <MinimapStrip
          key="minimap"
          controller={controller}
          rows={timing.rows}
          scale={scale}
          folded={mode === 'call' && scale.folds.length > 0}
          complete={progress.complete}
          matches={matches}
          current={currentMatch}
          onPanCommit={onMinimapCommit}
          windowContent={
            minimapHint?.root === store.root && (
              <span
                key={minimapHint.id}
                className={styles.minimapClickHint}
                data-minimap-click-hint=""
                aria-hidden
                onAnimationEnd={() =>
                  setMinimapHint((current) => (current?.id === minimapHint.id ? null : current))
                }
              >
                <Icon name="MousePointerClick" size="20" />
              </span>
            )
          }
        />
      )}
      {/* Always one line, so the table never moves when a read ends or a gap folds. */}
      {shown && (
        <div className={styles.status} key="status">
          {/* Each button stays focusable while it has no work, so focus stays on it. */}
          <span className={styles.folding} role="group" aria-label="Records">
            <Button.IconButton
              name="Plus"
              size="22"
              variant="bare"
              tooltipText="Expand all records"
              disabled={!canExpand}
              focusableWhenDisabled
              onClick={() => canExpand && foldAll(false)}
            />
            <Button.IconButton
              name="Minus"
              size="22"
              variant="bare"
              tooltipText="Collapse all records"
              disabled={!canCollapse}
              focusableWhenDisabled
              onClick={() => canCollapse && foldAll(true)}
            />
          </span>
          <FindControls
            label="task"
            placeholder="Find in task"
            query={findText}
            onQueryChange={(text) => {
              setFindText(text)
              const next = filterQuery(text)
              const found = findRecords(timing.rows, next, providers)
              // Typing leaves open details on their record.
              goToMatch(matchFrom(timing.rows, found, cursor), false)
            }}
            status={query.text ? findStatus(matches.length, currentAt, progress.complete) : ''}
            count={matches.length}
            onStep={(by) => goToMatch(stepMatch(timing.rows, matches, cursor, by), true)}
          />
          {store.failed ? (
            <ReadFailed retry={reader?.retry} />
          ) : loadingShown ? (
            <div role="status" className={styles.loadingStatus}>
              <span className={visuallyHidden}>
                {progress.total
                  ? `Loading records… ${progress.loaded.toLocaleString('en-US')} of ${Math.max(progress.total, progress.loaded).toLocaleString('en-US')}`
                  : 'Loading records…'}
              </span>
              <span aria-hidden>
                <SkeletonText variant="bodySmall" width="160px" />
              </span>
            </div>
          ) : null}
        </div>
      )}
      <div className={styles.table} key="table">
        <Table.Container
          ariaLabel="Activity records"
          ref={port}
          // The rows you read stay where they are while records load above them, and each
          // top-level record you return to opens where you left it.
          readingKey={opened ? store.root : undefined}
          readingPaused={paused}
          revealRecord={revealRow}
          focusable
          density="compact"
          layout="scroll"
          columns={[
            { width: 'minmax(220px, 280px)', label: 'RECORD' },
            {
              width: 'minmax(140px, 1fr)',
              ariaLabel: 'Timeline',
              label: shown && (
                <Timeline.Track className={`${styles.headTrack} ${Timeline.bandedTrack}`}>
                  <Timeline.Axis
                    controller={controller}
                    format={(time) => `+${preciseDuration(time - scale.from)}`}
                  />
                </Timeline.Track>
              ),
            },
            { width: 72, label: 'DUR' },
            {
              // The page narrows this column to nothing where the waterfall has no room.
              width: contextColumn,
              label: 'CONTEXT',
              ariaLabel: 'Context impact',
              align: 'right',
            },
          ]}
        >
          <Table.Head />
          <Table.Body>
            {!shown && (
              <Table.Status>
                <Typography.Body>
                  {opened
                    ? 'This history is unavailable.'
                    : 'Select a task or a run to see its timeline.'}
                </Typography.Body>
              </Table.Status>
            )}
            {shown && (
              <Table.VirtualGroups groups={items} virtual={virtual}>
                {renderItem}
              </Table.VirtualGroups>
            )}
          </Table.Body>
        </Table.Container>
      </div>
    </Timeline.Root>
  )
}

/**
 * The height a row takes until it mounts and measures itself: one line of a compact table,
 * for a record, a gap, and a call that heads others alike.
 */
const estimateRowHeight = () => 33

/** A read failed, so nothing more loads until you try again. */
function ReadFailed({ retry }: { retry?: () => void }) {
  return (
    <Typography.BodySmall role="alert">
      The records did not load.{' '}
      <Button.TextButton size="22" variant="link" onClick={retry}>
        Try again
      </Button.TextButton>
    </Typography.BodySmall>
  )
}

/**
 * The whole axis in a strip, with each top-level Run and operation drawn on it as a thin
 * line, one above the other in the order of the rows. A long waterfall shares the lanes.
 * Colour states the outcome and shape states the timing, each from its own record. A
 * success is green and a failure is red with a tick at its start; any other outcome is
 * grey. A recorded end draws a solid line. Work that goes on is a dashed grey line to now.
 * With no recorded end, a line claims no time past its start: a success is a green point.
 */
function MinimapStrip({
  controller,
  rows,
  scale,
  folded,
  complete,
  matches,
  current,
  onPanCommit,
  windowContent,
}: {
  controller: Timeline.TimelineController
  rows: readonly WaterfallRow[]
  scale: Timeline.TimeScale
  /** The axis compresses long gaps, which the strip says to a reader of the page. */
  folded: boolean
  /** Every record of the trace has loaded. Until then the strip counts only what has. */
  complete: boolean
  /** The records Find matched, and the name of the current one. */
  matches: readonly WaterfallRecord[]
  current?: string
  onPanCommit: (state: Timeline.TimelineView, interaction: Timeline.MinimapInteraction) => void
  windowContent?: ReactNode
}) {
  const { view } = Timeline.useTimelineView(controller)
  // Spans closer than the strip can tell apart show as one.
  const { lanes, spans, counts } = useMemo(
    () => overview(rows, scale.to, scale.extent / 200, scale.toAxis),
    [rows, scale],
  )
  // Failures draw last, so a neighbour that shares their lane never covers the red line or its tick.
  const drawOrder = useMemo(
    () => [...spans.filter((span) => !span.failed), ...spans.filter((span) => span.failed)],
    [spans],
  )
  return (
    <Timeline.Minimap
      controller={controller}
      label="Visible time range"
      valueText={rangeText(scale.toTime(view.from), scale.toTime(view.to))}
      description={[
        overviewText(counts, complete),
        folded && 'Call time compresses long gaps between records.',
        // A drag moves only time. A click or a key also scrolls the rows.
        'Click the window, or move it with the keyboard, to scroll the rows to its activity.',
      ]
        .filter(Boolean)
        .join(' ')}
      onPanCommit={onPanCommit}
      windowContent={windowContent}
    >
      {drawOrder.map((span, index) => (
        <Timeline.MinimapSpan
          key={index}
          from={scale.toAxis(span.from)}
          // Only work that goes on reaches now; an unknown end claims no time past its start.
          to={span.end === 'ongoing' ? scale.extent : scale.toAxis(span.to)}
          lane={span.lane}
          lanes={lanes}
          color={minimapColor(span)}
          end={span.end}
          flagged={span.failed}
        />
      ))}
      {matches.map((match) => (
        <Timeline.MinimapMatch
          key={match.row.name}
          at={scale.toAxis(match.start)}
          current={match.row.name === current}
        />
      ))}
    </Timeline.Minimap>
  )
}

/**
 * A strip line's colour by outcome alone: red for a failure, green for a recorded success,
 * and grey for work that goes on or has no known outcome. A success stays green when its
 * end is missing; the line's shape says what is known of its timing.
 */
const minimapColor = (span: OverviewSpan): Timeline.BarColor =>
  span.failed ? 'red' : span.succeeded && span.end !== 'ongoing' ? 'green' : 'neutral'

const plural = (value: number, one: string, many: string) =>
  `${value.toLocaleString('en-US')} ${value === 1 ? one : many}`

/**
 * What the strip draws, in words: its lines are too small to read one by one. It counts
 * only the top-level records that have loaded, and says so while more can load.
 */
function overviewText(
  { runs, others, failed, ongoing, unknownEnds }: OverviewCounts,
  complete: boolean,
) {
  const records = `${plural(runs, 'run', 'runs')} and ${plural(others, 'other top-level record', 'other top-level records')}`
  return [
    complete ? `${records}.` : `${records} loaded so far.`,
    failed ? `${failed.toLocaleString('en-US')} failed.` : '',
    ongoing ? `${ongoing.toLocaleString('en-US')} in progress.` : '',
    unknownEnds ? `${plural(unknownEnds, 'has', 'have')} no recorded end.` : '',
  ]
    .filter(Boolean)
    .join(' ')
}

import classNames from 'classnames'
import { useMemo, useState } from 'react'
import type { ActivityTraceStore } from '@/lib/activity-trace'
import { Typography } from '@/wax/components'
import { Donut } from '@/wax/components/charts/donut/donut'
import { Icon } from '@/wax/components/icon'
import { SkeletonText } from '@/wax/components/skeleton'
import { InfoTip } from '@/wax/components/tooltip'
import { visuallyHidden } from '@/wax/components/visually-hidden.css'
import { theme } from '@/wax/theme/theme.css'
import { duration, openTaskElapsed, preciseDuration, RecordedDuration } from './duration'
import { share } from './summary/format'
import { isOngoing } from './trace'
import { timeSummary, type TimeSummary } from './trace-summary'
import type { ActivityRow } from './types'
import * as styles from './time-breakdown.css'

/** Presentation groups only: the summary already counts overlapping intervals once. */
function TimeChart({ summary }: { summary: TimeSummary }) {
  const ready = summary.state === 'ready' ? summary : undefined
  const parts = [
    {
      label: 'Programs',
      // The Run kind uses this same Wax icon in record.tsx.
      icon: 'Play',
      color: theme.chart.red.fill,
      time: ready && ready.programs + ready.discovery,
      explanation:
        'Time running programs, tool code, and tool lookups while not waiting on a provider.',
    },
    {
      label: 'Provider calls',
      icon: 'Server',
      color: theme.chart.green.fill,
      time: ready?.calls,
      explanation: 'Time spent waiting for providers to respond. Overlapping calls count once.',
    },
    {
      label: 'Outside Coral',
      icon: 'Clock',
      color: theme.chart.neutral.fill,
      time: ready && ready.waiting + ready.agentModel,
      explanation:
        'Time outside Coral, including approvals, client work, network delays, and idle time.',
    },
  ] as const
  return (
    <div
      className={styles.chart}
      role="group"
      aria-label="Time breakdown chart"
      aria-busy={!ready || undefined}
    >
      <div className={styles.ring}>
        <Donut
          total={ready?.total ?? 0}
          loading={!ready}
          parts={
            ready
              ? parts.map((part) => ({
                  label: part.label,
                  value: part.time ?? 0,
                  color: part.color,
                  badge: <Icon name={part.icon} size="14" />,
                  description: `${part.label} · ${preciseDuration(part.time ?? 0)} · ${share(part.time ?? 0, ready.total)}`,
                }))
              : []
          }
        >
          {ready ? (
            <Typography.BodySmallStrong>{preciseDuration(ready.total)}</Typography.BodySmallStrong>
          ) : (
            <span aria-hidden>
              <SkeletonText variant="bodySmallStrong" width="42px" />
            </span>
          )}
          <Typography.BodySmall variant="secondary">Total time</Typography.BodySmall>
        </Donut>
      </div>
      <div className={styles.legend}>
        <ul
          className={styles.parts}
          role="list"
          aria-label="Time by part"
          aria-busy={!ready || undefined}
        >
          {parts.map(({ label, icon, color, time, explanation }) => (
            <li className={styles.part} key={label}>
              <span className={styles.icon} style={{ color }} aria-hidden>
                <Icon name={icon} color="inherit" size="16" />
              </span>
              <span className={styles.label}>
                <Typography.BodySmall>{label}</Typography.BodySmall>
                <InfoTip ariaLabel={`About ${label}`}>{explanation}</InfoTip>
              </span>
              <span className={styles.number} aria-hidden={time === undefined || undefined}>
                {time === undefined ? (
                  <SkeletonText variant="codeSmallInline" width="40px" />
                ) : (
                  <Typography.CodeSmallInline>{preciseDuration(time)}</Typography.CodeSmallInline>
                )}
              </span>
            </li>
          ))}
        </ul>
        <div className={classNames(styles.part, styles.total)}>
          <span className={styles.icon} aria-hidden>
            <Icon name="Timer" size="16" />
          </span>
          <span className={styles.label}>
            <Typography.BodySmall>Total time</Typography.BodySmall>
          </span>
          <span className={styles.number} aria-hidden={!ready || undefined}>
            {ready ? (
              <Typography.CodeSmallInline>
                {preciseDuration(ready.total)}
              </Typography.CodeSmallInline>
            ) : (
              <SkeletonText variant="codeSmallInline" width="40px" />
            )}
          </span>
        </div>
      </div>
    </div>
  )
}

const ongoingNote = 'Still in progress. Updates automatically.'

/**
 * What `count` records with no recorded end mean for the parts. Each counts up to its last
 * recorded activity. Only an ended Task's time goes on after that, and Outside Coral can then
 * hold it; under any other root the time measured stops there too.
 */
const noEndNote = (count: number, endedTask: boolean) => {
  const one = count === 1
  const records = one ? '1 record is' : `${count} records are`
  return endedTask
    ? `${records} missing an end time. Time after ${one ? 'its' : 'their'} last activity is counted under Outside Coral.`
    : `${records} missing an end time and ${one ? 'is' : 'are'} measured up to ${one ? 'its' : 'their'} last activity.`
}

const elapsedNote = (milliseconds: number) =>
  `Still open. ${duration(milliseconds * 1_000_000)} from start to latest activity.`

interface HeldNotes {
  root: string
  ongoing: boolean
  noEnd: string | null
  elapsed: string | null
}

/** A note that showed for the root and does not now: it keeps its place, unseen. */
const HeldNote = ({ text }: { text: string }) => (
  <Typography.BodySmall className={styles.placeholder} aria-hidden>
    {text}
  </Typography.BodySmall>
)

/**
 * Where the time of one root went, part by part, with each part's share of the whole.
 * While records load, each part keeps its place with a placeholder for its value. A note
 * that showed for the root keeps its place, unseen, once it goes, and a root that goes on
 * holds the place of its note of work in progress from the start. So the table under the
 * breakdown stays put while Live reads the root again.
 */
export function TimeBreakdown({
  root,
  summary,
  rootRow,
  announced,
}: {
  /** The root the breakdown is of. The places of its notes hold while it shows. */
  root: string
  summary: TimeSummary
  /** The root's own record: whether it goes on, and whether it is a Task that ended. */
  rootRow?: ActivityRow
  /** Whether another status already says that records load. */
  announced: boolean
}) {
  const ready = summary.state === 'ready'
  // A root that goes on can have work in progress.
  const live = Boolean(rootRow && rootRow.kind !== 'output' && isOngoing(rootRow))
  const endedTask = rootRow?.kind === 'task' && Boolean(rootRow.endedAt)
  const noEnd = ready && summary.unknownEnds > 0 ? noEndNote(summary.unknownEnds, endedTask) : null
  // What an open Task's own record says of its time, until its parts can show.
  const elapsedMs = summary.state === 'loading' && rootRow ? openTaskElapsed(rootRow) : null
  const elapsed = elapsedMs === null ? null : elapsedNote(elapsedMs)
  // The notes the root has shown, or will: they keep their places while it shows.
  const [held, setHeld] = useState<HeldNotes>({ root, ongoing: false, noEnd: null, elapsed: null })
  const before = held.root === root ? held : { root, ongoing: false, noEnd: null, elapsed: null }
  const notes: HeldNotes = {
    root,
    ongoing: before.ongoing || live || (ready && summary.ongoing),
    noEnd: noEnd ?? before.noEnd,
    elapsed: elapsed ?? before.elapsed,
  }
  if (
    notes.root !== held.root ||
    notes.ongoing !== held.ongoing ||
    notes.noEnd !== held.noEnd ||
    notes.elapsed !== held.elapsed
  )
    setHeld(notes)

  if (summary.state === 'failed' || summary.state === 'unavailable')
    return (
      <div className={styles.content}>
        <Typography.BodySmall variant="secondary">
          {summary.state === 'failed'
            ? "Couldn't calculate time because some records failed to load."
            : 'Time breakdown unavailable because some records are missing.'}
        </Typography.BodySmall>
        {/* A Task's own times do not need its records. */}
        {rootRow?.kind === 'task' && (
          <Typography.BodySmall>
            Total time{' '}
            <RecordedDuration
              startedAt={rootRow.startedAt}
              endedAt={rootRow.endedAt}
              ongoing={isOngoing(rootRow)}
            />
          </Typography.BodySmall>
        )}
      </div>
    )
  return (
    <div className={styles.content}>
      <TimeChart summary={summary} />
      {summary.state === 'ready' && summary.ongoing ? (
        <Typography.BodySmall role="status">{ongoingNote}</Typography.BodySmall>
      ) : (
        notes.ongoing && <HeldNote text={ongoingNote} />
      )}
      {noEnd ? (
        <Typography.BodySmall>{noEnd}</Typography.BodySmall>
      ) : (
        notes.noEnd && <HeldNote text={notes.noEnd} />
      )}
      {elapsed ? (
        <Typography.BodySmall variant="secondary">{elapsed}</Typography.BodySmall>
      ) : (
        notes.elapsed && <HeldNote text={notes.elapsed} />
      )}
      {summary.state === 'loading' && !announced && (
        <Typography.BodySmall role="status" className={visuallyHidden}>
          Loading records…
        </Typography.BodySmall>
      )}
    </div>
  )
}

/**
 * The time summary of one root. It reads every record the trace holds, not the rows on
 * screen, and states a value only when the trace holds them all.
 */
export function useTimeSummary(
  store: ActivityTraceStore,
  /** Ends the time of work in progress. */
  now: number,
): TimeSummary {
  // Only work in progress moves with the clock: the time of ended work is worked out once.
  const ended = useMemo(() => timeSummary(store, 0), [store])
  const moving = ended.state === 'ready' && ended.ongoing
  return useMemo(() => (moving ? timeSummary(store, now) : ended), [moving, ended, store, now])
}

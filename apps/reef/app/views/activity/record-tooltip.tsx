import { useContext } from 'react'
import * as DescriptionList from '@/wax/components/description-list'
import { Icon } from '@/wax/components/icon'
import { Typography } from '@/wax/components/typography'
import { ProviderMarksContext } from './call-tool'
import { ContextImpact } from './context-impact'
import { StatusPill } from './detail-header'
import { duration, ElapsedDuration } from './duration'
import { RecordLabel, recordIcon, rowLabel, rowStatus } from './record'
import { isOngoing, recordEnd } from './trace'
import type { ActivityRow } from './types'
import * as styles from './record-tooltip.css'

const kinds = { task: 'Task', tool: 'Tool', run: 'Run', invocation: 'Tool call', output: 'Event' }

function Name({ row }: { row: ActivityRow }) {
  const providers = useContext(ProviderMarksContext)
  const icon = recordIcon(row, providers)
  return (
    <span className={styles.name}>
      {icon && (
        <span className={styles.nameIcon}>
          <Icon name={icon.name} size="14" />
        </span>
      )}
      <span className={styles.nameText}>
        {row.kind === 'run' ? (
          row.submission?.intent || row.intent || rowLabel(row)
        ) : (
          <RecordLabel row={row} showTitle={false} />
        )}
      </span>
    </span>
  )
}

function Timestamp({
  value,
  compact = false,
  omitDate = false,
}: {
  value: string
  compact?: boolean
  omitDate?: boolean
}) {
  if (!value || Number.isNaN(Date.parse(value))) return <>{value || 'Not recorded'}</>
  const instant = new Date(value).toISOString()
  if (compact)
    return (
      <time dateTime={value}>
        {!omitDate && `${instant.slice(0, 10)} · `}
        {instant.slice(11, 19)}
      </time>
    )
  return (
    <time dateTime={value} className={styles.timestamp}>
      <span>{instant.slice(11, 23)} UTC</span>
      <span className={styles.secondary}>{instant.slice(0, 10)}</span>
    </time>
  )
}

/** What the task filter matched in a Task's Runs: the earliest intent, and how many more. */
function MatchingRun({ intent, count }: { intent: string; count: number }) {
  return (
    <div className={styles.match}>
      <span className={styles.secondary}>Matching run</span>
      <div className={styles.name}>
        <span className={styles.nameIcon}>
          <Icon name="Play" size="14" />
        </span>
        <span className={styles.nameText}>{intent}</span>
      </div>
      {count > 1 && <span className={styles.secondary}>and {count - 1} more</span>}
    </div>
  )
}

/** A row's identity and recorded facts. Parent records are nearest first, as in the waterfall. */
export function RecordTooltip({
  row,
  parents = [],
}: {
  row: ActivityRow
  parents?: readonly ActivityRow[]
}) {
  const status = rowStatus(row)
  const state =
    row.kind === 'task' || row.kind === 'tool'
      ? row.outcome
      : row.kind === 'output'
        ? 'output'
        : row.kind === 'invocation' && row.state === 'ended'
          ? row.outcome
          : row.state
  const end = row.kind === 'output' ? null : recordEnd(row)
  const ongoing = !end && row.kind !== 'output' && isOngoing(row)
  const waiting = row.kind === 'invocation' && ongoing && row.state === 'pending'
  const partial = row.kind === 'task' && Boolean(row.contextImpactPartial)
  const nanos =
    'durationNanos' in row
      ? row.durationNanos
      : end
        ? String(Math.max(0, Date.parse(end) - Date.parse(row.startedAt)) * 1_000_000)
        : undefined
  const parent = parents.find((record) => record.kind !== 'task')
  return (
    <div className={styles.card}>
      {row.kind === 'task' ? (
        <div className={styles.taskHeader}>
          <div className={styles.taskName}>{row.intent}</div>
          <StatusPill state={state} label={status?.label || 'Unknown'} size="small" />
        </div>
      ) : (
        <div>
          <div className={styles.header}>
            <Typography.BodySmall variant="tertiary">{kinds[row.kind]}</Typography.BodySmall>
            <StatusPill
              state={state}
              label={status?.label || (row.kind === 'output' ? 'Point event' : 'Unknown')}
              size="small"
            />
          </div>
          <div className={styles.heading}>
            <Name row={row} />
          </div>
        </div>
      )}
      {parent && (
        <div className={styles.parent}>
          <span className={styles.secondary}>in</span>
          <Name row={parent} />
        </div>
      )}
      {row.kind === 'task' && row.matchingRun && <MatchingRun {...row.matchingRun} />}
      <div className={styles.grid}>
        <DescriptionList.List density="dense">
          <DescriptionList.Row label="Context impact">
            {row.contextImpactBytes !== undefined ? (
              <>
                <ContextImpact bytes={row.contextImpactBytes} partial={partial} showTitle={false} />
                {partial && <span className={styles.secondary}> so far</span>}
              </>
            ) : (
              'Unavailable'
            )}
          </DescriptionList.Row>
          {row.kind !== 'output' && (
            <DescriptionList.Row label="Duration">
              {ongoing ? (
                nanos !== undefined ? (
                  <ElapsedDuration milliseconds={Number(nanos) / 1_000_000} running />
                ) : (
                  'In progress'
                )
              ) : nanos !== undefined ? (
                duration(nanos)
              ) : (
                'Unavailable'
              )}
              {ongoing && nanos !== undefined && (
                <span className={styles.secondary}> · in progress</span>
              )}
            </DescriptionList.Row>
          )}
          {row.kind === 'invocation' && (waiting || BigInt(row.waitingNanos) > 0n) && (
            <DescriptionList.Row label="Waiting">
              <ElapsedDuration
                milliseconds={Number(row.waitingNanos) / 1_000_000}
                running={waiting}
              />
            </DescriptionList.Row>
          )}
          {row.kind === 'output' && (
            <DescriptionList.Row label="Occurred">
              <Timestamp value={row.startedAt} />
            </DescriptionList.Row>
          )}
          {row.kind === 'task' && (
            <DescriptionList.Row label="When">
              <Timestamp value={row.startedAt} compact />
              {end ? (
                <>
                  {' – '}
                  <Timestamp
                    value={end}
                    compact
                    omitDate={row.startedAt.slice(0, 10) === end.slice(0, 10)}
                  />
                  {' UTC'}
                </>
              ) : (
                <> UTC · {ongoing ? 'In progress' : 'No recorded end'}</>
              )}
            </DescriptionList.Row>
          )}
        </DescriptionList.List>
      </div>
    </div>
  )
}

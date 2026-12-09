import { useContext, useMemo, type ReactNode } from 'react'
import { toolOwner } from '@/lib/call-root'
import { Seeker, type SeekerItem } from '@/wax/components/seeker'
import type { TimeScale } from '@/wax/components/timeline'
import { ProviderMarksContext } from './call-tool'
import { recordIcon, rowLabel } from './record'
import { RecordTooltip } from './record-tooltip'
import type { WaterfallRecord, WaterfallRow } from './trace'
import type { ActivityRow } from './types'

const runTitle = (run: Extract<ActivityRow, { kind: 'run' }>) =>
  run.submission?.intent || run.intent || rowLabel(run)

/**
 * The Seeker above the overview strip, with a dot for each record the table shows: a
 * collapsed record hides the dots under it. The task itself has none.
 */
export function RecordSeeker({
  rows,
  records,
  scale,
  selected,
  onPick,
  children,
}: {
  rows: readonly WaterfallRow[]
  /** Every record of the trace by name, for the names of a record's Run and parents. */
  records: ReadonlyMap<string, ActivityRow>
  scale: TimeScale
  selected: string | null
  onPick: (record: WaterfallRecord) => void
  /** The overview strip. */
  children: ReactNode
}) {
  const providers = useContext(ProviderMarksContext)
  const { items, byKey } = useMemo(() => {
    const lookup = new Map<string, WaterfallRecord>()
    const list: SeekerItem[] = rows.flatMap((record) => {
      if (record.kind !== 'record' || record.row.kind === 'task') return []
      const { row } = record
      const provider =
        row.kind === 'invocation' ? toolOwner(row.callPath, providers)?.provider : undefined
      const run = row.kind === 'invocation' ? records.get(row.run) : undefined
      const icon = provider ? undefined : recordIcon(row, providers)
      lookup.set(row.name, record)
      return [
        {
          key: row.name,
          position: scale.toAxis(record.start) / scale.extent,
          label:
            row.kind === 'run'
              ? runTitle(row)
              : [rowLabel(row), run?.kind === 'run' && runTitle(run)].filter(Boolean).join(' · '),
          glyph: provider?.icons
            ? { logo: provider.icons }
            : provider
              ? { letter: provider.displayName.charAt(0) }
              : { icon: icon?.name ?? 'CircleQuestionMark' },
        },
      ]
    })
    return { items: list, byKey: lookup }
  }, [providers, records, rows, scale])

  return (
    <Seeker
      items={items}
      label="Records on the overview"
      noun="record"
      selected={selected}
      renderCard={(key) => {
        const record = byKey.get(key)
        return (
          record && (
            <RecordTooltip
              row={record.row}
              parents={record.parents.flatMap((name) => records.get(name) ?? [])}
            />
          )
        )
      }}
      onPick={(key) => {
        const record = byKey.get(key)
        if (record) onPick(record)
      }}
    >
      {children}
    </Seeker>
  )
}

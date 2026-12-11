import { useLayoutEffect, useMemo, useRef } from 'react'
import { revealView, type TimelineController } from '@/wax/components/timeline'
import type { WaterfallRow } from './trace'

/** The record or mark's time, when the trace holds it. */
export function selectedTime(
  rows: readonly WaterfallRow[],
  selected: string | null,
  axisEnd: number,
) {
  if (!selected) return null
  for (const row of rows) {
    if (row.kind !== 'record') continue
    if (row.row.name === selected)
      return {
        from: row.start,
        to:
          row.end.kind === 'ended' ? row.end.at : row.end.kind === 'ongoing' ? axisEnd : row.start,
      }
    const mark = row.marks.find((item) => item.row.name === selected)
    if (mark) return { from: mark.at, to: mark.at }
  }
  return null
}

/** Pans the axis only as far as `time` needs to come into view, and keeps the zoom. */
export function panToTime(controller: TimelineController, time: { from: number; to: number }) {
  const { scale, view } = controller.get()
  const next = revealView(view, scale.extent, {
    from: scale.toAxis(time.from),
    to: scale.toAxis(time.to),
  })
  if (next.from !== view.from || next.to !== view.to) controller.setView(next)
}

/** Pan to the highlight and give its row to the table's vertical reading position. */
export function useRecordReveal({
  controller,
  rows,
  axisEnd,
  selected,
  holder,
  active,
  reveal,
  paused,
}: {
  controller: TimelineController
  rows: readonly WaterfallRow[]
  axisEnd: number
  selected: string | null
  holder: string | null
  active: string | null
  reveal?: string
  paused?: boolean
}) {
  const row = active ?? reveal ?? holder ?? selected
  const target = holder && row === holder ? selected : row
  const host = useMemo(() => {
    if (!target) return undefined
    if (holder && target === selected) return holder
    for (const record of rows) {
      if (record.kind === 'record' && record.marks.some((mark) => mark.row.name === target))
        return record.row.name
    }
    return undefined
  }, [holder, rows, selected, target])
  const revealed = useRef<string | null>(null)
  useLayoutEffect(() => {
    if (!target) {
      revealed.current = null
      return
    }
    if (paused || revealed.current === target) return
    const time = selectedTime(rows, target, axisEnd)
    if (!time) return
    revealed.current = target
    panToTime(controller, time)
  }, [axisEnd, controller, paused, rows, target])

  return host ?? row ?? undefined
}

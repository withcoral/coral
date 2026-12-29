import { Fragment, useContext, useId, useLayoutEffect, useRef, type ReactNode } from 'react'
import { fallbackVar } from '@/wax/css'
import { ReadingContext, type ReadingViewport, type ReadingWindow } from './reading-position'
import * as styles from './table.css'

export type WindowViewport = ReadingViewport

export interface WindowProps extends Omit<ReadingWindow, 'items'> {
  label: string
  items: { key: string; index: number; content: ReactNode }[]
}

/** Sparse sections share their table's one measurement and reading controller. */
export function Window(props: WindowProps) {
  const { label, total, items } = props
  const section = useRef<HTMLDivElement>(null)
  const reading = useContext(ReadingContext)
  const id = useId()
  useLayoutEffect(() => reading?.registerWindow(section.current!, props))
  const ordered = items.toSorted((a, b) => a.index - b.index)
  const end = (ordered.at(-1)?.index ?? -1) + 1
  const gap = (from: number, count: number) =>
    count > 0 && (
      <div
        key={`gap-${from}`}
        data-window-from={from}
        data-window-count={count}
        aria-hidden="true"
        className={styles.windowGap}
        style={{
          height: `calc(${count} * ${fallbackVar(styles.windowRowHeight, `${Math.min(40, 500_000 / Math.max(1, total))}px`)})`,
        }}
      />
    )
  return (
    <div ref={section} data-window={id} className={styles.group} role="rowgroup" aria-label={label}>
      {ordered.map((item, index) => (
        <Fragment key={item.key}>
          {gap(
            index ? ordered[index - 1]!.index + 1 : 0,
            item.index - (index ? ordered[index - 1]!.index + 1 : 0),
          )}
          <div className={styles.group} data-window-index={item.index} data-window-key={item.key}>
            {item.content}
          </div>
        </Fragment>
      ))}
      {gap(end, total - end)}
    </div>
  )
}

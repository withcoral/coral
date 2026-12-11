import classNames from 'classnames'
import { useRef } from 'react'
import { Icon } from '@/wax/components/icon'
import * as styles from './divider.css'

/**
 * A split divider: drag it, or press the arrows across it (Shift for a bigger step)
 * while focused. A horizontal one parts a top and a bottom pane and takes ↑ and ↓; a
 * vertical one parts two panes side by side and takes ← and →. It only reports a pixel
 * delta; the caller owns the split size and its clamping, so a resize never remounts
 * either pane.
 */
export function Divider({
  className,
  label,
  orientation = 'horizontal',
  onResize,
  percent,
}: {
  className?: string
  label: string
  /** The direction of the divider's own line. */
  orientation?: 'horizontal' | 'vertical'
  onResize: (delta: number) => void
  /** The first pane's share of the split, for the separator's ARIA value. */
  percent: number
}) {
  const dragStart = useRef<number | null>(null)
  const vertical = orientation === 'vertical'
  return (
    <div
      role="separator"
      aria-orientation={orientation}
      aria-label={label}
      aria-valuemin={0}
      aria-valuemax={100}
      aria-valuenow={Math.round(percent)}
      tabIndex={0}
      className={classNames(
        styles.divider,
        vertical ? styles.vertical : styles.horizontal,
        className,
      )}
      onPointerDown={(event) => {
        event.currentTarget.setPointerCapture(event.pointerId)
        dragStart.current = vertical ? event.clientX : event.clientY
      }}
      onPointerMove={(event) => {
        if (dragStart.current === null) return
        const position = vertical ? event.clientX : event.clientY
        const delta = position - dragStart.current
        dragStart.current = position
        if (delta) onResize(delta)
      }}
      onPointerUp={(event) => {
        dragStart.current = null
        event.currentTarget.releasePointerCapture(event.pointerId)
      }}
      onPointerCancel={() => {
        dragStart.current = null
      }}
      onKeyDown={(event) => {
        const step = event.shiftKey ? 48 : 16
        if (event.key === (vertical ? 'ArrowLeft' : 'ArrowUp')) {
          event.preventDefault()
          onResize(-step)
        } else if (event.key === (vertical ? 'ArrowRight' : 'ArrowDown')) {
          event.preventDefault()
          onResize(step)
        }
      }}
    >
      <span className={classNames(styles.grip, vertical && styles.verticalGrip)} aria-hidden>
        <Icon name="GripHorizontal" size="14" />
      </span>
    </div>
  )
}

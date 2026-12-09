import classNames from 'classnames'
import {
  useCallback,
  useId,
  useRef,
  useState,
  type CSSProperties,
  type MouseEvent,
  type MouseEventHandler,
  type PropsWithChildren,
  type ReactNode,
  type Ref,
} from 'react'
import { useHref, useNavigate } from 'react-router'
import { Tooltip } from '@/wax/components/tooltip'
import { useComposedRefs } from '@/wax/utils/compose-refs'

import { ROW_CONTROLS } from './constants'
import * as styles from './table.css'

export type RowProps = PropsWithChildren<{
  className?: string
  'aria-busy'?: boolean
  'aria-level'?: number
  /** Indicates the row whose exact detail is open. */
  selected?: boolean
  /**
   * A find matched this row, which tints it. Mark the matched text too: a tint alone is
   * color alone.
   */
  found?: boolean
  /** Marks the keyboard cursor independently of selection; the table's controller owns focus. */
  active?: boolean
  /** Stable identity for reading-position preservation, never an authority grant. */
  recordKey?: string
  /** A left-edge marker with an exact text description, independent of selection. */
  status?: { tone: 'success' | 'error' | 'warning' | 'neutral'; label: string }
  /** Suppress the native status tooltip when the row supplies its own hover card. */
  statusTooltip?: boolean
  /**
   * One rich summary on hover or focus anywhere in the row, without an extra DOM wrapper.
   * While it shows, it describes the row after the row's status.
   */
  tooltip?: ReactNode
  /** A selector within this row to position its tooltip against; hover still covers the row. */
  tooltipAnchor?: string
  /** Whether the pointer can move onto the tooltip; see `Tooltip`'s `hoverable`. */
  tooltipHoverable?: boolean
  /** Opens the row's detail; the row shows a pointer. */
  onClick?: MouseEventHandler<HTMLDivElement>
  /** A second action on the row, such as fitting a chart to it. It never replaces `onClick`. */
  onDoubleClick?: MouseEventHandler<HTMLDivElement>
  /**
   * Makes the whole row a link to this path. A click anywhere in the row follows
   * it, except on a control or link inside the row, which keeps its own behavior.
   * Put a link to the same path in the row's first cell for keyboard users.
   */
  to?: string
  /** Keeps the scroll position when the row's link opens, as for a drawer over the table. */
  preventScrollReset?: boolean
  ref?: Ref<HTMLDivElement>
  /** A virtualizer places a row through this: it owns height and offset. */
  style?: CSSProperties
  /** The row's index in a virtualized list, for `useVirtualRows().measureRow`. */
  'data-index'?: number
  /** Marks a group heading that pins while its rows scroll. `Table.Group` sets it. */
  'data-pinned-heading'?: true
}>

export function Row({ to, preventScrollReset, ...props }: RowProps) {
  if (to === undefined) return <RowElement {...props} />
  return <LinkRow to={to} preventScrollReset={preventScrollReset} {...props} />
}

function LinkRow({ to, preventScrollReset, onClick, ...props }: RowProps & { to: string }) {
  const navigate = useNavigate()
  const href = useHref(to)
  const open = (event: MouseEvent<HTMLDivElement>) => {
    onClick?.(event)
    const target = event.target as Element
    // A portal, such as a dialog opened from the row, is not part of the row.
    if (event.defaultPrevented || !event.currentTarget.contains(target)) return
    const control = target.closest(ROW_CONTROLS)
    // An active row takes focus, so its own tabindex is not a control in it.
    if (control && control !== event.currentTarget && event.currentTarget.contains(control)) return
    // A drag to select text is not a click on the row.
    if (window.getSelection()?.toString()) return
    if (event.metaKey || event.ctrlKey) window.open(href, '_blank', 'noopener')
    else navigate(to, { preventScrollReset })
  }
  return (
    <RowElement {...props} className={classNames(styles.linkRow, props.className)} onClick={open} />
  )
}

function RowElement({
  children,
  className,
  ref,
  style,
  selected = false,
  active = false,
  found = false,
  recordKey,
  status,
  statusTooltip = true,
  tooltip,
  tooltipAnchor,
  tooltipHoverable,
  onClick,
  onDoubleClick,
  'aria-busy': busy,
  'aria-level': level,
  'data-index': index,
  'data-pinned-heading': pinnedHeading,
}: Omit<RowProps, 'to' | 'preventScrollReset'>) {
  const rowRef = useRef<HTMLDivElement>(null)
  const composedRef = useComposedRefs(ref, rowRef)
  const anchor = useCallback(() => {
    const row = rowRef.current
    return (tooltipAnchor ? row?.querySelector<HTMLElement>(tooltipAnchor) : null) ?? row
  }, [tooltipAnchor])
  // Base UI links no tooltip to its trigger, so the row refers to its summary itself, and
  // only while the summary is mounted: a closed one leaves no id that points at nothing.
  const [summaryOpen, setSummaryOpen] = useState(false)
  // Base UI reports no close when its tooltip unmounts while open. Without a summary, forget
  // that it was open, so a summary given back later starts closed and refers to nothing.
  if (!tooltip && summaryOpen) setSummaryOpen(false)
  const id = useId()
  const summaryId = `${id}-summary`
  const statusId = `${id}-status`
  const describedBy =
    tooltip && summaryOpen ? (status ? `${statusId} ${summaryId}` : summaryId) : undefined
  const element = (
    <div
      className={classNames(
        styles.row,
        onClick && styles.interactiveRow,
        selected && styles.selectedRow,
        active && styles.activeRow,
        found && styles.foundRow,
        status && styles.markedRow,
        className,
      )}
      ref={composedRef}
      role="row"
      aria-busy={busy}
      aria-level={level}
      onClick={onClick}
      onDoubleClick={onDoubleClick}
      style={style}
      aria-selected={selected || undefined}
      data-status={status?.tone}
      data-active={active || undefined}
      data-found={found || undefined}
      // A row can take programmatic focus without adding another Tab stop.
      tabIndex={active || tooltip ? -1 : undefined}
      data-record-key={recordKey}
      data-index={index}
      data-pinned-heading={pinnedHeading}
      // A description by reference replaces this one, so the open summary names the status too.
      aria-description={status?.label}
      aria-describedby={describedBy}
      title={!tooltip && statusTooltip ? status?.label : undefined}
    >
      {children}
      {tooltip && status && (
        // Hidden, so it adds nothing to the row's name, but a reference still reads it.
        <span id={statusId} hidden>
          {status.label}
        </span>
      )}
    </div>
  )
  return tooltip ? (
    <Tooltip
      anchor={tooltipAnchor ? anchor : undefined}
      align={tooltipAnchor ? 'start' : 'center'}
      content={
        <div role="tooltip" id={summaryId}>
          {tooltip}
        </div>
      }
      hoverable={tooltipHoverable}
      maxWidth={420}
      side="bottom"
      onOpenChange={setSummaryOpen}
    >
      {element}
    </Tooltip>
  ) : (
    element
  )
}

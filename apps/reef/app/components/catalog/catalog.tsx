import classNames from 'classnames'
import {
  useCallback,
  useEffect,
  useId,
  useRef,
  useState,
  type MouseEvent,
  type ReactNode,
} from 'react'
import { Link } from 'react-router'

import { Button, Inputs, ScrollArea, Typography } from '@/wax/components'
import { KeyboardShortcut } from '@/wax/components/keyboard-shortcut'

import * as styles from './catalog.css'

export { railItem, toolbarActionLabel } from './catalog.css'

/**
 * A catalog page: a filterable rail of groups on the left and the grouped table
 * of their members on the right. The Tools page is one.
 */
export function CatalogLayout({ rail, children }: { rail: ReactNode; children: ReactNode }) {
  return (
    <div className={styles.layout}>
      {rail}
      <main className={styles.main}>
        <div className={styles.stack}>{children}</div>
      </main>
    </div>
  )
}

export interface FilterFieldProps {
  id?: string
  /** The visible label, accessible name, and placeholder. */
  label: string
  value: string
  onChange: (value: string) => void
  className?: string
}

/** The filter's input; its placeholder names it. */
export function FilterField({ className, ...filter }: FilterFieldProps) {
  return (
    <div className={classNames(styles.filterField, className)}>
      <FilterInput {...filter} />
    </div>
  )
}

function FilterInput({
  id,
  label,
  value,
  onChange,
  ref,
}: FilterFieldProps & { ref?: React.Ref<HTMLInputElement> }) {
  return (
    <Inputs.TextInput
      ref={ref}
      id={id}
      ariaLabel={label}
      value={value}
      onChange={onChange}
      placeholder={label}
      type="search"
    />
  )
}

/** What the rail says when no group matches. */
export interface CatalogRailEmpty {
  message: string
  /** What the reader can do instead, such as add the group they looked for. */
  description?: string
  action?: ReactNode
}

/** The rail: its filter, then one entry per group, or `empty` when none match. */
export function CatalogRail({
  label,
  filter,
  empty,
  children,
}: {
  /** Names the rail and its list for assistive technology. */
  label: string
  filter: FilterFieldProps
  /** Null while a group matches. */
  empty: CatalogRailEmpty | null
  children: ReactNode
}) {
  return (
    <aside className={styles.rail} aria-label={label}>
      <FilterField {...filter} />
      <ScrollArea.Container
        className={styles.railScroll}
        constrainWidth
        fade="none"
        height="auto"
        scrollDirection="vertical"
      >
        <nav className={styles.railList} aria-label={label}>
          {children}
        </nav>
        {/* Mounted while groups match too: a live region that arrives with
            its message is not reliably announced. */}
        <div className={empty ? styles.railEmpty : undefined} role="status">
          {empty && (
            <>
              <Typography.BodyStrong as="p" variant="primary">
                {empty.message}
              </Typography.BodyStrong>
              {empty.description && (
                <Typography.BodySmall as="p" variant="tertiary">
                  {empty.description}
                </Typography.BodySmall>
              )}
              {empty.action && <div className={styles.railEmptyAction}>{empty.action}</div>}
            </>
          )}
        </div>
      </ScrollArea.Container>
    </aside>
  )
}

/** A named run of rail entries, such as the groups a workspace authors itself. */
export function CatalogRailSection({ label, children }: { label: string; children: ReactNode }) {
  const id = useId()
  return (
    <div role="group" aria-labelledby={id} className={styles.railSection}>
      <Typography.BodySmall as="h2" id={id} variant="tertiary" className={styles.railSectionLabel}>
        {label}
      </Typography.BodySmall>
      {children}
    </div>
  )
}

/**
 * One rail entry. A plain click selects it in place; a modified click is the
 * browser's, so a new tab gets the address.
 */
export function CatalogRailItem({
  to,
  current,
  onSelect,
  leading,
  name,
  count,
  trailing,
}: {
  to: string
  current: boolean
  onSelect: () => void
  leading?: ReactNode
  name: string
  /** A count beside the name. */
  count?: number
  /**
   * Controls at the entry's end. They show on the current entry and while an
   * entry has the pointer or keyboard focus.
   */
  trailing?: ReactNode
}) {
  return (
    <div className={styles.railItem} data-current={current ? 'page' : undefined}>
      <Button.Container
        as={Link}
        aria-current={current ? 'page' : undefined}
        className={styles.railLink}
        onClick={(event: MouseEvent<HTMLAnchorElement>) => {
          if (event.metaKey || event.ctrlKey || event.shiftKey || event.button !== 0) return
          event.preventDefault()
          onSelect()
        }}
        to={to}
        replace
        preventScrollReset
        variant="bare"
      >
        {leading}
        <span className={styles.railName}>{name}</span>
        {count !== undefined && <span className={styles.railCount}>{count}</span>}
      </Button.Container>
      {trailing && <span className={styles.railTrailing}>{trailing}</span>}
    </div>
  )
}

// Room the filter's input keeps beside a picker before the picker moves down,
// and the row's gap between items.
const FILTER_ROOM = 200
const TOOLBAR_GAP = 12

/**
 * Whether a picker fits on the title's line beside the filter's input and the
 * action, measured as the toolbar resizes. Its width is measured from its
 * content, so moving it below does not change the answer.
 */
function usePickerPlacement(enabled: boolean) {
  const toolbar = useRef<HTMLDivElement>(null)
  const titleItem = useRef<HTMLDivElement>(null)
  const [pickerNode, setPickerNode] = useState<HTMLDivElement | null>(null)
  const actionItem = useRef<HTMLDivElement>(null)
  const [pickerBelow, setPickerBelow] = useState(false)
  const place = useCallback(() => {
    const row = toolbar.current
    if (!row || !pickerNode) return
    const needed =
      (titleItem.current?.scrollWidth ?? 0) +
      (pickerNode.firstElementChild?.scrollWidth ?? pickerNode.scrollWidth) +
      FILTER_ROOM +
      (actionItem.current?.offsetWidth ?? 0) +
      3 * TOOLBAR_GAP
    setPickerBelow(needed > row.clientWidth)
  }, [pickerNode])
  useEffect(() => {
    const row = toolbar.current
    if (!enabled || !row || typeof ResizeObserver === 'undefined') return
    const observer = new ResizeObserver(place)
    for (const element of [
      row,
      titleItem.current,
      pickerNode,
      pickerNode?.firstElementChild,
      actionItem.current,
    ]) {
      if (element) observer.observe(element)
    }
    return () => observer.disconnect()
  }, [enabled, pickerNode, place])
  // Measure on mount and when the picker arrives; ResizeObserver re-measures as
  // the toolbar or its controls change width.
  useEffect(() => {
    if (enabled) place()
  }, [enabled, place])
  return { toolbar, titleItem, pickerItem: setPickerNode, actionItem, pickerBelow }
}

/**
 * The page's title row, above its table or cards: `leading` controls at the
 * start, then any other controls, a `picker`, the filter's input, and the
 * page's `action` at the end. It is as tall without a filter as with one, so
 * the title does not move between pages.
 */
export function CatalogToolbar({
  title,
  titleInfo,
  filter,
  leading,
  picker,
  children,
  action,
}: {
  /**
   * The page's h1, at the start of the row. Tell `PageLayout` the page is
   * `titled`, so its breadcrumb is not a second h1.
   */
  title?: string
  /** Beside the title, such as an info tip on what a member can see or a link to the docs. */
  titleInfo?: ReactNode
  /** Absent on a page with nothing to filter. */
  filter?: FilterFieldProps & {
    /** A shortcut, such as "$mod+f", that focuses the filter from anywhere on the page. */
    shortcut?: string
    /** Takes the rest of the row, for a toolbar in a narrow column such as a card. */
    fill?: boolean
  }
  /** Controls at the start of the row, such as actions on the selection. */
  leading?: ReactNode
  /**
   * A wide control beside the filter's input, such as a segmented filter. When
   * the row has no room for it, it takes a line of its own below, at the end,
   * and the rest stays on the title's line.
   */
  picker?: ReactNode
  children?: ReactNode
  /**
   * The page's main action, such as "Add provider", last in the row. Give it
   * an icon and put `toolbarActionLabel` on its label: a narrow toolbar shows
   * only the icon.
   */
  action?: ReactNode
}) {
  const fill = filter?.fill
  const input = useRef<HTMLInputElement>(null)
  const { toolbar, titleItem, pickerItem, actionItem, pickerBelow } = usePickerPlacement(
    Boolean(picker),
  )
  const focusFilter = useCallback((event: KeyboardEvent) => {
    event.preventDefault()
    input.current?.focus()
    input.current?.select()
  }, [])
  const filterField = filter && (
    <div
      className={classNames(
        styles.toolbarFilter,
        fill && styles.toolbarFilterFill,
        filter.className,
      )}
    >
      <FilterInput {...filter} ref={input} />
      {filter.shortcut && <KeyboardShortcut shortcut={filter.shortcut} handler={focusFilter} />}
    </div>
  )
  const pickerSlot = picker && (
    <div
      ref={pickerItem}
      className={classNames(styles.toolbarPicker, pickerBelow && styles.toolbarPickerBelow)}
    >
      {picker}
    </div>
  )
  return (
    <div
      ref={toolbar}
      className={classNames(styles.toolbar, Boolean(action) && styles.toolbarWithAction)}
    >
      {/* An empty group would still take a gap, and push the controls off the table's edge. */}
      {(title || leading) && (
        <div className={styles.toolbarGroup}>
          {title && (
            <div ref={titleItem} className={styles.toolbarTitle}>
              <Typography.HeadingLarge as="h1" truncate>
                {title}
              </Typography.HeadingLarge>
              {titleInfo}
            </div>
          )}
          {leading}
        </div>
      )}
      {(children || picker || filter || action) && (
        <div className={classNames(styles.toolbarGroup, styles.toolbarControls)}>
          {children}
          {!pickerBelow && pickerSlot}
          {action ? (
            // One unit, so a wrapping row never leaves the action on a line alone.
            <div
              className={classNames(
                styles.toolbarFilterAndAction,
                fill && styles.toolbarFilterFill,
              )}
            >
              {filterField}
              <div ref={actionItem} className={styles.toolbarAction}>
                {action}
              </div>
            </div>
          ) : (
            filterField
          )}
        </div>
      )}
      {pickerBelow && pickerSlot}
    </div>
  )
}

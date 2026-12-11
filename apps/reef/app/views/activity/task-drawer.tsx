import classNames from 'classnames'
import {
  memo,
  useLayoutEffect,
  useRef,
  useState,
  useSyncExternalStore,
  type ReactNode,
  type Ref,
  type RefObject,
} from 'react'
import { Button } from '@/wax/components'
import * as Dialog from '@/wax/components/dialog'
import { Divider } from '@/wax/components/divider'
import { useComposedRefs } from '@/wax/utils/compose-refs'
import { SINGLE_PANE_MAX_WIDTH } from './breakpoint'
import * as styles from './task-drawer.css'

const narrowQuery = `(max-width: ${SINGLE_PANE_MAX_WIDTH}px)`
const subscribeNarrow = (change: () => void) => {
  const query = window.matchMedia(narrowQuery)
  query.addEventListener('change', change)
  return () => query.removeEventListener('change', change)
}
const isNarrow = () => window.matchMedia(narrowQuery).matches

/** Whether the screen has no room for the task list beside the drawer. */
export function useNarrowDrawer() {
  return useSyncExternalStore(subscribeNarrow, isNarrow, () => false)
}

/** The upper panel's share of the drawer, above a record's details, until it is dragged. */
const UPPER_SHARE = 0.55

/** Keeps what it last showed while `frozen`, so a closing drawer keeps its task. */
const Held = memo(
  function Held({ children }: { frozen: boolean; children: ReactNode }) {
    return children
  },
  (_, next) => next.frozen,
)

export interface TaskDrawerProps {
  open: boolean
  fullScreen: boolean
  onFullScreenChange: (fullScreen: boolean) => void
  /** Escape from inside the drawer: leaves full screen, then the details, then the drawer. */
  onEscape: () => void
  onClose: () => void
  onCloseDetails: () => void
  /** The element that takes focus when the drawer closes. */
  finalFocus: () => HTMLElement | boolean
  popupRef: RefObject<HTMLDivElement | null>
  /** What heads the drawer in place of its title, such as the open Task's name. */
  heading: ReactNode
  closeDetailsRef: Ref<HTMLButtonElement>
  /** The waterfall of the open task or run; null where there is none to show. */
  timeline: ReactNode
  /** The selected record's details; null while none is selected. */
  details: ReactNode
  detailsLabel: string
  detailsRef: RefObject<HTMLElement | null>
}

/**
 * A task or a run over the task list: its waterfall above, and the selected record's
 * details below. The list stays usable beside it, and another task replaces its content
 * in place. Full screen widens this one drawer, so its content keeps its state.
 */
export function TaskDrawer({
  open,
  fullScreen,
  onEscape,
  onClose,
  finalFocus,
  popupRef,
  ...content
}: TaskDrawerProps) {
  const narrow = useNarrowDrawer()
  return (
    <Dialog.Rail
      open={open}
      // A drawer that fills the window leaves nothing beside it to use.
      fullScreen={fullScreen || narrow}
      onOpenChange={(next, event) => {
        if (next) return
        // A press outside the drawer never closes it.
        if (event.reason === 'close-press') return onClose()
        event.cancel()
        if (event.reason !== 'escape-key' || keepsEscape(event.event.target)) return
        event.event.preventDefault()
        onEscape()
      }}
    >
      <Dialog.Portal>
        <Dialog.Popup
          placement="right"
          className={styles.drawer}
          data-full-screen={fullScreen || undefined}
          ref={popupRef}
          // The row that opened it keeps focus, so the arrows go on to the next task.
          initialFocus={false}
          finalFocus={finalFocus}
        >
          <Held frozen={!open}>
            <DrawerContent {...content} narrow={narrow} fullScreen={fullScreen} />
          </Held>
        </Dialog.Popup>
      </Dialog.Portal>
    </Dialog.Rail>
  )
}

/** A search field with text in it takes Escape to clear itself. */
const keepsEscape = (target: EventTarget | null) =>
  target instanceof HTMLInputElement && target.type === 'search' && target.value !== ''

function DrawerContent({
  narrow,
  fullScreen,
  onFullScreenChange,
  onCloseDetails,
  heading,
  closeDetailsRef,
  timeline,
  details,
  detailsLabel,
  detailsRef,
}: Omit<TaskDrawerProps, 'open' | 'onEscape' | 'onClose' | 'finalFocus' | 'popupRef'> & {
  narrow: boolean
}) {
  const [share, setShare] = useState(UPPER_SHARE)
  const upper = useRef<HTMLDivElement>(null)
  const lower = useRef<HTMLElement | null>(null)
  const lowerRef = useComposedRefs(lower, detailsRef)
  // A short window holds the panels at their least heights, off the share asked of them,
  // so the divider reports the share they have.
  const [shown, setShown] = useState(UPPER_SHARE)
  const split = Boolean(timeline && details)
  useLayoutEffect(() => {
    const [above, below] = [upper.current, lower.current]
    if (!split || !above || !below) return
    const observer = new ResizeObserver(() => {
      const height = above.getBoundingClientRect().height
      const total = height + below.getBoundingClientRect().height
      if (total) setShown(height / total)
    })
    observer.observe(above)
    observer.observe(below)
    return () => observer.disconnect()
  }, [split])
  const resize = (delta: number) => {
    if (!upper.current || !lower.current) return
    const above = upper.current.getBoundingClientRect().height
    const total = above + lower.current.getBoundingClientRect().height
    if (!total) return
    // Neither panel goes under its least height, so no part of a drag is without effect.
    const least = parseFloat(getComputedStyle(upper.current).minHeight) || 0
    const most = total - (parseFloat(getComputedStyle(lower.current).minHeight) || 0)
    if (most < least) return
    setShare(Math.min(most, Math.max(least, above + delta)) / total)
  }
  return (
    <>
      <div className={styles.header}>
        <div className={styles.heading}>
          {/* Always the drawer's name, whatever heads it. */}
          <Dialog.Title visuallyHidden={Boolean(heading)}>Task activity</Dialog.Title>
          {heading}
        </div>
        <span className={styles.actions}>
          {Boolean(details) && (
            <Button.TextButton
              ref={closeDetailsRef}
              size="22"
              variant="secondary"
              onClick={onCloseDetails}
            >
              Close details
            </Button.TextButton>
          )}
          {!narrow && (
            <Button.IconButton
              name={fullScreen ? 'Minimize2' : 'Maximize2'}
              size="22"
              variant="bare"
              // A focused button must not open a tooltip that consumes the first Escape key.
              ariaLabel={fullScreen ? 'Exit full screen' : 'Full screen'}
              onClick={() => onFullScreenChange(!fullScreen)}
            />
          )}
          <Dialog.Close inline />
        </span>
      </div>
      <div className={styles.body}>
        {timeline && (
          <div
            ref={upper}
            className={classNames(styles.upper, Boolean(details) && styles.upperWithDetails)}
            style={details ? { flexGrow: share } : undefined}
          >
            {timeline}
          </div>
        )}
        {timeline && details && (
          <Divider label="Resize timeline and details" percent={shown * 100} onResize={resize} />
        )}
        {details && (
          <section
            aria-label={detailsLabel}
            className={timeline ? styles.lower : styles.alone}
            style={timeline ? { flexGrow: 1 - share } : undefined}
            ref={lowerRef}
            tabIndex={-1}
          >
            {details}
          </section>
        )}
      </div>
    </>
  )
}

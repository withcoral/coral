import classNames from 'classnames'
import {
  useEffect,
  useId,
  useLayoutEffect,
  useRef,
  useState,
  useSyncExternalStore,
  type CSSProperties,
  type HTMLAttributes,
  type KeyboardEvent,
  type MouseEventHandler,
  type PointerEvent,
  type ReactNode,
  type Ref,
} from 'react'
import { Typography } from '@/wax/components/typography'
import { Tooltip } from '@/wax/components/tooltip'
import { visuallyHidden } from '@/wax/components/visually-hidden.css'
import {
  clampView,
  focusView,
  fullView,
  isFullView,
  panView,
  revealView,
  viewTicks,
  zoomView,
} from './range'
import { foldsIn, type Fold, type Interval, type TimeScale } from './scale'
import * as styles from './timeline.css'

/** The scale a timeline draws on and the span of its axis that shows. */
export interface TimelineView {
  scale: TimeScale
  /** In axis units, inside 0..`scale.extent`. */
  view: Interval
  /** The view shows the whole axis, and keeps showing it as the axis grows. */
  full: boolean
}

/** Moves a timeline's view. Every timeline part that reads it follows. */
export interface TimelineController {
  get: () => TimelineView
  subscribe: (listener: () => void) => () => void
  /** `factor` under 1 zooms in. `anchor` is the axis position that stays in place. */
  zoom: (factor: number, anchor?: number) => void
  /** Moves the view by a share of its own span; negative moves back. */
  pan: (share: number) => void
  /** Shows the whole axis. */
  fit: () => void
  /** Shows a span of time, with a little room around it. */
  focus: (time: Interval) => void
  setView: (view: Interval) => void
}

function createController(initial: TimeScale) {
  let state: TimelineView = { scale: initial, view: fullView(initial.extent), full: true }
  let selection: Interval | null = null
  const listeners = new Set<() => void>()
  const update = (scale: TimeScale, view: Interval) => {
    const next = clampView(view, scale.extent)
    state = { scale, view: next, full: isFullView(next, scale.extent) }
    for (const listener of listeners) listener()
  }
  const controller: TimelineController = {
    get: () => state,
    subscribe: (listener) => {
      listeners.add(listener)
      return () => listeners.delete(listener)
    },
    zoom: (factor, anchor) => {
      const { scale, view } = state
      if (!selection) return update(scale, zoomView(view, scale.extent, factor, anchor))
      const target = { from: scale.toAxis(selection.from), to: scale.toAxis(selection.to) }
      const zoomed = zoomView(view, scale.extent, factor, anchor ?? (target.from + target.to) / 2)
      update(scale, revealView(zoomed, scale.extent, target))
    },
    pan: (share) =>
      update(
        state.scale,
        panView(state.view, state.scale.extent, share * (state.view.to - state.view.from)),
      ),
    fit: () => update(state.scale, fullView(state.scale.extent)),
    focus: (time) =>
      update(
        state.scale,
        focusView(
          { from: state.scale.toAxis(time.from), to: state.scale.toAxis(time.to) },
          state.scale.extent,
        ),
      ),
    setView: (view) => update(state.scale, view),
  }
  /** A full view stays full. Any other keeps the span of time it showed. */
  const rescale = (scale: TimeScale) => {
    if (scale === state.scale) return
    const { view, full } = state
    update(
      scale,
      full
        ? fullView(scale.extent)
        : {
            from: scale.toAxis(state.scale.toTime(view.from)),
            to: scale.toAxis(state.scale.toTime(view.to)),
          },
    )
  }
  return {
    controller,
    rescale,
    keepVisible: (time: Interval | null) => {
      selection = time
    },
  }
}

/**
 * One timeline's view. It follows `scale` as that changes, such as when work goes on.
 * Memoize the scale: every new one moves the view and renders its readers again.
 */
export function useTimeline(
  scale: TimeScale,
  selection: Interval | null = null,
): TimelineController {
  const [{ controller, rescale, keepVisible }] = useState(() => createController(scale))
  // Before paint, so no frame draws the new scale under the old view.
  useLayoutEffect(() => rescale(scale), [rescale, scale])
  useLayoutEffect(() => keepVisible(selection), [keepVisible, selection])
  return controller
}

/** The current view, for a part that draws text from it. */
export function useTimelineView(controller: TimelineController): TimelineView {
  return useSyncExternalStore(controller.subscribe, controller.get, controller.get)
}

/** The custom property a vanilla-extract variable names, for an inline style. */
const property = (variable: string) => variable.slice(4, -1)
const VIEW_FROM = property(styles.viewFrom)
const VIEW_SPAN = property(styles.viewSpan)
const ITEM_FROM = property(styles.itemFrom)
const ITEM_LENGTH = property(styles.itemLength)
const FOLDS_IMAGE = property(styles.foldsImage)
const LEAD_WIDTH = property(styles.leadWidth)
const LANE = property(styles.lane)
const LANE_COUNT = property(styles.laneCount)

/** One gradient that shades each fold in `view`, in shares of the view's width. */
function foldsGradient(scale: TimeScale, view: Interval) {
  const span = view.to - view.from
  const folds = foldsIn(scale, view)
  if (!folds.length || !(span > 0)) return 'none'
  const share = (position: number) =>
    `${(Math.min(Math.max((position - view.from) / span, 0), 1) * 100).toFixed(3)}%`
  const stops = folds.flatMap((fold) => {
    const [from, to] = [share(fold.at), share(fold.at + fold.width)]
    return [
      `transparent ${from}`,
      `${styles.foldTint} ${from}`,
      `${styles.foldTint} ${to}`,
      `transparent ${to}`,
    ]
  })
  return `linear-gradient(to right, ${stops.join(', ')})`
}

const place = (from: number, length: number) =>
  ({ [ITEM_FROM]: String(from), [ITEM_LENGTH]: String(length) }) as CSSProperties

/** How far one wheel notch zooms. */
const WHEEL_ZOOM = 1.2

/**
 * Wraps everything one timeline draws. Inside it, a wheel with Ctrl or ⌘ zooms around the
 * pointer, and a horizontal wheel, or one with Shift, pans. Moving the view only changes
 * custom properties here, so no bar renders again. Every track shades the compressed time
 * in view.
 */
export function Root({
  controller,
  className,
  children,
  ref,
  ...props
}: {
  controller: TimelineController
  ref?: Ref<HTMLDivElement>
} & HTMLAttributes<HTMLDivElement>) {
  const element = useRef<HTMLDivElement | null>(null)
  useLayoutEffect(() => {
    const apply = () => {
      const { scale, view } = controller.get()
      element.current?.style.setProperty(VIEW_FROM, String(view.from))
      element.current?.style.setProperty(VIEW_SPAN, String(view.to - view.from))
      element.current?.style.setProperty(FOLDS_IMAGE, foldsGradient(scale, view))
    }
    apply()
    return controller.subscribe(apply)
  }, [controller])
  useEffect(() => {
    const node = element.current
    if (!node) return
    const onWheel = (event: WheelEvent) => {
      const zooms = event.ctrlKey || event.metaKey
      const horizontal = Math.abs(event.deltaX) > Math.abs(event.deltaY)
      if (!zooms && !horizontal && !event.shiftKey) return
      const target = event.target instanceof Element ? event.target : null
      const track = (target?.closest('[data-timeline-track]') ??
        node.querySelector('[data-timeline-track]')) as HTMLElement | null
      const box = track?.getBoundingClientRect()
      if (!box?.width) return
      event.preventDefault()
      const { view } = controller.get()
      if (zooms) {
        const share = Math.min(Math.max((event.clientX - box.left) / box.width, 0), 1)
        const anchor = view.from + share * (view.to - view.from)
        controller.zoom(event.deltaY < 0 ? 1 / WHEEL_ZOOM : WHEEL_ZOOM, anchor)
      } else {
        const delta = horizontal ? event.deltaX : event.deltaY
        controller.pan(delta / box.width)
      }
    }
    // React's wheel listeners are passive, and a passive one cannot stop the page's zoom.
    node.addEventListener('wheel', onWheel, { passive: false })
    return () => node.removeEventListener('wheel', onWheel)
  }, [controller])
  return (
    <div
      {...props}
      ref={(node) => {
        element.current = node
        if (typeof ref === 'function') ref(node)
        else if (ref) ref.current = node
      }}
      className={classNames(styles.root, className)}
    >
      {children}
    </div>
  )
}

/** One row's strip of the axis. Bars, marks and folds go in it. */
export function Track({
  children,
  className,
  ...props
}: { children?: ReactNode } & HTMLAttributes<HTMLDivElement>) {
  return (
    <div {...props} data-timeline-track="" className={classNames(styles.track, className)}>
      {children}
    </div>
  )
}

export type BarColor = keyof typeof styles.barColor
export type EnclosureHighlight = 'selected' | 'focused' | 'selected-focused'

/** The sides of a parent's interval behind one child track. */
export function BranchBand({
  from,
  to,
  color,
  end,
  bottom,
  top,
  outlineOnly,
  variant,
  enclosure,
}: {
  from: number
  to: number
  color: BarColor
  end: BarEnd
  bottom: boolean
  top?: boolean
  outlineOnly?: boolean
  variant?: 'dashed' | 'fill'
  enclosure?: EnclosureHighlight
}) {
  return (
    <div
      aria-hidden
      className={classNames(
        styles.branchBand,
        styles.barColor[color],
        enclosure && styles.enclosure,
      )}
      style={place(from, Math.max(to - from, 0))}
      data-timeline-branch={end}
      data-timeline-branch-bottom={bottom || undefined}
      data-timeline-branch-top={top || undefined}
      data-timeline-branch-outline={outlineOnly || undefined}
      data-timeline-branch-variant={variant}
      data-timeline-enclosure={enclosure}
    />
  )
}
/** Whether the interval has a known end, goes on, or has no recorded end. */
export type BarEnd = keyof typeof styles.bar

export interface BarProps {
  /** Axis positions. `to` at or before `from` draws the shortest bar. */
  from: number
  to: number
  color?: BarColor
  /** The shape of the end, so an open or unknown end reads apart without colour. */
  end?: BarEnd
  /** A thin line, for a record that only frames others. */
  thin?: boolean
  /** A bracket frames child records. A dotted line marks time between records. */
  shape?: keyof typeof styles.barShape
  /** Extend this bracket's highlight down through its child tracks. */
  enclosure?: EnclosureHighlight
  /** Hatched: time spent waiting. */
  wait?: boolean
  selected?: boolean
  /** Sits in the middle of the interval. */
  center?: ReactNode
  /** Shows after the bar's end, such as the sign of a failure. */
  after?: ReactNode
  /** The exact timing, shown with the shared tooltip's standard hover delay. */
  title?: string
}

/** An interval on the axis. */
export function Bar({
  from,
  to,
  color = 'blue',
  end = 'ended',
  thin = false,
  shape,
  enclosure,
  wait = false,
  selected = false,
  center,
  after,
  title,
}: BarProps) {
  const position = place(from, Math.max(to - from, 0))
  const bar = (
    <div
      className={classNames(
        styles.bar[end],
        wait ? styles.waitBar : styles.barColor[color],
        thin && styles.thinBar,
        shape && styles.barShape[shape],
        enclosure ? styles.enclosure : selected && styles.selectedBar,
      )}
      style={position}
      aria-description={title}
      data-timeline-bar={wait ? 'wait' : end}
      data-timeline-shape={shape}
      data-timeline-enclosure={enclosure}
    >
      {wait && <span className={styles.waitFill} data-timeline-wait-fill aria-hidden />}
      {shape === 'dotted' && (
        <span className={styles.dottedStroke} data-timeline-dotted-line aria-hidden />
      )}
      {center && (
        <span className={shape === 'dotted' ? styles.dottedCenter : styles.barCenter} aria-hidden>
          {center}
        </span>
      )}
    </div>
  )
  return (
    <>
      {title ? <Tooltip content={title}>{bar}</Tooltip> : bar}
      {after && (
        <span className={end === 'ongoing' ? styles.afterOpen : styles.after} style={position}>
          {after}
        </span>
      )}
    </>
  )
}

export type MarkShape = keyof typeof styles.mark

export interface MarkProps {
  /** Axis position. */
  at: number
  shape: MarkShape
  /** The mark's accessible name, such as "log #4". */
  label: string
  /** More about it, shown on hover: its exact time. */
  title?: string
  /** Exact timing and other details for assistive technology. */
  description?: string
  /** The mark's record is the one a detail shows. */
  current?: boolean
  href?: string
  onClick?: MouseEventHandler<HTMLElement>
}

/**
 * A point on the axis that opens something: a link with `href`, or else a button. It is
 * no Tab stop: the caller moves through marks with its own keys.
 */
export function Mark({
  at,
  shape,
  label,
  title,
  description,
  current = false,
  href,
  onClick,
}: MarkProps) {
  const props = {
    className: styles.mark[shape],
    style: place(at, 0),
    'aria-label': label,
    'aria-description': description,
    'aria-current': current || undefined,
    title: title ?? label,
    tabIndex: -1,
    'data-timeline-mark': shape,
    onClick,
  }
  return href === undefined ? (
    <button type="button" {...props} />
  ) : (
    // `aria-label` names the link.
    <a href={href} {...props} />
  )
}

/** Compressed gaps, on the visible axis or the full overview, with one shared hover hint. */
export function Folds({
  controller,
  label,
  center,
  overview = false,
}: {
  controller: TimelineController
  /** What the compressed gap represents, in the caller's terms. */
  label: (fold: Fold) => string
  /** The glyph between the dotted lines; it carries no meaning apart from `label`. */
  center: ReactNode
  /** Shows every fold on the full scale rather than only those in the current view. */
  overview?: boolean
}) {
  const { scale, view } = useTimelineView(controller)
  const range = overview ? { from: 0, to: scale.extent } : view
  const span = range.to - range.from
  if (!(span > 0)) return null
  return foldsIn(scale, range).map((fold) => {
    const from = Math.max(range.from, fold.at)
    const to = Math.min(range.to, fold.at + fold.width)
    const text = label(fold)
    return (
      <Tooltip key={fold.from} content={text}>
        <span
          role="img"
          aria-label={text}
          data-timeline-fold=""
          className={styles.fold}
          style={{
            left: `${(((from + to) / 2 - range.from) / span) * 100}%`,
            width: `${((to - from) / span) * 100}%`,
          }}
        >
          <span className={styles.foldCenter} aria-hidden>
            {center}
          </span>
        </span>
      </Tooltip>
    )
  })
}

/** Tick labels across the view. Each reads the time at its own position. */
export function Axis({
  controller,
  ticks = 5,
  format,
}: {
  controller: TimelineController
  ticks?: number
  format: (time: number) => ReactNode
}) {
  const { scale, view } = useTimelineView(controller)
  const positions = viewTicks(view, ticks)
  return (
    <div className={styles.axis} aria-hidden>
      {positions.map((position, index) => (
        <Typography.CodeSmallInline
          key={index}
          variant="tertiary"
          className={styles.tick}
          style={{ left: `${(index / (positions.length - 1 || 1)) * 100}%` }}
        >
          {format(scale.toTime(position))}
        </Typography.CodeSmallInline>
      ))}
    </div>
  )
}

/**
 * One interval in a `Minimap`, as a thin line in lane `lane` of `lanes`, counted from the
 * top. Lanes let intervals that overlap in time show one above the other, as the rows of
 * the timeline do. It only draws: the window and the timeline itself state the values.
 */
export function MinimapSpan({
  from,
  to,
  lane = 0,
  lanes = 1,
  color = 'neutral',
  end = 'ended',
  flagged = false,
}: {
  /** Axis positions. */
  from: number
  to: number
  lane?: number
  lanes?: number
  color?: BarColor
  /**
   * How it ends, by shape: an ended line is solid, an ongoing one is dashed, and an unknown
   * one is dotted. Extend an ongoing span to the end of the axis; give an unknown one only
   * what is known, since nothing says when it ended.
   */
  end?: 'ended' | 'ongoing' | 'unknown'
  /**
   * It needs a look, such as a failure: a vertical tick stands across its line where it
   * starts. Draw flagged spans after the others, so a neighbour in the lane does not cover it.
   */
  flagged?: boolean
}) {
  return (
    <div
      className={classNames(
        styles.minimapSpan,
        styles.minimapSpanEnd[end],
        flagged && styles.minimapSpanFlagged,
        styles.barColor[color],
      )}
      data-timeline-span-end={end}
      data-timeline-span-flagged={flagged || undefined}
      style={
        {
          ...place(from, Math.max(to - from, 0)),
          [LANE]: String(lane),
          [LANE_COUNT]: String(Math.max(lanes, 1)),
        } as CSSProperties
      }
      data-timeline-span={color}
    />
  )
}

/** How the reader completed a minimap gesture; a click can activate an unchanged window. */
export type MinimapInteraction = 'click' | 'drag' | 'keyboard'

/**
 * The whole axis in a strip, with a window over the part the timeline shows. Drag the
 * window, or press on the strip, to move the view. With focus on the window, ← and → pan,
 * + and − zoom, and Home shows everything. Its children draw on the whole axis: a
 * `MinimapSpan` for each interval, or a `Bar`.
 */
export function Minimap({
  controller,
  label,
  valueText,
  description,
  onPanCommit,
  windowContent,
  children,
}: {
  controller: TimelineController
  /** The window's accessible name. */
  label: string
  /** The range the view shows, as assistive technology reads it. */
  valueText: string
  /** What the strip draws, in words, for a reader who cannot see its lines. */
  description?: string
  /** Reports a completed gesture. A click or Enter/Space activates even an unchanged window. */
  onPanCommit?: (state: TimelineView, interaction: MinimapInteraction) => void
  /** Noninteractive content drawn inside the visible-range rectangle, such as a hint. */
  windowContent?: ReactNode
  children?: ReactNode
}) {
  const describedBy = useId()
  const { scale, view, full } = useTimelineView(controller)
  const strip = useRef<HTMLDivElement>(null)
  const drag = useRef<{
    pointer: number
    x: number
    y: number
    from: number
    moved: boolean
  } | null>(null)
  const span = view.to - view.from
  const toAxis = (clientX: number) => {
    const box = strip.current?.getBoundingClientRect()
    return box?.width ? ((clientX - box.left) / box.width) * scale.extent : 0
  }
  const onPointerDown = (event: PointerEvent<HTMLDivElement>) => {
    if (event.button !== 0 || drag.current) return
    event.preventDefault()
    strip.current?.querySelector<HTMLElement>('[role=slider]')?.focus({ preventScroll: true })
    const onWindow = (event.target as Element).closest('[role=slider]')
    // A press outside the window centres the view there, then drags it.
    const from = onWindow ? view.from : toAxis(event.clientX) - span / 2
    if (!onWindow) controller.setView({ from, to: from + span })
    drag.current = {
      pointer: event.pointerId,
      x: event.clientX,
      y: event.clientY,
      from: controller.get().view.from,
      moved: false,
    }
    event.currentTarget.setPointerCapture?.(event.pointerId)
  }
  const onPointerMove = (event: PointerEvent<HTMLDivElement>) => {
    const start = drag.current
    const box = strip.current?.getBoundingClientRect()
    if (!start || start.pointer !== event.pointerId || !box?.width) return
    // Ignore click jitter. Crossing the threshold stays a drag even if it returns to its start.
    if (Math.hypot(event.clientX - start.x, event.clientY - start.y) > 4) start.moved = true
    if (!start.moved) return
    const from = start.from + ((event.clientX - start.x) / box.width) * scale.extent
    controller.setView({ from, to: from + span })
  }
  const endDrag = (event: PointerEvent<HTMLDivElement>, commit: boolean) => {
    const start = drag.current
    if (!start || start.pointer !== event.pointerId) return
    drag.current = null
    const state = controller.get()
    if (commit) onPanCommit?.(state, start.moved ? 'drag' : 'click')
  }
  const onKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    if (event.altKey || event.ctrlKey || event.metaKey) return
    if (event.key === 'Enter' || event.key === ' ') {
      onPanCommit?.(controller.get(), 'click')
      event.preventDefault()
      event.stopPropagation()
      return
    }
    const step = event.shiftKey ? 0.5 : 0.1
    const initialFrom = controller.get().view.from
    if (event.key === 'ArrowLeft') controller.pan(-step)
    else if (event.key === 'ArrowRight') controller.pan(step)
    else if (event.key === '+' || event.key === '=') controller.zoom(1 / 1.5)
    else if (event.key === '-' || event.key === '_') controller.zoom(1.5)
    else if (event.key === 'Home' || event.key === '0') controller.fit()
    else return
    if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
      const state = controller.get()
      if (state.view.from !== initialFrom) onPanCommit?.(state, 'keyboard')
    }
    event.preventDefault()
    event.stopPropagation()
  }
  return (
    <div
      ref={strip}
      className={styles.minimap}
      style={{ [VIEW_SPAN]: String(scale.extent) } as CSSProperties}
      onPointerDown={onPointerDown}
      onPointerMove={onPointerMove}
      onPointerUp={(event) => endDrag(event, true)}
      onPointerCancel={(event) => endDrag(event, false)}
      onLostPointerCapture={(event) => endDrag(event, false)}
    >
      {children}
      {description && (
        <span id={describedBy} className={visuallyHidden}>
          {description}
        </span>
      )}
      <div
        role="slider"
        aria-describedby={description ? describedBy : undefined}
        tabIndex={0}
        aria-label={label}
        aria-orientation="horizontal"
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={Math.round(((view.from + view.to) / 2 / scale.extent) * 100)}
        aria-valuetext={valueText}
        data-full={full || undefined}
        className={styles.minimapWindow}
        style={{
          left: `${(view.from / scale.extent) * 100}%`,
          width: `${(span / scale.extent) * 100}%`,
        }}
        onKeyDown={onKeyDown}
      >
        {windowContent}
      </div>
    </div>
  )
}

/**
 * What leads an interval on its track, such as its icon and controls: it ends where the
 * interval starts, `width` pixels wide, and never starts before the track.
 */
export function Lead({ at, width, children }: { at: number; width: number; children: ReactNode }) {
  return (
    <span
      className={styles.lead}
      style={{ ...place(at, 0), [LEAD_WIDTH]: `${width}px` } as CSSProperties}
      data-timeline-lead=""
    >
      {children}
    </span>
  )
}

/**
 * A note about the interval at `at`, under its track, from where a lead `width` pixels
 * wide starts. It never overflows the track's width. It repeats what the record states
 * elsewhere, for the eye, so assistive technology skips it.
 */
export function Note({
  at,
  width,
  className,
  children,
}: {
  at: number
  width: number
  className?: string
  children: ReactNode
}) {
  return (
    <span
      className={classNames(styles.note, className)}
      style={{ ...place(at, 0), [LEAD_WIDTH]: `${width}px` } as CSSProperties}
      aria-hidden
      data-timeline-note=""
    >
      {children}
    </span>
  )
}

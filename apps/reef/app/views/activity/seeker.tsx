import {
  createContext,
  memo,
  useContext,
  useEffect,
  useId,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type CSSProperties,
  type ReactNode,
} from 'react'
import { toolOwner } from '@/lib/call-root'
import * as Button from '@/wax/components/button'
import { Icon } from '@/wax/components/icon'
import { ProviderMarksContext, type ProviderMark } from './call-tool'
import { recordIcon, rowLabel } from './record'
import type { TimeScale } from '@/wax/components/timeline'
import { RecordTooltip } from './record-tooltip'
import type { WaterfallRecord, WaterfallRow } from './trace'
import type { ActivityRow } from './types'
import {
  angleOf,
  apart,
  arcAngles,
  arcCenter,
  backdropRadius,
  capture,
  easeOutTime,
  END_ANGLE,
  SEEKER_DEFAULTS,
  inSnapStrip,
  makeRoom,
  pointAt,
  SCRUB_BELOW,
  scrubDensity,
  scrubSpeed,
  scrubTo,
  snapTarget,
  windowAt,
  zoneOf,
  type ArcPoint,
  type SeekerArc,
  type SeekerPointer,
  type SeekerSettings,
} from './seeker-arc'
import * as styles from './seeker.css'

/** The knobs of the seeker. Stories change them; the app keeps the defaults. */
export const SeekerSettingsContext = createContext(SEEKER_DEFAULTS)

/** How long an icon travels between its dot and the arc. */
const TRAVEL_MS = 160
/** How near the apex's dot a click on the dots' line picks the apex. */
const APEX_CLICK = 14

const property = (variable: string) => variable.slice(4, -1)
const emphasisProperty = property(styles.emphasis)
const layerProperty = property(styles.layer)
const offsetProperty = property(styles.offset)
const travelProperty = property(styles.travel)
const angleProperty = property(styles.angle)
// A lowered icon keeps its offset and its angle: it goes down from where it was on the arc.
const liftedProperties = [emphasisProperty, layerProperty, travelProperty]
const image = (url: string) => `url(${JSON.stringify(url)})`

const runTitle = (run: Extract<ActivityRow, { kind: 'run' }>) =>
  run.submission?.intent || run.intent || rowLabel(run)

interface Marker {
  record: WaterfallRecord
  provider: ProviderMark | undefined
  icon: ReturnType<typeof recordIcon>
  label: string
  x: number
}

interface MarkerActions {
  preview: (name: string | null) => void
  dismiss: (name: string) => void
  focus: (name: string, visible: boolean) => void
  blur: (name: string) => void
  select: (record: WaterfallRecord) => void
}

/** A hover changes the card and one description, so each marker is memoized. */
const MarkerButton = memo(function MarkerButton({
  marker: { record, icon, provider, label, x },
  index,
  count,
  current,
  tabStop,
  describedBy,
  actions,
}: {
  marker: Marker
  index: number
  count: number
  current: boolean
  tabStop: boolean
  describedBy: string | undefined
  actions: MarkerActions
}) {
  const name = record.row.name
  return (
    <Button.Container
      variant="bare"
      size="22"
      className={styles.marker}
      style={{ [property(styles.x)]: x } as CSSProperties}
      data-seeker-record={name}
      ariaLabel={label}
      aria-current={current || undefined}
      aria-describedby={describedBy}
      tabIndex={tabStop ? 0 : -1}
      onPointerDown={(event) => {
        // Live work can move the icon between press and release; the click stays its own.
        if (event.button === 0) event.currentTarget.setPointerCapture(event.pointerId)
      }}
      onFocus={(event) => actions.focus(name, event.currentTarget.matches(':focus-visible'))}
      onBlur={() => actions.blur(name)}
      onClick={() => {
        actions.preview(null)
        actions.select(record)
      }}
      onKeyDown={(event) => {
        if (event.key === 'Escape') {
          // With a card up the key is the card's alone, not also the drawer's around it.
          if (describedBy) event.stopPropagation()
          actions.dismiss(name)
        }
        const target =
          event.key === 'ArrowLeft'
            ? index - 1
            : event.key === 'ArrowRight'
              ? index + 1
              : event.key === 'Home'
                ? 0
                : event.key === 'End'
                  ? count - 1
                  : undefined
        if (target === undefined) return
        event.preventDefault()
        event.currentTarget.parentElement?.querySelectorAll('button')[target]?.focus()
      }}
    >
      <span className={styles.glyph} aria-hidden>
        {provider?.icons ? (
          <span
            className={styles.providerGlyph}
            style={
              {
                [property(styles.logoLight)]: image(provider.icons.light),
                [property(styles.logoDark)]: image(provider.icons.dark ?? provider.icons.light),
              } as CSSProperties
            }
          />
        ) : provider ? (
          provider.displayName.charAt(0)
        ) : (
          icon && <Icon name={icon.name} size="18" />
        )}
      </span>
    </Button.Container>
  )
})

/** What the pointer and the keyboard hold of the seeker. */
interface Held {
  pointer: { clientX: number; clientY: number } | null
  /** The record under keyboard focus. */
  focus: string | null
  /** The record whose card Escape put away, until another record or none takes its place. */
  dismissed: string | null
  arc: SeekerArc | null
  /** The record at the top of the arc, and where the window is from its dot. */
  anchor: { name: string; dx: number } | null
}

/** The lifted icon under a pointer on the arc, as its place in the arc, or -1. */
function hoveredSlot(
  pointer: SeekerPointer,
  arc: SeekerArc,
  angles: readonly number[],
  settings: SeekerSettings,
) {
  const hit = Math.max(13, settings.iconSize / 2 + 4)
  const half = settings.iconSize / 2
  const icons = angles.map((angle) => pointAt(arc.center, angle, settings))
  const nearest = (from: ArcPoint, within: number) => {
    let best = hit
    let slot = -1
    icons.forEach((icon, index) => {
      const distance = Math.hypot(from.x - icon.x, from.y - icon.y)
      const inside =
        Math.abs(pointer.x - icon.x) <= within && Math.abs(pointer.y - icon.y) <= within
      if (distance < best && inside) {
        best = distance
        slot = index
      }
    })
    return slot
  }
  if (pointer.y < -3) {
    const slot = nearest(
      pointAt(arc.center, angleOf(pointer, arc.center, settings), settings),
      half,
    )
    if (slot >= 0) return slot
  }
  return nearest(pointer, hit)
}

/** Writes the open arc on the page without a render, which a thousand dots make too slow. */
function seekerView(node: HTMLElement, settings: SeekerSettings) {
  const buttons = [...node.querySelectorAll('button')]
  const part = <E extends Element>(selector: string) => node.querySelector<E>(selector)
  const backdrop = part<HTMLElement>('[data-seeker-arc]')!
  const guide = part<SVGPathElement>('[data-seeker-path="arc"]')!
  const rim = part<SVGPathElement>('[data-seeker-path="rim"]')!
  const baseline = part<SVGPathElement>('[data-seeker-path="baseline"]')
  const gapLine = part<SVGPathElement>('[data-seeker-path="gap"]')
  const scrub = part<HTMLElement>('[data-seeker-scrub]')
  const more = [...node.querySelectorAll<HTMLElement>('[data-seeker-more]')]
  const raised = new Set<HTMLButtonElement>()
  // Where the timeline line opens, which it keeps while the arc fades out.
  let gap: { left: number; right: number } | null = null
  const lower = (button: HTMLButtonElement) => {
    for (const name of liftedProperties) button.style.removeProperty(name)
    delete button.dataset.seekerLifted
    raised.delete(button)
  }
  /** The arc from one end to the other, in the coordinates of the guide, whose foot is the line. */
  const section = (center: number, inset: number) => {
    const radii = {
      ...settings,
      radiusX: settings.radiusX - inset,
      radiusY: settings.radiusY - inset,
    }
    const from = pointAt(center, -END_ANGLE, radii)
    const to = pointAt(center, END_ANGLE, radii)
    const top = settings.radiusY
    return `${from.x} ${top + from.y} A ${radii.radiusX} ${radii.radiusY} 0 0 1 ${to.x} ${top + to.y}`
  }
  return {
    clear: () => raised.forEach(lower),
    draw(
      arc: SeekerArc | null,
      angles: readonly number[],
      hovered: number,
      places: readonly number[],
      width: number,
    ) {
      const lifted = new Set(arc?.captured.map((index) => buttons[index]!))
      for (const button of raised) if (!lifted.has(button)) lower(button)
      const apexSlot = arc ? arc.captured.indexOf(arc.apex) : -1
      const place = (index: number, slot: number) => {
        const { style } = buttons[index]!
        style.setProperty(offsetProperty, `${arc!.center - places[index]!}px`)
        style.setProperty(angleProperty, String(angles[slot]!))
      }
      const rising =
        arc?.captured.flatMap((index, slot) =>
          raised.has(buttons[index]!) ? [] : [[index, slot]],
        ) ?? []
      for (const [index, slot] of rising) place(index!, slot!)
      // A rising icon takes its place on the arc before it is lifted, so that it goes
      // straight there rather than round from the place it had last.
      if (rising.length) void getComputedStyle(buttons[rising[0]![0]!]!).translate
      arc?.captured.forEach((index, slot) => {
        const button = buttons[index]!
        place(index, slot)
        button.style.setProperty(travelProperty, '1')
        button.style.setProperty(emphasisProperty, '1')
        button.style.setProperty(
          layerProperty,
          String(slot === hovered ? 200 : 100 - Math.abs(slot - apexSlot)),
        )
        button.dataset.seekerLifted = 'true'
        raised.add(button)
      })

      const visible = Boolean(arc && (arc.captured.length || !settings.dismissWhenEmpty))
      node.toggleAttribute('data-seeker-open', visible)
      if (visible) {
        gap = arc!.captured.length
          ? {
              left: Math.max(0, places[arc!.captured[0]!]! - settings.restSize / 2),
              right: Math.min(width, places[arc!.captured.at(-1)!]! + settings.restSize / 2),
            }
          : null
        backdrop.style.left = `${arc!.center}px`
        const curve = section(arc!.center, 0)
        const foot = settings.radiusY
        guide.setAttribute(
          'd',
          settings.circle === 'radial'
            ? ''
            : gap
              ? `M ${gap.left} ${foot} L ${curve} L ${gap.right} ${foot}`
              : `M ${curve}`,
        )
        rim.setAttribute('d', settings.circle === 'double' ? `M ${section(arc!.center, 3)}` : '')
      }
      baseline?.setAttribute(
        'd',
        gap ? `M 0 0 H ${gap.left} M ${gap.right} 0 H ${width}` : `M 0 0 H ${width}`,
      )
      gapLine?.setAttribute('d', gap ? `M ${gap.left} 0 H ${gap.right}` : '')
      if (scrub) {
        scrub.hidden = !arc
        const reach = settings.radiusX + settings.iconSize / 2
        if (arc) {
          scrub.style.left = `${arc.center - reach}px`
          scrub.style.width = `${2 * reach}px`
        }
      }
      for (const badge of more) {
        const side = badge.dataset.seekerMore as 'left' | 'right'
        const count = arc?.hidden[side] ?? 0
        badge.hidden = !count
        if (!count) continue
        badge.textContent = `+${count}`
        badge.setAttribute(
          'aria-label',
          `${count} more record${count === 1 ? '' : 's'} on the ${side}`,
        )
        const direction = side === 'left' ? -1 : 1
        badge.style.left = `${arc!.center + direction * settings.radiusX * 0.55}px`
      }
    },
  }
}

/** The height in the window above which `node` does not show: the top of what scrolls it. */
function cutAbove(node: Element) {
  let top = 0
  for (let at = node.parentElement; at; at = at.parentElement)
    if (getComputedStyle(at).overflowY !== 'visible')
      top = Math.max(top, at.getBoundingClientRect().top)
  return top
}

/**
 * A dot for each record the timeline shows, above the overview strip it wraps. Pointing at
 * the strip or at the dots lifts the records nearest the pointer onto a semicircle, over
 * what is above the seeker.
 */
export function Seeker({
  rows,
  records,
  scale,
  selected,
  onPick,
  children,
}: {
  /** The records the table shows: a collapsed record hides the dots under it. */
  rows: readonly WaterfallRow[]
  /** Every record of the trace by name, for the names of a record's Run and parents. */
  records: ReadonlyMap<string, ActivityRow>
  scale: TimeScale
  selected: string | null
  onPick: (record: WaterfallRecord) => void
  /** The overview strip. */
  children: ReactNode
}) {
  const settings = useContext(SeekerSettingsContext)
  const providers = useContext(ProviderMarksContext)
  const seeker = useRef<HTMLDivElement>(null)
  const overlay = useRef<HTMLDivElement>(null)
  const strip = useRef<HTMLDivElement>(null)
  const [focused, setFocused] = useState<string>()
  const [preview, setPreview] = useState<string | null>(null)
  const tooltipId = useId()
  const card = useRef<HTMLDivElement>(null)
  const markers = useMemo(
    () =>
      rows
        .flatMap((record) => {
          if (record.kind !== 'record' || record.row.kind === 'task') return []
          const { row } = record
          const provider =
            row.kind === 'invocation' ? toolOwner(row.callPath, providers)?.provider : undefined
          const run = row.kind === 'invocation' ? records.get(row.run) : undefined
          return [
            {
              record,
              provider,
              icon: provider ? undefined : recordIcon(row, providers),
              label:
                row.kind === 'run'
                  ? runTitle(row)
                  : [rowLabel(row), run?.kind === 'run' && runTitle(run)]
                      .filter(Boolean)
                      .join(' · '),
              x: scale.toAxis(record.start) / scale.extent,
            },
          ]
        })
        .toSorted((a, b) => a.x - b.x),
    [providers, records, rows, scale],
  )
  const tabStop =
    markers.find(({ record }) => record.row.name === (focused ?? selected)) ?? markers[0]
  const note = preview !== selected && markers.find(({ record }) => record.row.name === preview)

  // Live work lays the markers out again each second, so what the pointer and the keyboard
  // hold outlives the layout.
  const held = useRef<Held>({
    pointer: null,
    focus: null,
    dismissed: null,
    arc: null,
    anchor: null,
  })
  const redraw = useRef(() => {})
  const latest = useRef({ onPick })
  useEffect(() => {
    latest.current = { onPick }
  })
  const actions = useMemo(
    () => ({
      preview: setPreview,
      dismiss: (name: string) => {
        held.current.dismissed = name
        setPreview((current) => (current === name ? null : current))
      },
      focus: (name: string, visible: boolean) => {
        setFocused(name)
        held.current.focus = visible ? name : null
        redraw.current()
      },
      blur: (name: string) => {
        if (held.current.focus === name) held.current.focus = null
        setPreview((current) => (current === name ? null : current))
        redraw.current()
      },
      select: (record: WaterfallRecord) => latest.current.onPick(record),
    }),
    [],
  )

  useLayoutEffect(() => {
    const root = seeker.current
    const node = overlay.current
    const below = strip.current
    if (!root || !node || !below) return
    const view = seekerView(node, settings)
    const names = markers.map(({ record }) => record.row.name)
    const state = held.current
    let frame = 0
    let time = 0
    let density = 1
    let changed = -Infinity
    let jump: ReturnType<typeof snapTarget> = null
    let drawn: { group: string; angles: number[] } | null = null
    const places = (width: number) => markers.map(({ x }) => x * width)
    const windowPlaces = (width: number) => apart(places(width))
    const schedule = () => {
      cancelAnimationFrame(frame)
      frame = requestAnimationFrame(update)
    }
    const pointerIn = (box: DOMRect): SeekerPointer | null => {
      if (!state.pointer) return null
      const { clientX, clientY } = state.pointer
      const map = below.getBoundingClientRect()
      return {
        x: clientX - box.left,
        y: clientY - box.bottom + SCRUB_BELOW,
        onStrip:
          clientX >= map.left &&
          clientX <= map.right &&
          clientY >= map.top &&
          clientY <= map.bottom,
      }
    }
    function update(now = performance.now()) {
      cancelAnimationFrame(frame)
      const box = node!.getBoundingClientRect()
      const { width } = box
      if (!width) return
      const dots = windowPlaces(width)
      const pointer = pointerIn(box)
      let open = pointer ? state.arc : null
      let jumped = Boolean(jump && pointer && inSnapStrip(pointer, jump.edge, jump.direction))
      if (!jumped) {
        jump = open && pointer ? snapTarget(dots, open, pointer, settings) : null
        if (open && jump) {
          open = { ...open, place: jump.place }
          jumped = true
        }
      }
      const zone = jumped ? 'arc' : zoneOf(open, pointer, settings)
      let moving = false
      let stepped = false
      if (open && pointer && (zone === 'inner' || zone === 'outer')) {
        const elapsed = time ? Math.min(0.05, (now - time) / 1000) : 0
        const target = scrubDensity(open.available)
        density = elapsed ? density + (target - density) * (1 - Math.exp(-10 * elapsed)) : target
        const speed = scrubSpeed((pointer.x - open.center) / settings.radiusX, settings)
        const end = Math.max(width, dots.at(-1) ?? 0)
        const place = Math.min(
          end,
          Math.max(0, open.place + speed * density * (width / 400) * elapsed),
        )
        moving = speed < 0 ? open.place > 0 : speed > 0 && open.place < end
        const next = scrubTo(dots, open, place, width, settings, now - changed)
        stepped = next.captured.join() !== open.captured.join()
        open = next
      } else density = 1
      const focus = state.focus === null ? -1 : names.indexOf(state.focus)
      const arc = pointer
        ? capture(dots, pointer, open, width, settings)
        : focus >= 0
          ? windowAt(dots, dots[focus]!, width, settings, focus)
          : null
      const active = jumped ? 'arc' : zoneOf(arc, pointer, settings)
      // A window that just came under the scrub strip starts to move on the next frame.
      moving ||= zone === 'idle' && (active === 'inner' || active === 'outer')
      time = moving ? now : 0
      state.arc = arc
      state.anchor =
        arc && arc.apex >= 0 ? { name: names[arc.apex]!, dx: arc.place - dots[arc.apex]! } : null

      let angles = arc ? arcAngles(arc.captured.length, settings.falloff) : []
      let hovered = -1
      if (arc && pointer && active === 'arc') {
        const group = arc.captured.map((index) => names[index]).join()
        // The pointer is read against the icons as they were drawn, with the room they made.
        hovered = hoveredSlot(
          pointer,
          arc,
          drawn?.group === group ? drawn.angles : angles,
          settings,
        )
        if (hovered >= 0) angles = makeRoom(angles, hovered)
        drawn = { group, angles }
      } else drawn = null
      view.draw(arc, angles, hovered, places(width), width)
      // Timed once drawn: a busy page runs a frame's work well after the frame's own time `now`,
      // and the next change must still wait its whole turn on screen.
      if (stepped) changed = performance.now()

      const over = arc && hovered >= 0 ? names[arc.captured[hovered]!]! : null
      const shown = pointer ? over : focus >= 0 ? names[focus]! : null
      if (shown !== state.dismissed) state.dismissed = null
      setPreview(shown === state.dismissed ? null : shown)
      if (moving) schedule()
    }
    const close = () => {
      cancelAnimationFrame(frame)
      state.pointer = null
      state.arc = null
      state.anchor = null
      jump = null
      update()
    }
    const move = (event: PointerEvent) => {
      if (event.pointerType === 'touch') return
      // A press on the strip drags its window: the arc would cover what the drag shows.
      if (event.buttons) {
        if (below.contains(event.target as Node)) close()
        return
      }
      state.pointer = { clientX: event.clientX, clientY: event.clientY }
      schedule()
    }
    const press = (event: MouseEvent) => {
      const { arc } = state
      const target = event.target as Element
      if (arc && arc.apex >= 0 && node.contains(target) && !target.closest('button')) {
        const box = node.getBoundingClientRect()
        const x = event.clientX - box.left - places(box.width)[arc.apex]!
        const y = event.clientY - box.bottom + SCRUB_BELOW
        if (Math.hypot(x, y) < APEX_CLICK) latest.current.onPick(markers[arc.apex]!.record)
      }
      // A pick opens the detail panel, which can resize the strip under the arc.
      close()
    }
    // A new layout or width moves the dots: the open window goes with the record at its top.
    const follow = () => {
      const apex = state.anchor ? names.indexOf(state.anchor.name) : -1
      if (state.arc && state.anchor && apex >= 0) {
        const { width } = node.getBoundingClientRect()
        const place = windowPlaces(width)[apex]! + state.anchor.dx
        state.arc = { ...state.arc, place, center: arcCenter(place, width, settings) }
      }
      update()
    }
    const resized = new ResizeObserver(follow)
    resized.observe(node)
    redraw.current = () => update()
    follow()
    root.addEventListener('pointermove', move)
    root.addEventListener('pointerleave', close)
    root.addEventListener('click', press)
    return () => {
      cancelAnimationFrame(frame)
      resized.disconnect()
      redraw.current = () => {}
      view.clear()
      root.removeEventListener('pointermove', move)
      root.removeEventListener('pointerleave', close)
      root.removeEventListener('click', press)
    }
  }, [markers, settings])

  // Every render, since the card's height and the room above it change with its record.
  useLayoutEffect(() => {
    const node = card.current
    if (!node || !overlay.current || !strip.current) return
    node.style.top = node.style.bottom = ''
    if (node.getBoundingClientRect().top >= cutAbove(node)) return
    node.style.bottom = 'auto'
    node.style.top = `${strip.current.getBoundingClientRect().bottom - overlay.current.getBoundingClientRect().top}px`
  })

  const delay = TRAVEL_MS * easeOutTime(settings.tinyPath)
  const reach = backdropRadius(settings.radiusX, settings.iconSize)
  const height = backdropRadius(settings.radiusY, settings.iconSize)
  return (
    <div ref={seeker} className={styles.seeker}>
      <div
        ref={overlay}
        className={styles.overlay}
        style={
          {
            [property(styles.restSize)]: settings.restSize,
            [property(styles.iconSize)]: settings.iconSize,
            [property(styles.radiusX)]: `${settings.radiusX}px`,
            [property(styles.radiusY)]: `${settings.radiusY}px`,
            [property(styles.backdropWidth)]: `${2 * reach}px`,
            [property(styles.backdropHeight)]: `${height}px`,
            [property(styles.cardBottom)]: `${height + SCRUB_BELOW}px`,
            [property(styles.growDelay)]: `${delay}ms`,
            [property(styles.growDuration)]: `${TRAVEL_MS - delay}ms`,
          } as CSSProperties
        }
        data-seeker-circle={settings.circle}
        role="group"
        aria-label="Records on the overview"
      >
        <span className={styles.backdrop} data-seeker-arc="" aria-hidden />
        {settings.baseline && (
          <svg className={styles.baseline} aria-hidden>
            <path data-seeker-path="baseline" />
            <path className={styles.baselineGap} data-seeker-path="gap" />
          </svg>
        )}
        <svg className={styles.guide} aria-hidden>
          <path data-seeker-path="arc" />
          <path className={styles.innerRim} data-seeker-path="rim" />
        </svg>
        {settings.scrubOverlay && (
          <span className={styles.scrubLayer} data-seeker-scrub="" hidden />
        )}
        {(['left', 'right'] as const).map((side) => (
          <span key={side} className={styles.more} data-seeker-more={side} role="img" hidden />
        ))}
        {markers.map((marker, index) => {
          const name = marker.record.row.name
          return (
            <MarkerButton
              key={name}
              marker={marker}
              index={index}
              count={markers.length}
              current={name === selected}
              tabStop={marker === tabStop}
              describedBy={note && name === preview ? tooltipId : undefined}
              actions={actions}
            />
          )
        })}
        {note && (
          <div
            ref={card}
            role="tooltip"
            id={tooltipId}
            className={styles.card}
            style={{ [property(styles.x)]: note.x } as CSSProperties}
          >
            <RecordTooltip
              row={note.record.row}
              parents={note.record.parents.flatMap((name) => records.get(name) ?? [])}
            />
          </div>
        )}
      </div>
      <div ref={strip}>{children}</div>
    </div>
  )
}

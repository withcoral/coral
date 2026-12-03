import {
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
import * as styles from './genie-minimap.css'

/** How near a dot the pointer opens the arc, in pixels. */
const CAPTURE_RADIUS = 16
/** The pointer above this height over the dots' middle line is on its way to an icon. */
const CLIMB_HEIGHT = 12
/** Over a lifted icon, it is on its way from this height already. */
const ICON_CLIMB_HEIGHT = 6

interface Arc {
  center: number
  apex: number
  neighbors: [number[], number[]]
}

function captureArc(
  positions: readonly number[],
  x: number,
  y: number,
  width: number,
): Arc | undefined {
  const candidates = positions.flatMap((position, index) => {
    const distance = Math.hypot(x - position, y)
    return distance <= CAPTURE_RADIUS ? [{ index, distance }] : []
  })
  const apex = candidates.reduce<(typeof candidates)[number] | undefined>(
    (nearest, candidate) =>
      !nearest || candidate.distance < nearest.distance ? candidate : nearest,
    undefined,
  )
  if (!apex) return
  const edge = styles.BACKDROP_RADIUS
  return {
    center: Math.max(edge, Math.min(positions[apex.index]!, width - edge)),
    apex: apex.index,
    // The arc has room for two neighbors per side at the enlarged size.
    neighbors: [
      candidates
        .filter(({ index }) => index < apex.index)
        .slice(-2)
        .toReversed()
        .map(({ index }) => index),
      candidates
        .filter(({ index }) => index > apex.index)
        .slice(0, 2)
        .map(({ index }) => index),
    ],
  }
}

const property = (variable: string) => variable.slice(4, -1)
const emphasisProperty = property(styles.emphasis)
const layerProperty = property(styles.layer)
const shiftProperty = property(styles.shift)
const liftProperty = property(styles.lift)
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
  focus: (name: string) => void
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
      data-genie-record={name}
      ariaLabel={label}
      aria-current={current || undefined}
      aria-describedby={describedBy}
      tabIndex={tabStop ? 0 : -1}
      onPointerDown={(event) => {
        // Live work can move the icon between press and release; the click stays its own.
        if (event.button === 0) event.currentTarget.setPointerCapture(event.pointerId)
      }}
      onFocus={(event) => {
        actions.focus(name)
        if (event.currentTarget.matches(':focus-visible')) actions.preview(name)
      }}
      onBlur={() => actions.dismiss(name)}
      onClick={() => {
        actions.preview(null)
        actions.select(record)
      }}
      onKeyDown={(event) => {
        if (event.key === 'Escape') actions.dismiss(name)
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

/**
 * A dot for each record the timeline shows, above the overview strip it wraps. Pointing at
 * the dots lifts the nearest records onto a semicircle, over what is above the genie.
 */
export function GenieMinimap({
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
  /** The overview strip. The pointer leaves the genie when it moves down onto it. */
  children: ReactNode
}) {
  const providers = useContext(ProviderMarksContext)
  const genie = useRef<HTMLDivElement>(null)
  const overlay = useRef<HTMLDivElement>(null)
  const backdrop = useRef<HTMLSpanElement>(null)
  const [focused, setFocused] = useState<string>()
  const [preview, setPreview] = useState<string | null>(null)
  const tooltipId = useId()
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

  const latest = useRef({ onPick })
  useEffect(() => {
    latest.current = { onPick }
  })
  const actions = useMemo(
    () => ({
      preview: setPreview,
      dismiss: (name: string) => setPreview((current) => (current === name ? null : current)),
      focus: setFocused,
      select: (record: WaterfallRecord) => latest.current.onPick(record),
    }),
    [],
  )

  // The record at the top of the open arc, and where the pointer was from its dot. Live work
  // lays the markers out again each second and moves the dots, so the arc follows its record
  // instead of closing under a pointer that holds still.
  const opened = useRef<{ name: string; dx: number; y: number } | null>(null)
  useLayoutEffect(() => {
    const root = genie.current
    const node = overlay.current
    const disc = backdrop.current
    if (!root || !node || !disc) return
    const buttons = [...node.querySelectorAll('button')]
    const raised = new Set<HTMLButtonElement>()
    let arc: Arc | undefined
    let frame = 0
    const settle = () => {
      for (const button of raised) {
        for (const name of [emphasisProperty, layerProperty, shiftProperty, liftProperty])
          button.style.removeProperty(name)
        delete button.dataset.genieLifted
      }
      raised.clear()
    }
    const open = (px: number, py: number, width: number) => {
      const places = markers.map(({ x }) => x * width)
      settle()
      arc = captureArc(places, px, py, width)
      disc.hidden = !arc
      opened.current = arc
        ? { name: markers[arc.apex]!.record.row.name, dx: px - places[arc.apex]!, y: py }
        : null
      if (!arc) return
      const { center, apex, neighbors } = arc
      disc.style.left = `${center}px`
      const raise = (index: number, angle: number, depth: number) => {
        const button = buttons[index]!
        const radius = styles.ARC_RADIUS
        button.style.setProperty(
          shiftProperty,
          `${center + radius * Math.sin(angle) - places[index]!}px`,
        )
        button.style.setProperty(liftProperty, `${-radius * Math.cos(angle)}px`)
        button.style.setProperty(emphasisProperty, '1')
        button.style.setProperty(layerProperty, String(100 - depth))
        button.dataset.genieLifted = 'true'
        raised.add(button)
      }
      raise(apex, 0, 0)
      neighbors.forEach((side, index) => {
        const direction = index === 0 ? -1 : 1
        const step = side.length === 1 ? 0.87 : 0.78
        let angle = 0
        side.forEach((marker, depth) => {
          angle += direction * step * 0.68 ** depth
          raise(marker, angle, depth + 1)
        })
      })
    }
    const close = () => {
      cancelAnimationFrame(frame)
      settle()
      arc = undefined
      opened.current = null
      disc.hidden = true
      actions.preview(null)
    }
    const point = (event: PointerEvent) => {
      if (event.buttons) return
      const icon =
        event.target instanceof Element ? event.target.closest('[data-genie-lifted]') : null
      cancelAnimationFrame(frame)
      frame = requestAnimationFrame(() => {
        const box = node.getBoundingClientRect()
        const px = event.clientX - box.left
        // From the dots' middle line, negative upwards.
        const py = event.clientY - box.bottom + styles.SCRUB_BELOW
        // The strip below keeps its own pointer.
        if (py > styles.SCRUB_BELOW) return close()
        // Keep the icons in place while the pointer travels up and across them.
        const climbing =
          arc &&
          ((py < -CLIMB_HEIGHT && Math.hypot(px - arc.center, py) <= styles.BACKDROP_RADIUS) ||
            (icon && py < -ICON_CLIMB_HEIGHT))
        // A card belongs to a lifted icon. Over the dots, icons only pass under the pointer.
        actions.preview(climbing ? (icon?.getAttribute('data-genie-record') ?? null) : null)
        if (!climbing) open(px, py, box.width)
      })
    }
    const last = opened.current
    const apex = last ? markers.findIndex(({ record }) => record.row.name === last.name) : -1
    if (last && apex >= 0) {
      const { width } = node.getBoundingClientRect()
      open(markers[apex]!.x * width + last.dx, last.y, width)
    } else {
      opened.current = null
      disc.hidden = true
    }
    root.addEventListener('pointermove', point)
    root.addEventListener('pointerleave', close)
    // A pick opens the detail panel, which can resize the strip under the arc.
    root.addEventListener('click', close)
    return () => {
      cancelAnimationFrame(frame)
      settle()
      root.removeEventListener('pointermove', point)
      root.removeEventListener('pointerleave', close)
      root.removeEventListener('click', close)
    }
  }, [actions, markers])

  return (
    <div ref={genie} className={styles.genie}>
      <div
        ref={overlay}
        className={styles.overlay}
        role="group"
        aria-label="Records on the overview"
      >
        <span ref={backdrop} className={styles.backdrop} data-genie-arc="" aria-hidden hidden>
          <span className={styles.arcLine} />
        </span>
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
      {children}
    </div>
  )
}

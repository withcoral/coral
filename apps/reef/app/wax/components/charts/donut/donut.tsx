import type { ReactNode } from 'react'
import { Skeleton } from '@/wax/components/skeleton'
import { Tooltip } from '@/wax/components/tooltip'
import * as styles from './donut.css'

export interface DonutPart {
  label: string
  value: number
  color: string
  badge?: ReactNode
  /** The label, formatted value and share, also read by assistive technology. */
  description: string
}

const center = styles.size / 2
const outerRadius = center - styles.inset
const innerRadius = outerRadius - styles.thickness
/** The middle of the ring's width, which the badges sit on. */
const badgeRadius = (outerRadius + innerRadius) / 2

const ringPoint = (radius: number, fraction: number) => {
  const angle = fraction * 2 * Math.PI - Math.PI / 2
  return { x: center + radius * Math.cos(angle), y: center + radius * Math.sin(angle) }
}

/**
 * Spread badge centres, never slice boundaries. A 30px chord leaves 6px between
 * the 24px circles; one layout subpixel of headroom survives browser rounding.
 * Borrow space proportionally from the larger circular gaps, including the last
 * to first, then balance displacement so neither side of a cluster is favoured.
 * If too many badges fit no such gap, use the largest possible equal spacing.
 */
function badgePositions(midpoints: readonly number[]) {
  if (midpoints.length < 2) return midpoints
  const minimum = Math.min(
    Math.asin((24 + 6 + 1 / 16) / (2 * badgeRadius)) / Math.PI,
    1 / midpoints.length,
  )
  const gaps = midpoints.map((point, i) => (midpoints[i + 1] ?? midpoints[0]! + 1) - point)
  const deficit = gaps.reduce((sum, gap) => sum + Math.max(0, minimum - gap), 0)
  if (!deficit) return midpoints
  const slack = gaps.reduce((sum, gap) => sum + Math.max(0, gap - minimum), 0)
  const positions = [midpoints[0]!]
  for (let i = 1; i < midpoints.length; i++) {
    const gap = gaps[i - 1]!
    positions.push(
      positions[i - 1]! +
        Math.max(minimum, gap) -
        (slack ? (Math.max(0, gap - minimum) * deficit) / slack : 0),
    )
  }
  const shift =
    positions.reduce((sum, position, i) => sum + position - midpoints[i]!, 0) / positions.length
  return positions.map((position) => position - shift)
}

const point = (radius: number, fraction: number) => {
  const { x, y } = ringPoint(radius, fraction)
  return `${x} ${y}`
}
const arc = (radius: number, from: number, to: number, sweep: 0 | 1) =>
  `A ${radius} ${radius} 0 0 ${sweep} ${point(radius, (from + to) / 2)} A ${radius} ${radius} 0 0 ${sweep} ${point(radius, to)}`

/** Two half-arcs also draw a complete circle when just one part fills the ring. */
function sliceShape(start: number, length: number) {
  const end = start + length
  return `path("M ${point(outerRadius, start)} ${arc(outerRadius, start, end, 1)} L ${point(innerRadius, end)} ${arc(innerRadius, end, start, 0)} Z")`
}

/** A compact part-to-whole chart. Its caller owns category meanings and the legend. */
export function Donut({
  parts,
  total,
  children,
  loading = false,
}: {
  parts: readonly DonutPart[]
  total: number
  children: ReactNode
  loading?: boolean
}) {
  const slices: (DonutPart & { start: number; length: number })[] = []
  let offset = 0
  for (const part of parts) {
    if (!Number.isFinite(total) || total <= 0 || !Number.isFinite(part.value) || part.value <= 0)
      continue
    const length = Math.min(part.value / total, 1 - offset)
    if (length <= 0) continue
    slices.push({ ...part, start: offset, length })
    offset += length
  }
  const positions = badgePositions(slices.map(({ start, length }) => start + length / 2))
  return (
    <div className={styles.ring}>
      <div className={styles.track} aria-hidden />
      {loading && (
        <div className={styles.loadingRing} aria-hidden>
          <Skeleton width="100%" height="100%" />
        </div>
      )}
      {!loading &&
        slices.map(({ label, color, badge, description, start, length }, index) => {
          const { x, y } = ringPoint(badgeRadius, positions[index]!)
          return (
            <Tooltip key={label} content={description} delay={120} openOnTap>
              <span role="button" tabIndex={0} className={styles.segment} aria-label={description}>
                <span
                  className={styles.slice}
                  aria-hidden
                  style={{ backgroundColor: color, clipPath: sliceShape(start, length) }}
                />
                <span
                  className={styles.badge}
                  aria-hidden
                  style={{ left: x, top: y, borderColor: color }}
                >
                  {badge}
                </span>
              </span>
            </Tooltip>
          )
        })}
      <div className={styles.total}>{children}</div>
    </div>
  )
}

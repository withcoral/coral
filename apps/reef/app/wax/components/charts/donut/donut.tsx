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

const ringPoint = (radius: number, fraction: number) => {
  const angle = fraction * 2 * Math.PI - Math.PI / 2
  return { x: 60 + radius * Math.cos(angle), y: 60 + radius * Math.sin(angle) }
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
  return `path("M ${point(57, start)} ${arc(57, start, end, 1)} L ${point(45, end)} ${arc(45, end, start, 0)} Z")`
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
  let offset = 0
  return (
    <div className={styles.ring}>
      <div className={styles.track} aria-hidden />
      {loading && (
        <div className={styles.loadingRing} aria-hidden>
          <Skeleton width="100%" height="100%" />
        </div>
      )}
      {!loading &&
        parts.map(({ label, value, color, badge, description }) => {
          if (!Number.isFinite(total) || total <= 0 || !Number.isFinite(value) || value <= 0)
            return null
          const length = Math.min(value / total, 1 - offset)
          if (length <= 0) return null
          const start = offset
          offset += length
          const { x, y } = ringPoint(51, start + length / 2)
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

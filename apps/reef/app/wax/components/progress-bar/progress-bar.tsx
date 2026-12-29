import classNames from 'classnames'

import * as styles from './progress-bar.css'

export type ProgressBarTone = 'accent' | 'warning'

export interface ProgressBarProps {
  /** Accessible name describing what the bar measures. */
  label: string
  /** Current value (`>= 0`). Clamped to `max` for `aria-valuenow` and visual width. */
  value: number
  /** Maximum value (`> 0`). */
  max: number
  /** Visual fill tone; pair with distinct text beside the bar (WCAG 1.4.1). */
  tone?: ProgressBarTone
  /** What screen readers announce in place of the raw numbers, such as "$34 of $600". */
  valueText?: string
  className?: string
}

export function ProgressBar({
  label,
  value,
  max,
  tone = 'accent',
  valueText,
  className,
}: ProgressBarProps) {
  const safeMax = Math.max(0, max)
  const clamped = safeMax > 0 ? Math.min(Math.max(0, value), safeMax) : 0
  const percent = safeMax > 0 ? Math.round((clamped / safeMax) * 100) : 0

  return (
    <div
      aria-label={label}
      aria-valuemax={safeMax}
      aria-valuemin={0}
      aria-valuenow={clamped}
      aria-valuetext={valueText}
      className={classNames(styles.track, className)}
      role="progressbar"
    >
      <div className={styles.fill[tone]} style={{ width: `${percent}%` }} />
    </div>
  )
}

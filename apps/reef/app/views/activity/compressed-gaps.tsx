import { Icon } from '@/wax/components/icon'
import * as Timeline from '@/wax/components/timeline'
import { Tooltip } from '@/wax/components/tooltip'
import { preciseDuration } from './duration'
import * as styles from './waterfall.css'

/** The same compressed-gap marker on the full overview and the visible time axis. */
export function CompressedGaps({
  controller,
  overview = false,
}: {
  controller: Timeline.TimelineController
  overview?: boolean
}) {
  const { scale, view } = Timeline.useTimelineView(controller)
  const range = overview ? { from: 0, to: scale.extent } : view
  const span = range.to - range.from
  if (!(span > 0)) return null
  return Timeline.foldsIn(scale, range).map((fold) => {
    const from = Math.max(range.from, fold.at)
    const to = Math.min(range.to, fold.at + fold.width)
    const label = `${preciseDuration(fold.to - fold.from)} compressed`
    return (
      <Tooltip key={fold.from} content={label}>
        <span
          role="img"
          aria-label={label}
          data-timeline-fold=""
          className={styles.compressedGap}
          style={{
            left: `${(((from + to) / 2 - range.from) / span) * 100}%`,
            width: `${((to - from) / span) * 100}%`,
          }}
        >
          <span className={styles.compressedGapIcon} aria-hidden>
            <Icon name="BrainCog" size="14" color="secondary" />
          </span>
        </span>
      </Tooltip>
    )
  })
}

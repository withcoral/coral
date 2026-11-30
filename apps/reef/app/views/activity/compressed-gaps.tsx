import { Icon } from '@/wax/components/icon'
import * as Timeline from '@/wax/components/timeline'
import { preciseDuration } from './duration'

/** The same compressed-gap marker on the full overview and the visible time axis. */
export function CompressedGaps({
  controller,
  overview = false,
}: {
  controller: Timeline.TimelineController
  overview?: boolean
}) {
  return (
    <Timeline.Folds
      controller={controller}
      overview={overview}
      center={<Icon name="BrainCog" size="14" color="secondary" />}
      label={(fold) => `${preciseDuration(fold.to - fold.from)} compressed`}
    />
  )
}

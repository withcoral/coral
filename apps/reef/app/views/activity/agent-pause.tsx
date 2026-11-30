import { Icon } from '@/wax/components/icon'
import * as Timeline from '@/wax/components/timeline'
import { visuallyHidden } from '@/wax/components/visually-hidden.css'
import { preciseDuration } from './duration'

export function AgentPause({
  pause,
  scale,
}: {
  pause: Timeline.Interval
  scale: Timeline.TimeScale
}) {
  const duration = pause.to - pause.from
  const label = `Coral was waiting for your agent. ${preciseDuration(duration)}.`
  return (
    <>
      <span className={visuallyHidden}>{label}</span>
      <Timeline.Bar
        shape="dotted"
        color="neutral"
        from={scale.toAxis(pause.from)}
        to={scale.toAxis(pause.to)}
        title={label}
        center={<Icon name="BrainCog" size="14" color="secondary" />}
      />
    </>
  )
}

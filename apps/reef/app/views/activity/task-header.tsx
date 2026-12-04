import type { ReactNode } from 'react'
import { Typography } from '@/wax/components'
import * as DescriptionList from '@/wax/components/description-list'
import { IconPlate } from '@/wax/components/icon'
import { ContextImpact } from './context-impact'
import { stateIcon } from './detail-header'
import { Instant } from './instant'
import type { ActivityRow } from './types'
import * as styles from './task-header.css'

type TaskRow = Extract<ActivityRow, { kind: 'task' }>

/**
 * The open Task's name, which heads its drawer. Its state shows on the icon, whose shape
 * differs between states and which carries the state's name.
 */
export function TaskTitle({
  task,
  actions,
}: {
  task: Omit<TaskRow, 'kind'>
  /** Controls for the Task, such as following it live. */
  actions?: ReactNode
}) {
  const { name, tone } = stateIcon(task.outcome)
  return (
    <header className={styles.title}>
      <IconPlate name={name} tone={tone} label={task.outcome} />
      <div className={styles.name}>
        <Typography.HeadingSmall as="h2" className={styles.intent}>
          {task.intent}
        </Typography.HeadingSmall>
      </div>
      <div className={styles.controls}>{actions}</div>
    </header>
  )
}

/**
 * What a Task's own details said, beside where its time went: the context its results
 * used, when it ran, and the feedback its agent gave. Its waterfall below holds the
 * records under it, so no details panel shows the Task itself.
 */
export function TaskFacts({
  task,
  feedback,
}: {
  task: Omit<TaskRow, 'kind'>
  /** What the agent said of the Task when it ended, when Coral has it. */
  feedback?: string
}) {
  return (
    <section aria-label="Task">
      <DescriptionList.List density="dense">
        {/* The Task's stored total, as its row in the list shows it: — when unavailable. */}
        <DescriptionList.Row label="Context">
          <ContextImpact bytes={task.contextImpactBytes} partial={task.contextImpactPartial} />
        </DescriptionList.Row>
        <DescriptionList.Row label="Started">
          <Instant value={task.startedAt} />
        </DescriptionList.Row>
        {task.endedAt && (
          <DescriptionList.Row label="Ended">
            <Instant value={task.endedAt} />
          </DescriptionList.Row>
        )}
        {feedback !== undefined && (
          <DescriptionList.Row label="Feedback">
            {/* Keeps the agent's line breaks; the row owns the typography. */}
            <span className={styles.feedback}>{feedback}</span>
          </DescriptionList.Row>
        )}
      </DescriptionList.List>
    </section>
  )
}

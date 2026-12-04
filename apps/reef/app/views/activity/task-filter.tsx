import { useState } from 'react'
import { useLocation } from 'react-router'
import {
  ACTIVITY_FILTER_MAX_CHARS,
  ACTIVITY_FILTER_MIN_CHARS,
  activityFilterKey,
} from '@/lib/activity-filter'
import { Typography } from '@/wax/components'
import { TextInput } from '@/wax/components/inputs/text/text-input'
import * as styles from './task-activity.css'

/**
 * Filters the task list as you type. The address keeps the text, so a reload, a shared
 * link or Back shows it again. Each filter you start or clear adds one history entry;
 * the text you type after it replaces that entry.
 */
export function TaskFilter({
  id,
  apply,
}: {
  id: string
  apply: (typed: string, replace: boolean) => void
}) {
  const { search } = useLocation()
  const addressed = new URLSearchParams(search).get(activityFilterKey) ?? ''
  const [typed, setTyped] = useState(addressed)
  // The text this field last sent, and the address it last saw. An address that changes
  // to other text, such as on Back, replaces the text. A navigation still under way
  // leaves the address as it was.
  const [sent, setSent] = useState(addressed)
  const [seen, setSeen] = useState(addressed)
  // Whether the address shows an entry this field added, which more text may replace. An
  // entry still loading is not there to replace, so text typed meanwhile adds it instead.
  const [ownEntry, setOwnEntry] = useState(false)
  if (addressed !== seen) {
    setSeen(addressed)
    setOwnEntry(addressed === sent)
    if (addressed !== sent) {
      setSent(addressed)
      setTyped(addressed)
    }
  }
  const length = [...typed.trim()].length
  const short = length > 0 && length < ACTIVITY_FILTER_MIN_CHARS
  const hintId = `${id}-hint`
  return (
    <div className={styles.taskFilter}>
      <TextInput
        id={id}
        type="search"
        icon="Search"
        ariaLabel="Filter tasks"
        placeholder="Filter tasks"
        ariaDescribedBy={short ? hintId : undefined}
        autoComplete="off"
        maxLength={ACTIVITY_FILTER_MAX_CHARS}
        value={typed}
        onChange={(value) => {
          setTyped(value)
          const next = value.trim() ? value : ''
          if (next === sent) return
          setSent(next)
          apply(next, ownEntry && Boolean(sent) && Boolean(next))
        }}
        onBlur={() => setOwnEntry(false)}
      />
      {short && (
        <Typography.BodySmall id={hintId} role="status">
          Type at least {ACTIVITY_FILTER_MIN_CHARS} characters.
        </Typography.BodySmall>
      )}
    </div>
  )
}

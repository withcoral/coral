import { useEffect, useEffectEvent, useState } from 'react'
import { useLocation, useNavigationType } from 'react-router'
import {
  activityFilter,
  ACTIVITY_FILTER_MAX_CHARS,
  ACTIVITY_FILTER_MIN_CHARS,
  activityFilterKey,
  trimActivityFilter,
} from '@/lib/activity-filter'
import { Typography } from '@/wax/components'
import { TextInput } from '@/wax/components/inputs/text/text-input'
import * as styles from './task-activity.css'

/**
 * Filters the task list as you type. The address keeps the text, so a reload, a shared
 * link or Back shows it again. Each filter you start or clear adds one history entry;
 * the text you type after it replaces that entry, until you pick something else.
 */
export function TaskFilter({
  id,
  apply,
}: {
  id: string
  apply: (typed: string, replace: boolean) => void
}) {
  const { search, key } = useLocation()
  const navigated = useNavigationType()
  const addressed = new URLSearchParams(search).get(activityFilterKey) ?? ''
  const [typed, setTyped] = useState(addressed)
  // The text this field last sent. A navigation still under way leaves the address as
  // it was.
  const [sent, setSent] = useState(addressed)
  // Texts sent since the address last showed the latest. The page for one of them can
  // show after more keys, and must not put its text back in the field.
  const [earlier, setEarlier] = useState<string[]>([])
  const [seen, setSeen] = useState({ key, addressed })
  // Whether the address shows an entry this field added, which more text may replace. An
  // entry still loading is not there to replace, so text typed meanwhile adds it instead.
  const [ownEntry, setOwnEntry] = useState(false)
  // Text to send again, because the address does not lead to it: a late page for an
  // earlier text, or another navigation overtook it, such as a pick made while Coral read.
  const [unapplied, setUnapplied] = useState<{ text: string }>()
  if (key !== seen.key) {
    setSeen({ key, addressed })
    const changed = addressed !== seen.addressed
    const late = changed && addressed !== sent && earlier.includes(addressed)
    if (navigated === 'POP' || (changed && addressed !== sent && !late)) {
      // The address wins, such as on Back.
      setSent(addressed)
      setTyped(addressed)
      setEarlier([])
      setOwnEntry(false)
    } else if (addressed !== sent) {
      setUnapplied({ text: sent })
      setOwnEntry(late)
    } else {
      setEarlier([])
      if (changed) setOwnEntry(true)
      else if (navigated === 'PUSH') setOwnEntry(false)
    }
  }
  // It replaces the entry the address shows, which is where you are now.
  const resend = useEffectEvent((text: string) => apply(text, true))
  useEffect(() => {
    if (unapplied) resend(unapplied.text)
  }, [unapplied])
  const send = useEffectEvent((value: string) => {
    const next = trimActivityFilter(value) ? value : ''
    if (activityFilter(next) === activityFilter(sent) && (next || !trimActivityFilter(sent))) return
    setSent(next)
    if (!next) setOwnEntry(false)
    setEarlier((texts) => [...texts, sent])
    apply(next, ownEntry && Boolean(sent) && Boolean(next))
  })
  useEffect(() => {
    const timer = setTimeout(() => send(typed), 250)
    return () => clearTimeout(timer)
  }, [typed])
  const short = Boolean(trimActivityFilter(typed)) && !activityFilter(typed)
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
        onChange={setTyped}
      />
      {short && (
        <Typography.BodySmall id={hintId} role="status">
          Type at least {ACTIVITY_FILTER_MIN_CHARS} characters.
        </Typography.BodySmall>
      )}
    </div>
  )
}

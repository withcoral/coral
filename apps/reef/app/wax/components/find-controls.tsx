import * as animations from '@/wax/animations/animations.css'
import * as Button from '@/wax/components/button'
import { TextInput } from '@/wax/components/inputs/text/text-input'
import { Typography } from '@/wax/components/typography'
import * as styles from './find-controls.css'

/**
 * A viewer's Find: the field, what it found, and the previous and next match. Enter steps
 * to the next match from the field, and Shift+Enter to the previous one.
 */
export function FindControls({
  label,
  placeholder = 'Find',
  query,
  onQueryChange,
  status,
  pending = false,
  count,
  onStep,
}: {
  /** What Find searches; the field is named "Find in" it. */
  label: string
  /** Says what the field searches, where the page does not make it plain. */
  placeholder?: string
  query: string
  onQueryChange: (next: string) => void
  /** What Find says it found, such as "1 of 3". */
  status: string
  /**
   * What Find found can still change: the status pulses. Motion is all that shows it
   * here, so the page also says in words what it waits for.
   */
  pending?: boolean
  /** How many matches there are to step through. */
  count: number
  onStep: (by: 1 | -1) => void
}) {
  return (
    <div className={styles.find}>
      <div className={styles.input}>
        <TextInput
          type="search"
          icon="Search"
          ariaLabel={`Find in ${label}`}
          placeholder={placeholder}
          value={query}
          onChange={onQueryChange}
          onKeyDown={(event) => {
            // The Enter that commits IME input is the input's own. Some browsers report it
            // only as key 229.
            if (event.key !== 'Enter' || event.nativeEvent.isComposing || event.keyCode === 229)
              return
            event.preventDefault()
            onStep(event.shiftKey ? -1 : 1)
          }}
        />
      </div>
      <Typography.BodySmall
        variant="tertiary"
        role="status"
        className={pending ? animations.pulseAnimation : undefined}
      >
        {status}
      </Typography.BodySmall>
      <Button.IconButton
        name="ChevronUp"
        size="22"
        variant="bare"
        ariaLabel="Previous match"
        disabled={!count}
        onClick={() => onStep(-1)}
      />
      <Button.IconButton
        name="ChevronDown"
        size="22"
        variant="bare"
        ariaLabel="Next match"
        disabled={!count}
        onClick={() => onStep(1)}
      />
    </div>
  )
}

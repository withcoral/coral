import { createContainer, style } from '@vanilla-extract/css'

/**
 * A panel that shares its height with a record's details names itself this. When it is
 * too narrow or too short for the ring, the three times take one line instead.
 */
export const compactTime = createContainer()
const compact = `${compactTime} (max-width: 735px) or (max-height: 440px)`
/** The room the breakdown itself has. */
const room = createContainer()
/** Narrower than this, the three times do not fit on one line, so they stack evenly. */
const oneLine = `${room} (max-width: 559px)`

/** What the breakdown says: its parts and its notes, or why no value shows. */
export const content = style({
  containerName: room,
  containerType: 'inline-size',
  display: 'flex',
  flexDirection: 'column',
  gap: 8,
  minWidth: 0,
  paddingBlock: 8,
})
export const chart = style({
  display: 'flex',
  alignItems: 'center',
  flexWrap: 'wrap',
  gap: 12,
})
/** Compact legend beside the ring; it wraps below when space is limited. */
export const parts = style({
  display: 'grid',
  gap: 5,
  alignItems: 'center',
  margin: 0,
  padding: 0,
  listStyle: 'none',
  '@container': {
    [compact]: { display: 'flex', flexWrap: 'wrap', columnGap: 24, rowGap: 4 },
    // Declared after the one line, which it undoes. A stacked grid keeps the values aligned.
    [oneLine]: { display: 'grid', justifyContent: 'start' },
  },
})
export const ring = style({ '@container': { [compact]: { display: 'none' } } })
export const part = style({
  display: 'grid',
  gridTemplateColumns: 'max-content 1fr minmax(52px, max-content)',
  gap: 8,
  alignItems: 'center',
})
export const icon = style({ display: 'flex', alignItems: 'center' })
/** A part's name with the control that explains it. */
export const label = style({ display: 'inline-flex', alignItems: 'center', gap: 4 })
/** A line that holds its room, unseen, until it shows. */
export const placeholder = style({ visibility: 'hidden' })
export const number = style({ textAlign: 'end', fontVariantNumeric: 'tabular-nums' })

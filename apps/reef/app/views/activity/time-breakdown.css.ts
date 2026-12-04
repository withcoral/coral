import { createContainer, style } from '@vanilla-extract/css'

/**
 * A panel that shares its height with a record's details names itself this. When it is
 * too narrow or too short for the ring, the three times take one line instead.
 */
export const compactTime = createContainer()
export const compactTimes = `${compactTime} (max-width: 735px) or (max-height: 440px)`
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
})
export const chart = style({
  display: 'flex',
  // The parts start level with the facts beside them, however few rows either has.
  alignItems: 'flex-start',
  flexWrap: 'wrap',
  gap: 12,
})
/** Compact legend beside the ring; it wraps below the ring when space is limited. */
export const legend = style({
  display: 'grid',
  gap: 5,
  alignItems: 'center',
  '@container': {
    [compactTimes]: { display: 'flex', flexWrap: 'wrap', columnGap: 24, rowGap: 4 },
    // Declared after the one line, which it undoes. A stacked grid keeps the values aligned.
    [oneLine]: { display: 'grid', justifyContent: 'start' },
  },
})
/** The parts take their places in the legend, where the whole time can follow them. */
export const parts = style({ display: 'contents', margin: 0, padding: 0, listStyle: 'none' })
// The ring leads the breakdown. The pull takes back half of the Donut's side room, so
// its leftmost badge lines up with the left edge of what is above and below it.
export const ring = style({
  marginInlineStart: -4,
  '@container': { [compactTimes]: { display: 'none' } },
})
export const part = style({
  display: 'grid',
  gridTemplateColumns: 'max-content 1fr minmax(52px, max-content)',
  gap: 8,
  alignItems: 'center',
})
/** The whole time, listed only where the ring that holds it does not show. */
export const total = style({
  selectors: { [`&.${part}`]: { display: 'none' } },
  '@container': { [compactTimes]: { selectors: { [`&.${part}`]: { display: 'grid' } } } },
})
export const icon = style({ display: 'flex', alignItems: 'center', minWidth: 16 })
/** A part's name with the control that explains it. */
export const label = style({ display: 'inline-flex', alignItems: 'center', gap: 4 })
/** A line that holds its room, unseen, until it shows. */
export const placeholder = style({ visibility: 'hidden' })
export const number = style({ textAlign: 'end', fontVariantNumeric: 'tabular-nums' })

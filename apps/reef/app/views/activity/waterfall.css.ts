import { globalStyle, keyframes, style } from '@vanilla-extract/css'
import { theme } from '@/wax/theme/theme.css'
import { SINGLE_PANE_MAX_WIDTH } from './breakpoint'
import { compactTimes } from './time-breakdown.css'

export const narrow = `(max-width: ${SINGLE_PANE_MAX_WIDTH}px)`

export const pane = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 8,
  flex: '1 1 0',
  minWidth: 0,
  minHeight: 0,
})
export const heading = style({ display: 'flex', alignItems: 'center', gap: 8, minWidth: 0 })
export const title = style({ minWidth: 0, flex: '1 1 auto' })
export const toolbar = style({
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  columnGap: 12,
  rowGap: 8,
  minWidth: 0,
})
export const zoom = style({ display: 'inline-flex', alignItems: 'center', gap: 2 })
/** Expand all and Collapse all, at the start of the line above the table. */
export const folding = style({
  display: 'inline-flex',
  alignItems: 'center',
  gap: 2,
  flexShrink: 0,
})
export const range = style({ marginInlineStart: 'auto', minWidth: 0, textAlign: 'end' })
export const nameCell = style({ position: 'relative' })
export const tooltipAnchor = style({
  position: 'absolute',
  insetBlock: 0,
  left: '50%',
  width: 0,
  pointerEvents: 'none',
})
/** The width of the three times beside their ring. */
const besideWidth = 344
/**
 * Where the open record's time went, then what its header says of it: one line where both
 * fit.
 */
export const summary = style({
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'flex-start',
  columnGap: 24,
  rowGap: 8,
  // The same room above and below, whichever of the two stands taller. A panel short of
  // height gives the table most of it.
  paddingBlock: 16,
  borderBlockEnd: `1px solid ${theme.stroke.primary}`,
  minWidth: 0,
  '@container': { [compactTimes]: { paddingBlock: 8 } },
})
/** The open Task's facts take the room the breakdown leaves, up to a line of feedback that
 * still reads comfortably. */
export const summaryHeader = style({ flex: '1 1 232px', maxWidth: 640, minWidth: 0 })
/**
 * The time breakdown is as tall as what it says, so the controls sit right under it. Its
 * parts and notes keep their places while values load or a note goes, so the table under
 * it does not move.
 */
export const breakdown = style({ flex: '1 1 100%', minWidth: 0 })
/** Beside a header it keeps one width, so the header starts at the same place for each. */
export const breakdownBeside = style({ flex: `0 1 ${besideWidth}px`, minWidth: 0 })
/**
 * The line above the table, always there: the folding buttons, Find and what loads. Only a
 * failed read in a narrow waterfall takes a second line.
 */
export const status = style({
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  columnGap: 8,
  rowGap: 4,
  flexShrink: 0,
  minHeight: 32,
  minWidth: 0,
  whiteSpace: 'nowrap',
})
/** The loading line gives its room to Find, down to nothing, and never takes a second line. */
export const loadingStatus = style({ flex: '1 1 0', minWidth: 0, overflow: 'hidden' })
/** The table always has room for its heading and a few records. */
export const table = style({
  display: 'flex',
  flexDirection: 'column',
  flex: '1 1 0',
  minHeight: 132,
})
// In a short panel only the table gives up height: the panel scrolls before a control or
// the minimap is crushed.
globalStyle(`${pane} > :not(${table})`, { flexShrink: 0 })
/** A timeline cell: the track fills the row, so bars centre in it. */
export const trackCell = style({
  alignSelf: 'stretch',
  minHeight: 20,
  width: '100%',
  // Marks sit above their own bar and below the table's sticky header.
  isolation: 'isolate',
})
export const bandedCell = style({ selectors: { '&&&': { alignSelf: 'stretch' } } })
globalStyle(`${bandedCell} > div`, { height: '100%' })
export const enclosureRow = style({
  selectors: { '&&&': { paddingBlock: 0, borderBlockWidth: 0 } },
})
export const headTrack = style({ height: 20, width: '100%' })
export const loadingSkeleton = style({ display: 'block', width: '100%' })

export const minimapHintDuration = 2400
const minimapClick = keyframes({
  '0%': { opacity: 0, transform: 'scale(0.8) rotate(-12deg)' },
  '15%': { opacity: 1, transform: 'scale(1) rotate(-12deg)' },
  '40%': { opacity: 1, transform: 'scale(1) rotate(10deg)' },
  '65%': { opacity: 1, transform: 'scale(1) rotate(-6deg)' },
  '85%': { opacity: 1, transform: 'scale(1) rotate(0deg)' },
  '100%': { opacity: 0, transform: 'scale(0.9) rotate(0deg)' },
})
const minimapClickFade = keyframes({
  '0%': { opacity: 0 },
  '15%': { opacity: 1 },
  '85%': { opacity: 1 },
  '100%': { opacity: 0 },
})
export const minimapClickHint = style({
  position: 'absolute',
  inset: 0,
  margin: 'auto',
  width: 24,
  height: 24,
  display: 'grid',
  placeItems: 'center',
  pointerEvents: 'none',
  color: theme.content.primary,
  backgroundColor: `color-mix(in srgb, ${theme.surface.floating} 60%, transparent)`,
  borderRadius: '50%',
  animation: `${minimapClick} ${minimapHintDuration}ms ease-in-out both`,
  '@media': { '(prefers-reduced-motion: reduce)': { animationName: minimapClickFade } },
})

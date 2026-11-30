import { globalStyle, keyframes, style } from '@vanilla-extract/css'
import { theme } from '@/wax/theme/theme.css'
import { SINGLE_PANE_MAX_WIDTH } from './breakpoint'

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
/** Only the single-pane flow needs a way back to the list. */
export const back = style({ display: 'none', '@media': { [narrow]: { display: 'inline-flex' } } })
export const toolbar = style({
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  columnGap: 12,
  rowGap: 8,
  minWidth: 0,
})
export const zoom = style({ display: 'inline-flex', alignItems: 'center', gap: 2 })
export const range = style({ marginInlineStart: 'auto', minWidth: 0, textAlign: 'end' })
/**
 * The time breakdown is as tall as what it says, so the controls sit right under it. Its
 * parts and notes keep their places while values load or a note goes, so the table under
 * it does not move. On a short screen it gives its room to the table.
 */
export const breakdown = style({
  borderBlockEnd: `1px solid ${theme.stroke.primary}`,
  flex: '0 1 auto',
  maxHeight: 'clamp(104px, 28vh, 196px)',
  minHeight: 0,
  overflowY: 'auto',
})
/** One line that is always there: what loads, or how to read the axis. */
export const status = style({
  display: 'flex',
  alignItems: 'center',
  gap: 4,
  flexShrink: 0,
  height: 22,
  minWidth: 0,
  overflow: 'hidden',
  whiteSpace: 'nowrap',
})
/** The table always has room for its heading and a few records. */
export const table = style({
  display: 'flex',
  flexDirection: 'column',
  flex: '1 1 0',
  minHeight: 132,
})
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
export const pauseRow = style({
  selectors: { '&&&': { minHeight: 20, paddingBlock: 0, borderBlockWidth: 0 } },
})
export const headTrack = style({ height: 20, width: '100%' })

/** A compressed gap: the same dotted-line and centre icon treatment as an agent pause. */
export const compressedGap = style({
  position: 'absolute',
  insetBlock: 0,
  transform: 'translateX(-50%)',
  minWidth: 24,
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'center',
  gap: 3,
  color: theme.content.tertiary,
  selectors: {
    '&::before, &::after': {
      content: '""',
      flex: '1 1 0',
      minWidth: 2,
      borderBlockStart: '2px dotted currentColor',
    },
  },
})
export const compressedGapIcon = style({
  display: 'inline-flex',
  flexShrink: 0,
  backgroundColor: theme.surface.mainContent,
  borderRadius: '50%',
})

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

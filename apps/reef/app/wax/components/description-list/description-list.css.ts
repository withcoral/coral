import { style } from '@/wax/css'

import { breakpoints } from '@/wax/styles/breakpoints'
import { theme } from '@/wax/theme/theme.css'

export const section = style({ display: 'flex', flexDirection: 'column', minWidth: 0 })
export const title = style({ paddingBottom: 8 })
export const list = style({ display: 'flex', flexDirection: 'column', margin: 0, minWidth: 0 })
// The labels take one column as wide as the widest, and the values the rest.
export const compactList = style({
  columnGap: 24,
  display: 'grid',
  gridTemplateColumns: 'max-content minmax(0, 1fr)',
  rowGap: 4,
})
// Text-only facts share content-width labels, without a control-sized row height.
export const denseList = style({
  columnGap: 16,
  display: 'grid',
  gridTemplateColumns: 'max-content minmax(0, 1fr)',
  rowGap: 8,
})
// The facts side by side, each label over its value, wrapping where the room ends.
export const inlineList = style({
  columnGap: 24,
  display: 'flex',
  flexDirection: 'row',
  flexWrap: 'wrap',
  rowGap: 8,
})
export const row = style({
  alignItems: 'start',
  display: 'grid',
  gap: '4px 16px',
  gridTemplateColumns: 'minmax(96px, 1fr) minmax(0, 3fr)',
  paddingBlock: 8,
  '@media': {
    [`screen and (max-width: ${breakpoints.mobile})`]: { gridTemplateColumns: 'minmax(0, 1fr)' },
  },
  selectors: {
    // The rows share the list's columns and gaps. A row is as tall as a control, so text and
    // pickers sit evenly. Compact rows stay side by side on mobile: their labels are short.
    [`${compactList} > &`]: {
      alignItems: 'center',
      columnGap: 'normal',
      gridColumn: '1 / -1',
      gridTemplateColumns: 'subgrid',
      minHeight: 32,
      paddingBlock: 0,
    },
    [`${denseList} > &`]: {
      columnGap: 'normal',
      gridColumn: '1 / -1',
      gridTemplateColumns: 'subgrid',
      paddingBlock: 0,
    },
  },
})
export const label = style({
  overflowWrap: 'anywhere',
  selectors: {
    [`${denseList} > ${row} > &`]: { color: theme.content.tertiary },
  },
})
export const value = style({
  margin: 0,
  minWidth: 0,
  overflowWrap: 'anywhere',
  whiteSpace: 'pre-wrap',
})
// A total closes the sum above it, as on a receipt.
export const total = style({
  borderTop: `1px solid ${theme.stroke.secondary}`,
  marginTop: 4,
})

// In an inline list, a fact is its label over its value, as wide as they need.
export const inlineRow = style({
  selectors: {
    [`${inlineList} > &`]: {
      display: 'flex',
      flexDirection: 'column',
      gap: 2,
      minWidth: 0,
      paddingBlock: 0,
    },
  },
})

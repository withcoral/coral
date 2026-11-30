import { globalStyle, style } from '@/wax/css'
import { theme } from '@/wax/theme/theme.css'

export const card = style({
  display: 'grid',
  gap: 10,
  padding: '6px 4px',
  minWidth: 260,
  maxWidth: '100%',
})
export const heading = style({
  color: theme.content.primary,
  fontWeight: 500,
  marginTop: 6,
  minWidth: 0,
})
export const taskHeader = style({
  display: 'grid',
  gridTemplateColumns: 'minmax(0, 1fr) max-content',
  alignItems: 'start',
  gap: 12,
})
export const taskName = style({
  color: theme.content.primary,
  fontWeight: 500,
  minWidth: 0,
  overflowWrap: 'anywhere',
})
export const header = style({
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'space-between',
  gap: 16,
  minWidth: 0,
})
export const name = style({
  display: 'flex',
  alignItems: 'start',
  gap: 6,
  minWidth: 0,
  overflowWrap: 'anywhere',
})
export const nameIcon = style({ display: 'inline-flex', flexShrink: 0, paddingTop: 2 })
export const nameText = style({ minWidth: 0, overflowWrap: 'anywhere' })
export const secondary = style({ color: theme.content.tertiary, fontSize: 11, fontWeight: 400 })

export const parent = style({
  display: 'grid',
  gridTemplateColumns: '18px minmax(0, 1fr)',
  alignItems: 'start',
  gap: 4,
})
export const grid = style({
  display: 'grid',
  gridTemplateColumns: 'max-content minmax(0, 1fr)',
  columnGap: 16,
  rowGap: 8,
  margin: 0,
  paddingTop: 10,
  borderTop: `1px solid ${theme.stroke.primary}`,
  alignItems: 'start',
})
globalStyle(`${grid} > dt`, { color: theme.content.tertiary })
globalStyle(`${grid} > dd`, { margin: 0, minWidth: 0, color: theme.content.primary })

export const timestamp = style({ display: 'grid', fontVariantNumeric: 'tabular-nums' })

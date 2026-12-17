import { style } from '@/wax/css'
import { theme } from '@/wax/theme/theme.css'

export const shellBanner = style({
  flexShrink: 0,
  paddingBlockStart: 12,
  paddingInline: 24,
})

export const dialogField = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 6,
})

export const currentPlan = style({
  alignItems: 'center',
  display: 'flex',
  flexWrap: 'wrap',
  gap: 16,
})

export const currentPlanSummary = style({
  display: 'flex',
  flex: '1 1 320px',
  flexDirection: 'column',
  gap: 4,
  minWidth: 0,
})

export const currentPlanActions = style({
  alignItems: 'center',
  display: 'flex',
  flexWrap: 'wrap',
  gap: 8,
})

export const planNameRow = style({
  alignItems: 'center',
  display: 'flex',
  flexWrap: 'wrap',
  gap: 8,
})

export const metaRow = style({
  columnGap: 16,
  display: 'flex',
  flexWrap: 'wrap',
  rowGap: 2,
})

export const section = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 12,
  paddingTop: 8,
})

export const planSection = style([section, { containerType: 'inline-size' }])

export const plans = style({
  display: 'grid',
  gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 340px), 1fr))',
  gap: 12,
})

// Share the heading, price and benefit rows when a long action wraps.
export const planCard = style({
  selectors: {
    [`${plans} > &`]: {
      display: 'grid',
      gridRow: 'span 3',
      gridTemplateRows: 'subgrid',
      rowGap: 14,
      padding: 20,
    },
  },
})

export const planHead = style({
  alignItems: 'center',
  display: 'flex',
  flexWrap: 'wrap',
  gap: 8,
  justifyContent: 'space-between',
  minHeight: 32,
})

export const price = style({
  display: 'flex',
  flexDirection: 'column',
  fontVariantNumeric: 'tabular-nums',
  gap: 2,
})

export const highlights = style({
  borderTop: `1px solid ${theme.stroke.secondary}`,
  display: 'flex',
  flexDirection: 'column',
  gap: 6,
  paddingTop: 14,
})

export const highlightList = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 6,
  listStyle: 'none',
  margin: 0,
  padding: 0,
})

export const highlightItem = style({
  alignItems: 'flex-start',
  color: theme.content.secondary,
  display: 'flex',
  gap: 8,
})

export const highlightCheck = style({ marginBlockStart: 2 })

export const contactRow = style({
  alignItems: 'center',
  display: 'grid',
  gridTemplateColumns: '1fr 1.15fr .9fr auto',
  gap: 12,
  padding: '14px 20px',
  '@container': {
    '(max-width: 690px)': {
      gridTemplateColumns: '1fr auto',
      justifyItems: 'start',
    },
  },
})

export const contactLead = style({
  '@container': {
    '(max-width: 690px)': { gridColumn: 1, gridRow: 2 },
  },
})

export const usageRow = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 10,
  padding: 20,
  selectors: {
    '& + &': { borderTop: `1px solid ${theme.stroke.secondary}` },
  },
})

export const usageRowHead = style({
  alignItems: 'center',
  display: 'flex',
  flexWrap: 'wrap',
  gap: 12,
  justifyContent: 'space-between',
})

export const usageLabel = style({
  alignItems: 'center',
  display: 'inline-flex',
  gap: 8,
})

export const pausedNote = style({
  alignItems: 'center',
  color: theme.content.warning,
  display: 'flex',
  gap: 8,
})

export const limitValue = style({
  alignItems: 'center',
  marginInlineStart: 'auto',
  display: 'flex',
  flexWrap: 'wrap',
  gap: 12,
})

export const dialogActions = style({
  display: 'flex',
  gap: 8,
  justifyContent: 'flex-end',
  paddingTop: 8,
})

export const usageLabelGroup = style({
  alignItems: 'center',
  display: 'inline-flex',
  gap: 6,
})

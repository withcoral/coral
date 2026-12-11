import { style } from '@/wax/css'
import { theme } from '@/wax/theme/theme.css'

export const shellBanner = style({
  paddingBlockStart: 12,
  paddingInline: 24,
})

export const cardBody = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 16,
  paddingTop: 12,
})

export const factsGrid = style({
  display: 'grid',
  gap: 16,
  gridTemplateColumns: 'repeat(auto-fit, minmax(180px, 1fr))',
  margin: 0,
})

export const factItem = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 4,
  minWidth: 0,
})

export const factValue = style({
  alignItems: 'center',
  display: 'flex',
  flexWrap: 'wrap',
  gap: 8,
  margin: 0,
})

export const actionsRow = style({
  alignItems: 'center',
  borderTop: `1px solid ${theme.stroke.secondary}`,
  display: 'flex',
  flexWrap: 'wrap',
  gap: 12,
  paddingTop: 16,
})

export const usageSection = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 8,
})

export const usageSummaryRow = style({
  alignItems: 'baseline',
  display: 'flex',
  flexWrap: 'wrap',
  gap: 12,
  justifyContent: 'space-between',
})

export const spendLimitSection = style({
  borderTop: `1px solid ${theme.stroke.secondary}`,
  display: 'flex',
  flexDirection: 'column',
  gap: 12,
  paddingTop: 16,
})

export const spendLimitFormRow = style({
  alignItems: 'flex-end',
  display: 'flex',
  flexWrap: 'wrap',
  gap: 12,
})

export const spendLimitField = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 6,
  maxWidth: 220,
  minWidth: 160,
})

export const dialogField = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 6,
})

export const dialogActions = style({
  display: 'flex',
  gap: 8,
  justifyContent: 'flex-end',
  paddingTop: 8,
})

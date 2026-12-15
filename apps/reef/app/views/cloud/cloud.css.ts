import { style } from '@/wax/css'
import { theme } from '@/wax/theme/theme.css'

export const shellBanner = style({
  paddingBlockStart: 12,
  paddingInline: 24,
})

export const dialogField = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 6,
})

const panel = {
  backgroundColor: theme.surface.card,
  border: `1px solid ${theme.stroke.secondary}`,
  borderRadius: 16,
} as const

export const currentPlan = style({
  ...panel,
  alignItems: 'center',
  display: 'flex',
  flexWrap: 'wrap',
  gap: 16,
  padding: 20,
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

export const plans = style({
  ...panel,
  display: 'grid',
  gridTemplateColumns: 'repeat(auto-fit, minmax(220px, 1fr))',
  overflow: 'hidden',
})

export const planColumn = style({
  borderInlineStart: `1px solid ${theme.stroke.secondary}`,
  display: 'flex',
  flexDirection: 'column',
  gap: 8,
  marginInlineStart: -1,
  padding: 24,
})

export const planHead = style({
  alignItems: 'center',
  display: 'flex',
  gap: 10,
  marginBlockEnd: 8,
})

export const price = style({
  alignItems: 'baseline',
  display: 'flex',
  gap: 2,
  margin: 0,
})

export const planAction = style({
  display: 'flex',
  minHeight: 40,
  paddingBlock: 8,
})

export const highlights = style({
  borderTop: `1px solid ${theme.stroke.secondary}`,
  display: 'flex',
  flexDirection: 'column',
  gap: 10,
  marginTop: 8,
  paddingTop: 16,
})

export const highlightList = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 8,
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

export const usage = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 12,
  paddingTop: 8,
})

export const usagePanel = style({
  ...panel,
  display: 'flex',
  flexDirection: 'column',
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

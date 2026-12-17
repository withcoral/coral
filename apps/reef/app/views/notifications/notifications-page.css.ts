import { style } from '@/wax/css'
import { theme } from '@/wax/theme/theme.css'

export const test = style({
  borderTop: `1px solid ${theme.stroke.secondary}`,
  display: 'grid',
  gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 304px), 1fr))',
  gap: '16px 24px',
  marginTop: 8,
  paddingTop: 16,
})

export const controls = style({
  alignItems: 'flex-start',
  display: 'flex',
  flexDirection: 'column',
  gap: 8,
})

export const preview = style({
  display: 'grid',
  alignContent: 'start',
  gap: 8,
})

export const message = style({
  alignItems: 'center',
  display: 'flex',
  gap: 12,
  padding: 4,
})

export const copy = style({
  display: 'grid',
  flex: 1,
  gap: 2,
})

export const time = style({ alignSelf: 'flex-start' })

export const guide = style({
  display: 'grid',
  gap: 8,
  listStyle: 'decimal',
  margin: 0,
  paddingInlineStart: 24,
})

export const offer = style({
  flexShrink: 0,
  paddingBlockStart: 12,
  paddingInline: 24,
})

export const offerActions = style({
  alignItems: 'center',
  display: 'flex',
  gap: 8,
})

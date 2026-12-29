import { style } from '@/wax/css'

export const header = style({
  alignItems: 'flex-start',
  display: 'flex',
  flexWrap: 'wrap',
  gap: 16,
  justifyContent: 'space-between',
  minWidth: 0,
})

export const text = style({
  display: 'flex',
  flex: '1 1 320px',
  flexDirection: 'column',
  gap: 2,
  minWidth: 0,
})

// The icon stays on the line of the link's last word.
export const link = style({ textUnderlineOffset: 3, whiteSpace: 'nowrap' })

export const icon = style({
  display: 'inline-block',
  marginInlineStart: 2,
  verticalAlign: '-2px',
})

export const actions = style({ alignItems: 'center', display: 'flex', flexShrink: 0, gap: 8 })

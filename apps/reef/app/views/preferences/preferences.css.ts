import { style } from '@/wax/css'
import { breakpoints } from '@/wax/styles/breakpoints'
import { theme } from '@/wax/theme/theme.css'

const mobile = `screen and (max-width: ${breakpoints.mobile})`
const divider = `1px solid ${theme.stroke.primary}`

export const copy = style({ display: 'grid', gap: 3, minWidth: 0 })

export const choices = style({ containerType: 'inline-size' })

export const choice = style({
  position: 'relative',
  justifyContent: 'center',
  minWidth: 0,
  paddingTop: 'calc(16cqw + 11px)',
  '@media': { [mobile]: { gap: 5, paddingTop: 'calc(18cqw + 9px)' } },
})

export const preview = style({
  position: 'absolute',
  inset: '0 0 auto',
  height: '16cqw',
  borderRadius: 10,
  border: `1px solid ${theme.stroke.floating}`,
  overflow: 'hidden',
  boxShadow: theme.elevation.e1,
  selectors: {
    [`${choice}:hover &`]: { borderColor: theme.stroke.control },
    [`${choice}:has([data-checked]) &`]: {
      borderColor: theme.stroke.focused,
      boxShadow: `0 0 0 1px ${theme.stroke.focused}`,
    },
  },
  '@media': { [mobile]: { height: '18cqw', borderRadius: 7 } },
})

export const screen = style({
  position: 'absolute',
  inset: 0,
  background: theme.surface.mainContent,
  color: theme.content.primary,
  // System shows the same workspace in both themes.
  selectors: { '&:nth-child(2)': { clipPath: 'polygon(57% 0, 100% 0, 100% 100%, 43% 100%)' } },
})
export const mark = style({ position: 'absolute', left: '4.4%', top: '9%', width: '4.5%' })

export const test = style({
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'space-between',
  flexWrap: 'wrap',
  borderTop: divider,
  paddingTop: 16,
  gap: 14,
})
export const message = style({
  display: 'grid',
  alignItems: 'center',
  gridTemplateColumns: '24px 1fr auto',
  gap: 12,
  padding: '12px 14px',
  borderRadius: 10,
  background: theme.surface.mainContent,
  border: divider,
  width: 'min(100%, 364px)',
})
export const time = style({ alignSelf: 'start' })

export const guide = style({
  display: 'grid',
  gap: 8,
  listStyle: 'decimal',
  margin: 0,
  paddingInlineStart: 24,
})

export const note = style({ alignItems: 'flex-start', display: 'flex', gap: 6 })
export const noteIcon = style({ flexShrink: 0, paddingBlock: 3 })

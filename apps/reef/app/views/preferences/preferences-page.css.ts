import { style } from '@/wax/css'
import { breakpoints } from '@/wax/styles/breakpoints'
import { theme } from '@/wax/theme/theme.css'

const mobile = `screen and (max-width: ${breakpoints.mobile})`
const divider = `1px solid ${theme.stroke.primary}`

export const column = style({
  display: 'flex',
  flexDirection: 'column',
  width: '100%',
  maxWidth: 744,
  marginInline: 'auto',
  paddingTop: 12,
  gap: 36,
  '@media': { [mobile]: { paddingTop: 0, gap: 24 } },
})

export const section = style({ display: 'flex', flexDirection: 'column', gap: 14 })
export const copy = style({ display: 'grid', gap: 3, minWidth: 0 })

export const choices = style({
  containerType: 'inline-size',
  // Keep the three previews side by side even when the default radio grid stacks.
  selectors: { '&&': { gridTemplateColumns: 'repeat(3, minmax(0, 1fr))', padding: 0, gap: 16 } },
  '@media': { [mobile]: { selectors: { '&&': { gap: 8 } } } },
})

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

export const card = style({
  padding: '18px 20px',
  gap: 16,
  '@media': { [mobile]: { padding: 14 } },
})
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

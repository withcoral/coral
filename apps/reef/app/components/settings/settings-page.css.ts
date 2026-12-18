import { style } from '@/wax/css'
import { breakpoints } from '@/wax/styles/breakpoints'
import { theme } from '@/wax/theme/theme.css'

const mobile = `screen and (max-width: ${breakpoints.mobile})`

export const header = style({
  paddingTop: 16,
  '@media': { [mobile]: { paddingTop: 0 } },
})

// Notices, toolbars and tables sit close together, as on the other pages.
export const content = style({ display: 'flex', flexDirection: 'column', gap: 16, minWidth: 0 })

// Sections of settings stand apart, with no rule between them.
export const sections = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 40,
  minWidth: 0,
  '@media': { [mobile]: { gap: 32 } },
})

// A group stands for a page of its own, so a rule parts it from the group above.
export const group = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 24,
  minWidth: 0,
  selectors: {
    '& + &': {
      borderTop: `1px solid ${theme.stroke.primary}`,
      marginTop: 16,
      paddingTop: 32,
    },
  },
  '@media': {
    [mobile]: {
      gap: 20,
      selectors: { '& + &': { marginTop: 8, paddingTop: 24 } },
    },
  },
})

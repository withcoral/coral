import { style } from '@/wax/css'
import { breakpoints } from '@/wax/styles/breakpoints'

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

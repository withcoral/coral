import { style } from '@/wax/css'
import { breakpoints } from '@/wax/styles/breakpoints'
import { theme } from '@/wax/theme/theme.css'

import { FRAME_LINE_PX } from './constants'

const MOBILE = `screen and (max-width: ${breakpoints.mobile})`

export const layout = style({
  backgroundColor: theme.surface.main,
  display: 'flex',
  height: '100dvh',
  overflow: 'hidden',
})

export const main = style({
  backgroundColor: theme.surface.mainContent,
  display: 'flex',
  flex: 1,
  flexDirection: 'column',
  minWidth: 0,
  minHeight: 0,
  overflow: 'auto',
})

// The page fills the viewport flush to the top, right and bottom edges beside
// the navigation, separated only by a fine inline-start divider while expanded.
export const page = style({
  '@media': {
    [MOBILE]: { borderInlineStart: 0 },
  },
  backgroundColor: theme.surface.mainContent,
  backgroundImage: theme.gradient.ambient,
  borderInlineStart: `${FRAME_LINE_PX}px solid ${theme.stroke.mainContent}`,
  flex: 1,
  maxHeight: '100dvh',
  minHeight: 0,
  overflow: 'hidden',
  selectors: {
    [`${layout}:has([data-sidebar-minimized="true"]) &`]: {
      borderInlineStartColor: 'transparent',
    },
  },
})

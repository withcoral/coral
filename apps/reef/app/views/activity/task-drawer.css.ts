import { createContainer, style } from '@vanilla-extract/css'
import { compactTime } from './time-breakdown.css'
import { narrow } from './waterfall.css'

/** The drawer's body, whose width says how wide the drawer is. */
const drawerBody = createContainer()
/** The least height of the upper panel while a record's details show below it. */
const UPPER_MIN_HEIGHT = 404
const LOWER_MIN_HEIGHT = 240

/**
 * Over the task list, with enough of it left to pick another task: more of it on a wide
 * screen, up to a fixed width. A narrow screen has no room for both.
 */
export const drawer = style({
  selectors: {
    '&&': {
      width: 'calc(100vw - min(520px, 38vw))',
      maxWidth: '100vw',
      overflow: 'hidden',
      padding: 0,
      gap: 0,
    },
    '&&[data-full-screen]': { width: '100vw', paddingTop: 'env(titlebar-area-height, 0px)' },
  },
  '@media': {
    [narrow]: {
      selectors: { '&&': { width: '100vw', paddingTop: 'env(titlebar-area-height, 0px)' } },
    },
  },
})
/** The height of a Task's icon: the heading's first line and the controls centre on it. */
const headingLine = 32
export const header = style({
  display: 'flex',
  alignItems: 'flex-start',
  gap: 16,
  flexShrink: 0,
  padding: '16px 16px 0',
})
export const heading = style({
  display: 'flex',
  alignItems: 'center',
  minHeight: headingLine,
  minWidth: 0,
})
export const actions = style({
  display: 'flex',
  alignItems: 'center',
  gap: 8,
  minHeight: headingLine,
  marginInlineStart: 'auto',
})
/** The two panels. A window too short for both their least heights scrolls them. */
export const body = style({
  display: 'flex',
  flexDirection: 'column',
  flex: '1 1 0',
  minHeight: 0,
  overflowY: 'auto',
  containerName: drawerBody,
  containerType: 'inline-size',
})
export const upper = style({
  display: 'flex',
  flexDirection: 'column',
  flexBasis: 0,
  flexGrow: 1,
  minHeight: 0,
  minWidth: 0,
  overflow: 'auto',
  padding: '0 16px 8px',
})
/**
 * Above a record's details, the panel's own size says how much the time breakdown shows.
 * A narrow drawer wraps the waterfall's controls, so the panel keeps more height there.
 */
export const upperWithDetails = style({
  containerName: compactTime,
  containerType: 'size',
  minHeight: UPPER_MIN_HEIGHT,
  '@container': { [`${drawerBody} (max-width: 735px)`]: { minHeight: UPPER_MIN_HEIGHT + 48 } },
  // A phone's width wraps the Task's facts and times too. The doubled class wins over the
  // narrow drawer's height above.
  '@media': {
    '(max-width: 480px)': { selectors: { '&&': { minHeight: UPPER_MIN_HEIGHT + 104 } } },
  },
})
/** Details with no program beside them: the panel that scrolls them pads them. */
export const inset = style({ display: 'flex', flexDirection: 'column', flexShrink: 0 })
const detailsPanel = style({
  display: 'flex',
  flexDirection: 'column',
  flexBasis: 0,
  flexGrow: 1,
  minWidth: 0,
  overflow: 'auto',
  selectors: {
    // It takes focus so its arrow keys work; it is not a control, so it shows no ring.
    '&:focus-visible': { outline: 'none' },
    // The padding is the scroller's, so a pinned header or footer, which reaches back
    // through it, stays flush with the panel's edge.
    [`&:has(> .${inset})`]: { padding: 12 },
  },
})
export const lower = style([
  detailsPanel,
  {
    minHeight: LOWER_MIN_HEIGHT,
    // Stacked, the details and the program each need their own least height.
    '@media': { [narrow]: { minHeight: LOWER_MIN_HEIGHT + 120 } },
  },
])
/** The details of a record whose history shows no waterfall. */
export const alone = style([detailsPanel, { minHeight: 0 }])
/** The waterfall, which fills the upper panel. */
export const timeline = style({
  display: 'flex',
  flexDirection: 'column',
  flex: '1 1 0',
  minHeight: 0,
  minWidth: 0,
})

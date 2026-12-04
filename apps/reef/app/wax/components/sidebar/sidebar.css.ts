import { style } from '@/wax/css'
import { TOP_BAR_CENTRE_PX } from '@/wax/components/app-frame'
import { utils } from '@/wax/styles/utils'
import { animation, theme, zIndex } from '@/wax/theme/theme.css'

const SIDEBAR_PADDING_BLOCK_PX = 11
const SIDEBAR_PADDING_INLINE_PX = 12
// Collapsed rail width: 12px inline padding on each side of a 34px icon button,
// keeping every icon on the exact x = 29px column of the expanded sidebar.
export const COLLAPSED_SIDEBAR_WIDTH_PX = 58
// As tall as the brand link row; IconButton size="32" renders at 30px (6 + 18 + 6).
const IDENTITY_HEIGHT_PX = 32
const TOGGLE_BUTTON_HEIGHT_PX = 30
// The masthead sits so its top row centres on the page's top bar beside it.
const MASTHEAD_OFFSET_PX = TOP_BAR_CENTRE_PX - IDENTITY_HEIGHT_PX / 2 - SIDEBAR_PADDING_BLOCK_PX

export const sidebar = style({
  backgroundColor: theme.surface.main,
  display: 'flex',
  flexDirection: 'column',
  flex: '0 0 220px',
  height: '100dvh',
  minWidth: 0,
  paddingBlock: SIDEBAR_PADDING_BLOCK_PX,
  paddingInline: SIDEBAR_PADDING_INLINE_PX,
  gap: 16,
  zIndex: zIndex.navigation,
})
// Collapsed, the strip keeps left-edge alignment so icons never shift
// horizontally, and blends its surface into the main canvas with no divider.
export const minimized = style({
  backgroundColor: theme.surface.mainContent,
  flexBasis: COLLAPSED_SIDEBAR_WIDTH_PX,
})
// Only a toggle animates the width and background, never a page load.
const { panel } = animation
export const resized = style({
  overflowX: 'clip',
  transition: `flex-basis ${panel.open} ${panel.ease}, background-color ${panel.open} ${panel.ease}`,
  selectors: {
    [`&${minimized}`]: {
      transition: `flex-basis ${panel.close} ${panel.ease}, background-color ${panel.close} ${panel.ease}`,
    },
  },
  '@media': {
    '(prefers-reduced-motion: reduce)': {
      transition: 'none',
      selectors: { [`&${minimized}`]: { transition: 'none' } },
    },
  },
})
// In the drawer the sidebar fills the popup, and looks as it does on a desktop.
export const drawer = style({ flex: 1, height: 'auto', minHeight: 0 })
// A masthead: on macOS Desktop the brand sits beneath the traffic lights and
// the pinned sidebar toggle; in a browser without inset controls it sits beside
// the pinned toggle on the top row.
export const masthead = style({
  ...utils.windowDrag(),
  alignItems: 'center',
  display: 'flex',
  gap: 4,
  marginBlockStart: MASTHEAD_OFFSET_PX,
  minWidth: 0,
})
// Collapsed in a browser (where `titlebar-area-height` is 0px), drop beneath
// the pinned toggle; on macOS Desktop the offset matches expanded state.
export const mastheadMinimized = style({
  marginBlockStart: `calc(${MASTHEAD_OFFSET_PX}px + max(42px, env(titlebar-area-height, 0px)))`,
})
// The 22px mark centres on the 18px icons of the buttons below, so every icon
// shares one column. Without inset window controls, it clears the pinned toggle.
export const identity = style({
  display: 'flex',
  alignItems: 'center',
  flex: 1,
  marginBlockStart: 'env(titlebar-area-height, 0px)',
  minHeight: IDENTITY_HEIGHT_PX,
  overflow: 'hidden',
  paddingInlineEnd: 6,
  paddingInlineStart: 'clamp(6px, calc(42px - env(titlebar-area-height, 0px)), 42px)',
  color: theme.content.primary,
  textDecoration: 'none',
  selectors: {
    [`${drawer} &`]: { marginBlockStart: 0, paddingInlineStart: 6 },
  },
})
// Collapsed, keep the exact 6px inline-start offset (12 + 6 = 18px) so the 22px
// mark stays pinned on the x = 29px column while the wordmark fades out.
export const identityMinimized = style({
  flex: 'none',
  marginBlockStart: 0,
  minWidth: 0,
  paddingInline: 6,
  width: 34,
})
// Pinned right beside any inset window controls in both expanded and collapsed
// states, so clicking it never moves the button under the pointer. Rendered
// after `<nav>` so `<nav>`'s drag region never overrides its `no-drag`.
export const toggleFloating = style({
  ...utils.windowNoDrag(),
  insetBlockStart: TOP_BAR_CENTRE_PX - TOGGLE_BUTTON_HEIGHT_PX / 2,
  insetInlineStart: 'max(12px, env(titlebar-area-x, 0px))',
  position: 'fixed',
  zIndex: zIndex.navigation,
})
export const toggleButton = style({
  ...utils.windowNoDrag(),
})

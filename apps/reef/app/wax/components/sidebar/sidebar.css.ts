import { keyframes, style } from '@/wax/css'
import { TOP_BAR_CENTRE_PX } from '@/wax/components/app-frame'
import { utils } from '@/wax/styles/utils'
import { animation, theme, zIndex } from '@/wax/theme/theme.css'

const SIDEBAR_PADDING_BLOCK_PX = 11
const SIDEBAR_PADDING_INLINE_PX = 12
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
export const minimized = style({
  flexBasis: 0,
  overflow: 'hidden',
  paddingInline: 0,
  pointerEvents: 'none',
})
// After a toggle, the width moves like a drawer and the contents cross-blur, which
// hides their swap between layouts. Only a toggle animates, never a page load.
const { panel } = animation
const expandBlur = keyframes({ from: { filter: panel.blur } })
export const resized = style({
  animation: `${expandBlur} ${panel.open} ${panel.ease}`,
  overflowX: 'clip',
  transition: `flex-basis ${panel.open} ${panel.ease}, padding-inline ${panel.open} ${panel.ease}`,
  selectors: {
    [`&${minimized}`]: {
      animation: 'none',
      transition: `flex-basis ${panel.close} ${panel.ease}, padding-inline ${panel.close} ${panel.ease}`,
    },
  },
  '@media': {
    '(prefers-reduced-motion: reduce)': {
      animation: 'none',
      transition: 'none',
      selectors: { [`&${minimized}`]: { animation: 'none', transition: 'none' } },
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
// The 22px mark centres on the 18px icons of the buttons below, so every icon
// shares one column. Without inset window controls, it clears the pinned toggle.
export const identity = style({
  display: 'flex',
  alignItems: 'center',
  flex: 1,
  marginBlockStart: 'env(titlebar-area-height, 0px)',
  minHeight: IDENTITY_HEIGHT_PX,
  paddingInlineEnd: 6,
  paddingInlineStart: 'clamp(6px, calc(42px - env(titlebar-area-height, 0px)), 42px)',
  color: theme.content.primary,
  textDecoration: 'none',
  selectors: {
    [`${drawer} &`]: { marginBlockStart: 0, paddingInlineStart: 6 },
  },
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

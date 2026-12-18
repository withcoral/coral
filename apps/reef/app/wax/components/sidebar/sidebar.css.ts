import { style } from '@/wax/css'
import {
  COLLAPSED_SIDEBAR_WIDTH_PX,
  EXPANDED_SIDEBAR_WIDTH_PX,
  TOGGLE_BUTTON_SIZE_PX,
  TOP_BAR_CENTRE_PX,
} from '@/wax/components/app-frame'
import { utils } from '@/wax/styles/utils'
import { darkTheme } from '@/wax/theme/theme-dark.css'
import { lightTheme } from '@/wax/theme/theme-light.css'
import { animation, theme, zIndex } from '@/wax/theme/theme.css'

const SIDEBAR_PADDING_BLOCK_PX = 11
const SIDEBAR_PADDING_INLINE_PX = 12
// Collapsed rail width (58px): 12px inline padding on each side of a 34px icon
// button, keeping every icon on the exact x = 29px column of the expanded sidebar.
const COLLAPSED_ICON_BUTTON_WIDTH_PX = COLLAPSED_SIDEBAR_WIDTH_PX - 2 * SIDEBAR_PADDING_INLINE_PX
// As tall as the brand link row.
const IDENTITY_HEIGHT_PX = 32
// The masthead sits so its top row centres on the page's top bar beside it.
const MASTHEAD_OFFSET_PX = TOP_BAR_CENTRE_PX - IDENTITY_HEIGHT_PX / 2 - SIDEBAR_PADDING_BLOCK_PX
// Window Controls Overlay height configured on macOS Desktop (`42px`), giving
// the `53px` top band above `identity` (`11px` padding + `42px` overlay).
const MACOS_OVERLAY_HEIGHT_PX = 42
const MACOS_TITLEBAR_BAND_PX = SIDEBAR_PADDING_BLOCK_PX + MACOS_OVERLAY_HEIGHT_PX
// Web toggle coordinates (`titlebar-area-*` are `0px` in standard browsers):
// - Expanded: right-aligned inside the 220px sidebar (`220 - 12 - 30 = 178px`).
// - Collapsed: centred in the 58px icon rail (`(58 - 30) / 2 = 14px`) and
//   placed 6px below the 32px brand row (`11 + 32 + 6 - 12 = 37px` drop).
const TOGGLE_TOP_PX = TOP_BAR_CENTRE_PX - TOGGLE_BUTTON_SIZE_PX / 2
const WEB_TOGGLE_EXPANDED_X_PX =
  EXPANDED_SIDEBAR_WIDTH_PX - SIDEBAR_PADDING_INLINE_PX - TOGGLE_BUTTON_SIZE_PX
const WEB_TOGGLE_COLLAPSED_X_PX = (COLLAPSED_SIDEBAR_WIDTH_PX - TOGGLE_BUTTON_SIZE_PX) / 2
const WEB_TOGGLE_COLLAPSED_GAP_PX = 6
const WEB_TOGGLE_COLLAPSED_DROP_PX =
  SIDEBAR_PADDING_BLOCK_PX + IDENTITY_HEIGHT_PX + WEB_TOGGLE_COLLAPSED_GAP_PX - TOGGLE_TOP_PX
const WEB_MASTHEAD_COLLAPSED_RESERVE_PX = TOGGLE_BUTTON_SIZE_PX + 4
const WEB_IDENTITY_END_RESERVE_PX = TOGGLE_BUTTON_SIZE_PX + 6
// Evaluates to `100%` when `env(titlebar-area-height)` is `0px` (web) and `0px`
// when a window controls overlay is active (`> 1px`).
const SOLID_WEB_BACKDROP_WIDTH =
  'clamp(0px, calc((1px - env(titlebar-area-height, 0px)) * 1000), 100%)'

export const sidebar = style({
  backgroundColor: theme.surface.main,
  display: 'flex',
  flexDirection: 'column',
  flex: `0 0 ${EXPANDED_SIDEBAR_WIDTH_PX}px`,
  height: '100dvh',
  minWidth: 0,
  paddingBlock: SIDEBAR_PADDING_BLOCK_PX,
  paddingInline: SIDEBAR_PADDING_INLINE_PX,
  position: 'relative',
  gap: 12,
  zIndex: zIndex.navigation,
  // On the web (`titlebar-area-height` is 0px), fills 100% so the sidebar keeps
  // its solid `surface.main`. On macOS Desktop (`titlebar-area-height > 0`),
  // clamps to 0px so the native window vibrancy shines through the tint below.
  '::before': {
    backgroundColor: theme.surface.main,
    content: '""',
    insetBlock: 0,
    insetInlineStart: 0,
    pointerEvents: 'none',
    position: 'absolute',
    width: SOLID_WEB_BACKDROP_WIDTH,
    zIndex: -1,
  },
  // Translucent tint only when Reef's active theme matches the OS appearance
  // that drives macOS's `NSVisualEffectView`; an explicit theme override keeps
  // the solid `surface.main` fallback so contrast never washes out.
  '@media': {
    '(prefers-color-scheme: light)': {
      selectors: {
        [`${lightTheme} &`]: {
          backgroundColor: `color-mix(in srgb, ${theme.surface.main} 50%, transparent)`,
        },
      },
    },
    '(prefers-color-scheme: dark)': {
      selectors: {
        [`${darkTheme} &`]: {
          backgroundColor: `color-mix(in srgb, ${theme.surface.main} 62%, transparent)`,
        },
      },
    },
  },
})
// Collapsed, the strip keeps left-edge alignment so icons never shift
// horizontally, and blends its surface into the main canvas with no divider.
export const minimized = style({
  backgroundColor: theme.surface.mainContent,
  flexBasis: COLLAPSED_SIDEBAR_WIDTH_PX,
  selectors: {
    '&&&': {
      backgroundColor: theme.surface.mainContent,
    },
    '&::before': {
      backgroundColor: theme.surface.mainContent,
    },
  },
})
// Only a toggle animates the width and background, never a page load.
const { panel } = animation
export const resized = style({
  overflowX: 'clip',
  transition: `flex-basis ${panel.open} ${panel.ease}, background-color ${panel.open} ${panel.ease}`,
  selectors: {
    '&::before': {
      transition: `background-color ${panel.open} ${panel.ease}`,
    },
    [`&${minimized}`]: {
      transition: `flex-basis ${panel.close} ${panel.ease}, background-color ${panel.close} ${panel.ease}`,
    },
    [`&${minimized}::before`]: {
      transition: `background-color ${panel.close} ${panel.ease}`,
    },
  },
  '@media': {
    '(prefers-reduced-motion: reduce)': {
      transition: 'none',
      selectors: {
        '&::before': { transition: 'none' },
        [`&${minimized}`]: { transition: 'none' },
        [`&${minimized}::before`]: { transition: 'none' },
      },
    },
  },
})
// In the drawer the sidebar fills the popup, and stays solid over the page.
export const drawer = style({
  backgroundColor: theme.surface.main,
  flex: 1,
  height: 'auto',
  minHeight: 0,
  selectors: {
    '&&&': {
      backgroundColor: theme.surface.main,
    },
  },
})
// Covers the full top titlebar band of the sidebar (`0px` on the web, `53px` on
// macOS Desktop) before interactive controls in the DOM so dragging and
// double-click-to-zoom work right to the window's top-left edges.
export const titlebarDrag = style({
  ...utils.windowDrag(),
  height: `clamp(0px, calc(env(titlebar-area-height, 0px) * 2), ${MACOS_TITLEBAR_BAND_PX}px)`,
  insetBlockStart: 0,
  insetInline: 0,
  pointerEvents: 'none',
  position: 'absolute',
})
// A masthead: on macOS Desktop the brand sits beneath the traffic lights and
// the pinned toggle; on the web it sits on the top row with the toggle at its
// end when expanded and beneath its mark when collapsed, so the mark never
// jumps vertically in either environment.
export const masthead = style({
  ...utils.windowDrag(),
  alignItems: 'center',
  display: 'flex',
  gap: 4,
  marginBlockEnd: 0,
  marginBlockStart: MASTHEAD_OFFSET_PX,
  minWidth: 0,
  transition: `margin-block-end ${panel.open} ${panel.ease}`,
  selectors: {
    [`${drawer} &`]: { ...utils.windowNoDrag() },
  },
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})
// Collapsed on the web (`titlebar-area-height` is 0px), reserve room beneath
// the Coral mark for the Expand sidebar button; on macOS Desktop it stays 0px.
export const mastheadMinimized = style({
  marginBlockEnd: `clamp(0px, calc(${WEB_MASTHEAD_COLLAPSED_RESERVE_PX}px - env(titlebar-area-height, 0px)), ${WEB_MASTHEAD_COLLAPSED_RESERVE_PX}px)`,
  transition: `margin-block-end ${panel.close} ${panel.ease}`,
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})
// The 22px mark centres on the 18px icons of the buttons below, so every icon
// shares the x = 29px column in both expanded and collapsed states.
export const identity = style({
  ...utils.windowNoDrag(),
  display: 'flex',
  alignItems: 'center',
  flex: 1,
  marginBlockStart: 'env(titlebar-area-height, 0px)',
  minHeight: IDENTITY_HEIGHT_PX,
  overflow: 'hidden',
  paddingInlineEnd: `clamp(6px, calc(${WEB_IDENTITY_END_RESERVE_PX}px - env(titlebar-area-height, 0px)), ${WEB_IDENTITY_END_RESERVE_PX}px)`,
  paddingInlineStart: 6,
  color: theme.content.primary,
  textDecoration: 'none',
  selectors: {
    [`${drawer} &`]: { marginBlockStart: 0, paddingInlineEnd: 6 },
  },
})
export const identityMinimized = style({
  flex: 'none',
  minWidth: 0,
  paddingInline: 6,
  width: COLLAPSED_ICON_BUTTON_WIDTH_PX,
})
// The organization's menu opens from a sidebar row as wide as the workspace
// switcher's, up to the cell's end reserve: a gap before the collapse toggle
// on the web. The row's own padding puts its 20px square on the x = 29px
// column, so the cell adds none at the start, and none at all on the rail,
// where the row is the rail's 34px.
export const identityMenu = style({
  paddingInlineStart: 0,
  selectors: { [`&${identityMinimized}`]: { paddingInline: 0 } },
})
// As wide as the workspace switcher's menu.
export const organizationMenu = style({ width: 240 })
// The organization's square and name head its menu, with your role beneath.
export const organizationHeader = style({
  alignItems: 'center',
  display: 'flex',
  gap: 10,
})
export const organizationHeaderText = style({
  display: 'flex',
  flexDirection: 'column',
  minWidth: 0,
})
export const organizationHeaderName = style({
  ...theme.typography.bodyStrong,
  color: theme.content.primary,
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  whiteSpace: 'nowrap',
})
export const organizationHeaderDetail = style({
  ...theme.typography.bodySmall,
  color: theme.content.tertiary,
})
// The organization's name and Coral's mark share one cell: the name while
// expanded, the mark on the collapsed rail. The one leaving hides at once, so
// the name never shows cut down to the rail's width over the mark. The mark
// takes the brand's size and place, on the x = 29px column. The name starts
// 2px later, on the left edge of the icons below (12 + 6 + 2 = 20px).
export const organization = style({
  alignItems: 'center',
  display: 'grid',
  flex: 1,
  gridTemplateColumns: 'minmax(0, 1fr)',
  minWidth: 0,
})
export const organizationMark = style({
  gridArea: '1 / 1',
  justifySelf: 'start',
  opacity: 0,
})
export const organizationName = style({
  ...theme.typography.bodyStrong,
  color: theme.content.secondary,
  gridArea: '1 / 1',
  marginInlineStart: 2,
  opacity: 0,
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  whiteSpace: 'nowrap',
})
export const shown = style({
  opacity: 1,
  transition: 'opacity 160ms ease 40ms',
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})
// On macOS Desktop (`titlebar-area-x > 0`), stays stationary beside the window
// controls in both states. On the web (`titlebar-area-x` is 0px), sits at the
// end of the top row when expanded and directly under the Coral mark when
// collapsed. Rendered inside `<nav>` directly after `masthead` so Tab order
// stays natural while its `no-drag` still overrides the earlier drag strips.
export const toggleFloating = style({
  ...utils.windowNoDrag(),
  insetBlockStart: TOGGLE_TOP_PX,
  insetInlineStart: `calc(${WEB_TOGGLE_EXPANDED_X_PX}px - clamp(0px, calc(env(titlebar-area-x, 0px) * 100), calc(${WEB_TOGGLE_EXPANDED_X_PX}px - env(titlebar-area-x, 0px))))`,
  position: 'fixed',
  transition: `inset-block-start ${panel.open} ${panel.ease}, inset-inline-start ${panel.open} ${panel.ease}`,
  zIndex: zIndex.navigation,
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})
export const toggleMinimized = style({
  insetBlockStart: `calc(${TOGGLE_TOP_PX}px + clamp(0px, calc(${WEB_TOGGLE_COLLAPSED_DROP_PX}px - env(titlebar-area-height, 0px)), ${WEB_TOGGLE_COLLAPSED_DROP_PX}px))`,
  insetInlineStart: `max(${WEB_TOGGLE_COLLAPSED_X_PX}px, env(titlebar-area-x, 0px))`,
  transition: `inset-block-start ${panel.close} ${panel.ease}, inset-inline-start ${panel.close} ${panel.ease}`,
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})

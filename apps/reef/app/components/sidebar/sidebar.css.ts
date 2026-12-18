import { style } from '@vanilla-extract/css'
import { animation, theme } from '@/wax/theme/theme.css'

// The switcher and the current Workspace's pages take the spare height. Only
// the pages scroll, so the switcher and the footer stay put.
export const workspace = style({
  display: 'flex',
  flex: 1,
  flexDirection: 'column',
  gap: 10,
  minHeight: 0,
})
// Borderless at rest so the Workspace trigger never stacks a second rectangle
// directly above the current page's pill.
export const switcher = style({
  // As tall with an icon as with the 20px avatar.
  minHeight: 32,
})
// The scroll area runs into the sidebar's 12px end padding (see its width in
// sidebar.tsx), so its scrollbar sits by the sidebar's edge. The list restores
// the padding for its rows.
export const destinationsScroll = style({ flex: '1 1 auto', minHeight: 0 })
export const destinations = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 2,
  paddingInlineEnd: 12,
})
const { panel } = animation
// The settings nav: the way back, then the organization's sections under their
// label. It scrolls as the workspace's pages do.
export const settingsNav = style({
  display: 'flex',
  flexDirection: 'column',
  gap: 16,
  paddingInlineEnd: 12,
  transition: `gap ${panel.open} ${panel.ease}`,
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})
export const settingsNavMinimized = style({
  gap: 6,
  transition: `gap ${panel.close} ${panel.ease}`,
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})
export const settingsGroup = style({ display: 'flex', flexDirection: 'column', gap: 2 })
export const settingsGroupLabel = style({
  color: theme.content.tertiary,
  maxHeight: 32,
  opacity: 1,
  overflow: 'hidden',
  paddingBlock: 6,
  paddingInline: 8,
  transition: `opacity 160ms ease 40ms, max-height ${panel.open} ${panel.ease}, padding-block ${panel.open} ${panel.ease}`,
  whiteSpace: 'nowrap',
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})
export const settingsGroupLabelMinimized = style({
  maxHeight: 0,
  opacity: 0,
  paddingBlock: 0,
  pointerEvents: 'none',
  transition: `opacity 100ms ease, max-height ${panel.close} ${panel.ease}, padding-block ${panel.close} ${panel.ease}`,
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})
// The switcher's menu holds workspace names. It is wider than a menu of short commands.
export const menu = style({ width: 240 })
// A 20px avatar takes an 18px icon's room, so the names line up under one another.
export const menuAvatar = style({ display: 'flex', flexShrink: 0, marginInline: -1 })
// Keeps a count clear of the menu item's edge, as its check mark is.
export const menuCount = style({ display: 'flex', flexShrink: 0, marginInlineEnd: 4 })
// The release notice and the help and account menus are rows like the pages above them.
export const footer = style({ display: 'flex', flexDirection: 'column', gap: 2, minWidth: 0 })

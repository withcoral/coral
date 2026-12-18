// PROTOTYPE: options for showing the organization in the sidebar. Throwaway;
// do not merge. See org-prototype.tsx.
import { style } from '@vanilla-extract/css'
import { theme } from '@/wax/theme/theme.css'

// A. Lockup: Coral's mark, then the organization's name on the label column.
export const lockup = style({
  alignItems: 'center',
  color: theme.content.primary,
  display: 'flex',
  gap: 8,
  minWidth: 0,
})
export const lockupMark = style({ display: 'block', flexShrink: 0, height: 22, width: 'auto' })
export const lockupName = style({
  ...theme.typography.bodyStrong,
  color: theme.content.primary,
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  whiteSpace: 'nowrap',
})
export const hidden = style({ opacity: 0, width: 0 })

// B. The organization's menu in the masthead. A monochrome square, so it never
// reads as one of the coloured workspace squares below it.
export const orgTrigger = style({
  // Room for the floating collapse toggle at the row's end.
  marginInlineEnd: 36,
  marginInlineStart: -2,
  marginBlockStart: 'env(titlebar-area-height, 0px)',
  width: 'auto',
})
export const orgTriggerMinimized = style({ marginInlineEnd: 0, marginInlineStart: 0 })
export const orgMark = style({
  ...theme.typography.bodySmallStrong,
  alignItems: 'center',
  backgroundColor: theme.content.primary,
  borderRadius: 6,
  color: theme.surface.main,
  display: 'flex',
  height: 22,
  justifyContent: 'center',
  lineHeight: 1,
  textTransform: 'uppercase',
  width: 22,
  marginInline: -2,
})
export const orgMarkLarge = style({ borderRadius: 8, height: 32, width: 32, fontSize: 15 })
export const orgName = style({
  ...theme.typography.bodyStrong,
  alignItems: 'center',
  color: theme.content.primary,
  display: 'inline-flex',
  gap: 4,
})
export const menu = style({ width: 248 })
export const menuHeader = style({
  alignItems: 'center',
  display: 'flex',
  gap: 10,
  padding: '8px 8px 10px',
})
export const menuHeaderText = style({ display: 'flex', flexDirection: 'column', minWidth: 0 })
export const menuHeaderName = style({
  ...theme.typography.bodyStrong,
  color: theme.content.primary,
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  whiteSpace: 'nowrap',
})
export const menuHeaderMeta = style({
  ...theme.typography.bodySmall,
  color: theme.content.tertiary,
})

// C and D. A row with two lines: what it belongs to, then what it is.
export const twoLine = style({
  alignItems: 'flex-start',
  display: 'flex',
  flexDirection: 'column',
  minWidth: 0,
  textAlign: 'start',
})
export const twoLineTop = style({
  ...theme.typography.bodySmall,
  color: theme.content.tertiary,
  lineHeight: '16px',
  maxWidth: '100%',
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  whiteSpace: 'nowrap',
})
export const twoLineMain = style({
  maxWidth: '100%',
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  whiteSpace: 'nowrap',
})
// A 28px avatar centred on the 18px icon column, as tall as the two lines.
export const largeAvatar = style({ display: 'flex', marginInline: -4 })
export const tallRow = style({ minHeight: 44 })

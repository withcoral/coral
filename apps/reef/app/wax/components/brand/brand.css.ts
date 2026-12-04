import { style } from '@/wax/css'

import { animation, theme } from '@/wax/theme/theme.css'

const { panel } = animation

// Sized as withcoral.com sets the lockup: the wordmark two thirds of the mark's height.
export const brand = style({
  alignItems: 'center',
  color: theme.content.primary,
  display: 'inline-flex',
  flexShrink: 0,
  gap: 9,
  transition: `gap ${panel.open} ${panel.ease}`,
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})

export const brandCompact = style({
  gap: 0,
  transition: `gap ${panel.close} ${panel.ease}`,
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})

export const mark = style({ display: 'block', flexShrink: 0, height: 22, width: 'auto' })

export const wordmark = style({ display: 'block', flexShrink: 0, height: 15, width: 'auto' })

export const wordmarkRow = style({
  alignItems: 'baseline',
  display: 'flex',
  gap: 8,
  maxWidth: 160,
  opacity: 1,
  overflow: 'hidden',
  transition: `opacity 160ms ease 40ms, max-width ${panel.open} ${panel.ease}`,
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})

export const wordmarkCompact = style({
  maxWidth: 0,
  opacity: 0,
  pointerEvents: 'none',
  transition: `opacity 120ms ease, max-width ${panel.close} ${panel.ease}`,
  '@media': { '(prefers-reduced-motion: reduce)': { transition: 'none' } },
})

// No line height, so the label adds no height to the row: the wordmark keeps
// its place beside the mark, and the label hangs on its baseline.
export const label = style({
  ...theme.typography.body,
  color: theme.content.tertiary,
  lineHeight: 0,
  whiteSpace: 'nowrap',
})

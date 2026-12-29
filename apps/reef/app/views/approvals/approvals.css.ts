import { style } from '@vanilla-extract/css'

/** The page scrolls as one: the cards, then the history. The drawer floats over it. */
export const page = style({ display: 'flex', height: '100%', minHeight: 0, minWidth: 0 })
export const list = style({
  display: 'flex',
  flex: '1 1 0',
  flexDirection: 'column',
  gap: 24,
  minWidth: 0,
  overflowY: 'auto',
})

export const pending = style({ display: 'flex', flexDirection: 'column', gap: 12 })
/** The empty state sits where the cards would. */
export const status = style({ display: 'flex', flexDirection: 'column', alignItems: 'flex-start' })

/** A card's decision and its Review, at the card's foot, wrapping when the card is narrow. */
export const actions = style({
  display: 'flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  justifyContent: 'space-between',
  gap: 12,
  marginBlockStart: 'auto',
})
/** The call's provider logo, tool and deadline on one line, which wraps between them. */
export const meta = style({
  display: 'inline-flex',
  flexWrap: 'wrap',
  alignItems: 'center',
  columnGap: 4,
})
/** The history fills what the pending requests leave, and stays tall enough to read when
 * many requests wait: the list then scrolls them both. */
export const history = style({
  display: 'flex',
  flex: '1 1 auto',
  flexDirection: 'column',
  minHeight: 280,
  minWidth: 0,
})

/** Over the cards from the right, beside the page and never moving it. From 1200px it takes
 * 45% of the window, between 420px and 700px; below that, the popup's own 700px, which
 * leaves a gap at the window's edge, and the full screen on a phone. */
export const drawer = style({
  '@media': {
    '(min-width: 1200px)': { selectors: { '&&': { width: 'clamp(420px, 45vw, 700px)' } } },
  },
})

import { style } from '@/wax/css'
import { theme } from '@/wax/theme/theme.css'

/** The side of the chart's square, in px, which the slices and badges are drawn in. */
export const size = 102
/** The ring's room inside that square, and its width. */
export const inset = 3
export const thickness = 10
const radius = size / 2 - inset

// The side room keeps badges and their focus outlines inside a clipping parent's
// content box. Above and below, the parent's own padding holds them, so the ring
// starts level with the text beside it.
export const ring = style({
  position: 'relative',
  width: size,
  height: size,
  marginInline: 8,
  flex: 'none',
})
export const track = style({
  position: 'absolute',
  inset,
  border: `${thickness}px solid ${theme.surface.onMainContent}`,
  borderRadius: '50%',
})
export const loadingRing = style({
  position: 'absolute',
  inset,
  maskImage: `radial-gradient(circle at center, transparent ${radius - thickness - 1}px, black ${radius - thickness}px ${radius - 1}px, transparent ${radius}px)`,
})
export const segment = style({
  position: 'absolute',
  inset: 0,
  pointerEvents: 'none',
  outline: 'none',
})
export const slice = style({
  position: 'absolute',
  inset: 0,
  pointerEvents: 'auto',
  cursor: 'help',
})
export const badge = style({
  position: 'absolute',
  zIndex: 1,
  display: 'grid',
  placeItems: 'center',
  width: 24,
  height: 24,
  transform: 'translate(-50%, -50%)',
  border: '2px solid',
  borderRadius: '50%',
  background: theme.surface.mainContent,
  pointerEvents: 'auto',
  cursor: 'help',
  selectors: {
    [`${segment}:focus-visible &`]: {
      outline: `2px solid ${theme.stroke.focused}`,
      outlineOffset: 2,
    },
  },
})
export const total = style({
  position: 'absolute',
  inset: 0,
  display: 'grid',
  alignContent: 'center',
  justifyItems: 'center',
  pointerEvents: 'none',
})

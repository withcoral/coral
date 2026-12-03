import { style } from '@/wax/css'
import { theme } from '@/wax/theme/theme.css'

// Keep badges and their focus outlines inside a clipping parent's content box.
export const ring = style({
  position: 'relative',
  width: 120,
  height: 120,
  margin: 8,
  flex: 'none',
})
export const track = style({
  position: 'absolute',
  inset: 3,
  border: `12px solid ${theme.surface.onMainContent}`,
  borderRadius: '50%',
})
export const loadingRing = style({
  position: 'absolute',
  inset: 3,
  maskImage:
    'radial-gradient(circle at center, transparent 44px, black 45px 56px, transparent 57px)',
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

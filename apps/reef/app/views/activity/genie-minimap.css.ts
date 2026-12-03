import { createVar, fallbackVar, globalStyle, keyframes, style } from '@/wax/css'
import { popup } from '@/wax/components/tooltip/tooltip.css'
import { darkTheme } from '@/wax/theme/theme-dark.css'
import { lightTheme } from '@/wax/theme/theme-light.css'
import { theme } from '@/wax/theme/theme.css'

/**
 * Pixels around the middle line of the dots where the pointer scrubs: it can drift this far
 * while it moves slowly along them. The room below parts the dots from the strip, which pans
 * when you press it. The room above lies in the gap under the controls.
 */
export const SCRUB_ABOVE = 14
export const SCRUB_BELOW = 15
/** How far the disc and a dot's own row reach on each side of that line. */
const HALF_ROW = 6
export const ARC_RADIUS = 44
export const ICON_SIZE = 24
/** The blurred disc reaches 8 px past the lifted icons, which sit centred on the arc. */
export const BACKDROP_RADIUS = ARC_RADIUS + ICON_SIZE / 2 + 8

const DOT_SIZE = 2
const HIT_SIZE = 6
const GLYPH_SIZE = 18
const CARD_WIDTH = 280

export const emphasis = createVar()
export const layer = createVar()
export const x = createVar()
export const shift = createVar()
export const lift = createVar()
export const logoLight = createVar()
export const logoDark = createVar()

const size = `calc(${DOT_SIZE} + ${ICON_SIZE - DOT_SIZE} * ${emphasis})`
const hitSize = `max(${HIT_SIZE}, ${size})`
const markerPosition = `calc(100% * ${x})`
const motion = '(prefers-reduced-motion: no-preference)'

export const genie = style({ minWidth: 0 })

export const overlay = style({
  position: 'relative',
  height: SCRUB_ABOVE + SCRUB_BELOW,
  marginBlockStart: HALF_ROW - SCRUB_ABOVE,
  // The strip's border: a dot then sits at its record's place on the strip's own axis.
  marginInline: 1,
  zIndex: 2,
  // Only a pointer that can hover opens the arc, and a 2 px dot is no touch target.
  '@media': { '(hover: none)': { display: 'none' } },
})

const appear = keyframes({ from: { opacity: 0 }, to: { opacity: 1 } })

/**
 * The half disc behind the arc. It takes the pointer while the arc is open, so a pointer
 * that travels between icons over the controls stays in the genie.
 */
export const backdrop = style({
  position: 'absolute',
  bottom: SCRUB_BELOW - HALF_ROW,
  width: 2 * BACKDROP_RADIUS,
  height: BACKDROP_RADIUS + HALF_ROW,
  transform: 'translateX(-50%)',
  borderRadius: `${BACKDROP_RADIUS}px ${BACKDROP_RADIUS}px 0 0`,
  backgroundColor: `color-mix(in srgb, ${theme.surface.floating} 65%, transparent)`,
  backdropFilter: 'blur(6px)',
  // Its edge on a light page, where the tint alone does not show.
  boxShadow: theme.elevation.e2,
  selectors: { '&[hidden]': { display: 'none' } },
  // It travels and fades in with its icons.
  '@media': {
    [motion]: { transition: 'left 160ms ease-out', animation: `${appear} 160ms ease-out` },
  },
})

export const arcLine = style({
  position: 'absolute',
  bottom: HALF_ROW,
  left: BACKDROP_RADIUS - ARC_RADIUS,
  width: 2 * ARC_RADIUS,
  height: ARC_RADIUS,
  border: `1px solid ${theme.content.tertiary}`,
  borderBottom: 0,
  borderRadius: `${ARC_RADIUS}px ${ARC_RADIUS}px 0 0`,
  pointerEvents: 'none',
})

export const marker = style({
  vars: { [emphasis]: '0', [layer]: '1' },
  insetInlineStart: markerPosition,
  top: SCRUB_ABOVE,
  transform: `translate(calc(-50% + ${fallbackVar(shift, '0px')}), calc(-50% + ${fallbackVar(lift, '0px')})) scale(calc(${hitSize} / ${GLYPH_SIZE}))`,
  width: GLYPH_SIZE,
  height: GLYPH_SIZE,
  zIndex: layer,
  selectors: {
    '&&': { position: 'absolute', padding: 0, borderRadius: 2 },
    '&&:hover': { background: 'none' },
    '&&:focus-visible': {
      vars: { [emphasis]: '1' },
      zIndex: 1_000,
      outline: `1px solid ${theme.stroke.focused}`,
      outlineOffset: 2,
    },
    '&&[aria-current="true"]': {
      vars: { [layer]: '2' },
      outline: `1px solid ${theme.content.primary}`,
      outlineOffset: 1,
    },
  },
})

export const glyph = style({
  position: 'absolute',
  inset: '50% auto auto 50%',
  display: 'grid',
  placeItems: 'center',
  width: GLYPH_SIZE,
  height: GLYPH_SIZE,
  borderRadius: 5,
  backgroundColor: theme.surface.floating,
  transform: `translate(-50%, -50%) scale(calc(${size} / ${hitSize}))`,
  pointerEvents: 'none',
})

// The hit target and its glyph move together as the arc opens and settles.
globalStyle(`${overlay} :is(${marker}, ${glyph})`, {
  '@media': { [motion]: { transition: 'transform 160ms ease-out' } },
})

export const providerGlyph = style({
  width: 16,
  height: 16,
  backgroundImage: logoLight,
  backgroundPosition: 'center',
  backgroundRepeat: 'no-repeat',
  backgroundSize: 'contain',
  selectors: {
    [`${darkTheme} &`]: { backgroundImage: logoDark },
    [`${darkTheme} ${lightTheme} &`]: { backgroundImage: logoLight },
  },
})

export const card = style([
  popup,
  {
    position: 'absolute',
    bottom: BACKDROP_RADIUS + SCRUB_BELOW,
    insetInlineStart: `clamp(0px, ${markerPosition}, 100% - ${CARD_WIDTH}px)`,
    width: 'max-content',
    maxWidth: `min(${CARD_WIDTH}px, 100%)`,
    marginBlockEnd: 3,
    zIndex: 1_001,
    pointerEvents: 'none',
  },
])

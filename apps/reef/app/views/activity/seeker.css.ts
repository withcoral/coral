import { createVar, fallbackVar, globalStyle, style } from '@/wax/css'
import { popup } from '@/wax/components/tooltip/tooltip.css'
import { darkTheme } from '@/wax/theme/theme-dark.css'
import { lightTheme } from '@/wax/theme/theme-light.css'
import { theme } from '@/wax/theme/theme.css'
import { SCRUB_BELOW } from './seeker-arc'

/** The room over the dots' middle line that the dots' row takes in the layout. */
export const SCRUB_ABOVE = 14
/** How far the backdrop and a dot's own row reach under that line. */
const HALF_ROW = 6
/** The height the dots' row adds above the strip. */
export const SEEKER_ROW = SCRUB_BELOW + HALF_ROW

const HIT_SIZE = 6
const GLYPH_SIZE = 18
const CARD_WIDTH = 280
const TRAVEL = '160ms'

export const emphasis = createVar()
export const layer = createVar()
export const x = createVar()
export const offset = createVar()
export const travel = createVar({ syntax: '<number>', inherits: false, initialValue: '0' })
export const angle = createVar({ syntax: '<number>', inherits: false, initialValue: '0' })
export const restSize = createVar()
export const iconSize = createVar()
export const radiusX = createVar()
export const radiusY = createVar()
export const backdropWidth = createVar()
export const backdropHeight = createVar()
export const cardBottom = createVar()
export const growDelay = createVar()
export const growDuration = createVar()
export const logoLight = createVar()
export const logoDark = createVar()

const size = `calc(${restSize} + (${iconSize} - ${restSize}) * ${emphasis})`
const hitSize = `max(${HIT_SIZE}, ${size})`
const markerPosition = `calc(100% * ${x})`
const motion = '(prefers-reduced-motion: no-preference)'
const named = (variable: string) => variable.slice(4, -1)
// A lifted icon's place on the arc, from its dot: `angle` is in radians from the top.
const arcX = `calc(${travel} * (${fallbackVar(offset, '0px')} + ${radiusX} * sin(${angle} * 1rad)))`
const arcY = `calc(-1 * ${travel} * ${radiusY} * cos(${angle} * 1rad))`

export const seeker = style({ minWidth: 0 })

export const overlay = style({
  position: 'relative',
  height: SCRUB_ABOVE + SCRUB_BELOW,
  marginBlockStart: SEEKER_ROW - SCRUB_ABOVE - SCRUB_BELOW,
  // The strip's border: a dot then sits at its record's place on the strip's own axis.
  marginInline: 1,
  zIndex: 2,
  // Only a pointer that can hover opens the arc, and a 2 px dot is no touch target.
  '@media': { '(hover: none)': { display: 'none' } },
})

const open = `${overlay}[data-seeker-open]`
const circle = (name: string) => `${overlay}[data-seeker-circle="${name}"]`

// The arc, its connectors and its background rise and fade together.
const rises = style({
  opacity: 0,
  visibility: 'hidden',
  pointerEvents: 'none',
})

/**
 * The half ellipse behind the arc, blurred over the controls. It takes the pointer while the
 * arc is open, so a pointer that travels between icons over the controls stays in the seeker.
 */
export const backdrop = style([
  rises,
  {
    position: 'absolute',
    bottom: SCRUB_BELOW - HALF_ROW,
    width: backdropWidth,
    height: `calc(${backdropHeight} + ${HALF_ROW}px)`,
    transform: 'translateX(-50%) scaleY(0.88)',
    transformOrigin: 'center bottom',
    borderRadius: `50% 50% 0 0 / 100% 100% 0 0`,
    backgroundColor: `color-mix(in srgb, ${theme.surface.floating} 65%, transparent)`,
    backdropFilter: 'blur(6px)',
    // Its edge on a light page, where the tint alone does not show.
    boxShadow: theme.elevation.e2,
    selectors: {
      [`${open} &`]: {
        opacity: 1,
        visibility: 'visible',
        pointerEvents: 'auto',
        transform: 'translateX(-50%) scaleY(1)',
      },
      // From the overview strip's own background. The blur stays, so the controls under it
      // do not read through the icons.
      [`${circle('radial')} &`]: {
        background: `radial-gradient(ellipse 50% 100% at 50% 100%, ${theme.surface.onMainContent}, transparent)`,
        boxShadow: 'none',
      },
      // The icons lift with no circle. The ground still takes the pointer.
      [`${circle('invisible')} &`]: {
        background: 'none',
        backdropFilter: 'none',
        boxShadow: 'none',
      },
    },
    '@media': {
      [motion]: {
        transition: ['opacity', 'transform', 'visibility']
          .map((name) => `${name} ${TRAVEL} ease-out`)
          .join(', '),
      },
    },
  },
])

export const guide = style([
  rises,
  {
    position: 'absolute',
    left: 0,
    bottom: SCRUB_BELOW,
    width: '100%',
    height: radiusY,
    overflow: 'visible',
    fill: 'none',
    stroke: theme.content.tertiary,
    strokeWidth: 1,
    transform: 'scaleY(0.88)',
    transformOrigin: 'center bottom',
    selectors: {
      [`${open} &`]: { opacity: 1, visibility: 'visible', transform: 'scaleY(1)' },
      [`${circle('invisible')} &`]: { visibility: 'hidden' },
      [`${circle('dotted')} &`]: { strokeDasharray: '1 4', strokeLinecap: 'round' },
      [`${circle('halo')} &`]: {
        stroke: theme.stroke.focused,
        strokeWidth: 1.5,
        filter: `drop-shadow(0 0 4px ${theme.stroke.focused})`,
      },
    },
    '@media': {
      [motion]: {
        transition: ['opacity', 'transform', 'visibility']
          .map((name) => `${name} ${TRAVEL} ease-out`)
          .join(', '),
      },
    },
  },
])

export const innerRim = style({ opacity: 0.55 })

/** The optional line the dots rest on, open under the arc. */
export const baseline = style({
  position: 'absolute',
  left: 0,
  bottom: SCRUB_BELOW,
  width: '100%',
  height: 1,
  overflow: 'visible',
  fill: 'none',
  stroke: theme.content.tertiary,
  strokeWidth: 1,
  pointerEvents: 'none',
})

export const baselineGap = style({
  selectors: { [`${open} &`]: { opacity: 0 } },
  '@media': { [motion]: { transition: `opacity ${TRAVEL} ease-out` } },
})

/** The optional picture of the scrub strip: slow in the middle, fast toward the ends. */
export const scrubLayer = style({
  position: 'absolute',
  top: SCRUB_ABOVE - 4,
  height: SCRUB_BELOW + 4,
  borderRadius: 5,
  pointerEvents: 'none',
  background:
    'linear-gradient(90deg, #fb8c24a8, #a9c34266 28%, #2ab76f35 44%, #2ab76f18 50%, #2ab76f35 56%, #a9c34266 72%, #fb8c24a8)',
  selectors: { '&[hidden]': { display: 'none' } },
})

/** How many records near the window the arc does not lift, under each side of it. */
export const more = style({
  ...theme.typography.codeSmallInline,
  position: 'absolute',
  top: SCRUB_ABOVE + 1,
  transform: 'translateX(-50%)',
  padding: '0 5px',
  borderRadius: 4,
  backgroundColor: theme.surface.floating,
  color: theme.content.primary,
  boxShadow: theme.elevation.e2,
  fontSize: 10,
  lineHeight: '13px',
  zIndex: 300,
  pointerEvents: 'none',
  selectors: { '&[hidden]': { display: 'none' } },
})

export const marker = style({
  vars: { [emphasis]: '0', [layer]: '1' },
  insetInlineStart: markerPosition,
  top: SCRUB_ABOVE,
  translate: `calc(-50% + ${arcX}) calc(-50% + ${arcY})`,
  scale: `calc(${hitSize} / ${GLYPH_SIZE})`,
  width: GLYPH_SIZE,
  height: GLYPH_SIZE,
  zIndex: layer,
  selectors: {
    '&&': { position: 'absolute', padding: 0, borderRadius: 2 },
    '&&:hover': { background: 'none' },
    '&&:focus-visible': {
      zIndex: 1_000,
      outline: `1px solid ${theme.stroke.focused}`,
      outlineOffset: 2,
    },
    '&&[aria-current="true"]': {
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

// An icon stays tiny for the first part of its way up, and is tiny again at the same point
// on its way down. Only its way and its angle ease: it follows the arc's centre at once, as
// the circle does, and goes from slot to slot along the circle.
globalStyle(`${overlay} ${marker}`, {
  '@media': {
    [motion]: {
      transition: `${named(travel)} ${TRAVEL} ease-in, scale ${growDuration} ease-in`,
    },
  },
})
globalStyle(`${overlay} ${glyph}`, {
  '@media': { [motion]: { transition: `transform ${growDuration} ease-in` } },
})
globalStyle(`${overlay} ${marker}[data-seeker-lifted]`, {
  '@media': {
    [motion]: {
      transition: [
        `${named(travel)} ${TRAVEL} ease-out`,
        `${named(angle)} ${TRAVEL} ease-out`,
        `scale ${growDuration} ease-out ${growDelay}`,
      ].join(', '),
    },
  },
})
globalStyle(`${overlay} ${marker}[data-seeker-lifted] ${glyph}`, {
  '@media': { [motion]: { transition: `transform ${growDuration} ease-out ${growDelay}` } },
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
    bottom: cardBottom,
    insetInlineStart: `clamp(0px, ${markerPosition}, 100% - ${CARD_WIDTH}px)`,
    width: 'max-content',
    maxWidth: `min(${CARD_WIDTH}px, 100%)`,
    marginBlockEnd: 3,
    zIndex: 1_001,
    pointerEvents: 'none',
  },
])

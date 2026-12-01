import { createVar, fallbackVar, globalStyle, style, styleVariants } from '@/wax/css'
import { theme } from '@/wax/theme/theme.css'

/** The axis position the view starts at, and how much of the axis it shows. */
export const viewFrom = createVar()
export const viewSpan = createVar()
/** Where a bar, a mark or a fold starts on the axis, and how long it is. */
export const itemFrom = createVar()
export const itemLength = createVar()

const left = `calc((${itemFrom} - ${viewFrom}) / ${viewSpan} * 100%)`
const width = `calc(${itemLength} / ${viewSpan} * 100%)`

/** The shading every track draws where the view holds compressed time. */
export const foldsImage = createVar()
/** The colour of that shading, for the gradient the root computes. */
export const foldTint = createVar()

export const root = style({
  vars: {
    [viewFrom]: '0',
    [viewSpan]: '1',
    [foldsImage]: 'none',
    [foldTint]: theme.stroke.primary,
  },
  minWidth: 0,
})

/** One row's strip of the axis. It clips what the view does not show. */
export const track = style({
  position: 'relative',
  overflow: 'hidden',
  minWidth: 0,
  height: '100%',
  backgroundImage: foldsImage,
})

/** How far in from each side of a band its tracks start and end. */
export const foldsBandInset = createVar()
/**
 * Shades the folds across a whole surface, such as a table of tracks, as one band behind
 * what it holds: at the tracks' span, `foldsBandInset` in from each side. Its tracks then
 * draw no shading of their own.
 */
export const foldsBand = style({
  vars: { [foldsBandInset]: '0px' },
  backgroundImage: foldsImage,
  backgroundPosition: `${foldsBandInset} 0`,
  backgroundRepeat: 'no-repeat',
  backgroundSize: `calc(100% - 2 * ${foldsBandInset}) 100%`,
})
/** A track inside a band, which shades the folds for it. */
export const bandedTrack = style({ selectors: { [`&${track}`]: { backgroundImage: 'none' } } })
/** A quieter shade for the folds, for a band that lies behind text. */
export const subtleFolds = style({ vars: { [foldTint]: theme.surface.onMainContent } })

const barFill = createVar()
const barHeight = 10
const bracketWidth = 2
const bracketStroke = `${bracketWidth}px solid ${barFill}`
const bracketTint = `color-mix(in srgb, ${barFill} 7%, transparent)`
const fadeOpenEnd = 'linear-gradient(to right, #000 calc(100% - 14px), transparent)'
const barBase = style({
  position: 'absolute',
  insetBlock: 0,
  marginBlock: 'auto',
  left,
  width,
  // A very short interval still shows. Its exact time is in its description.
  minWidth: 3,
  height: barHeight,
  borderRadius: 3,
  boxSizing: 'border-box',
  backgroundColor: fallbackVar(barFill, 'transparent'),
})
export const barColor = styleVariants({
  blue: { vars: { [barFill]: theme.chart.blue.fill } },
  purple: { vars: { [barFill]: theme.chart.purple.fill } },
  neutral: { vars: { [barFill]: theme.chart.neutral.fill } },
  red: { vars: { [barFill]: theme.chart.red.fill } },
  amber: { vars: { [barFill]: theme.chart.amber.fill } },
  green: { vars: { [barFill]: theme.chart.green.fill } },
})
/** Continue a parent's bracket down through a child track. The track clips it at the view's edges. */
export const branchBand = style({
  position: 'absolute',
  insetBlock: '-1px 0',
  left,
  width,
  minWidth: 3,
  boxSizing: 'border-box',
  pointerEvents: 'none',
  borderInline: bracketStroke,
  backgroundColor: bracketTint,
  selectors: {
    '&[data-timeline-branch-top="true"]': {
      borderBlockStart: bracketStroke,
      borderStartStartRadius: 3,
      borderStartEndRadius: 3,
    },
    '&[data-timeline-branch-top="true"]:not([data-timeline-branch-outline])': {
      insetBlockStart: `calc(50% - ${barHeight / 2 + bracketWidth}px)`,
    },
    '&[data-timeline-branch-outline="true"]': {
      insetBlock: 0,
      marginBlock: 'auto',
      height: barHeight + 2 * bracketWidth,
      backgroundColor: 'transparent',
    },
    '&[data-timeline-branch-bottom="true"]': {
      borderBlockEnd: bracketStroke,
      borderEndStartRadius: 3,
      borderEndEndRadius: 3,
    },
    '&[data-timeline-branch="ongoing"]': { minWidth: 16, borderInlineEndWidth: 0 },
    '&[data-timeline-branch="unknown"]': { minWidth: 8, borderInlineEndStyle: 'dashed' },
    '&[data-timeline-branch-variant="dashed"]': {
      borderInlineStyle: 'dashed',
      borderBlockEndStyle: 'dashed',
    },
    '&[data-timeline-branch-variant="fill"]': { borderWidth: 0 },
    '&[data-timeline-branch-variant="fill"][data-timeline-branch-top="true"]': {
      insetBlockStart: `calc(50% - ${barHeight / 2}px)`,
    },
  },
})
export const bar = styleVariants({
  /** Both ends are known. */
  ended: [barBase],
  /** The work goes on: the end is open and fades out. */
  ongoing: [
    barBase,
    {
      borderStartEndRadius: 0,
      borderEndEndRadius: 0,
      minWidth: 16,
      selectors: {
        '&[data-timeline-bar="wait"]': { maskImage: fadeOpenEnd },
        '&[data-timeline-bar="ongoing"]': { backgroundColor: 'transparent' },
        // Fade only the fill so an outline can still show the bar's full shape.
        '&[data-timeline-bar="ongoing"]::before': {
          content: '""',
          position: 'absolute',
          inset: 0,
          borderRadius: 'inherit',
          backgroundColor: barFill,
          maskImage: fadeOpenEnd,
        },
      },
    },
  ],
  /** Nothing says when it ended: the end is a dashed edge. */
  unknown: [
    barBase,
    {
      borderStartEndRadius: 0,
      borderEndEndRadius: 0,
      borderInlineEnd: `2px dashed ${theme.content.primary}`,
      minWidth: 8,
    },
  ],
})
/** A thin bar for a record that only frames others, such as a Task. */
export const thinBar = style({ height: 4 })
export const barShape = styleVariants({
  bracket: {
    borderEndStartRadius: 0,
    borderEndEndRadius: 0,
    borderBlockStart: bracketStroke,
    borderInlineStart: bracketStroke,
    selectors: {
      '&[data-timeline-shape="bracket"]': { backgroundColor: bracketTint },
      '&[data-timeline-bar="ended"]': { borderInlineEnd: bracketStroke },
      '&[data-timeline-bar="ongoing"][data-timeline-shape="bracket"]::before': { content: 'none' },
    },
  },
  dotted: {
    selectors: {
      '&[data-timeline-shape="dotted"]': {
        backgroundColor: 'transparent',
        borderRadius: 0,
        height: 0,
        containerType: 'inline-size',
        containerName: 'timeline-dotted',
        pointerEvents: 'none',
      },
    },
  },
})
const enclosureBackdrop = createVar()
const enclosureSelection = createVar()
const enclosureFocus = createVar()
const enclosureRing = createVar()
const selectionRing = `0 0 0 1px ${enclosureBackdrop}, 0 0 0 3px ${enclosureSelection}`

/** Draw one ring across the parent cap, the sides, and the last child's bottom. */
export const enclosure = style({
  vars: {
    [enclosureBackdrop]: theme.surface.mainContent,
    [enclosureSelection]: theme.content.primary,
    [enclosureFocus]: theme.stroke.focused,
  },
  selectors: {
    '&[data-timeline-enclosure="selected"]': { vars: { [enclosureRing]: selectionRing } },
    '&[data-timeline-enclosure="focused"]': {
      vars: { [enclosureRing]: `0 0 0 3px ${enclosureBackdrop}, 0 0 0 5px ${enclosureFocus}` },
    },
    '&[data-timeline-enclosure="selected-focused"]': {
      vars: { [enclosureRing]: `${selectionRing}, 0 0 0 5px ${enclosureFocus}` },
    },
    '&::after': {
      content: '""',
      position: 'absolute',
      insetBlock: 0,
      insetInline: -2,
      pointerEvents: 'none',
      borderRadius: 'inherit',
      boxShadow: enclosureRing,
      zIndex: 2,
      forcedColorAdjust: 'none',
    },
  },
  '@media': {
    '(forced-colors: active)': {
      vars: {
        [enclosureBackdrop]: 'Canvas',
        [enclosureSelection]: 'CanvasText',
        [enclosureFocus]: 'Highlight',
      },
    },
  },
})
// Extend the ring past each shared seam before clipping, so its end shadows cannot
// leave an antialiased line across the children at fractional row coordinates.
globalStyle(`${barShape.bracket}${enclosure}::after`, {
  insetBlockStart: -2,
  insetBlockEnd: -5,
  clipPath: 'inset(-5px -5px 5px)',
})
globalStyle(`${branchBand}${enclosure}::after`, {
  insetBlock: -5,
  clipPath: 'inset(5px -5px)',
})
globalStyle(`${branchBand}${enclosure}[data-timeline-branch-bottom]::after`, {
  insetBlockEnd: -2,
  clipPath: 'inset(5px -5px -5px)',
})
globalStyle(
  `${enclosure}:is([data-timeline-bar="ongoing"], [data-timeline-branch="ongoing"])::after`,
  {
    insetInlineEnd: 0,
  },
)
const MINIMAL_SIZE_FOR_VISIBILITY = 8
/** A wait uses its actual scaled width, including when it is narrower than a bar. */
export const waitBar = style({
  containerType: 'inline-size',
  containerName: 'timeline-wait',
  pointerEvents: 'none',
  backgroundColor: 'transparent',
  selectors: { '&[data-timeline-bar="wait"]': { minWidth: 0 } },
})
/** Hatch the wait only when there is room to read it. */
export const waitFill = style({
  display: 'none',
  position: 'absolute',
  inset: 0,
  boxSizing: 'border-box',
  borderRadius: 'inherit',
  backgroundImage: `repeating-linear-gradient(135deg, ${theme.content.secondary} 0 2px, transparent 2px 5px)`,
  border: `1px solid ${theme.content.secondary}`,
  '@container': {
    [`timeline-wait (min-width: ${MINIMAL_SIZE_FOR_VISIBILITY}px)`]: { display: 'block' },
  },
})
export const selectedBar = style({
  outline: `2px solid ${theme.content.primary}`,
  outlineOffset: 1,
})

export const barCenter = style({
  position: 'absolute',
  top: 0,
  left: '50%',
  transform: 'translate(-50%, -50%)',
  display: 'flex',
  alignItems: 'center',
  gap: 2,
  paddingInline: 3,
  borderRadius: 3,
  backgroundColor: theme.surface.mainContent,
})

export const dottedStroke = style({
  display: 'none',
  position: 'absolute',
  insetInline: 0,
  top: '50%',
  transform: 'translateY(-50%)',
  borderBlockStart: `2px dotted ${barFill}`,
  pointerEvents: 'auto',
  '@container': {
    'timeline-dotted (min-width: 16px)': { display: 'block' },
  },
})

export const dottedCenter = style([
  barCenter,
  {
    display: 'none',
    top: '50%',
    pointerEvents: 'auto',
    '@container': {
      'timeline-dotted (min-width: 32px)': { display: 'flex' },
    },
  },
])

/** What follows a bar's end, such as the sign of a failure. It never shrinks the bar. */
export const after = style({
  position: 'absolute',
  insetBlock: 0,
  left: `max(calc((${itemFrom} + ${itemLength} - ${viewFrom}) / ${viewSpan} * 100%), calc((${itemFrom} - ${viewFrom}) / ${viewSpan} * 100% + 3px))`,
  display: 'flex',
  alignItems: 'center',
  gap: 4,
  paddingInlineStart: 4,
  whiteSpace: 'nowrap',
  pointerEvents: 'none',
  color: theme.content.secondary,
})
/** An open end has no place after it, so its sign sits at the end of the track, over the bar. */
export const afterOpen = style({
  position: 'absolute',
  insetBlock: 0,
  insetInlineEnd: 0,
  marginBlock: 'auto',
  height: 'fit-content',
  // Above a hatched wait drawn over the same bar.
  zIndex: 1,
  display: 'flex',
  alignItems: 'center',
  gap: 4,
  paddingInline: 6,
  borderRadius: 4,
  whiteSpace: 'nowrap',
  pointerEvents: 'none',
  color: theme.content.primary,
  backgroundColor: theme.surface.mainContent,
  border: `1px solid ${theme.stroke.secondary}`,
})

const markBase = style({
  position: 'absolute',
  // Marks remain above a selected or keyboard-focused bar's ring and hit target.
  zIndex: 5,
  insetBlock: 0,
  marginBlock: 'auto',
  left,
  width: 16,
  height: 16,
  // The mark centres on its instant.
  marginInlineStart: -8,
  padding: 0,
  border: 'none',
  background: 'none',
  cursor: 'pointer',
  display: 'grid',
  placeItems: 'center',
  color: theme.content.primary,
  borderRadius: 4,
  selectors: {
    '&::before': { content: '""', boxSizing: 'border-box', backgroundColor: 'currentColor' },
    '&:hover': { color: theme.content.link },
    '&:focus-visible': { outline: `2px solid ${theme.stroke.focused}` },
    '&[aria-current="true"]': {
      outline: `2px solid ${theme.content.primary}`,
      backgroundColor: theme.surface.mainContent,
    },
  },
})
export const mark = styleVariants({
  diamond: [
    markBase,
    { selectors: { '&::before': { width: 8, height: 8, transform: 'rotate(45deg)' } } },
  ],
  circle: [
    markBase,
    {
      selectors: {
        '&::before': {
          width: 8,
          height: 8,
          borderRadius: '50%',
          backgroundColor: theme.surface.mainContent,
          border: '2px solid currentColor',
        },
      },
    },
  ],
  tick: [markBase, { selectors: { '&::before': { width: 2, height: 12 } } }],
  triangle: [
    markBase,
    {
      selectors: {
        '&::before': {
          width: 10,
          height: 9,
          clipPath: 'polygon(50% 0, 100% 100%, 0 100%)',
        },
      },
    },
  ],
})

/** One compressed gap, shared by the overview and visible axis. */
export const fold = style({
  position: 'absolute',
  insetBlock: 0,
  transform: 'translateX(-50%)',
  minWidth: 24,
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'center',
  gap: 3,
  color: theme.content.tertiary,
  selectors: {
    '&::before, &::after': {
      content: '""',
      flex: '1 1 0',
      minWidth: 2,
      borderBlockStart: '2px dotted currentColor',
    },
  },
})
export const foldCenter = style({
  display: 'inline-flex',
  flexShrink: 0,
  backgroundColor: theme.surface.mainContent,
  borderRadius: '50%',
})

export const axis = style({
  position: 'relative',
  overflow: 'hidden',
  height: '100%',
  minWidth: 0,
  containerType: 'inline-size',
})
export const tick = style({
  position: 'absolute',
  insetBlock: 0,
  display: 'flex',
  alignItems: 'center',
  paddingInline: 4,
  whiteSpace: 'nowrap',
  color: theme.content.tertiary,
  borderInlineStart: `1px solid ${theme.stroke.primary}`,
  selectors: {
    // The last tick reads back from the axis's end, so it stays inside it.
    '&:last-child': {
      borderInlineStart: 'none',
      borderInlineEnd: `1px solid ${theme.stroke.primary}`,
      transform: 'translateX(-100%)',
    },
  },
  // A narrow axis has room for its two ends only.
  '@container': {
    '(max-width: 360px)': {
      selectors: { '&:not(:first-child):not(:last-child)': { display: 'none' } },
    },
  },
})

export const minimap = style({
  position: 'relative',
  height: 28,
  minWidth: 0,
  overflow: 'hidden',
  borderRadius: 4,
  border: `1px solid ${theme.stroke.primary}`,
  backgroundColor: theme.surface.onMainContentSubtle,
  touchAction: 'none',
  userSelect: 'none',
  cursor: 'pointer',
  vars: { [viewFrom]: '0' },
})
/** How many lanes the strip's spans share, and which one a span is in. */
export const laneCount = createVar()
export const lane = createVar()
/** One interval in the strip: a thin line in its lane, so many show one above the other. */
export const minimapSpan = style({
  position: 'absolute',
  backgroundColor: barFill,
  left,
  width,
  minWidth: 2,
  height: 2,
  borderRadius: 1,
  top: `calc((${lane} + 0.5) / ${laneCount} * 100% - 1px)`,
  pointerEvents: 'none',
})
/**
 * How a span ends, by shape, so it reads apart without colour. The gaps are drawn in the
 * background, not with a mask, so a flagged span's tick stays whole.
 */
export const minimapSpanEnd = styleVariants({
  /** It ended: a solid line. */
  ended: {},
  /** The work goes on: a dashed line. The caller extends it to the end of the axis. */
  ongoing: {
    minWidth: 8,
    backgroundColor: 'transparent',
    backgroundImage: `repeating-linear-gradient(to right, ${barFill} 0 4px, transparent 4px 7px)`,
  },
  /**
   * Nothing says when it ended: a dotted line over only what is known, so it claims no
   * duration and never reads as work that goes on. With only its start known, it is a
   * point of the least width, which its first dot fills solid.
   */
  unknown: {
    backgroundColor: 'transparent',
    backgroundImage: `repeating-linear-gradient(to right, ${barFill} 0 2px, transparent 2px 4px)`,
  },
})
/**
 * A span that needs a look, such as a failure: a vertical tick across its line where it
 * starts, so it reads apart without colour. The caller draws flagged spans last, so a
 * neighbour that shares the lane does not cover the tick.
 */
export const minimapSpanFlagged = style({
  minWidth: 4,
  selectors: {
    '&::before': {
      content: '""',
      position: 'absolute',
      insetInlineStart: 0,
      top: -3,
      width: 2,
      height: 8,
      borderRadius: 1,
      backgroundColor: barFill,
    },
  },
})
export const minimapWindow = style({
  position: 'absolute',
  insetBlock: 0,
  minWidth: 6,
  boxSizing: 'border-box',
  border: `1px solid ${theme.content.primary}`,
  borderRadius: 4,
  backgroundColor: theme.surface.onMainContent,
  cursor: 'grab',
  selectors: {
    '&:focus-visible': { outline: `2px solid ${theme.stroke.focused}`, outlineOffset: -4 },
    '&:active': { cursor: 'grabbing' },
  },
})

/** How wide a lead is, so it ends where its interval starts. */
export const leadWidth = createVar()
/** Where a lead starts: just before its interval, and never before the track. */
const leadLeft = `max(0px, calc((${itemFrom} - ${viewFrom}) / ${viewSpan} * 100% - ${leadWidth}))`
/** What leads an interval on its track: it ends where the interval starts. */
export const lead = style({
  position: 'absolute',
  insetBlock: 0,
  left: leadLeft,
  width: leadWidth,
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'flex-end',
  zIndex: 2,
  // A click on the lead reaches the interval and its track, under it, except on a control.
  pointerEvents: 'none',
})
globalStyle(`${lead} :is(button, a, input)`, { pointerEvents: 'auto' })
/** The widest a note grows. It then stays inside the track's width. */
const NOTE_MAX = 360
/** A note about an interval, under its track, from where its lead starts. */
export const note = style({
  position: 'absolute',
  top: '100%',
  left: `clamp(0px, ${leadLeft}, calc(100% - ${NOTE_MAX}px))`,
  maxWidth: NOTE_MAX,
  zIndex: 6,
  marginTop: 2,
  paddingBlock: 2,
  paddingInline: 6,
  borderRadius: 4,
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  whiteSpace: 'nowrap',
  pointerEvents: 'none',
  backgroundColor: theme.surface.floating,
  border: `1px solid ${theme.stroke.primary}`,
  color: theme.content.primary,
})

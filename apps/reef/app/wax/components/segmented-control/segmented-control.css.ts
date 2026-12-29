import { globalStyle, recipe, style } from '@/wax/css'

import { animation, theme } from '@/wax/theme/theme.css'

export const group = style({
  background: theme.surface.onMainContent,
  borderRadius: 8,
  display: 'inline-flex',
  gap: 2,
  maxWidth: '100%',
  overflowX: 'auto',
  padding: 2,
})

export const fullWidth = style([
  group,
  {
    boxShadow: `inset 0 0 0 1px ${theme.stroke.primary}`,
    display: 'grid',
    gridAutoColumns: 'minmax(0, 1fr)',
    gridAutoFlow: 'column',
    padding: 4,
    width: '100%',
  },
])

export const segment = recipe({
  base: {
    background: 'transparent',
    border: 0,
    borderRadius: 6,
    color: theme.content.tertiary,
    cursor: 'pointer',
    flexShrink: 0,
    minHeight: 30,
    paddingBlock: 4,
    paddingInline: 12,
    transition: animation.colorTransition,
    whiteSpace: 'nowrap',
    ...theme.typography.buttonStrong,
    selectors: {
      [`${fullWidth} &`]: {
        minWidth: 0,
        overflowWrap: 'anywhere',
        paddingInline: 8,
        whiteSpace: 'normal',
      },
      '&:hover:not(:disabled)': { color: theme.content.primary },
      '&:focus-visible': { outline: `2px solid ${theme.stroke.focused}`, outlineOffset: -2 },
      '&:disabled': { color: theme.content.disabled, cursor: 'not-allowed' },
    },
  },
  variants: {
    checked: {
      // Raised off the track, so the choice reads at a glance.
      true: {
        background: theme.segmentedControl.checked,
        boxShadow: `inset 0 0 0 1px ${theme.segmentedControl.checkedStroke}, ${theme.elevation.e1}`,
        color: theme.content.primary,
      },
      false: {},
    },
    // A square segment that holds one icon.
    icon: {
      true: {
        alignItems: 'center',
        display: 'inline-flex',
        justifyContent: 'center',
        minHeight: 30,
        minWidth: 32,
        paddingBlock: 0,
        paddingInline: 0,
      },
      false: {},
    },
    size: {
      default: { selectors: { [`${fullWidth} &`]: { minHeight: 34 } } },
      small: {},
    },
  },
  compoundVariants: [
    // A small control fits inside a compact table row.
    {
      variants: { icon: false, size: 'small' },
      style: { minHeight: 24, paddingBlock: 2, paddingInline: 8 },
    },
    {
      variants: { icon: true, size: 'small' },
      style: { minHeight: 24, minWidth: 26 },
    },
    // A chosen icon repeats down a table, so it recedes; the raised chip shows the choice.
    {
      variants: { checked: true, icon: true },
      style: { color: theme.content.muted },
    },
    // A read-only control still shows its choice.
    {
      variants: { checked: true },
      style: { selectors: { '&:disabled': { color: theme.content.secondary } } },
    },
  ],
})

// Icons come from sets drawn on different grids. One screen-pixel stroke
// makes the segments read as one set.
export const icon = style({})
globalStyle(`${icon} svg, ${icon} svg *`, {
  strokeWidth: '1.5px',
  vectorEffect: 'non-scaling-stroke',
})

// Only a labelled segment's icon sits before words; an icon alone stays centred.
export const labelIcon = style({ marginInlineEnd: 6, verticalAlign: '-0.2em' })
// Keep the detail together when a narrow segment wraps.
export const suffix = style({ display: 'inline-block', marginInlineStart: 2, maxWidth: '100%' })
// A segment's count reads as a quieter number after its label.
export const count = style({
  color: theme.content.tertiary,
  fontVariantNumeric: 'tabular-nums',
  marginInlineStart: 2,
})
// A disabled segment greys its count with its label.
globalStyle(`.${segment.classNames.base}:disabled ${count}`, { color: 'inherit' })

export const tooltipLabel = style({
  color: theme.content.primary,
  display: 'block',
  ...theme.typography.bodySmallStrong,
})
export const tooltipDescription = style({ display: 'block' })

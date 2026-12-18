import { style, styleVariants } from '@/wax/css'
import { theme } from '@/wax/theme/theme.css'

export const track = style({
  backgroundColor: theme.surface.onMainContent,
  border: `1px solid ${theme.stroke.secondary}`,
  borderRadius: 999,
  height: 10,
  overflow: 'hidden',
  width: '100%',
})

const baseFill = style({
  borderRadius: 999,
  height: '100%',
  transition: 'width 0.2s ease',
  '@media': {
    '(prefers-reduced-motion: reduce)': {
      transition: 'none',
    },
  },
})

export const fill = styleVariants({
  accent: [baseFill, { backgroundColor: theme.chart.blue.fill }],
  warning: [baseFill, { backgroundColor: theme.chart.amber.fill }],
})

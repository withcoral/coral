import { keyframes, style } from '@/wax/css'

// Signals CSS-driven browser autofill through animationstart without reading the value into styles.
const autofill = keyframes({ from: {}, to: {} })

// Room at the end of the input for the reveal button.
export const input = style({
  paddingInlineEnd: '36px',
  selectors: {
    '&:autofill': { animationDuration: '1ms', animationName: autofill },
    '&:-webkit-autofill': { animationDuration: '1ms', animationName: autofill },
  },
})

export const reveal = style({
  insetBlockStart: '50%',
  insetInlineEnd: '4px',
  position: 'absolute',
  transform: 'translateY(-50%)',
})

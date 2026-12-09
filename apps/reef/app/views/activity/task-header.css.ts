import { style } from '@vanilla-extract/css'

/** The icon plate's height: the name's first line and the controls centre on it. */
const firstLine = 32
/** The Task's state, name and controls: the controls follow the name, however short. */
export const title = style({ display: 'flex', alignItems: 'flex-start', gap: 12, minWidth: 0 })
export const name = style({ minWidth: 0 })
export const intent = style({
  margin: 0,
  overflowWrap: 'anywhere',
  // Half the room the heading's line, 1.5 of its size, leaves of the first line.
  paddingBlock: `calc((${firstLine}px - 1.5em) / 2)`,
})
export const controls = style({ display: 'flex', alignItems: 'center', height: firstLine })
/** The agent's feedback keeps its line breaks. */
export const feedback = style({ whiteSpace: 'pre-wrap' })

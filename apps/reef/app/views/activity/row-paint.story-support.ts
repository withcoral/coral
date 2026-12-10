import { paintedPixels } from '@/wax/storybook/browser'

/** The hue a row's fill reads as, from its painted pixels. */
export type RowFill = 'green' | 'amber' | 'neutral' | 'other'

/**
 * What the test browser paints for a timeline row, in the part of it on screen: the hue of
 * its fill, and whether the current row's end line shows in the last 12px before the
 * table's visible end: a green stroke, 3:1 or more against the fill, one 14px to 18px
 * run down a column. A ring runs the row's whole height, and text or a bar is no such
 * stroke. And whether a ring shows: the row's second pixel row, left of the end strip, in
 * another colour than its fill, past the blend of a row placed between two pixels. A group
 * heading's 1px top border lies above it. Null
 * outside the test browser.
 */
export async function rowPaint(table: HTMLElement, row: HTMLElement) {
  // The screenshot is taken after the boxes are read, so a table that still moves, as the
  // details open beside it, is read again once it stands still.
  for (let attempt = 0; attempt < 20; attempt++) {
    const port = table.getBoundingClientRect()
    const box = row.getBoundingClientRect()
    const left = Math.max(box.left, port.left)
    const right = Math.min(box.right, port.left + table.clientWidth)
    const top = box.top + 1
    const height = box.height - 2
    // One part per CSS pixel column, each starting on a whole pixel of the table, so each
    // holds its own column.
    const end = Math.floor(right - port.left)
    const columns = Array.from(
      { length: 12 },
      (_, index) => new DOMRect(port.left + end - 12 + index, top, 1, height),
    )
    const pixels = await paintedPixels(table, [
      new DOMRect(left, top, right - left, height),
      new DOMRect(left, top, right - left - 12, 1),
      ...columns,
    ])
    if (!pixels) return null
    const moved = table.getBoundingClientRect()
    if (moved.left !== port.left || moved.top !== port.top) continue
    const [whole, edge, ...strokes] = pixels
    const fill = mostCommon(whole!)
    const scale = Math.round(strokes[0]!.length / 4 / Math.round(height * devicePixelRatio)) || 1
    const longest = Math.max(...strokes.map((column) => longestRun(column, scale, fill)))
    return {
      fill: hue(fill),
      endLine: longest >= 14 * devicePixelRatio && longest <= 18 * devicePixelRatio,
      ring: distance(mostCommon(edge!), fill) > 8,
    }
  }
  throw new Error('The table kept moving while its rows were read.')
}

/** The longest run, in screen pixels, of green rows that stand out from `fill` in a column. */
function longestRun(column: number[], width: number, fill: Rgb) {
  const all = colors(column)
  let longest = 0
  let run = 0
  for (let index = 0; index < all.length; index += width) {
    const stroke = all
      .slice(index, index + width)
      .some((color) => hue(color) === 'green' && contrast(color, fill) >= 3)
    run = stroke ? run + 1 : 0
    longest = Math.max(longest, run)
  }
  return longest
}

type Rgb = [number, number, number]

function colors(bytes: number[]) {
  const all: Rgb[] = []
  for (let index = 0; index < bytes.length; index += 4)
    all.push([bytes[index]!, bytes[index + 1]!, bytes[index + 2]!])
  return all
}

function mostCommon(bytes: number[]): Rgb {
  const counts = new Map<string, number>()
  for (const color of colors(bytes)) {
    const key = color.join()
    counts.set(key, (counts.get(key) ?? 0) + 1)
  }
  const [key] = [...counts].reduce((best, next) => (next[1] > best[1] ? next : best))
  return key.split(',').map(Number) as Rgb
}

function hue([red, green, blue]: Rgb): RowFill {
  if (Math.max(red, green, blue) - Math.min(red, green, blue) < 6) return 'neutral'
  if (green > red && green > blue) return 'green'
  if (red >= green && green > blue) return 'amber'
  return 'other'
}

function distance(a: Rgb, b: Rgb) {
  return Math.max(...a.map((value, index) => Math.abs(value - b[index]!)))
}

// WCAG 2.2's relative luminance and contrast ratio.
function luminance(color: Rgb) {
  const [red, green, blue] = color.map((byte) => {
    const value = byte / 255
    return value <= 0.04045 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4
  }) as Rgb
  return 0.2126 * red + 0.7152 * green + 0.0722 * blue
}

function contrast(a: Rgb, b: Rgb) {
  const [light, dark] = [luminance(a), luminance(b)].toSorted((x, y) => y - x) as [number, number]
  return (light + 0.05) / (dark + 0.05)
}

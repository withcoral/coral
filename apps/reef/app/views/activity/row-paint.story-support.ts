import { paintedPixels } from '@/wax/storybook/browser'

/** The hue a row's fill reads as, from its painted pixels. */
export type RowFill = 'green' | 'amber' | 'neutral' | 'other'

/**
 * What the test browser paints for a timeline row, in the part of it on screen: the hue of
 * its fill, and whether a mark stands out from that fill (3:1 or more) in the last 12px
 * before the table's visible end, where the current row draws its end line. Null outside
 * the test browser.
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
    const pixels = await paintedPixels(table, [
      new DOMRect(left, top, right - left, height),
      new DOMRect(right - 12, top, 12, height),
    ])
    if (!pixels) return null
    const moved = table.getBoundingClientRect()
    if (moved.left !== port.left || moved.top !== port.top) continue
    const [whole, end] = pixels as [number[], number[]]
    const fill = mostCommon(whole)
    const marked = colors(end).filter((color) => contrast(color, fill) >= 3).length
    // A 16px line, at least one pixel wide.
    return { fill: hue(fill), endLine: marked >= 16 }
  }
  throw new Error('The table kept moving while its rows were read.')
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

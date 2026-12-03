import { describe, expect, it } from 'vitest'
import {
  apart,
  arcAngles,
  capture,
  easeOutTime,
  GENIE_DEFAULTS as settings,
  makeRoom,
  scrubDensity,
  scrubSpeed,
  scrubTo,
  snapTarget,
  STEP_MS,
  windowAt,
  zoneOf,
} from './genie-arc'

// Intent: the requested "Semicircle Genie" reference. The expected values are worked by hand
// from its numbers: a 16 px capture, 5 lifted records, 44 px radii, a 65% gap falloff, and
// scrub speeds of 3 and 24 px/s.

/** Twenty-two records one pixel apart, a crowd that no arc can show whole. */
const crowd = Array.from({ length: 22 }, (_, index) => 200 + index)
const pointer = (x: number, y = 0, onStrip = false) => ({ x, y, onStrip })

describe('the capture window', () => {
  it('lifts the 5 nearest records in timeline order and counts the others on each side', () => {
    expect(windowAt(crowd, 210, 1000, settings)).toMatchObject({
      apex: 10,
      captured: [8, 9, 10, 11, 12],
      available: 22,
      hidden: { left: 8, right: 9 },
    })
  })

  it('keeps the arc on the strip at its ends and still reaches the records there', () => {
    expect(windowAt([0, 2, 4], 0, 1000, settings)).toMatchObject({
      center: 64,
      captured: [0, 1, 2],
      hidden: { left: 0, right: 0 },
    })
  })

  it('holds one record, or none', () => {
    expect(windowAt([500], 505, 1000, settings)).toMatchObject({ apex: 0, captured: [0] })
    expect(windowAt([], 505, 1000, settings)).toMatchObject({ apex: -1, captured: [] })
  })

  it('opens on the dots or the strip, holds under the arc, and follows the strip', () => {
    expect(capture([500], pointer(500, 10), null, 1000, settings)).toBeNull()
    expect(capture([500], pointer(300), null, 1000, settings)).toBeNull()
    const open = capture([500], pointer(500, 9), null, 1000, settings)!
    expect(open.place).toBe(500)
    expect(capture([500], pointer(530), open, 1000, settings)!.place).toBe(500)
    expect(capture([500], pointer(500, -60), open, 1000, settings)!.place).toBe(500)
    expect(capture([500], pointer(530, 20, true), open, 1000, settings)!.place).toBe(530)
    expect(capture([500], pointer(300, 20, true), open, 1000, settings)).toMatchObject({
      place: 300,
      captured: [],
    })
    expect(capture([500], pointer(500, -80), open, 1000, settings)).toBeNull()
  })
})

describe('the scrub strip under the arc', () => {
  const arc = windowAt([500], 500, 1000, settings)

  it.each([
    [pointer(519, 5), 'inner'],
    [pointer(481, -4), 'inner'],
    [pointer(520, 5), 'outer'],
    [pointer(444, 5), 'outer'],
    [pointer(557, 5), 'arc'],
    [pointer(500, -5), 'arc'],
    [pointer(500, 20, true), 'strip'],
  ])('names the zone at %o', (at, zone) => {
    expect(zoneOf(arc, at, settings)).toBe(zone)
  })

  it('rests in the middle and gets faster toward the outside', () => {
    expect(scrubSpeed(0.05, settings)).toBe(0)
    expect(scrubSpeed(0.45, settings)).toBeCloseTo(3)
    expect(scrubSpeed(1, settings)).toBeCloseTo(24)
    expect(scrubSpeed(-1, settings)).toBeCloseTo(-24)
    expect(scrubSpeed(0.7, settings)).toBeGreaterThan(3)
    expect(scrubSpeed(0.7, settings)).toBeLessThan(scrubSpeed(0.9, settings))
  })

  it('goes slower in a crowd and faster over nothing', () => {
    expect(scrubDensity(1)).toBe(1)
    expect(scrubDensity(6)).toBeCloseTo(0.625)
    expect(scrubDensity(0)).toBe(2.4)
  })

  it.each([
    // The window holds the first two. Just past an edge it jumps to the outermost other
    // record inside that end.
    [560, 0, 552],
    [440, 0, 448],
    [566, 0, null],
    [550, 0, null],
    [560, -10, null],
  ])('jumps from x %i, y %i to %s', (x, y, place) => {
    const places = [448, 460, 500, 501, 525, 540, 552, 570]
    const open = windowAt(places, 500, 1000, settings)
    expect(snapTarget(places, open, pointer(x, y), settings)?.place ?? null).toBe(place)
  })
})

// Intent: the reported fault. Scrubbing slowly to the next record lets one record off the arc
// and one on, never the whole arc at once.
describe('a scrub step', () => {
  // Two batches of parallel calls one pixel apart, each batch starting in one instant.
  const batches = apart([...Array<number>(8).fill(200), ...Array<number>(8).fill(201)])
  const open = windowAt(batches, 196, 1000, settings)

  it('takes parallel records one at a time and reaches every one of them', () => {
    const seen = new Set(open.captured)
    let arc = open
    for (let frame = 0; frame < 25; frame++) {
      const next = scrubTo(batches, arc, arc.place + 0.4, 1000, settings, STEP_MS)
      const entered = next.captured.filter((index) => !arc.captured.includes(index))
      expect(entered.length).toBeLessThanOrEqual(1)
      expect(next.captured).toHaveLength(5)
      entered.forEach((index) => seen.add(index))
      arc = next
    }
    expect(open.captured).toEqual([0, 1, 2, 3, 4])
    expect(arc.captured).toEqual([11, 12, 13, 14, 15])
    expect(seen.size).toBe(16)
  })

  it('lets one step through for a long move, then waits 250 ms before the next', () => {
    const next = scrubTo(batches, open, 230, 1000, settings, 250)
    expect(next.captured).toEqual([1, 2, 3, 4, 5])
    expect(scrubTo(batches, next, 230, 1000, settings, 249)).toBe(next)
    expect(scrubTo(batches, next, 230, 1000, settings, 250).captured).toEqual([2, 3, 4, 5, 6])
  })

  it('moves on freely while the arc holds the same records', () => {
    expect(scrubTo(batches, open, 196.4, 1000, settings, 0)).toMatchObject({
      place: 196.4,
      captured: open.captured,
    })
  })
})

const rounded = (angles: number[]) => angles.map((angle) => Number(angle.toFixed(3)) + 0)

describe('the arc', () => {
  it('fills the whole arc, with the widest gaps in the middle', () => {
    expect(arcAngles(1, 0.65)).toEqual([0])
    expect(rounded(arcAngles(2, 0.65))).toEqual([-1.28, 1.28])
    expect(rounded(arcAngles(5, 0.65))).toEqual([-1.28, -0.948, 0, 0.948, 1.28])
  })

  it('makes room around the hovered icon without passing the ends of the arc', () => {
    expect(rounded(makeRoom([-1.28, 0, 1.28], 1))).toEqual([-1.32, 0, 1.32])
    expect(rounded(makeRoom([-0.5, 0, 0.5], 0))).toEqual([-0.5, 0.127, 0.589])
  })

  it('keeps an icon tiny for two thirds of its way, 48% of its time', () => {
    expect(easeOutTime(2 / 3)).toBeCloseTo(0.482, 2)
    expect(easeOutTime(0)).toBe(0)
    expect(easeOutTime(1)).toBe(1)
  })
})

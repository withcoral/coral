/**
 * The geometry and motion of the overview seeker. Places are pixels along the overview
 * strip; heights are pixels from the middle line of the resting dots, negative upwards.
 */

export type SeekerCircle = 'invisible' | 'line' | 'radial' | 'dotted' | 'halo' | 'double'

export interface SeekerSettings {
  restSize: number
  iconSize: number
  /** The part of its way to the arc that an icon travels at its resting size, from 0 to 1. */
  tinyPath: number
  radiusX: number
  radiusY: number
  /** How far from the window's place a record can be and still be captured. */
  capture: number
  maxItems: number
  /** How much each gap shrinks per step away from the middle of the arc, from 0 to 1. */
  falloff: number
  /** Scrub speeds in pixels per second, at the edge of the inner part and at the outer edge. */
  innerSpeed: number
  outerSpeed: number
  circle: SeekerCircle
  dismissWhenEmpty: boolean
  baseline: boolean
  scrubOverlay: boolean
}

export const SEEKER_DEFAULTS: SeekerSettings = {
  restSize: 2,
  iconSize: 24,
  tinyPath: 2 / 3,
  radiusX: 44,
  radiusY: 44,
  capture: 16,
  maxItems: 5,
  falloff: 0.65,
  innerSpeed: 3,
  outerSpeed: 24,
  circle: 'line',
  dismissWhenEmpty: false,
  baseline: false,
  scrubOverlay: false,
}

/** The room under the dots' middle line that the scrub strip takes. */
export const SCRUB_BELOW = 15
/** The pointer this near the dots' line opens the arc. */
const LINE_REACH = 9
/** The pointer higher than this over the dots' line has left the scrub strip for the arc. */
const SCRUB_ABOVE_LINE = 4
/** The width of the strip just outside either scrub edge that jumps to the next record. */
export const SNAP_MARGIN = 8
/** The part of the horizontal radius, on each side, where the scrub is slow. */
export const INNER_PART = 0.45
/** The part of the horizontal radius, on each side, where the window rests. */
const STILL_PART = 0.08
/** The angle from the top, in radians, where the arc ends. */
export const END_ANGLE = 1.32
const ICON_END_ANGLE = END_ANGLE - 0.04

/** How far from its centre the arc can hold an icon, with 8 px of its background past it. */
export const backdropRadius = (radius: number, iconSize: number) => radius + iconSize / 2 + 8

/** How far from the arc's centre the pointer still holds it, past each radius. */
const holdPadding = (iconSize: number) => Math.max(12, iconSize / 2 + 3) + 6

export interface SeekerPointer {
  x: number
  y: number
  /** Over the overview strip itself, which the window follows directly. */
  onStrip: boolean
}

export interface SeekerArc {
  /** Where the capture window is on the strip. */
  place: number
  /** Where the arc is drawn: the window's place, kept far enough from the ends to fit. */
  center: number
  /** The record nearest the window, or -1 when it holds none. */
  apex: number
  /** The records lifted onto the arc, in timeline order. */
  captured: number[]
  /** How many records the window holds, lifted or not. */
  available: number
  /** The records the window holds and does not lift, on each side of its place. */
  hidden: { left: number; right: number }
}

const clamp = (value: number, min: number, max: number) => Math.min(Math.max(value, min), max)

/** The time one change of the lifted records stays before the scrub strip makes the next. */
export const STEP_MS = 250
/** The least gap between two places, in pixels, far under what the strip shows. */
const APART = 0.01

/**
 * The places of the dots, in timeline order, with no two in one spot: parallel records then
 * enter and leave the window one after the other, and each can be scrubbed to.
 */
export function apart(places: readonly number[]) {
  let last = -Infinity
  return places.map((place) => (last = Math.max(place, last + APART)))
}

export const arcCenter = (place: number, width: number, settings: SeekerSettings) => {
  const margin = backdropRadius(settings.radiusX, settings.iconSize)
  return Math.max(margin, Math.min(place, width - margin))
}

/** The window at `place`. It lifts the records nearest it, and `first`, when given, before any. */
export function windowAt(
  places: readonly number[],
  place: number,
  width: number,
  settings: SeekerSettings,
  first?: number,
): SeekerArc {
  const center = arcCenter(place, width, settings)
  const reach = backdropRadius(settings.radiusX, settings.iconSize)
  const within = Math.min(settings.capture, settings.radiusX - 1)
  const nearest = places
    .flatMap((x, index) => {
      const distance = Math.abs(place - x)
      return distance <= within && Math.abs(center - x) <= reach ? [{ index, distance }] : []
    })
    .toSorted(
      (a, b) => Number(b.index === first) - Number(a.index === first) || a.distance - b.distance,
    )
  const remaining = nearest.slice(settings.maxItems)
  const left = remaining.filter(({ index }) => places[index]! < place).length
  return {
    place,
    center,
    apex: nearest[0]?.index ?? -1,
    captured: nearest
      .slice(0, settings.maxItems)
      .map(({ index }) => index)
      .toSorted((a, b) => a - b),
    available: nearest.length,
    hidden: { left, right: remaining.length - left },
  }
}

/** Whether the pointer is on the open arc or in the scrub strip under it, which keeps it. */
function holds(arc: SeekerArc, pointer: SeekerPointer, settings: SeekerSettings) {
  const padding = holdPadding(settings.iconSize)
  return (
    !pointer.onStrip &&
    pointer.y <= padding &&
    Math.hypot(
      (pointer.x - arc.center) / (settings.radiusX + padding),
      Math.min(0, pointer.y) / (settings.radiusY + padding),
    ) <= 1
  )
}

/** The arc under the pointer, given the arc that was open before it moved. */
export function capture(
  places: readonly number[],
  pointer: SeekerPointer,
  open: SeekerArc | null,
  width: number,
  settings: SeekerSettings,
): SeekerArc | null {
  const held = open && holds(open, pointer, settings) ? open : null
  if (!held && !pointer.onStrip && Math.abs(pointer.y) > LINE_REACH) return null
  const arc = windowAt(places, held?.place ?? clamp(pointer.x, 0, width), width, settings)
  return arc.available || held || pointer.onStrip ? arc : null
}

export type SeekerZone = 'idle' | 'strip' | 'arc' | 'inner' | 'outer'

/** Where the pointer is on an open arc: `inner` and `outer` are the scrub strip under it. */
export function zoneOf(
  arc: SeekerArc | null,
  pointer: SeekerPointer | null,
  settings: SeekerSettings,
): SeekerZone {
  if (!arc || !pointer) return 'idle'
  if (pointer.onStrip) return 'strip'
  const offset = Math.abs(pointer.x - arc.center)
  if (pointer.y < -SCRUB_ABOVE_LINE || offset > settings.radiusX + settings.iconSize / 2)
    return 'arc'
  return offset <= settings.radiusX * INNER_PART ? 'inner' : 'outer'
}

/** How far past the resting part an offset is, from 0 to 1. */
const strength = (offset: number) => clamp((offset - STILL_PART) / (1 - STILL_PART), 0, 1)

/**
 * The scrub speed, in pixels per second of a 400 px strip, with its sign, for a pointer
 * `offset` horizontal radii from the arc's centre.
 */
export function scrubSpeed(offset: number, settings: SeekerSettings) {
  const response = strength(Math.abs(offset)) ** 2.35
  const boundary = strength(INNER_PART) ** 2.35
  const { innerSpeed, outerSpeed } = settings
  const speed =
    response <= boundary
      ? (innerSpeed * response) / boundary
      : innerSpeed + ((outerSpeed - innerSpeed) * (response - boundary)) / (1 - boundary)
  return Math.sign(offset) * speed
}

/** What the number of records in the window does to the scrub speed: crowds go slower. */
export const scrubDensity = (available: number) =>
  available ? 1 / (1 + (available - 1) * 0.12) : 2.4

/**
 * The window after the scrub strip moves it toward `place`. It lets at most one record off
 * the arc and one on, and stays put until the last such change has lasted `STEP_MS`.
 */
export function scrubTo(
  places: readonly number[],
  open: SeekerArc,
  place: number,
  width: number,
  settings: SeekerSettings,
  sinceChange: number,
): SeekerArc {
  const changes = (arc: SeekerArc) =>
    Math.max(
      arc.captured.filter((index) => !open.captured.includes(index)).length,
      open.captured.filter((index) => !arc.captured.includes(index)).length,
    )
  const next = windowAt(places, place, width, settings)
  if (!changes(next)) return next
  if (sinceChange < STEP_MS) return open
  if (changes(next) === 1) return next
  // The move crosses several changes: stop just past the first of them.
  let before = open.place
  let after = next
  for (let step = 0; step < 24 && changes(after) > 1; step++) {
    const middle = (before + after.place) / 2
    const arc = windowAt(places, middle, width, settings)
    if (changes(arc)) after = arc
    else before = middle
  }
  return after
}

/** Whether the pointer is in the jump strip that starts at `edge` and runs away from the arc. */
export function inSnapStrip(pointer: SeekerPointer, edge: number, direction: number) {
  if (pointer.onStrip || pointer.y < -SCRUB_ABOVE_LINE || pointer.y > SCRUB_BELOW) return false
  const distance = (pointer.x - edge) * direction
  return distance > 0 && distance <= SNAP_MARGIN
}

/**
 * The jump a pointer asks for just outside either scrub edge: the place of the outermost
 * record that is not lifted, ahead of the window and inside that end.
 */
export function snapTarget(
  places: readonly number[],
  arc: SeekerArc,
  pointer: SeekerPointer,
  settings: SeekerSettings,
) {
  const direction = Math.sign(pointer.x - arc.center)
  const reach = settings.radiusX + settings.iconSize / 2
  const edge = arc.center + direction * reach
  if (!inSnapStrip(pointer, edge, direction)) return null
  const ahead = places.filter((x, index) => {
    const offset = (x - arc.center) * direction
    return (
      offset > settings.radiusX * INNER_PART &&
      offset <= reach &&
      (x - arc.place) * direction > 0 &&
      !arc.captured.includes(index)
    )
  })
  if (!ahead.length) return null
  return { place: direction > 0 ? Math.max(...ahead) : Math.min(...ahead), edge, direction }
}

export interface ArcPoint {
  x: number
  /** From the dots' middle line, negative upwards. */
  y: number
}

export const pointAt = (center: number, angle: number, settings: SeekerSettings): ArcPoint => ({
  x: center + settings.radiusX * Math.sin(angle),
  y: -settings.radiusY * Math.cos(angle),
})

export const angleOf = (point: ArcPoint, center: number, settings: SeekerSettings) =>
  Math.atan2((point.x - center) / settings.radiusX, -point.y / settings.radiusY)

/** The angles of `count` lifted icons: they fill the arc, with the widest gaps in the middle. */
export function arcAngles(count: number, falloff: number) {
  if (count === 1) return [0]
  const middle = (count - 2) / 2
  const weights = Array.from(
    { length: Math.max(0, count - 1) },
    (_, gap) => (1 - falloff) ** Math.floor(Math.abs(gap - middle)),
  )
  const total = weights.reduce((sum, weight) => sum + weight, 0)
  let angle = -ICON_END_ANGLE
  return Array.from({ length: count }, (_, slot) => {
    const current = angle
    angle += (2 * ICON_END_ANGLE * (weights[slot] ?? 0)) / total
    return current
  })
}

/** The angles with a little room made around the hovered icon. */
export function makeRoom(angles: readonly number[], hovered: number) {
  const pivot = angles[hovered]!
  return angles.map((angle, slot) => {
    if (slot === hovered) return angle
    const push = 0.18 * Math.exp(-0.7 * Math.abs(angle - pivot))
    return clamp(angle + Math.sign(angle - pivot) * push, -END_ANGLE, END_ANGLE)
  })
}

/**
 * The part of the time of an `ease-out` travel that covers `part` of the way, so that an
 * icon can wait that long before it grows.
 */
export function easeOutTime(part: number) {
  if (part <= 0 || part >= 1) return clamp(part, 0, 1)
  // `ease-out` is cubic-bezier(0, 0, 0.58, 1): find its curve parameter for the distance.
  let start = 0
  let end = 1
  for (let step = 0; step < 20; step++) {
    const t = (start + end) / 2
    if (t * t * (3 - 2 * t) < part) start = t
    else end = t
  }
  const t = (start + end) / 2
  return t * t * (1.74 * (1 - t) + t)
}

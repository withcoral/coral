import type { ComplexStyleRule } from '@/wax/css'

type AppRegion = 'drag' | 'no-drag'

declare module 'csstype' {
  interface Properties {
    appRegion?: AppRegion
    WebkitAppRegion?: AppRegion
  }
}

function boxClamp(lines = 2) {
  return {
    display: '-webkit-box',
    overflow: 'hidden',
    overflowWrap: 'break-word',
    textOverflow: 'ellipsis',
    WebkitBoxOrient: 'vertical',
    WebkitLineClamp: lines,
    wordBreak: 'break-word',
  } satisfies ComplexStyleRule
}

function opacify(colour: string, percentage: number) {
  return `color-mix(in srgb, ${colour} ${percentage}%, transparent)`
}

/** Marks a header strip as a draggable desktop window region in Electron/Chromium. */
function windowDrag() {
  return {
    appRegion: 'drag',
    WebkitAppRegion: 'drag',
  } satisfies ComplexStyleRule
}

/** Excludes an interactive control from any draggable desktop window region. */
function windowNoDrag() {
  return {
    appRegion: 'no-drag',
    WebkitAppRegion: 'no-drag',
  } satisfies ComplexStyleRule
}

export const utils = {
  boxClamp,
  opacify,
  windowDrag,
  windowNoDrag,
} as const

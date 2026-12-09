import { describe, expect, it } from 'vitest'

import { SURFACE, themeSourceForColor } from './theme'

describe('themeSourceForColor', () => {
  it.each([
    [null, 'system'],
    [SURFACE.light, 'light'],
    [SURFACE.light.toLowerCase(), 'light'],
    [SURFACE.dark, 'dark'],
    ['#000000', 'system'],
  ] as const)('maps %s to %s', (color, expected) => {
    expect(themeSourceForColor(color)).toBe(expected)
  })
})

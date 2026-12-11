/** @vitest-environment happy-dom */
import { cleanup, render } from '@testing-library/react'
import { afterEach, expect, it } from 'vitest'
import { Donut } from './donut'

afterEach(cleanup)

// Catches invalid values consuming space, or an overfull part wrapping over others.
it.each([
  { total: 0, values: [1, 2], labels: [] },
  { total: -1, values: [1], labels: [] },
  { total: Number.NaN, values: [1], labels: [] },
  { total: Number.POSITIVE_INFINITY, values: [1], labels: [] },
  { total: 10, values: [0, -1, Number.NaN, Number.POSITIVE_INFINITY, 10], labels: ['part 4'] },
  { total: 10, values: [20, 1], labels: ['part 0'] },
  { total: 10, values: [3, 20, 1], labels: ['part 0', 'part 1'] },
])('draws only finite positive shares within $total: $values', ({ total, values, labels }) => {
  const { queryAllByRole } = render(
    <Donut
      total={total}
      parts={values.map((value, i) => ({
        label: `part ${i}`,
        description: `part ${i}`,
        value,
        color: 'red',
      }))}
    >
      Total
    </Donut>,
  )
  const segments = queryAllByRole('button')
  expect(segments.map((segment) => segment.getAttribute('aria-label'))).toEqual(labels)
  for (const segment of segments) {
    const badge = segment.lastElementChild as HTMLElement
    expect(Number.isFinite(Number.parseFloat(badge.style.left))).toBe(true)
    expect(Number.isFinite(Number.parseFloat(badge.style.top))).toBe(true)
    expect((segment.firstElementChild as HTMLElement).style.clipPath).not.toMatch(/NaN|Infinity/)
  }
})

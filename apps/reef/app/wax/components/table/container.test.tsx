/** @vitest-environment happy-dom */
import { render } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'

import { Container } from './container'

afterEach(() => vi.restoreAllMocks())

// Catches: a cap that shows part of a row, the partial row maxRows exists to prevent.
it.each([0, -1, 1.5, Infinity, NaN])('rejects maxRows %s', (maxRows) => {
  vi.spyOn(console, 'error').mockImplementation(() => {})
  expect(() =>
    render(<Container columns={[{ label: 'Name' }]} layout="fixed" maxRows={maxRows} />),
  ).toThrow(new RangeError('Table maxRows must be a positive integer.'))
})

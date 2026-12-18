/** @vitest-environment happy-dom */

import { screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { Provider } from 'jotai'
import { afterEach, expect, it } from 'vitest'
import { renderRoute } from '@/test-support/route'
import { AppearancePage } from './appearance-page'

afterEach(() => localStorage.clear())

// Catches: a choice that the next page load forgets, because it is not where the
// pre-hydration script in root.tsx reads it before the first paint.
it('saves the chosen theme for the next page load', async () => {
  const user = userEvent.setup()
  renderRoute(() => <AppearancePage />, { wrapper: Provider })
  expect(await screen.findByRole('radio', { name: 'System' })).toBeChecked()
  await user.click(screen.getByRole('radio', { name: 'Light' }))
  expect(screen.getByRole('radio', { name: 'Light' })).toBeChecked()
  expect(localStorage.getItem('coral:theme')).toBe('"light"')
})

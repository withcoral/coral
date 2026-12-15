/** @vitest-environment happy-dom */
import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, it, vi } from 'vitest'
import { ToolSource } from './tool-source'

// Catches: a minified private or shared tool source rendering unreadably on one line
// in its drawer, or losing the Raw view switch.
it('pretty-prints tool source by default and lets you switch to Raw', async () => {
  const minified =
    'export default async function summarize({owner,repo}:{owner:string;repo:string}){const issues=await coral.providers.github.issues.list({owner,repo,state:"open"});return issues.data.map((i)=>({number:i.number,title:i.title}));}'
  const user = userEvent.setup()

  render(
    <ToolSource
      source={{
        declaration:
          'declare function summarize(input: { owner: string; repo: string }): Promise<unknown>',
        source: minified,
        diagnostics: [],
        diagnosticsTruncated: false,
      }}
      diagnosticsNote="Saved now."
    />,
  )

  const sourceSection = screen.getByRole('region', { name: 'Source' })
  expect(within(sourceSection).getByRole('radio', { name: 'Formatted' })).toHaveAttribute(
    'aria-checked',
    'true',
  )
  await vi.waitFor(() => {
    expect(sourceSection.querySelector('pre')?.textContent).toContain('\n  const issues =')
  })

  await user.click(within(sourceSection).getByRole('radio', { name: 'Raw' }))
  expect(within(sourceSection).getByRole('radio', { name: 'Raw' })).toHaveAttribute(
    'aria-checked',
    'true',
  )
  expect(sourceSection.querySelector('pre')?.textContent).toBe(minified)
})

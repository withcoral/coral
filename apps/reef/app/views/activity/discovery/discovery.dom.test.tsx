/** @vitest-environment happy-dom */

import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, it } from 'vitest'
import type { Description } from '../types'
import { DiscoveryEvidence } from './discovery'

const oneLine = 'const t=1;export default async function f(){return t}'

const described = (source: string): Description => ({
  kind: 'private_tool',
  callPath: 'coral.private.people.greet',
  title: 'greet',
  description: 'Greets.',
  declaration: 'declare function greet(): Promise<number>;',
  tool: null,
  authoredTool: {
    source,
    diagnostics: [{ category: 'warning', code: 6133, message: 'Unused.', line: 1, column: 7 }],
    diagnosticsTruncated: false,
  },
  currentHref: null,
})

// Catches: a retained describe that shows an agent's one-line saved source as one line
// with no way to read it. Source: "add the same [pretty formatting] for the code of saved tools".
it('formats the source a describe retained and offers the original', async () => {
  render(
    <DiscoveryEvidence
      evidence={{
        kind: 'discovery',
        context: { kind: 'describe', callPath: 'coral.private.people.greet', types: [] },
        response: '{}',
        view: { kind: 'describe', description: described(oneLine) },
      }}
    />,
  )
  await userEvent.click(screen.getByText('Details'))
  const toggle = await screen.findByRole('button', { name: 'Pretty-print source' })
  await waitFor(() => expect(toggle).toHaveAttribute('aria-pressed', 'true'))
  expect(document.body).toHaveTextContent('const t = 1;')
  expect(screen.getByText('Lines and columns refer to the original source.')).toBeInTheDocument()
  await userEvent.click(toggle)
  expect(toggle).toHaveAttribute('aria-pressed', 'false')
  expect(document.body).toHaveTextContent(oneLine)
  expect(within(document.body).queryByText(/refer to the original source/)).toBeNull()
})

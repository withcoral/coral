/** @vitest-environment happy-dom */

import { render, screen } from '@testing-library/react'
import type { ComponentProps } from 'react'
import { createMemoryRouter, Outlet, RouterProvider, useRouteError } from 'react-router'
import { expect, onTestFinished, test, vi } from 'vitest'
import { provider, sharedProvider, workspaceView } from '@/views/providers/fixtures'
import type { ProviderView } from '@/views/providers/types'
import type { ToolsData } from './tools'
import ToolsSelectionRoute from './tools-selection'

const github = provider('00000000-0000-4000-8000-000000000001', 'GitHub', 'github', ['issues.list'])
const shared = sharedProvider('00000000-0000-4000-8000-0000000000aa', ['mail.remind'])

/** Mounts the selection route under a tree of `providers`, as its loader answered for the address. */
function renderSelection(
  providers: ProviderView[],
  selection: { group?: 'shared'; provider?: string; tool: string },
) {
  const tree: ToolsData = {
    workspace: workspaceView,
    providers,
    recipes: [],
    form: { csrf: 'test-csrf', requestId: 'test-request' },
    toolCalls: null,
    toolCallsPending: false,
  }
  const loaderData = {
    workspace: workspaceView,
    group: selection.group ?? null,
    selectedProvider: selection.provider ?? null,
    selectedTool: selection.tool,
    selectedToolAgent: null,
    selectedToolDetail: null,
  }
  // The route reads only its loader's answer and the action's.
  const props = { loaderData, actionData: undefined } as unknown as ComponentProps<
    typeof ToolsSelectionRoute
  >
  const router = createMemoryRouter([
    {
      path: '*',
      element: <Outlet context={tree} />,
      children: [
        {
          index: true,
          element: <ToolsSelectionRoute {...props} />,
          ErrorBoundary: () => <p>Error {(useRouteError() as { status?: number }).status}</p>,
        },
      ],
    },
  ])
  onTestFinished(() => router.dispose())
  render(<RouterProvider router={router} />)
}

// Catches: a valid provider tool shown as Not found because the page's rows of
// its provider are older than the tool. The loader read the tool, so its
// answer decides (#3229).
test('opens a provider tool that its loader found, whatever the rows hold', async () => {
  renderSelection([github], { provider: github.id, tool: 'issues.create' })
  expect(await screen.findByRole('table', { name: 'Tools' })).toBeInTheDocument()
  expect(screen.queryByText(/^Error/)).toBeNull()
})

// Catches: a shared tool that is not in its group rendering a page. The group
// arrives whole with the tree, so its rows decide.
test('answers 404 for a shared tool its group does not hold', async () => {
  // The router reports the error it catches; this test reads the boundary instead.
  vi.spyOn(console, 'error').mockImplementation(() => {})
  renderSelection([github, shared], { group: 'shared', tool: 'missingTool' })
  expect(await screen.findByText('Error 404')).toBeInTheDocument()
})

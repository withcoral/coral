/** @vitest-environment happy-dom */

import { act, render, screen } from '@testing-library/react'
import type { ComponentProps } from 'react'
import { createMemoryRouter, RouterProvider, useLocation, useOutletContext } from 'react-router'
import { expect, onTestFinished, test } from 'vitest'
import { provider, workspaceView } from '@/views/providers/fixtures'
import ToolsRoute, { type ToolsData } from './tools'

const github = provider('00000000-0000-4000-8000-000000000001', 'GitHub', 'github', ['issues.list'])
const other = { ...workspaceView, name: 'workspaces/other', path: '/workspaces/other' }

/** What the selection pages read of the tree. */
function Usage() {
  const { toolCalls, toolCallsPending } = useOutletContext<ToolsData>()
  return (
    <p>{toolCallsPending ? 'pending' : toolCalls ? `${toolCalls.days} days` : 'unavailable'}</p>
  )
}

/** The Tools route's props, as its loader answered for `workspace`. */
const tree = (workspace: typeof workspaceView, toolCalls: Promise<unknown>, readOrder = 1) =>
  ({
    loaderData: {
      readOrder,
      workspace,
      providers: [github],
      toolReads: {},
      toolCalls,
      recipes: [],
      form: { csrf: 'test-csrf', requestId: 'test-request' },
    },
  }) as unknown as ComponentProps<typeof ToolsRoute>

// Catches: one workspace's call counts standing in for another's while its
// own load, which shows the other's tools as never called (#3229).
test('another workspace’s call counts never stand in while this one’s load', async () => {
  let props = tree(workspaceView, Promise.resolve({ days: 30, tools: {} }))
  const router = createMemoryRouter([
    {
      path: '*',
      // Reads the location, so each navigation renders the props it set.
      Component: () => useLocation() && <ToolsRoute {...props} />,
      children: [{ index: true, Component: Usage }],
    },
  ])
  onTestFinished(() => router.dispose())
  render(<RouterProvider router={router} />)
  expect(await screen.findByText('30 days')).toBeInTheDocument()

  props = tree(other, new Promise(() => {}))
  await act(async () => router.navigate('/#other'))
  expect(screen.getByText('pending')).toBeInTheDocument()
})

// Catches: an older read's header arriving after a newer read's, which brings
// back the page the newer read replaced (#3229).
test('a read that started earlier never replaces a newer read whose header came first', async () => {
  let props = tree(workspaceView, Promise.resolve({ days: 30, tools: {} }), 2)
  const router = createMemoryRouter([
    {
      path: '*',
      Component: () => useLocation() && <ToolsRoute {...props} />,
      children: [{ index: true, Component: Usage }],
    },
  ])
  onTestFinished(() => router.dispose())
  render(<RouterProvider router={router} />)
  expect(await screen.findByText('30 days')).toBeInTheDocument()

  props = tree(workspaceView, Promise.resolve({ days: 7, tools: {} }), 1)
  await act(async () => router.navigate('/#older'))
  expect(screen.getByText('30 days')).toBeInTheDocument()

  props = tree(workspaceView, Promise.resolve({ days: 90, tools: {} }), 3)
  await act(async () => router.navigate('/#newer'))
  expect(await screen.findByText('90 days')).toBeInTheDocument()
})

/** @vitest-environment happy-dom */

import { act, renderHook, waitFor } from '@testing-library/react'
import { expect, test } from 'vitest'
import { provider } from '@/views/providers/fixtures'
import type { ProviderView, ToolView } from '@/views/providers/types'
import type { ToolReads } from '@/views/tools/catalog'
import { useArrivedCatalog } from './use-arrived-catalog'

const github = provider('00000000-0000-4000-8000-000000000001', 'GitHub', 'github', [
  'issues.list',
  'repos.get',
])
const header: ProviderView = { ...github, tools: [], readyCount: 0, totalCount: 0 }

/** A read that settles only when the test says so. */
function held() {
  let resolve!: (tools: ToolView[]) => void
  let reject!: (error: Error) => void
  const read = new Promise<ToolView[]>((yes, no) => {
    resolve = yes
    reject = no
  })
  return { read, resolve, reject }
}

function render(reads: ToolReads) {
  return renderHook((props) => useArrivedCatalog([header], props.reads), {
    initialProps: { reads },
  })
}

const shown = (result: { current: ProviderView[] }) => {
  const [group] = result.current
  return { read: group!.toolsRead, tools: group!.tools.map((tool) => tool.relativePath) }
}

// Catches: a provider that shows no tools as if it had none while they load, or
// its counts left at the header's zero, or the ready count taken for the total,
// once they arrive.
test('shows a provider loading until its tools arrive, then with their counts', async () => {
  const first = held()
  const { result } = render({ [github.id]: first.read })
  expect(shown(result)).toEqual({ read: 'loading', tools: [] })
  const [listed, unavailable] = github.tools
  first.resolve([listed!, { ...unavailable!, available: false, reasons: ['Sign in first.'] }])
  await waitFor(() =>
    expect(shown(result)).toEqual({ read: undefined, tools: ['issues.list', 'repos.get'] }),
  )
  expect(result.current[0]).toMatchObject({ totalCount: 2, readyCount: 1 })
})

// Catches: a reload that blanks the tools on screen until its read arrives,
// tools on screen that do not say a newer read loads, or an older read that
// settles late replacing the newer one's tools.
test('a reload keeps the tools on screen, and an older read never replaces a newer one', async () => {
  const first = held()
  const older = held()
  const newer = held()
  const { result, rerender } = render({ [github.id]: first.read })
  first.resolve(github.tools)
  await waitFor(() => expect(shown(result).tools).toHaveLength(2))

  rerender({ reads: { [github.id]: older.read } })
  expect(shown(result)).toEqual({ read: undefined, tools: ['issues.list', 'repos.get'] })
  expect(result.current[0]!.rereading).toBe(true)
  rerender({ reads: { [github.id]: newer.read } })
  newer.resolve(github.tools.slice(0, 1))
  await waitFor(() => expect(shown(result).tools).toEqual(['issues.list']))
  expect(result.current[0]!.rereading).toBeUndefined()
  older.resolve(github.tools)
  // The hook hears of the read before this test does, and lands it on the next frame.
  await older.read
  await act(() => new Promise((resolve) => requestAnimationFrame(resolve)))
  expect(shown(result).tools).toEqual(['issues.list'])
})

// Catches: a failed read shown as a provider with no tools, or a failure that
// outlives the reload that retries it.
test('a failed read says so until a reload reads the tools again', async () => {
  const failing = held()
  const retry = held()
  const { result, rerender } = render({ [github.id]: failing.read })
  failing.reject(new Error('unavailable'))
  await waitFor(() => expect(shown(result)).toEqual({ read: 'failed', tools: [] }))
  rerender({ reads: { [github.id]: retry.read } })
  expect(shown(result)).toEqual({ read: 'loading', tools: [] })
  retry.resolve(github.tools)
  await waitFor(() => expect(shown(result).read).toBeUndefined())
})

/** @vitest-environment happy-dom */
import { act, fireEvent, render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { createMemoryRouter, RouterProvider, useLoaderData } from 'react-router'
import { beforeEach, expect, it, onTestFinished, vi } from 'vitest'
import { renderRoute } from '@/test-support/route'
import { Activity } from './activity'
import { TaskFilter } from './task-filter'
import { activityPage, run, taskRow, workspace } from './fixtures'
import type { ActivityPage } from './types'

// Intent: typing in the field above the task list filters the list, and never changes
// which task is open (issue #2760).

beforeEach(() => {
  vi.useFakeTimers({ shouldAdvanceTime: true })
  onTestFinished(() => {
    vi.useRealTimers()
  })
})
const settle = () => act(() => vi.advanceTimersByTimeAsync(250))

const listPath = `/${workspace}/activity`
const support = taskRow('support', 'Audit support history')
const chores = taskRow('chores', 'Weekly chores')
/** The list with the support Task open in the drawer. */
const opened = () => activityPage({ listPath, rows: [support, chores], expanded: [support.name] })
const filtered = (overrides: Partial<ActivityPage> = {}) =>
  activityPage({
    listPath,
    query: 'invoice',
    rows: [
      { ...taskRow('send', 'Send overdue invoices'), intentMatches: true },
      {
        ...chores,
        intentMatches: false,
        matchingRun: { intent: 'Export invoices', count: 3 },
      },
    ],
    ...overrides,
  })
const records = () => screen.getByRole('table', { name: 'Tasks and runs' })
const field = () => screen.getByRole('searchbox', { name: 'Filter tasks' })
const address = (router: ReturnType<typeof renderRoute>['router']) =>
  new URLSearchParams(router.state.location.search)
const headings = () =>
  within(records())
    .getAllByRole('columnheader')
    .map((cell) => cell.getAttribute('aria-label') ?? cell.textContent)

// Catches: text too short to filter that hides tasks or the hint, and a filter that
// moves the page off the task that is open.
it('keeps the open task as you type, and asks for three characters', async () => {
  const user = userEvent.setup()
  const { router } = renderRoute(() => <Activity page={opened()} />, {
    entry: `${listPath}?record=${support.name}`,
  })
  await user.type(field(), 'in')
  expect(field()).toHaveAccessibleDescription('Type at least 3 characters.')
  expect(within(records()).getByRole('link', { name: 'Weekly chores' })).toBeVisible()
  await user.type(field(), 'voice')
  await settle()
  expect(screen.queryByText('Type at least 3 characters.')).toBeNull()
  expect(address(router).get('q')).toBe('invoice')
  expect(address(router).get('record')).toBe(support.name)
  expect(address(router).getAll('expand')).toEqual([support.name])
})

// Catches: a filter that opens the drawer on a record it lists when none was open.
it('opens no task as you type with none open', async () => {
  const user = userEvent.setup()
  const page = activityPage({ listPath, rows: [support, chores] })
  const { router } = renderRoute(() => <Activity page={page} />, { entry: listPath })
  await user.type(field(), 'chores')
  await settle()
  expect(address(router).get('q')).toBe('chores')
  expect(address(router).getAll('expand')).toEqual([])
  expect(address(router).get('record')).toBeNull()
})

// Intent: a filtered list keeps each task's duration and context without marking matches.
it('lists matching tasks with their duration and context columns', () => {
  renderRoute(() => <Activity page={filtered()} />, { entry: `${listPath}?q=invoice` })
  expect(headings()).toEqual(['UTC', 'RECORD', 'DUR', 'Context impact'])
  const names = within(records())
    .getAllByRole('link')
    .map((link) => link.textContent)
  expect(names).toEqual(['Send overdue invoices', 'Weekly chores'])
  expect(records().querySelector('strong, mark')).toBeNull()
})

// Catches: a filter that matches nothing and reads as a workspace without activity, or
// that keeps the open task in the list it does not match.
it('says that no task matches, and lists none, the open one included', () => {
  renderRoute(
    () => <Activity page={filtered({ rows: [], selected: support.name, selectedRow: support })} />,
    { entry: `${listPath}?q=invoice&record=${support.name}` },
  )
  expect(screen.getByText('No matching tasks')).toBeVisible()
  expect(screen.getByText('Try a different filter.')).toBeVisible()
  expect(screen.queryByText('No activity yet')).toBeNull()
  expect(within(records()).queryByRole('link')).toBeNull()
})

// Catches: a Coral one release older, which ignores the filter, leaving every record
// listed (ADR 0046). It says on no task what matched.
it('matches Unicode case variants in loaded task intents when an older Coral returns no match metadata', () => {
  renderRoute(
    () => (
      <Activity
        page={activityPage({
          listPath,
          query: 'key',
          rows: [taskRow('audit', 'Audit the KEY inventory')],
        })}
      />
    ),
    { entry: `${listPath}?q=key` },
  )
  expect(within(records()).getByRole('link', { name: 'Audit the KEY inventory' })).toBeVisible()
})

it('filters the loaded tasks by their own intent when Coral says nothing matched', () => {
  renderRoute(
    () => (
      <Activity
        page={activityPage({
          listPath,
          query: 'SUPPORT',
          rows: [support, chores, { ...run, requiresAction: false, actionPage: undefined }],
        })}
      />
    ),
    { entry: `${listPath}?q=SUPPORT` },
  )
  expect(
    within(records())
      .getAllByRole('link')
      .map((link) => link.textContent),
  ).toEqual(['Audit support history'])
})

/** Types `text` as a person does: each key after the page shows the one before. */
async function type(text: string) {
  const user = userEvent.setup()
  for (const key of text) {
    await user.type(field(), key)
    await act(async () => {})
  }
  await settle()
}

/**
 * The field alone, on a route whose loader answers when the test lets it, so a key can
 * arrive before or after the read for the keys before it ends.
 */
function filterRoute() {
  const waiting: (() => void)[] = []
  let held = false
  const router = createMemoryRouter(
    [
      {
        path: '/',
        loader: () =>
          held ? new Promise<null>((resolve) => waiting.push(() => resolve(null))) : null,
        Component: function Page() {
          useLoaderData()
          return (
            <TaskFilter
              id="filter"
              apply={(typed, replace) =>
                void router.navigate(typed ? `/?q=${typed}` : '/?', { replace })
              }
            />
          )
        },
      },
    ],
    { initialEntries: ['/?record=a'], hydrationData: { loaderData: { 0: null } } },
  )
  onTestFinished(() => router.dispose())
  render(<RouterProvider router={router} />)
  /** Ends the reads that wait, and answers the next ones at once. */
  const answer = () => {
    held = false
    return act(async () => waiting.splice(0).forEach((resolve) => resolve()))
  }
  const back = async () => {
    await act(() => router.navigate(-1))
    return router.state.location.search
  }
  return {
    router,
    answer,
    back,
    hold: () => {
      held = true
    },
  }
}

// Intent: the filter applies only a changed filter after a 250 ms pause.
it('waits for a changed effective filter before applying it', () => {
  const apply = vi.fn()
  renderRoute(<TaskFilter id="filter" apply={apply} />, { entry: '/' })
  fireEvent.change(field(), { target: { value: 'in' } })
  act(() => vi.advanceTimersByTime(250))
  expect(apply).not.toHaveBeenCalled()
  fireEvent.change(field(), { target: { value: 'invoice' } })
  act(() => vi.advanceTimersByTime(249))
  expect(apply).not.toHaveBeenCalled()
  act(() => vi.advanceTimersByTime(1))
  expect(apply).toHaveBeenCalledTimes(1)
  expect(apply).toHaveBeenLastCalledWith('invoice', false)
  fireEvent.change(field(), { target: { value: ' invoice ' } })
  act(() => vi.advanceTimersByTime(250))
  expect(apply).toHaveBeenCalledTimes(1)
})

it('does not navigate on opening a whitespace-only filter address', async () => {
  const apply = vi.fn()
  renderRoute(<TaskFilter id="filter" apply={apply} />, { entry: '/?q=%20%20' })
  await settle()
  expect(apply).not.toHaveBeenCalled()
})

it('clears short text from the address when the field is cleared', async () => {
  const route = filterRoute()
  const user = userEvent.setup()
  await type('invoice')
  await user.clear(field())
  await type('in')
  expect(route.router.state.location.search).toBe('?q=in')
  await user.clear(field())
  await settle()
  expect(route.router.state.location.search).toBe('')
  expect(field()).toHaveValue('')
})

it('cancels a pending filter when Back restores the address', async () => {
  const route = filterRoute()
  await type('invoice')
  fireEvent.change(field(), { target: { value: 'different' } })
  await act(() => vi.advanceTimersByTimeAsync(100))
  expect(await route.back()).toBe('?record=a')
  await act(() => vi.advanceTimersByTimeAsync(250))
  expect(route.router.state.location.search).toBe('?record=a')
  expect(field()).toHaveValue('')
})

// Catches: a history entry for each key, or text typed before the first read ends
// replacing the entry from before the filter.
it.each([
  ['once the read for the first has ended', false],
  ['while the read for the first is under way', true],
])('adds one history entry for a filter whose keys arrive %s', async (_, slow) => {
  const route = filterRoute()
  if (slow) route.hold()
  await type('abcd')
  await route.answer()
  expect(route.router.state.location.search).toBe('?q=abcd')
  expect(await route.back()).toBe('?record=a')
  expect(field()).toHaveValue('')
})

// Catches: text typed after Back or after clearing overwriting an entry you can return to.
it('keeps each filter you return to or clear while the field keeps focus', async () => {
  const route = filterRoute()
  const user = userEvent.setup()
  await type('foo')
  expect(await route.back()).toBe('?record=a')
  await type('bar')
  await user.clear(field())
  await settle()
  await type('baz')
  expect(route.router.state.location.search).toBe('?q=baz')
  expect(await route.back()).toBe('')
  expect(await route.back()).toBe('?q=bar')
  expect(field()).toHaveValue('bar')
  expect(await route.back()).toBe('?record=a')
})

it('keeps the previous filter when a new search starts before clearing finishes', async () => {
  const route = filterRoute()
  const user = userEvent.setup()
  await type('invoices')
  route.hold()
  await user.clear(field())
  await settle()
  await type('bat')
  await route.answer()
  expect(route.router.state.location.search).toBe('?q=bat')
  expect(await route.back()).toBe('?q=invoices')
})

// Catches: a page that shows an earlier key's read after the next key, which puts that
// earlier text back in the field and loses the keys since, or adds a second entry.
it('keeps what you type when the page for an earlier key shows late', async () => {
  const route = filterRoute()
  // One act holds the page back, as a long render does, while the next key arrives.
  await act(async () => {
    fireEvent.change(field(), { target: { value: 'abc' } })
    await vi.advanceTimersByTimeAsync(250)
    await vi.waitFor(() => expect(route.router.state.location.search).toBe('?q=abc'))
    route.hold()
    fireEvent.change(field(), { target: { value: 'abcd' } })
    await vi.advanceTimersByTimeAsync(250)
  })
  expect(field()).toHaveValue('abcd')
  await route.answer()
  expect(route.router.state.location.search).toBe('?q=abcd')
  expect(await route.back()).toBe('?record=a')
})

// Catches: a pick made while Coral reads the filter dropping it, so the field says one
// filter and the list shows another.
it('applies the filter again after a pick overtakes its read', async () => {
  const route = filterRoute()
  route.hold()
  await type('abc')
  await act(async () => void route.router.navigate('/?record=b'))
  await route.answer()
  expect(route.router.state.location.search).toBe('?q=abc')
  expect(field()).toHaveValue('abc')
  expect(await route.back()).toBe('?record=a')
})

// Catches: leaving the field adding a history entry for text of the same search.
it('keeps one history entry when you leave the field and type more', async () => {
  const route = filterRoute()
  const user = userEvent.setup()
  await type('abc')
  await user.tab()
  await type('d')
  expect(route.router.state.location.search).toBe('?q=abcd')
  expect(await route.back()).toBe('?record=a')
})

// Catches: text typed after a pick replacing the entry of that pick.
it('keeps the entry of a pick when you type more after it', async () => {
  const route = filterRoute()
  await type('abc')
  await act(() => route.router.navigate('/?q=abc&record=b'))
  await type('d')
  expect(route.router.state.location.search).toBe('?q=abcd')
  expect(await route.back()).toBe('?q=abc&record=b')
})

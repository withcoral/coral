/** @vitest-environment happy-dom */
import { act, renderHook } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  comparePeopleByEmail,
  comparePeopleByName,
  nextSortDirection,
  nextSortParams,
  sortWorkspaces,
  useDebouncedQuery,
  useTableSort,
} from './list-controls'
import type { PersonView } from './types'

afterEach(() => {
  vi.useRealTimers()
})

const person = (id: string, name: string, email: string): PersonView => ({
  user: `users/${id}`,
  name,
  email,
  local: false,
})

describe('list-controls', () => {
  it('computes next sort direction and clean URL params', () => {
    expect(nextSortDirection('name', 'ascending', 'name')).toBe('descending')
    expect(nextSortDirection('name', 'descending', 'name')).toBe('ascending')
    expect(nextSortDirection('name', 'descending', 'email')).toBe('ascending')

    expect(nextSortParams('name', 'ascending', 'name', 'name')).toEqual({
      sort: null,
      dir: 'desc',
    })
    expect(nextSortParams('name', 'descending', 'name', 'name')).toEqual({
      sort: null,
      dir: null,
    })
    expect(nextSortParams('name', 'ascending', 'email', 'name')).toEqual({
      sort: 'email',
      dir: null,
    })
    expect(nextSortParams('email', 'ascending', 'email', 'name')).toEqual({
      sort: 'email',
      dir: 'desc',
    })
  })

  it('orders named people ahead of unnamed people in both directions, and non-empty emails first', () => {
    const people = [
      person('1', '', 'brad@withcoral.com'),
      person('2', 'Saúl Hernandez', 'saul@withcoral.com'),
      person('3', '', 'anna@withcoral.com'),
      person('4', 'Alberto Morabito', ''),
    ]
    expect(
      people.toSorted((a, b) => comparePeopleByName(a, b, 'ascending')).map((p) => p.user),
    ).toEqual(['users/4', 'users/2', 'users/3', 'users/1'])
    expect(
      people.toSorted((a, b) => comparePeopleByName(a, b, 'descending')).map((p) => p.user),
    ).toEqual(['users/2', 'users/4', 'users/1', 'users/3'])
    expect(
      people.toSorted((a, b) => comparePeopleByEmail(a, b, 'ascending')).map((p) => p.user),
    ).toEqual(['users/3', 'users/1', 'users/2', 'users/4'])
    expect(
      people.toSorted((a, b) => comparePeopleByEmail(a, b, 'descending')).map((p) => p.user),
    ).toEqual(['users/2', 'users/1', 'users/3', 'users/4'])
  })

  it('debounces query commits and syncs external committed changes', () => {
    vi.useFakeTimers()
    const commit = vi.fn()
    const { result, rerender } = renderHook(
      ({ committed }) => useDebouncedQuery(committed, commit, 200),
      { initialProps: { committed: 'initial' } },
    )
    expect(result.current[0]).toBe('initial')

    act(() => {
      result.current[1]('al')
      result.current[1]('alice')
    })
    expect(result.current[0]).toBe('alice')
    expect(commit).not.toHaveBeenCalled()

    act(() => {
      vi.advanceTimersByTime(200)
    })
    expect(commit).toHaveBeenCalledTimes(1)
    expect(commit).toHaveBeenCalledWith('alice')

    rerender({ committed: 'from-url' })
    expect(result.current[0]).toBe('from-url')

    // Typing starts a debounce, but an external committed change cancels it so
    // the stale draft never fires afterwards.
    act(() => {
      result.current[1]('stale-draft')
    })
    expect(result.current[0]).toBe('stale-draft')
    rerender({ committed: 'navigated' })
    expect(result.current[0]).toBe('navigated')
    act(() => {
      vi.advanceTimersByTime(300)
    })
    expect(commit).toHaveBeenCalledTimes(1)
  })

  it('toggles local sort state when server state is absent and delegates to onUpdate when present', () => {
    const onUpdate = vi.fn()
    const local = renderHook(() =>
      useTableSort<'name' | 'email'>({ defaultColumn: 'name', onUpdate }),
    )
    expect(local.result.current.control.of('name')).toBe('ascending')
    act(() => local.result.current.control.by('name'))
    expect(local.result.current.control.of('name')).toBe('descending')
    act(() => local.result.current.control.by('email'))
    expect(local.result.current.control.of('email')).toBe('ascending')
    expect(onUpdate).not.toHaveBeenCalled()

    const server = renderHook(() =>
      useTableSort<'name' | 'email'>({
        defaultColumn: 'name',
        server: { column: 'name', direction: 'ascending' },
        onUpdate,
      }),
    )
    act(() => server.result.current.control.by('email'))
    expect(onUpdate).toHaveBeenCalledWith({ sort: 'email', dir: null })
  })
})

const ws = (id: string, displayName: string, state: 'active' | 'archived') => ({
  name: `workspaces/${id}`,
  displayName,
  state,
})
const rows = [
  ws('c', 'beta', 'archived'),
  ws('a', 'Alpha', 'active'),
  ws('d', 'Beta', 'active'),
  ws('b', 'alpha', 'archived'),
]

// Catches: a sort that ignores its direction, keeps state ties out of name
// order, or leaves two workspaces with one name in no fixed order.
it.each([
  ['name', 'ascending', ['a', 'b', 'c', 'd']],
  // Names that differ only in case tie, and keep their resource-name order.
  ['name', 'descending', ['c', 'd', 'a', 'b']],
  ['state', 'ascending', ['a', 'd', 'b', 'c']],
  ['state', 'descending', ['b', 'c', 'a', 'd']],
] as const)('sorts workspaces by %s, %s', (column, direction, expected) => {
  expect(sortWorkspaces(rows, column, direction).map((w) => w.name.slice(-1))).toEqual(expected)
})

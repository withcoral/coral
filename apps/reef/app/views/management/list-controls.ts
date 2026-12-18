import { useEffect, useRef, useState } from 'react'
import { useSearchParams } from 'react-router'
import { Table } from '@/wax/components'
import type { MemberState, PersonView } from './types'

export type SortDirection = Table.SortDirection
export type MemberSortColumn = 'name' | 'email' | 'role' | 'state'
export type MemberRoleFilter = 'all' | 'Owner' | 'Member'
export type WorkspaceSortColumn = 'name' | 'state'
export type WorkspaceStateFilter = 'all' | 'active' | 'archived'
export type AgentSortColumn = 'name' | 'status' | 'creator'
export type AgentStatusOption = 'all' | 'ready' | 'blocked'

export interface MemberListQuery {
  column: MemberSortColumn
  direction: SortDirection
  role: MemberRoleFilter
  state?: 'all' | MemberState
  query: string
  /** True when the server applied `order_by` and filters; false during a rolling upgrade against an older Coral Instance. */
  serverApplied: boolean
}

export interface WorkspaceListQuery {
  column: WorkspaceSortColumn
  direction: SortDirection
  state: WorkspaceStateFilter
  query: string
  serverApplied: boolean
}

export interface AgentListQuery {
  column: AgentSortColumn
  direction: SortDirection
  status: AgentStatusOption
  query: string
  serverApplied: boolean
}

export const MEMBER_STATE_PARAM: Record<MemberState, string> = {
  Enabled: 'enabled',
  Invited: 'invited',
  'Not joined': 'not_joined',
  Disabled: 'disabled',
}

export const MEMBER_ROLE_PARAM: Record<Exclude<MemberRoleFilter, 'all'>, string> = {
  Owner: 'owner',
  Member: 'member',
}

/**
 * Compares two people by Name the same way the backend does: named people first
 * (ascending or descending), then unnamed people by email in that same direction,
 * with stable user-id tiebreak.
 */
export function comparePeopleByName(
  a: PersonView,
  b: PersonView,
  direction: SortDirection = 'ascending',
): number {
  const aUnnamed = a.name ? 0 : 1
  const bUnnamed = b.name ? 0 : 1
  if (aUnnamed !== bUnnamed) return aUnnamed - bUnnamed
  const way = direction === 'ascending' ? 1 : -1
  const aLabel = (a.name || a.email).toLowerCase()
  const bLabel = (b.name || b.email).toLowerCase()
  return way * Table.compareText(aLabel, bLabel) || a.user.localeCompare(b.user)
}

/**
 * Compares two people by Email the same way the backend does: non-empty emails
 * first, then empty emails, with stable user-id tiebreak.
 */
export function comparePeopleByEmail(
  a: PersonView,
  b: PersonView,
  direction: SortDirection = 'ascending',
): number {
  const aEmpty = a.email ? 0 : 1
  const bEmpty = b.email ? 0 : 1
  if (aEmpty !== bEmpty) return aEmpty - bEmpty
  const way = direction === 'ascending' ? 1 : -1
  return way * Table.compareText(a.email, b.email) || a.user.localeCompare(b.user)
}

export const MEMBER_ROLE_RANK: Record<'Owner' | 'Member' | 'Unknown', number> = {
  Owner: 0,
  Member: 1,
  Unknown: 2,
}

export const MEMBER_STATE_RANK: Record<MemberState, number> = {
  Enabled: 0,
  Invited: 1,
  'Not joined': 2,
  Disabled: 3,
}

export const WORKSPACE_STATE_RANK: Record<'active' | 'archived', number> = {
  active: 0,
  archived: 1,
}

/** Workspaces by name or by state, then by name. The resource name breaks a tie. */
export function sortWorkspaces<
  W extends { name: string; displayName: string; state: 'active' | 'archived' },
>(rows: readonly W[], column: WorkspaceSortColumn, direction: SortDirection): W[] {
  const way = direction === 'ascending' ? 1 : -1
  return rows.toSorted((a, b) => {
    if (column === 'state') {
      return (
        way * (WORKSPACE_STATE_RANK[a.state] - WORKSPACE_STATE_RANK[b.state]) ||
        Table.compareText(a.displayName, b.displayName) ||
        a.name.localeCompare(b.name)
      )
    }
    return way * Table.compareText(a.displayName, b.displayName) || a.name.localeCompare(b.name)
  })
}

/** Updates URL search params for a server-sorted/filtered list, resetting pagination cursors on any change. */
export function useListSearchParams(pageParams: readonly string[]) {
  const [searchParams, setSearchParams] = useSearchParams()
  const update = (patch: Record<string, string | null>) => {
    const next = new URLSearchParams(searchParams)
    for (const key of pageParams) next.delete(key)
    for (const [key, value] of Object.entries(patch)) {
      if (value === null || value === '') next.delete(key)
      else next.set(key, value)
    }
    setSearchParams(next, { replace: true, preventScrollReset: true })
  }
  const pageHref = (param: string, nextToken: string, basePath = '') => {
    const next = new URLSearchParams(searchParams)
    next.set(param, nextToken)
    const qs = next.toString()
    return qs ? `${basePath}?${qs}` : basePath
  }
  return { update, pageHref }
}

/**
 * Controlled text input synced with a server-backed query value, debouncing
 * URL updates while keeping typing responsive.
 */
export function useDebouncedQuery(
  committed: string,
  onCommit: ((next: string) => void) | null,
  delayMs = 200,
) {
  const [value, setValue] = useState(committed)
  const [prevCommitted, setPrevCommitted] = useState(committed)
  if (prevCommitted !== committed) {
    setPrevCommitted(committed)
    setValue(committed)
  }
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null)
  const commitRef = useRef(onCommit)
  useEffect(() => {
    commitRef.current = onCommit
  }, [onCommit])
  const committedRef = useRef(committed)
  useEffect(() => {
    if (committedRef.current !== committed) {
      committedRef.current = committed
      if (timer.current !== null) {
        clearTimeout(timer.current)
        timer.current = null
      }
    }
  }, [committed])
  useEffect(
    () => () => {
      if (timer.current !== null) clearTimeout(timer.current)
    },
    [],
  )
  const onChange = (next: string) => {
    setValue(next)
    if (!commitRef.current) return
    if (timer.current !== null) clearTimeout(timer.current)
    timer.current = setTimeout(() => {
      timer.current = null
      commitRef.current?.(next)
    }, delayMs)
  }
  return [value, onChange] as const
}

export function nextSortDirection<C extends string>(
  currentColumn: C,
  currentDirection: SortDirection,
  clickedColumn: C,
): SortDirection {
  return currentColumn !== clickedColumn
    ? 'ascending'
    : currentDirection === 'ascending'
      ? 'descending'
      : 'ascending'
}

export function nextSortParams<C extends string>(
  currentColumn: C,
  currentDirection: SortDirection,
  clickedColumn: C,
  defaultColumn: C,
): { sort: string | null; dir: string | null } {
  const nextDirection = nextSortDirection(currentColumn, currentDirection, clickedColumn)
  return {
    sort: clickedColumn === defaultColumn ? null : clickedColumn,
    dir: nextDirection === 'ascending' ? null : 'desc',
  }
}

/** Dual server/local table sort state sharing one toggle rule across management tables. */
export function useTableSort<C extends string>({
  defaultColumn,
  server,
  onUpdate,
}: {
  defaultColumn: C
  server?: { column: C; direction: SortDirection }
  onUpdate: (patch: Record<string, string | null>) => void
}): {
  column: C
  direction: SortDirection
  control: Table.SortControl<C>
} {
  const [local, setLocal] = useState<{ column: C; direction: SortDirection }>({
    column: defaultColumn,
    direction: 'ascending',
  })
  const column = server ? server.column : local.column
  const direction = server ? server.direction : local.direction
  const control: Table.SortControl<C> = {
    of: (target) => (column === target ? direction : 'none'),
    by: (target) => {
      if (server) {
        onUpdate(nextSortParams(column, direction, target, defaultColumn))
      } else {
        setLocal({ column: target, direction: nextSortDirection(column, direction, target) })
      }
    },
  }
  return { column, direction, control }
}

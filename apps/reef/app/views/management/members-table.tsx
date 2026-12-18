import { useDeferredValue, useState, type ReactNode } from 'react'
import { CatalogToolbar } from '@/components/catalog'
import { Table } from '@/wax/components'
import { Icon, type IconName } from '@/wax/components/icon'
import { Picker, type PickerOption } from '@/wax/components/picker'
import { Pill, type PillColor } from '@/wax/components/pill'
import { filterQuery } from '@/wax/utils/filter-query'
import {
  comparePeopleByEmail,
  comparePeopleByName,
  MEMBER_ROLE_PARAM,
  MEMBER_ROLE_RANK,
  MEMBER_STATE_PARAM,
  MEMBER_STATE_RANK,
  useDebouncedQuery,
  useListSearchParams,
  useTableSort,
  type MemberListQuery,
  type MemberRoleFilter,
  type MemberSortColumn,
  type SortDirection,
} from './list-controls'
import { Person, personLabel } from './person'
import type { MemberState, PersonView } from './types'

export interface MemberRow {
  key: string
  profile: PersonView
  role: 'Owner' | 'Member' | 'Unknown'
  state: MemberState
  /** Explains why a disabled person cannot access the organization, when external. */
  stateTitle?: string
  actions?: ReactNode
}

const MEMBER_STATES: Record<MemberState, { color: PillColor; icon: IconName }> = {
  Enabled: { color: 'green', icon: 'CircleCheck' },
  Invited: { color: 'amber', icon: 'Clock' },
  'Not joined': { color: 'amber', icon: 'CircleDashed' },
  Disabled: { color: 'gray', icon: 'Ban' },
}

const ROLE_FILTERS: readonly PickerOption<MemberRoleFilter>[] = [
  { value: 'all', label: 'All roles', icon: 'ListFilter' },
  { value: 'Owner', label: 'Owner', icon: 'Crown' },
  { value: 'Member', label: 'Member', icon: 'User' },
]

const FILTER_ID = 'members-filter'

function sortMemberRows(
  rows: readonly MemberRow[],
  column: MemberSortColumn,
  direction: SortDirection,
): MemberRow[] {
  const way = direction === 'ascending' ? 1 : -1
  return rows.toSorted((a, b) => {
    switch (column) {
      case 'name':
        return comparePeopleByName(a.profile, b.profile, direction)
      case 'email':
        return comparePeopleByEmail(a.profile, b.profile, direction)
      case 'role':
        return (
          way * (MEMBER_ROLE_RANK[a.role] - MEMBER_ROLE_RANK[b.role]) ||
          comparePeopleByName(a.profile, b.profile, 'ascending')
        )
      case 'state':
        return (
          way * (MEMBER_STATE_RANK[a.state] - MEMBER_STATE_RANK[b.state]) ||
          comparePeopleByName(a.profile, b.profile, 'ascending')
        )
    }
  })
}

export function MembersTable({
  ariaLabel,
  currentUser,
  rows,
  states,
  enabledLabel = 'Enabled',
  title,
  titleInfo,
  action,
  list,
  pageParams = ['page'],
}: {
  ariaLabel: string
  currentUser: string
  rows: MemberRow[]
  /** When set, adds a State filter menu with these choices. */
  states?: readonly [MemberState, ...MemberState[]]
  enabledLabel?: 'Active' | 'Enabled'
  /** The page's h1, in the toolbar. Absent when the page has a header of its own. */
  title?: string
  /** An info tip beside the title. */
  titleInfo?: ReactNode
  /** The page's main action, at the end of the toolbar. */
  action?: ReactNode
  /** Server-backed sort/filter state from the route loader; omitted in standalone views. */
  list?: MemberListQuery
  /** Pagination query parameter names to clear when sort or filter changes. */
  pageParams?: readonly string[]
}) {
  const [localInput, setLocalInput] = useState('')
  const [localRole, setLocalRole] = useState<MemberRoleFilter>('all')
  const [localState, setLocalState] = useState<'all' | MemberState>('all')

  const { update } = useListSearchParams(pageParams)
  const [serverInput, onServerInputChange] = useDebouncedQuery(
    list?.query ?? '',
    list ? (next) => update({ q: next.trim() || null }) : null,
  )

  const input = list ? serverInput : localInput
  const setInput = list ? onServerInputChange : setLocalInput
  const role = list ? list.role : localRole
  const setRole = (next: MemberRoleFilter) => {
    if (list) update({ role: next === 'all' ? null : MEMBER_ROLE_PARAM[next] })
    else setLocalRole(next)
  }
  const state = list ? (list.state ?? 'all') : localState
  const setState = (next: 'all' | MemberState) => {
    if (list) update({ state: next === 'all' ? null : MEMBER_STATE_PARAM[next] })
    else setLocalState(next)
  }

  const {
    column: sortColumn,
    direction: sortDirection,
    control: sort,
  } = useTableSort<MemberSortColumn>({
    defaultColumn: 'name',
    server: list,
    onUpdate: update,
  })

  const stateLabel = (value: MemberState) => (value === 'Enabled' ? enabledLabel : value)
  const stateFilters: readonly PickerOption<'all' | MemberState>[] | null = states
    ? [
        { value: 'all', label: 'All states', icon: 'ListFilter' },
        ...states.map((value) => ({
          value,
          label: stateLabel(value),
          icon: MEMBER_STATES[value].icon,
        })),
      ]
    : null
  const activeState = states?.includes(state as MemberState) ? state : 'all'
  const query = filterQuery(useDeferredValue(input))
  const serverApplied = list?.serverApplied === true
  const hasActiveFilter = role !== 'all' || activeState !== 'all' || Boolean(query.text)
  const shown = serverApplied
    ? rows
    : sortMemberRows(
        rows.filter(
          (row) =>
            (role === 'all' || row.role === role) &&
            (activeState === 'all' || row.state === activeState) &&
            query.matches(personLabel(row.profile), row.profile.email),
        ),
        sortColumn,
        sortDirection,
      )
  return (
    <>
      {/* The toolbar holds the page's title, so it stays when no rows do. */}
      <CatalogToolbar
        title={title}
        titleInfo={titleInfo}
        action={action}
        filter={{
          id: FILTER_ID,
          label: 'Filter members',
          shortcut: '$mod+f',
          value: input,
          onChange: setInput,
        }}
      >
        <Picker
          ariaLabel="Filter members by role"
          announceValue
          options={ROLE_FILTERS}
          value={role}
          onChange={setRole}
        />
        {stateFilters && (
          <Picker
            ariaLabel="Filter members by state"
            announceValue
            options={stateFilters}
            value={activeState}
            onChange={setState}
          />
        )}
      </CatalogToolbar>
      <Table.Container
        ariaLabel={ariaLabel}
        variant="card"
        layout="fixed"
        staticRows
        columns={[
          { width: { fill: 2 } },
          { width: { fill: 2 } },
          { width: 'fill' },
          { width: 'fill' },
          { ariaLabel: 'Actions', width: 48 },
        ]}
      >
        <Table.Head>
          <Table.Row>
            <Table.SortHeading sort={sort} column="name">
              Name
            </Table.SortHeading>
            <Table.SortHeading sort={sort} column="email">
              Email
            </Table.SortHeading>
            <Table.SortHeading sort={sort} column="role">
              Role
            </Table.SortHeading>
            <Table.SortHeading sort={sort} column="state">
              State
            </Table.SortHeading>
            <Table.Heading ariaLabel="Actions" />
          </Table.Row>
        </Table.Head>
        {shown.length === 0 && !hasActiveFilter && (
          <Table.Status>No members on this page.</Table.Status>
        )}
        {shown.length === 0 && hasActiveFilter && (
          <Table.Status>
            {query.text ? `No members match “${query.text}”.` : 'No members match.'}
          </Table.Status>
        )}
        <Table.Body>
          {shown.map((row) => (
            <Table.Row key={row.key}>
              <Table.Cell>
                <Person person={row.profile} currentUser={currentUser} compact emailColumn />
              </Table.Cell>
              <Table.Cell title={row.profile.email}>{row.profile.email}</Table.Cell>
              <Table.Cell>
                <Pill color={row.role === 'Owner' ? 'blue' : 'gray'}>
                  <Icon
                    color="inherit"
                    name={
                      row.role === 'Owner'
                        ? 'Crown'
                        : row.role === 'Member'
                          ? 'User'
                          : 'CircleQuestionMark'
                    }
                    size="14"
                  />
                  {row.role}
                </Pill>
              </Table.Cell>
              <Table.Cell>
                <Pill color={MEMBER_STATES[row.state].color} title={row.stateTitle}>
                  <Icon color="inherit" name={MEMBER_STATES[row.state].icon} size="14" />
                  {stateLabel(row.state)}
                </Pill>
              </Table.Cell>
              <Table.Cell actions>{row.actions}</Table.Cell>
            </Table.Row>
          ))}
        </Table.Body>
      </Table.Container>
    </>
  )
}

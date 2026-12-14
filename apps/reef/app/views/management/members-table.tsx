import { useDeferredValue, useState, type ReactNode } from 'react'
import { CatalogToolbar } from '@/components/catalog'
import { Table } from '@/wax/components'
import { Icon, type IconName } from '@/wax/components/icon'
import { Picker, type PickerOption } from '@/wax/components/picker'
import { Pill, type PillColor } from '@/wax/components/pill'
import { Person, personLabel } from './person'
import type { MemberState, PersonView } from './types'
import { filterQuery } from '@/wax/utils/filter-query'

interface MemberRow {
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

type RoleFilter = 'all' | 'Owner' | 'Member'

const ROLE_FILTERS: readonly PickerOption<RoleFilter>[] = [
  { value: 'all', label: 'All roles', icon: 'ListFilter' },
  { value: 'Owner', label: 'Owner', icon: 'Crown' },
  { value: 'Member', label: 'Member', icon: 'User' },
]

const FILTER_ID = 'members-filter'

export function MembersTable({
  ariaLabel,
  currentUser,
  rows,
  states,
  titleInfo,
  action,
}: {
  ariaLabel: string
  currentUser: string
  rows: MemberRow[]
  /** When set, adds a State filter menu with these choices. */
  states?: readonly [MemberState, ...MemberState[]]
  /** An info tip beside the title. */
  titleInfo?: ReactNode
  /** The page's main action, at the end of the toolbar. */
  action?: ReactNode
}) {
  const [input, setInput] = useState('')
  const [role, setRole] = useState<RoleFilter>('all')
  const [state, setState] = useState<'all' | MemberState>('all')
  const stateFilters: readonly PickerOption<'all' | MemberState>[] | null = states
    ? [
        { value: 'all', label: 'All states', icon: 'ListFilter' },
        ...states.map((value) => ({
          value,
          label: value,
          icon: MEMBER_STATES[value].icon,
        })),
      ]
    : null
  const activeState = states?.includes(state as MemberState) ? state : 'all'
  const query = filterQuery(useDeferredValue(input))
  const shown = rows.filter(
    (row) =>
      (role === 'all' || row.role === role) &&
      (activeState === 'all' || row.state === activeState) &&
      query.matches(personLabel(row.profile), row.profile.email),
  )
  return (
    <>
      {/* The toolbar holds the page's title, so it stays when no rows do. */}
      <CatalogToolbar
        title="Members"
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
          { label: 'Name', width: { fill: 2 } },
          { label: 'Email', width: { fill: 2 } },
          { label: 'Role', width: 'fill' },
          { label: 'State', width: 'fill' },
          { ariaLabel: 'Actions', width: 48 },
        ]}
      >
        <Table.Head />
        {rows.length === 0 && <Table.Status>No members on this page.</Table.Status>}
        {rows.length > 0 && shown.length === 0 && (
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
                  {row.state}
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

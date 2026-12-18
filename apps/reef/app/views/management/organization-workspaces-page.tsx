import { useDeferredValue, useRef, useState } from 'react'
import { CatalogToolbar } from '@/components/catalog'
import { SettingsPage } from '@/components/settings/settings-page'
import { Button, Menu, Table } from '@/wax/components'
import { Picker, type PickerOption } from '@/wax/components/picker'
import { Pill } from '@/wax/components/pill'
import { TruncatedList } from '@/components/truncated-list'
import { StatePill } from './access'
import { ActionDialog } from './forms'
import {
  useDebouncedQuery,
  useListSearchParams,
  useTableSort,
  WORKSPACE_STATE_RANK,
  type SortDirection,
  type WorkspaceListQuery,
  type WorkspaceSortColumn,
  type WorkspaceStateFilter,
} from './list-controls'
import { PeopleField } from './people-field'
import { personLabel, personName } from './person'
import { filterQuery } from '@/wax/utils/filter-query'
import type {
  FormContext,
  OrganizationPersonView,
  OrganizationWorkspaceView,
  OwnerView,
} from './types'

const STATE_FILTERS: readonly PickerOption<WorkspaceStateFilter>[] = [
  { value: 'all', label: 'All states', icon: 'ListFilter' },
  { value: 'active', label: 'Active', icon: 'CircleCheck' },
  { value: 'archived', label: 'Archived', icon: 'Archive' },
]

const FILTER_ID = 'workspaces-filter'

function sortWorkspaces(
  rows: readonly OrganizationWorkspaceView[],
  column: WorkspaceSortColumn,
  direction: SortDirection,
): OrganizationWorkspaceView[] {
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

/**
 * Every workspace in the organization, for an organization owner. It shows
 * who owns each workspace, and nothing inside one.
 */
export function OrganizationWorkspacesPage({
  workspaces,
  candidates,
  currentUser,
  nextPage,
  list,
  form,
}: {
  workspaces: OrganizationWorkspaceView[]
  /** Every enabled organization member: the people who can own a workspace. */
  candidates: OrganizationPersonView[]
  currentUser: string
  nextPage: string
  list?: WorkspaceListQuery
  form: FormContext
}) {
  const [localInput, setLocalInput] = useState('')
  const [localState, setLocalState] = useState<WorkspaceStateFilter>('all')

  const { update, pageHref } = useListSearchParams(['page'])
  const [serverInput, onServerInputChange] = useDebouncedQuery(
    list?.query ?? '',
    list ? (next) => update({ q: next.trim() || null }) : null,
  )

  const input = list ? serverInput : localInput
  const setInput = list ? onServerInputChange : setLocalInput
  const state = list ? list.state : localState
  const setState = (next: WorkspaceStateFilter) => {
    if (list) update({ state: next === 'all' ? null : next })
    else setLocalState(next)
  }
  const {
    column: sortColumn,
    direction: sortDirection,
    control: sort,
  } = useTableSort<WorkspaceSortColumn>({
    defaultColumn: 'name',
    server: list,
    onUpdate: update,
  })

  const query = filterQuery(useDeferredValue(input))
  const serverApplied = list?.serverApplied === true
  const hasActiveFilter = state !== 'all' || Boolean(query.text)
  // The filter matches the workspace name and its owners' names and emails.
  const shown = serverApplied
    ? workspaces
    : sortWorkspaces(
        workspaces.filter(
          (w) =>
            (state === 'all' || w.state === state) &&
            query.matches(
              w.displayName,
              ...w.owners.flatMap((o) => [personLabel(o.profile), o.profile.email]),
            ),
        ),
        sortColumn,
        sortDirection,
      )
  return (
    <SettingsPage
      title="Workspaces"
      description="Assign owners to the workspaces in your organization, or archive them."
      docsUrl="https://withcoral.com/docs/guides/concepts#workspaces"
    >
      <CatalogToolbar
        filter={{
          id: FILTER_ID,
          label: 'Filter workspaces',
          shortcut: '$mod+f',
          value: input,
          onChange: setInput,
        }}
      >
        <Picker
          ariaLabel="Filter workspaces by state"
          announceValue
          options={STATE_FILTERS}
          value={state}
          onChange={setState}
        />
      </CatalogToolbar>
      <Table.Container
        ariaLabel="Workspaces"
        variant="card"
        layout="fixed"
        // Organization owners manage a workspace from its actions, not a page.
        staticRows
        columns={[
          { width: { fill: 2 } },
          { width: 'fill' },
          { width: { fill: 2 } },
          { ariaLabel: 'Actions', width: 48 },
        ]}
      >
        <Table.Head>
          <Table.Row>
            <Table.SortHeading sort={sort} column="name">
              Name
            </Table.SortHeading>
            <Table.SortHeading sort={sort} column="state">
              State
            </Table.SortHeading>
            <Table.Heading>Owners</Table.Heading>
            <Table.Heading ariaLabel="Actions" />
          </Table.Row>
        </Table.Head>
        {shown.length === 0 && !hasActiveFilter && (
          <Table.Status>No workspaces on this page.</Table.Status>
        )}
        {shown.length === 0 && hasActiveFilter && (
          <Table.Status>
            {query.text ? `No workspaces match “${query.text}”.` : 'No workspaces match.'}
          </Table.Status>
        )}
        <Table.Body>
          {shown.map((w) => (
            <Table.Row key={w.name}>
              <Table.Cell title={w.displayName}>{w.displayName}</Table.Cell>
              <Table.Cell>
                <StatePill workspace={w} />
              </Table.Cell>
              <Table.Cell>
                {w.owners.length === 0 ? (
                  'No owner'
                ) : (
                  <OwnerPills owners={w.owners} currentUser={currentUser} />
                )}
              </Table.Cell>
              <Table.Cell actions>
                <WorkspaceActions
                  workspace={w}
                  candidates={candidates}
                  currentUser={currentUser}
                  form={form}
                />
              </Table.Cell>
            </Table.Row>
          ))}
        </Table.Body>
      </Table.Container>
      {nextPage && (
        <Button.InternalLink to={pageHref('page', nextPage)}>Next workspaces</Button.InternalLink>
      )}
    </SettingsPage>
  )
}

/** The owners on one line. Owners that do not fit move to a "+N" tooltip. */
function OwnerPills({ owners, currentUser }: { owners: OwnerView[]; currentUser: string }) {
  const pill = (o: OwnerView) => {
    const label = personName(o.profile, currentUser)
    return (
      <Pill key={o.user} title={o.profile.email || undefined}>
        {o.enabled ? label : `${label} · Disabled`}
      </Pill>
    )
  }
  return (
    <TruncatedList
      items={owners}
      getKey={(o) => o.user}
      renderItem={pill}
      renderOverflowContent={(hidden) => hidden.map(pill)}
      renderOverflowTrigger={(count) => (
        <Pill as="button" aria-label={`${count} more owners`}>
          +{count}
        </Pill>
      )}
    />
  )
}

function WorkspaceActions({
  workspace: w,
  candidates,
  currentUser,
  form,
}: {
  workspace: OrganizationWorkspaceView
  candidates: OrganizationPersonView[]
  currentUser: string
  form: FormContext
}) {
  const [action, setAction] = useState<'assign' | 'archive' | 'restore' | null>(null)
  const [owners, setOwners] = useState<string[]>([])
  const trigger = useRef<HTMLButtonElement>(null)
  const dialog = {
    assign: {
      title: 'Assign owners',
      intent: 'assignOwner',
      description: `Choose people to own ${w.displayName}. They join the workspace as owners.`,
      submit: owners.length > 1 ? `Assign ${owners.length} owners` : 'Assign owner',
    },
    archive: {
      title: 'Archive workspace',
      intent: 'archiveWorkspace',
      description: `Archiving ${w.displayName} blocks new runs, unsent tool calls and settings changes. Coral keeps the history. You can restore the workspace.`,
    },
    restore: {
      title: 'Restore workspace',
      intent: 'restoreWorkspace',
      description: `Restore ${w.displayName} to allow new runs and settings changes. Other access restrictions still apply.`,
    },
  }[action ?? 'assign']
  return (
    <>
      <Menu.Container>
        <Menu.Trigger
          render={
            <Button.IconButton
              ref={trigger}
              name="Ellipsis"
              ariaLabel={`Actions for ${w.displayName}`}
              variant="bare"
            />
          }
        >
          {null}
        </Menu.Trigger>
        <Menu.Content>
          {w.state === 'active' ? (
            <>
              <Menu.Item
                onClick={() => {
                  setOwners([])
                  setAction('assign')
                }}
              >
                Assign owners
              </Menu.Item>
              <Menu.Item onClick={() => setAction('archive')}>Archive workspace</Menu.Item>
            </>
          ) : (
            <Menu.Item onClick={() => setAction('restore')}>Restore workspace</Menu.Item>
          )}
        </Menu.Content>
      </Menu.Container>
      <ActionDialog
        open={action !== null}
        onOpenChange={(open) => {
          if (!open) setAction(null)
        }}
        finalFocus={trigger}
        size={action === 'assign' ? 'l' : undefined}
        title={dialog.title}
        description={dialog.description}
        submit={'submit' in dialog ? dialog.submit : undefined}
        intent={dialog.intent}
        name={w.name}
        etag={w.etag}
        form={form}
        destructive={action === 'archive'}
        disabled={action === 'assign' && owners.length === 0}
        // A partial assignment keeps only the refused people, so a retry assigns no one twice.
        onError={(result) => {
          if (result.refused?.length) setOwners(result.refused)
        }}
      >
        {action === 'assign' && (
          <PeopleField
            name="owner"
            // People who already own the workspace are not offered.
            people={candidates
              .filter((c) => !w.owners.some((o) => o.user === c.profile.user))
              .map((c) => ({ value: c.name, person: c.profile }))}
            currentUser={currentUser}
            placeholder="Search people"
            value={owners}
            onChange={setOwners}
          />
        )}
      </ActionDialog>
    </>
  )
}

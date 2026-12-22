import { useDeferredValue, useRef, useState } from 'react'
import { Button, Table } from '@/wax/components'
import { Picker, type PickerOption } from '@/wax/components/picker'
import { CatalogToolbar, toolbarActionLabel } from '@/components/catalog'
import { EmptyPage } from '@/components/empty-page'
import { Status } from '@/wax/components/status'
import { AgentKeyDialog } from './agent-key-dialog'
import { ActionDialog, ActionNotice, NameInput } from './forms'
import { ArchivedBanner, ManagementLayout, trail } from './layout'
import {
  comparePeopleByName,
  useDebouncedQuery,
  useListSearchParams,
  useTableSort,
  type AgentListQuery,
  type AgentSortColumn,
  type AgentStatusOption,
  type SortDirection,
} from './list-controls'
import { Person } from './person'
import type { ActionResult, AgentView, FormContext, WorkspaceView } from './types'
import * as styles from './management.css'
import { ALL_STATUSES_OPTION, NEXT_PAGE_LABEL, restoreWorkspaceTo } from '@/lib/copy'
import { filterQuery } from '@/wax/utils/filter-query'

const STATUS_FILTERS: readonly PickerOption<AgentStatusOption>[] = [
  ALL_STATUSES_OPTION,
  { value: 'ready', label: 'Ready', icon: 'CircleCheck' },
  // The same shape a blocked row's status shows.
  { value: 'blocked', label: 'Blocked', icon: 'TriangleAlert' },
]

const FILTER_ID = 'agents-filter'

function sortAgents(
  rows: readonly AgentView[],
  column: AgentSortColumn,
  direction: SortDirection,
): AgentView[] {
  const way = direction === 'ascending' ? 1 : -1
  return rows.toSorted((a, b) => {
    switch (column) {
      case 'name':
        return way * Table.compareText(a.displayName, b.displayName) || a.name.localeCompare(b.name)
      case 'status': {
        const aRank = a.accessBlockers.length > 0 ? 0 : 1
        const bRank = b.accessBlockers.length > 0 ? 0 : 1
        return (
          way * (aRank - bRank) ||
          Table.compareText(a.displayName, b.displayName) ||
          a.name.localeCompare(b.name)
        )
      }
      case 'creator':
        return (
          comparePeopleByName(a.creator, b.creator, direction) ||
          Table.compareText(a.displayName, b.displayName) ||
          a.name.localeCompare(b.name)
        )
    }
  })
}

export interface AgentsPageProps {
  workspace: WorkspaceView
  agents: AgentView[]
  nextPage: string
  list?: AgentListQuery
  form: FormContext
  pending?: boolean
  result?: ActionResult
}

export function AgentsPage({
  workspace: w,
  agents,
  nextPage,
  list,
  form,
  result,
}: AgentsPageProps) {
  const active = w.state === 'active'
  const [dialogResult, setDialogResult] = useState<ActionResult>()
  const [createOpen, setCreateOpen] = useState(false)
  const createTrigger = useRef<HTMLButtonElement>(null)
  const notice = dialogResult ?? result
  const agentsPath = `${w.path}/agents`
  const [localInput, setLocalInput] = useState('')
  const [localStatus, setLocalStatus] = useState<AgentStatusOption>('all')

  const { update, pageHref } = useListSearchParams(['page'])
  const [serverInput, onServerInputChange] = useDebouncedQuery(
    list?.query ?? '',
    list ? (next) => update({ q: next.trim() || null }) : null,
  )

  const input = list ? serverInput : localInput
  const setInput = list ? onServerInputChange : setLocalInput
  const status = list ? list.status : localStatus
  const setStatus = (next: AgentStatusOption) => {
    if (list) update({ status: next === 'all' ? null : next })
    else setLocalStatus(next)
  }
  const {
    column: sortColumn,
    direction: sortDirection,
    control: sort,
  } = useTableSort<AgentSortColumn>({
    defaultColumn: 'name',
    server: list,
    onUpdate: update,
  })

  const query = filterQuery(useDeferredValue(input))
  const serverApplied = list?.serverApplied === true
  const hasActiveFilter = status !== 'all' || Boolean(query.text)
  const shown = serverApplied
    ? agents
    : sortAgents(
        agents.filter(
          (a) =>
            query.matches(a.displayName) &&
            (status === 'all' || (status === 'blocked') === a.accessBlockers.length > 0),
        ),
        sortColumn,
        sortDirection,
      )
  const table = Table.useRowCursor({ filterId: FILTER_ID })
  // The key shows once, in a dialog whose only exit is copying it.
  const [savedKey, setSavedKey] = useState<string | null>(null)
  const key = notice?.credential && notice.credential !== savedKey ? notice.credential : null
  // One dialog stays mounted whichever button opened it: the list revalidates
  // while the fetcher settles, and an empty state that unmounts with its dialog
  // would lose the one-time credential.
  const createButton = (labelClassName?: string) => (
    <Button.Container ref={createTrigger} disabled={!active} onClick={() => setCreateOpen(true)}>
      <Button.Icon name="Plus" />
      <Button.Text className={labelClassName}>Create agent</Button.Text>
    </Button.Container>
  )
  return (
    <ManagementLayout breadcrumbs={trail([], 'Agents')} titled compact bounded>
      <ActionDialog
        open={createOpen}
        onOpenChange={setCreateOpen}
        finalFocus={createTrigger}
        title="Create agent"
        description="Use an agent for automations that run without you."
        form={form}
        intent="createAgent"
        disabled={!active}
        onSuccess={setDialogResult}
      >
        <NameInput label="Agent name" />
      </ActionDialog>
      <AgentKeyDialog
        credential={key}
        agentName={notice?.agentDisplayName}
        endpoint={w.connectEndpoint}
        onClose={() => setSavedKey(key)}
      />
      {!active && (
        <ArchivedBanner workspace={w}>{restoreWorkspaceTo('create or edit agents')}</ArchivedBanner>
      )}
      {notice?.error && <ActionNotice result={notice} />}
      {/* The empty state sits in the table, so the page keeps its shape at the first agent. */}
      <CatalogToolbar
        title="Agents"
        // With no agents, the empty state offers the button instead.
        action={agents.length > 0 || hasActiveFilter ? createButton(toolbarActionLabel) : undefined}
        filter={{
          id: FILTER_ID,
          label: 'Filter agents',
          shortcut: '$mod+f',
          value: input,
          onChange: setInput,
        }}
      >
        <Picker
          ariaLabel="Filter agents by status"
          announceValue
          options={STATUS_FILTERS}
          value={status}
          onChange={setStatus}
        />
      </CatalogToolbar>
      <Table.Container
        ref={table}
        ariaLabel="Agents"
        variant="card"
        layout="fixed"
        // The rows scroll under the heading, so the table never outgrows the page.
        bounded
        columns={[
          { width: { fill: 3 } },
          { width: { fill: 1.2 } },
          { width: { fill: 1.6 } },
          { ariaLabel: 'Settings', width: 48 },
        ]}
      >
        <Table.Head>
          <Table.Row>
            <Table.SortHeading sort={sort} column="name">
              Name
            </Table.SortHeading>
            <Table.SortHeading sort={sort} column="status">
              Status
            </Table.SortHeading>
            <Table.SortHeading sort={sort} column="creator">
              Created by
            </Table.SortHeading>
            <Table.Heading ariaLabel="Settings" />
          </Table.Row>
        </Table.Head>
        {shown.length === 0 && !hasActiveFilter ? (
          <Table.Status>
            <EmptyPage
              fullSize={false}
              iconName="Bot"
              title="No agents yet"
              description="Create an agent to run automations in this workspace with its own API key."
              action={active ? createButton() : undefined}
            />
          </Table.Status>
        ) : (
          shown.length === 0 && (
            <Table.Status>
              {query.text ? `No agents match “${query.text}”.` : 'No agents match.'}
            </Table.Status>
          )
        )}
        <Table.Body>
          {shown.map((a) => (
            <Table.Row key={a.name} to={a.path}>
              <Table.Cell title={a.displayName}>
                <Table.RowLink to={a.path}>{a.displayName}</Table.RowLink>
              </Table.Cell>
              <Table.Cell>
                <Status blockers={a.accessBlockers} />
              </Table.Cell>
              <Table.Cell>
                <Person person={a.creator} currentUser={w.currentUser} compact />
              </Table.Cell>
              <Table.Cell actions>
                <Button.IconLink
                  name="Settings"
                  to={a.settingsPath}
                  tooltipText={`${a.displayName} settings`}
                />
              </Table.Cell>
            </Table.Row>
          ))}
        </Table.Body>
      </Table.Container>
      {nextPage && (
        <div className={styles.row}>
          <Button.InternalLink to={pageHref('page', nextPage, agentsPath)}>
            {NEXT_PAGE_LABEL}
          </Button.InternalLink>
        </div>
      )}
    </ManagementLayout>
  )
}

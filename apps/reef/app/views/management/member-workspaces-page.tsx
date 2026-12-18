import { useDeferredValue, useRef, useState } from 'react'
import { CatalogToolbar } from '@/components/catalog'
import { EmptyPage } from '@/components/empty-page/empty-page'
import { SettingsPage } from '@/components/settings/settings-page'
import { Button, Menu, Table } from '@/wax/components'
import { filterQuery } from '@/wax/utils/filter-query'
import { StatePill } from './access'
import { CreateWorkspaceDialog } from './create-workspace-dialog'
import { ActionDialog } from './forms'
import { sortWorkspaces, useTableSort, type WorkspaceSortColumn } from './list-controls'
import { OwnerPills } from './owner-pills'
import type { FormContext, MemberWorkspaceView } from './types'

const FILTER_ID = 'your-workspaces-filter'

/**
 * Every workspace you are a member of, archived ones too. A row opens its
 * workspace, and an owner archives or restores it from the row's actions. The
 * owners show who to ask for a change you cannot make; the one marked as you
 * is yours to change.
 */
export function MemberWorkspacesPage({
  workspaces,
  currentUser,
  people,
  organizationOwner,
  form,
}: {
  workspaces: MemberWorkspaceView[]
  /** Marks you among the owners. */
  currentUser: string
  /** False in a local deployment. Its one person owns every workspace, so it shows no owners. */
  people: boolean
  /** An organization owner also has Organization > Workspaces, which lists every workspace. */
  organizationOwner: boolean
  form: FormContext
}) {
  const [input, setInput] = useState('')
  const [createOpen, setCreateOpen] = useState(false)
  const createTrigger = useRef<HTMLButtonElement>(null)
  const {
    column,
    direction,
    control: sort,
  } = useTableSort<WorkspaceSortColumn>({
    defaultColumn: 'name',
    // The list is whole, so it sorts here and never in the address.
    onUpdate: () => {},
  })
  const query = filterQuery(useDeferredValue(input))
  const shown = sortWorkspaces(
    workspaces.filter((w) => query.matches(w.displayName)),
    column,
    direction,
  )
  const table = Table.useRowCursor({ filterId: FILTER_ID })
  return (
    <SettingsPage
      title="Your workspaces"
      description={
        organizationOwner
          ? 'Open the workspaces you are a member of. Archive or restore the ones you own. To manage every workspace in the organization, go to Organization > Workspaces.'
          : 'Open the workspaces you are a member of. Archive or restore the ones you own.'
      }
      docsUrl="https://withcoral.com/docs/guides/concepts#workspaces"
    >
      {workspaces.length === 0 ? (
        <EmptyPage
          fullSize={false}
          iconName="Folders"
          title="No workspaces yet"
          description="Create a workspace. To join a workspace, ask its owner to add you."
          action={
            <Button.Container ref={createTrigger} onClick={() => setCreateOpen(true)}>
              <Button.Icon name="Plus" />
              <Button.Text>Create workspace</Button.Text>
            </Button.Container>
          }
        />
      ) : (
        <>
          <CatalogToolbar
            filter={{
              id: FILTER_ID,
              label: 'Filter workspaces',
              shortcut: '$mod+f',
              value: input,
              onChange: setInput,
            }}
          />
          <Table.Container
            ref={table}
            ariaLabel="Your workspaces"
            variant="card"
            layout="fixed"
            columns={[
              { width: { fill: 2 } },
              { width: 'fill' },
              ...(people ? [{ width: { fill: 2 } }] : []),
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
                {people && <Table.Heading>Owners</Table.Heading>}
                <Table.Heading ariaLabel="Actions" />
              </Table.Row>
            </Table.Head>
            {shown.length === 0 && <Table.Status>No workspaces match “{query.text}”.</Table.Status>}
            <Table.Body>
              {shown.map((w) => (
                <Table.Row key={w.name} to={w.path}>
                  <Table.Cell title={w.displayName}>
                    <Table.RowLink to={w.path}>{w.displayName}</Table.RowLink>
                  </Table.Cell>
                  <Table.Cell>
                    <StatePill workspace={w} />
                  </Table.Cell>
                  {people && (
                    <Table.Cell>
                      <OwnerPills owners={w.owners} currentUser={currentUser} />
                    </Table.Cell>
                  )}
                  <Table.Cell actions>
                    {w.role === 'owner' && <WorkspaceActions workspace={w} form={form} />}
                  </Table.Cell>
                </Table.Row>
              ))}
            </Table.Body>
          </Table.Container>
        </>
      )}
      <CreateWorkspaceDialog
        open={createOpen}
        onOpenChange={setCreateOpen}
        finalFocus={createTrigger}
        form={form}
      />
    </SettingsPage>
  )
}

/** An owner's one change to the workspace: archive an active one, or restore an archived one. */
function WorkspaceActions({
  workspace: w,
  form,
}: {
  workspace: MemberWorkspaceView
  form: FormContext
}) {
  const [open, setOpen] = useState(false)
  const trigger = useRef<HTMLButtonElement>(null)
  const archive = w.state === 'active'
  const title = archive ? 'Archive workspace' : 'Restore workspace'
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
          <Menu.Item onClick={() => setOpen(true)}>{title}</Menu.Item>
        </Menu.Content>
      </Menu.Container>
      <ActionDialog
        open={open}
        onOpenChange={setOpen}
        finalFocus={trigger}
        title={title}
        description={
          archive
            ? `After you archive ${w.displayName}, it takes no new runs, unsent tool calls or settings changes. Its activity stays. You can restore it here.`
            : `Restore ${w.displayName} to allow new runs and settings changes.`
        }
        intent={archive ? 'archive' : 'restore'}
        name={w.name}
        etag={w.etag}
        form={form}
        destructive={archive}
        primary={!archive}
      />
    </>
  )
}

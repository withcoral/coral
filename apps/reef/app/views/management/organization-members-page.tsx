import { useRef, useState } from 'react'
import { Banner, Button, Menu, Typography } from '@/wax/components'
import { ActionDialog, PersonField, RoleField } from './forms'
import { ManagementLayout, trail } from './layout'
import { MembersTable } from './members-table'
import { personLabel } from './person'
import type { FormContext, OrganizationPersonView, PersonView } from './types'
import * as styles from './management.css'

interface OrganizationMembershipView {
  name: string
  etag: string
  profile: PersonView
  role: 'Owner' | 'Member' | 'Unknown'
  enabled: boolean
  manuallyDisabled: boolean
  upstreamDisabled: boolean
  /** The workspaces this person alone owns, by display name. */
  soleOwnerOf: string[]
}

export function OrganizationMembersPage({
  memberships,
  candidates,
  currentUser,
  nextPage,
  form,
}: {
  memberships: OrganizationMembershipView[]
  /** Every enabled organization member: the people who can take over a workspace. */
  candidates: OrganizationPersonView[]
  currentUser: string
  nextPage: string
  form: FormContext
}) {
  return (
    <ManagementLayout breadcrumbs={trail([], 'Members')} titled compact>
      <MembersTable
        ariaLabel="Members"
        currentUser={currentUser}
        rows={memberships.map((m) => ({
          key: m.name,
          profile: m.profile,
          role: m.role,
          enabled: m.enabled,
          stateTitle: m.upstreamDisabled
            ? m.manuallyDisabled
              ? 'Disabled in Coral and by an external directory'
              : 'Disabled by an external directory'
            : undefined,
          actions: (
            <OrganizationMembershipActions
              membership={m}
              candidates={candidates.filter((c) => c.name !== m.name)}
              currentUser={currentUser}
              form={form}
            />
          ),
        }))}
      />
      {nextPage && (
        <Button.InternalLink to={`?page=${encodeURIComponent(nextPage)}`}>
          Next members
        </Button.InternalLink>
      )}
    </ManagementLayout>
  )
}

function OrganizationMembershipActions({
  membership: m,
  candidates,
  currentUser,
  form,
}: {
  membership: OrganizationMembershipView
  /** The other enabled organization members. */
  candidates: OrganizationPersonView[]
  currentUser: string
  form: FormContext
}) {
  const editableRole = m.role === 'Owner' ? 'owner' : m.role === 'Member' ? 'member' : null
  const [action, setAction] = useState<'role' | 'state' | 'remove' | null>(null)
  const [role, setRole] = useState<'owner' | 'member'>(editableRole ?? 'member')
  const [transferTo, setTransferTo] = useState('')
  const transfer = m.soleOwnerOf.length > 0
  const { manuallyDisabled, upstreamDisabled } = m
  const self = m.profile.user === currentUser
  const trigger = useRef<HTMLButtonElement>(null)
  const label = personLabel(m.profile)
  const dialog = {
    role: {
      title: self ? 'Change your role' : `Change ${label}'s role`,
      submit: 'Save role',
      intent: 'setOrganizationMemberRole',
      destructive: false,
      description: self
        ? 'Choose your role in this organization.'
        : 'Choose their role in this organization.',
    },
    state: manuallyDisabled
      ? {
          title: `Enable ${label}`,
          submit: 'Enable',
          intent: 'setOrganizationMemberEnabled',
          destructive: false,
          description: upstreamDisabled
            ? `Enable ${label} in Coral.`
            : `Enable ${label} to restore their organization access. They must sign in again.`,
        }
      : {
          title: self ? 'Disable your access' : `Disable ${label}`,
          submit: 'Disable',
          intent: 'setOrganizationMemberEnabled',
          destructive: true,
          description: upstreamDisabled
            ? `Disable ${label} in Coral. Access stays disabled even if the external directory restores them.`
            : self
              ? 'Disabling your membership signs you out immediately. It stops new runs and unsent tool calls.'
              : `Disabling ${label} signs them out immediately. It stops new runs and unsent tool calls.`,
        },
    remove: {
      title: 'Remove from organization',
      submit: 'Remove from organization',
      intent: 'removeOrganizationMember',
      destructive: true,
      description: `Remove ${label} from every workspace. This removes their accounts and current private tools. Historical runs remain.`,
    },
  }[action ?? 'remove']
  return (
    <>
      <Menu.Container>
        <Menu.Trigger
          render={
            <Button.IconButton
              ref={trigger}
              name="Ellipsis"
              ariaLabel={`Actions for ${label}`}
              variant="bare"
            />
          }
        >
          {null}
        </Menu.Trigger>
        <Menu.Content>
          {editableRole !== null && (
            <Menu.Item
              onClick={() => {
                setRole(editableRole)
                setAction('role')
              }}
            >
              Change role
            </Menu.Item>
          )}
          <Menu.Item onClick={() => setAction('state')}>
            {manuallyDisabled ? 'Enable' : upstreamDisabled ? 'Disable in Coral' : 'Disable'}
          </Menu.Item>
          <Menu.Item
            onClick={() => {
              setTransferTo('')
              setAction('remove')
            }}
          >
            Remove from organization
          </Menu.Item>
        </Menu.Content>
      </Menu.Container>
      <ActionDialog
        open={action !== null}
        onOpenChange={(open) => {
          if (!open) setAction(null)
        }}
        finalFocus={trigger}
        title={dialog.title}
        submit={dialog.submit}
        destructive={dialog.destructive}
        description={dialog.description}
        intent={dialog.intent}
        name={m.name}
        etag={m.etag}
        form={form}
        disabled={action === 'remove' && transfer && !transferTo}
      >
        {action === 'role' && editableRole !== null && (
          <>
            <div className={styles.roleField}>
              <Typography.BodySmallStrong as="span">Role</Typography.BodySmallStrong>
              <RoleField
                label={`Role for ${label}`}
                defaultValue={editableRole}
                fullWidth
                onChange={(next) => setRole(next === 'owner' ? 'owner' : 'member')}
              />
            </div>
            {self && editableRole === 'owner' && role === 'member' && (
              <Banner variant="warning">
                Saving this role removes your organization owner access.
              </Banner>
            )}
          </>
        )}
        {action === 'state' && (
          <>
            <input type="hidden" name="state" value={manuallyDisabled ? 'enabled' : 'disabled'} />
            {manuallyDisabled && upstreamDisabled && (
              <Banner variant="warning">
                An external directory suspends this person. They cannot sign in until the directory
                restores them.
              </Banner>
            )}
          </>
        )}
        {action === 'remove' && transfer && (
          <>
            <div className={styles.intro}>
              <Typography.Body as="p">
                {m.soleOwnerOf.length === 1
                  ? 'This person is the only owner of this workspace:'
                  : 'This person is the only owner of these workspaces:'}
              </Typography.Body>
              <ul aria-label="Workspaces that need a new owner">
                {m.soleOwnerOf.map((workspace, index) => (
                  // Display names are not unique.
                  <Typography.Body as="li" key={index}>
                    {workspace}
                  </Typography.Body>
                ))}
              </ul>
            </div>
            {candidates.length > 0 ? (
              <PersonField
                label="New owner"
                name="transferTo"
                people={candidates}
                currentUser={currentUser}
                onChange={setTransferTo}
              />
            ) : (
              <Banner variant="warning">
                No other enabled member can take over. You cannot remove this person now.
              </Banner>
            )}
          </>
        )}
      </ActionDialog>
    </>
  )
}

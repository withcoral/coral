import { useRef, useState } from 'react'
import { Banner, Button, Menu, Typography } from '@/wax/components'
import { Pill } from '@/wax/components/pill'
import { Picker } from '@/wax/components/picker'
import { InfoTip } from '@/wax/components/tooltip'
import type {
  ActionResult,
  FormContext,
  InviteModeView,
  MembershipView,
  OwnerView,
  PersonView,
  WorkspaceView,
} from './types'
import { restoreWorkspaceTo } from '@/lib/copy'
import { toolbarActionLabel } from '@/components/catalog'
import { AddMembersDialog } from './add-members-dialog'
import { ActionDialog, ActionNotice, ROLE_OPTIONS } from './forms'
import { ArchivedBanner, ManagementLayout, trail, PageIntro } from './layout'
import { useListSearchParams, type MemberListQuery } from './list-controls'
import { personLabel } from './person'
import { MembersTable } from './members-table'
import * as styles from './management.css'

export interface WorkspaceMembersPageProps {
  workspace: WorkspaceView
  inviteMode?: InviteModeView
  canResendInvitation?: boolean
  memberships: MembershipView[]
  owners: OwnerView[]
  ownMembership: MembershipView | null
  nextMembers: string
  nextOwners: string
  /** Organization members you can add, or null when you cannot list them. */
  candidates: PersonView[] | null
  /** Every organization member's email, in any state, or null when you cannot list them. */
  organizationEmails?: string[] | null
  /** The email of every disabled organization member, or null when you cannot list them. */
  disabledEmails?: string[] | null
  list?: MemberListQuery
  form: FormContext
  pending?: boolean
  result?: ActionResult
}

export function WorkspaceMembersPage({
  workspace: w,
  inviteMode = 'none',
  canResendInvitation,
  memberships,
  owners,
  ownMembership,
  nextMembers,
  nextOwners,
  candidates,
  organizationEmails = null,
  disabledEmails = null,
  list,
  form,
  result,
}: WorkspaceMembersPageProps) {
  const owner = w.effectiveRole === 'owner'
  const active = w.state === 'active'
  const path = `${w.path}/members`
  const { pageHref } = useListSearchParams(['members', 'owners'])
  const ownerServerApplied = owner && list?.serverApplied === true
  // An owner lists every membership. A member sees their own, then the owners.
  const members = new Map<
    string,
    { profile: PersonView; member?: MembershipView; owner: boolean; enabled: boolean }
  >()
  for (const m of owner ? memberships : ownMembership ? [ownMembership] : [])
    members.set(m.user, {
      profile: m.profile,
      member: m,
      owner: m.role === 'owner',
      enabled: m.enabled,
    })
  if (!ownerServerApplied) {
    for (const o of owners)
      members.set(o.user, {
        member: members.get(o.user)?.member,
        profile: o.profile,
        owner: true,
        enabled: o.enabled,
      })
  }
  const tableList: MemberListQuery | undefined = list
    ? { ...list, serverApplied: ownerServerApplied }
    : undefined
  const rows = Array.from(members, ([user, person]) => ({
    key: user,
    profile: person.profile,
    role: person.owner ? ('Owner' as const) : ('Member' as const),
    state: person.enabled ? ('Enabled' as const) : ('Disabled' as const),
    actions: person.member && active && (owner || person.member.user === w.currentUser) && (
      <MembershipActions
        membership={person.member}
        currentUser={w.currentUser}
        owner={owner}
        form={form}
      />
    ),
  }))
  return (
    <ManagementLayout breadcrumbs={trail([], 'Members')} titled compact>
      <PageIntro status={!active ? <Pill color="gray">Archived</Pill> : undefined} />
      {!active && (
        <ArchivedBanner workspace={w}>{restoreWorkspaceTo('manage members')}</ArchivedBanner>
      )}
      <ActionNotice result={result} />
      <MembersTable
        ariaLabel="Members"
        title="Members"
        currentUser={w.currentUser}
        rows={rows}
        list={tableList}
        pageParams={['members', 'owners']}
        titleInfo={
          !owner && (
            <InfoTip ariaLabel="About members">
              As a member, you see only yourself and the owners. Owners see all members.
            </InfoTip>
          )
        }
        action={
          owner && (
            <AddMembersDialog
              candidates={candidates}
              organizationEmails={organizationEmails}
              disabledEmails={disabledEmails}
              currentUser={w.currentUser}
              disabled={!active}
              form={form}
              inviteMode={inviteMode}
              canResendInvitation={canResendInvitation}
              labelClassName={toolbarActionLabel}
            />
          )
        }
      />
      {(nextMembers || (!ownerServerApplied && nextOwners)) && (
        <div className={styles.row}>
          {nextMembers && (
            <Button.InternalLink to={pageHref('members', nextMembers, path)}>
              Next members
            </Button.InternalLink>
          )}
          {!ownerServerApplied && nextOwners && (
            <Button.InternalLink to={pageHref('owners', nextOwners, path)}>
              Next owners
            </Button.InternalLink>
          )}
        </div>
      )}
    </ManagementLayout>
  )
}

function MembershipActions({
  membership: m,
  currentUser,
  owner,
  form,
}: {
  membership: MembershipView
  currentUser: string
  owner: boolean
  form: FormContext
}) {
  const [action, setAction] = useState<'role' | 'remove' | null>(null)
  const [role, setRole] = useState(m.role)
  const trigger = useRef<HTMLButtonElement>(null)
  const self = m.user === currentUser
  const removeLabel = self ? 'Leave workspace' : 'Remove from workspace'
  return (
    <>
      <Menu.Container>
        <Menu.Trigger
          render={
            <Button.IconButton
              ref={trigger}
              name="Ellipsis"
              ariaLabel={`Actions for ${personLabel(m.profile)}`}
              variant="bare"
            />
          }
        >
          {null}
        </Menu.Trigger>
        <Menu.Content>
          {owner && (
            <Menu.Item
              onClick={() => {
                setRole(m.role)
                setAction('role')
              }}
            >
              Change role
            </Menu.Item>
          )}
          <Menu.Item onClick={() => setAction('remove')}>{removeLabel}</Menu.Item>
        </Menu.Content>
      </Menu.Container>
      <ActionDialog
        open={action !== null}
        onOpenChange={(open) => {
          if (!open) setAction(null)
        }}
        finalFocus={trigger}
        title={
          action === 'role'
            ? self
              ? 'Change your role'
              : `Change ${personLabel(m.profile)}'s role`
            : removeLabel
        }
        submit={action === 'role' ? 'Save role' : removeLabel}
        description={
          action === 'role'
            ? self
              ? 'Choose your role in this workspace.'
              : 'Choose their role in this workspace.'
            : self
              ? 'Leaving removes your access, connected accounts, and private tools in this workspace. Run history stays available.'
              : `Removing ${personLabel(m.profile)} revokes their access, connected accounts, and private tools in this workspace. Run history stays available.`
        }
        form={form}
        intent={owner ? 'membership' : 'leave'}
        name={m.name}
        etag={m.etag}
        destructive={action === 'remove'}
      >
        <input type="hidden" name="operation" value={action === 'role' ? 'update' : 'remove'} />
        {action === 'role' && (
          <>
            <div className={styles.roleField}>
              <Typography.BodySmallStrong as="span">Role</Typography.BodySmallStrong>
              <Picker
                ariaLabel={`Role for ${personLabel(m.profile)}`}
                announceValue
                fill
                name="role"
                options={ROLE_OPTIONS}
                value={role}
                onChange={setRole}
              />
            </div>
            {self && role === 'member' && (
              <Banner variant="warning">
                Changing to Member removes your owner access, while keeping member access.
              </Banner>
            )}
          </>
        )}
      </ActionDialog>
    </>
  )
}

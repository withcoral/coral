import { useEffect, useId, useRef, useState } from 'react'
import { useFetcher } from 'react-router'
import { toolbarActionLabel } from '@/components/catalog'
import { Banner, Button, Dialog, Inputs, Menu, Typography } from '@/wax/components'
import { CodeBlock } from '@/wax/components/code-block'
import { addToast } from '@/wax/components/toast'
import { ActionDialog, ActionDialogContent, ActionNotice, PersonField, RoleField } from './forms'
import { ManagementLayout, trail } from './layout'
import { MembersTable } from './members-table'
import { personLabel } from './person'
import {
  sendsOrganizationInvitation,
  type ActionResult,
  type FormContext,
  type InviteModeView,
  type MemberState,
  type OrganizationPersonView,
  type PersonView,
} from './types'
import * as styles from './management.css'

export interface OrganizationMembershipView {
  name: string
  etag: string
  profile: PersonView
  role: 'Owner' | 'Member' | 'Unknown'
  state: MemberState
  upstreamDisabled: boolean
  /** The workspaces this person alone owns, by display name. */
  soleOwnerOf: string[]
}

function organizationStates(
  sendsInvitation: boolean,
  memberships: readonly OrganizationMembershipView[],
): readonly [MemberState, ...MemberState[]] {
  const showInvited = sendsInvitation || memberships.some((m) => m.state === 'Invited')
  const showNotJoined = !sendsInvitation || memberships.some((m) => m.state === 'Not joined')
  return [
    'Enabled',
    ...(showInvited ? (['Invited'] as const) : []),
    ...(showNotJoined ? (['Not joined'] as const) : []),
    'Disabled',
  ]
}

export function OrganizationMembersPage({
  inviteMode,
  canResendInvitation = false,
  memberships,
  candidates,
  currentUser,
  nextPage,
  form,
}: {
  inviteMode: InviteModeView
  canResendInvitation?: boolean
  memberships: OrganizationMembershipView[]
  /** Every enabled organization member: the people who can take over a workspace. */
  candidates: OrganizationPersonView[]
  currentUser: string
  nextPage: string
  form: FormContext
}) {
  const sendsInvitation = sendsOrganizationInvitation(inviteMode, canResendInvitation)
  const [inviteOpen, setInviteOpen] = useState(false)
  const inviteTrigger = useRef<HTMLButtonElement>(null)
  const resendFetcher = useFetcher<ActionResult>()
  const handledResend = useRef<ActionResult | undefined>(undefined)
  useEffect(() => {
    if (!resendFetcher.data || handledResend.current === resendFetcher.data) return
    if (resendFetcher.state !== 'idle') return
    handledResend.current = resendFetcher.data
    if (!resendFetcher.data.error) {
      addToast('success', { title: resendFetcher.data.message ?? 'Invitation resent.' })
    }
  }, [resendFetcher.data, resendFetcher.state])
  return (
    <ManagementLayout breadcrumbs={trail([], 'Members')} titled compact>
      {/* Mounted at page root so a revalidation cannot drop an open one-time link. */}
      <InviteMemberDialog
        open={inviteOpen}
        onOpenChange={setInviteOpen}
        trigger={inviteTrigger}
        inviteMode={inviteMode}
        sendsInvitation={sendsInvitation}
        form={form}
      />
      <ActionNotice result={resendFetcher.data} />
      <MembersTable
        ariaLabel="Members"
        currentUser={currentUser}
        states={organizationStates(sendsInvitation, memberships)}
        action={
          inviteMode !== 'none' ? (
            <Button.Container ref={inviteTrigger} onClick={() => setInviteOpen(true)}>
              <Button.Icon name="Plus" />
              <Button.Text className={toolbarActionLabel}>
                {sendsInvitation ? 'Invite' : 'Add member'}
              </Button.Text>
            </Button.Container>
          ) : undefined
        }
        rows={memberships.map((m) => ({
          key: m.name,
          profile: m.profile,
          role: m.role,
          state: m.state,
          stateTitle: m.upstreamDisabled ? 'Disabled by an external directory' : undefined,
          actions: (
            <OrganizationMembershipActions
              membership={m}
              candidates={candidates.filter((c) => c.name !== m.name)}
              currentUser={currentUser}
              form={form}
              canResend={canResendInvitation && m.state === 'Invited'}
              resendPending={resendFetcher.state !== 'idle'}
              onResend={() => {
                void resendFetcher.submit(
                  {
                    csrf: form.csrf,
                    requestId: crypto.randomUUID(),
                    intent: 'resendOrganizationMemberInvitation',
                    name: m.name,
                  },
                  { method: 'post' },
                )
              }}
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

function InviteMemberDialog({
  open,
  onOpenChange,
  trigger,
  inviteMode,
  sendsInvitation,
  form,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  trigger: React.RefObject<HTMLButtonElement | null>
  inviteMode: InviteModeView
  sendsInvitation: boolean
  form: FormContext
}) {
  const [credentialLink, setCredentialLink] = useState<string | null>(null)
  const [pending, setPending] = useState(false)
  const dialogOpen = open || credentialLink !== null
  const closeAll = () => {
    setCredentialLink(null)
    onOpenChange(false)
  }
  return (
    <Dialog.Root
      open={dialogOpen}
      disablePointerDismissal={credentialLink !== null}
      onOpenChange={(next) => {
        if (!pending && credentialLink === null) onOpenChange(next)
      }}
    >
      {dialogOpen && (
        <Dialog.Portal>
          <Dialog.Backdrop />
          <Dialog.Popup finalFocus={trigger} className={styles.stack}>
            {credentialLink !== null ? (
              <CredentialLinkStep credentialLink={credentialLink} onClose={closeAll} />
            ) : (
              <InviteFormStep
                inviteMode={inviteMode}
                sendsInvitation={sendsInvitation}
                form={form}
                onPendingChange={setPending}
                onClose={closeAll}
                onCredentialLink={(link) => {
                  setCredentialLink(link)
                  onOpenChange(false)
                }}
              />
            )}
          </Dialog.Popup>
        </Dialog.Portal>
      )}
    </Dialog.Root>
  )
}

function InviteFormStep({
  inviteMode,
  sendsInvitation,
  form,
  onPendingChange,
  onClose,
  onCredentialLink,
}: {
  inviteMode: InviteModeView
  sendsInvitation: boolean
  form: FormContext
  onPendingChange: (pending: boolean) => void
  onClose: () => void
  onCredentialLink: (link: string) => void
}) {
  const [mode] = useState(inviteMode)
  const [isInvite] = useState(sendsInvitation)
  const [email, setEmail] = useState('')
  const emailId = useId()
  const description =
    mode === 'credential_link'
      ? 'Enter their email address. Give them the one-time link to set their password.'
      : isInvite
        ? 'Enter their email address.'
        : 'Enter their email address. Coral does not send an email or link. They join when they sign in through your identity provider with that email.'
  return (
    <ActionDialogContent
      title={isInvite ? 'Invite member' : 'Add member'}
      submit={isInvite ? 'Invite' : 'Add member'}
      description={description}
      intent="inviteOrganizationMember"
      form={form}
      disabled={!email.trim()}
      onPendingChange={onPendingChange}
      onCancel={onClose}
      validateSuccess={(result) =>
        mode === 'credential_link' && !result.credential
          ? 'Remove this member, then invite them again.'
          : null
      }
      onSuccess={(result) => {
        if (mode === 'credential_link' && result.credential) {
          onCredentialLink(result.credential)
          return
        }
        addToast('success', {
          title: result.message ?? (isInvite ? 'Member invited.' : 'Member added.'),
        })
        onClose()
      }}
    >
      {!isInvite && <input type="hidden" name="mode" value="add" />}
      <div className={styles.field}>
        <Typography.BodySmallStrong as="label" htmlFor={emailId}>
          Email
        </Typography.BodySmallStrong>
        <Inputs.TextInput
          id={emailId}
          name="email"
          type="email"
          autoComplete="off"
          required
          maxLength={320}
          value={email}
          onChange={setEmail}
        />
      </div>
    </ActionDialogContent>
  )
}

function CredentialLinkStep({
  credentialLink,
  onClose,
}: {
  credentialLink: string
  onClose: () => void
}) {
  const copyButton = useRef<HTMLButtonElement>(null)
  useEffect(() => {
    copyButton.current?.focus()
  }, [])
  return (
    <>
      <Dialog.Title>Save the one-time link</Dialog.Title>
      <Dialog.Description>
        Copy this link before you close the dialog. You cannot view it again. Give it to the person
        to set their password.
      </Dialog.Description>
      <CodeBlock value={credentialLink} framed wrap />
      <Dialog.Actions>
        <Button.TextButton type="button" variant="secondary" onClick={onClose}>
          Close
        </Button.TextButton>
        <Button.CopyButton
          ref={copyButton}
          variant="primary"
          ariaLabel="Copy link"
          textToCopy={credentialLink}
        >
          <Button.Text>Copy link</Button.Text>
        </Button.CopyButton>
      </Dialog.Actions>
    </>
  )
}

function OrganizationMembershipActions({
  membership: m,
  candidates,
  currentUser,
  form,
  canResend,
  resendPending,
  onResend,
}: {
  membership: OrganizationMembershipView
  /** The other enabled organization members. */
  candidates: OrganizationPersonView[]
  currentUser: string
  form: FormContext
  canResend: boolean
  resendPending: boolean
  onResend: () => void
}) {
  const editableRole = m.role === 'Owner' ? 'owner' : m.role === 'Member' ? 'member' : null
  const [action, setAction] = useState<'role' | 'remove' | null>(null)
  const [role, setRole] = useState<'owner' | 'member'>(editableRole ?? 'member')
  const [transferTo, setTransferTo] = useState('')
  const transfer = m.soleOwnerOf.length > 0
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
          {canResend && (
            <Menu.Item disabled={resendPending} onClick={onResend}>
              Resend invitation
            </Menu.Item>
          )}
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

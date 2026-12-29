import { useEffect, useId, useRef, useState } from 'react'
import { useFetcher } from 'react-router'
import { toolbarActionLabel } from '@/components/catalog'
import { SettingsPage } from '@/components/settings/settings-page'
import { Banner, Button, Dialog, Inputs, Menu, Typography } from '@/wax/components'
import { CodeBlock } from '@/wax/components/code-block'
import { Picker } from '@/wax/components/picker'
import { addToast } from '@/wax/components/toast'
import { ActionDialog, ActionDialogContent, ActionNotice, ROLE_OPTIONS } from './forms'
import { useListSearchParams, type MemberListQuery } from './list-controls'
import { MembersTable } from './members-table'
import { personLabel, personName } from './person'
import {
  sendsOrganizationInvitation,
  type ActionResult,
  type FormContext,
  type InviteModeView,
  type MemberState,
  type OrganizationPersonView,
  type PersonView,
} from './types'
import { useEdition } from '@/lib/edition'
import * as styles from './management.css'

export interface OrganizationMembershipView {
  name: string
  etag: string
  profile: PersonView
  role: 'Owner' | 'Member' | 'Unknown'
  state: MemberState
  upstreamDisabled: boolean
  /** Whether an owner can make a new Credential Link for this person. */
  canMakeCredentialLink?: boolean
  /** Whether an owner can change this person's email address. */
  canChangeEmail?: boolean
  /** Whether an owner can remove this person from the organization. */
  canRemove?: boolean
  /** Whether this person is the sole active organization owner. */
  isLastEnabledOwner?: boolean
  /** Whether this person has a password. Older servers can omit this flag. */
  hasSignInCredential?: boolean
  /** The workspaces this person alone owns, by display name. */
  soleOwnerOf: string[]
}

interface NewLinkTarget {
  membership: OrganizationMembershipView
  trigger: React.RefObject<HTMLButtonElement | null>
}

function organizationStates(
  sendsInvitation: boolean,
  memberships: readonly OrganizationMembershipView[],
  activeState?: 'all' | MemberState,
): readonly [MemberState, ...MemberState[]] {
  const showInvited =
    sendsInvitation || activeState === 'Invited' || memberships.some((m) => m.state === 'Invited')
  const showNotJoined =
    !sendsInvitation ||
    activeState === 'Not joined' ||
    memberships.some((m) => m.state === 'Not joined')
  return [
    'Enabled',
    ...(showInvited ? (['Invited'] as const) : []),
    ...(showNotJoined ? (['Not joined'] as const) : []),
    'Disabled',
  ]
}

export function OrganizationMembersPage({
  inviteMode,
  canChangeEmail = false,
  canResendInvitation = false,
  memberships,
  candidates,
  currentUser,
  nextPage,
  list,
  form,
}: {
  inviteMode: InviteModeView
  canChangeEmail?: boolean
  canResendInvitation?: boolean
  memberships: OrganizationMembershipView[]
  /** Every enabled organization member: the people who can take over a workspace. */
  candidates: OrganizationPersonView[]
  currentUser: string
  nextPage: string
  list?: MemberListQuery
  form: FormContext
}) {
  const { pageHref } = useListSearchParams(['page'])
  const cloudManaged = useEdition()?.cloudManaged
  const sendsInvitation = sendsOrganizationInvitation(inviteMode, canResendInvitation)
  const enabledOwnerCount = memberships.filter(
    (m) => m.role === 'Owner' && m.state !== 'Disabled',
  ).length
  const [inviteOpen, setInviteOpen] = useState(false)
  const inviteTrigger = useRef<HTMLButtonElement>(null)
  const [newLinkTarget, setNewLinkTarget] = useState<NewLinkTarget | null>(null)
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
    <SettingsPage
      title="Members"
      description="Manage the people in your organization and their roles."
      docsUrl="https://withcoral.com/docs/guides/permissions#user-roles"
    >
      {/* Mounted at page root so a revalidation cannot drop an open one-time link. */}
      <InviteMemberDialog
        open={inviteOpen}
        onOpenChange={setInviteOpen}
        trigger={inviteTrigger}
        inviteMode={inviteMode}
        sendsInvitation={sendsInvitation}
        form={form}
      />
      <NewCredentialLinkDialog
        target={newLinkTarget}
        currentUser={currentUser}
        onClose={() => setNewLinkTarget(null)}
        form={form}
      />
      <ActionNotice result={resendFetcher.data} />
      <MembersTable
        ariaLabel="Members"
        enabledLabel={cloudManaged ? 'Active' : 'Enabled'}
        currentUser={currentUser}
        states={organizationStates(sendsInvitation, memberships, list?.state)}
        list={list}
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
        rows={memberships.map((m) => {
          const isLastEnabledOwner =
            m.isLastEnabledOwner ??
            (m.role === 'Owner' && m.state !== 'Disabled' && enabledOwnerCount === 1)
          const removeBlockedByDirectory =
            m.canRemove === false && m.state !== 'Disabled' && !isLastEnabledOwner
          return {
            key: m.name,
            profile: m.profile,
            role: m.role,
            state: m.state,
            stateTitle: m.upstreamDisabled ? 'Disabled by your directory' : undefined,
            actions: (
              <OrganizationMembershipActions
                membership={m}
                candidates={candidates.filter((c) => c.name !== m.name)}
                currentUser={currentUser}
                form={form}
                canChangeEmail={m.canChangeEmail ?? canChangeEmail}
                canResend={canResendInvitation && m.state === 'Invited'}
                removeBlockedByDirectory={removeBlockedByDirectory}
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
                onNewLink={(trigger) => setNewLinkTarget({ membership: m, trigger })}
              />
            ),
          }
        })}
      />
      {nextPage && (
        <Button.InternalLink to={pageHref('page', nextPage)}>Next page</Button.InternalLink>
      )}
    </SettingsPage>
  )
}

function CredentialLinkDialog({
  open,
  onClose,
  finalFocus,
  self = false,
  children,
}: {
  open: boolean
  onClose: () => void
  finalFocus?: React.RefObject<HTMLButtonElement | null>
  self?: boolean
  children: (controls: {
    onPendingChange: (pending: boolean) => void
    onClose: () => void
    onCredentialLink: (link: string) => void
  }) => React.ReactNode
}) {
  const [credentialLink, setCredentialLink] = useState<string | null>(null)
  const [pending, setPending] = useState(false)
  const dialogOpen = open || credentialLink !== null
  const closeAll = () => {
    setCredentialLink(null)
    onClose()
  }
  return (
    <Dialog.Root
      open={dialogOpen}
      disablePointerDismissal={credentialLink !== null}
      onOpenChange={(next) => {
        if (!next && !pending && credentialLink === null) onClose()
      }}
    >
      {dialogOpen && (
        <Dialog.Portal>
          <Dialog.Backdrop />
          <Dialog.Popup finalFocus={finalFocus} className={styles.stack}>
            {credentialLink !== null ? (
              <CredentialLinkStep credentialLink={credentialLink} self={self} onClose={closeAll} />
            ) : (
              children({
                onPendingChange: setPending,
                onClose: closeAll,
                onCredentialLink: setCredentialLink,
              })
            )}
          </Dialog.Popup>
        </Dialog.Portal>
      )}
    </Dialog.Root>
  )
}

function EmailField({ value, onChange }: { value: string; onChange: (value: string) => void }) {
  const id = useId()
  return (
    <div className={styles.field}>
      <Typography.BodySmallStrong as="label" htmlFor={id}>
        Email
      </Typography.BodySmallStrong>
      <Inputs.TextInput
        id={id}
        name="email"
        type="email"
        autoComplete="off"
        required
        maxLength={320}
        value={value}
        onChange={onChange}
      />
    </div>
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
  return (
    <CredentialLinkDialog open={open} onClose={() => onOpenChange(false)} finalFocus={trigger}>
      {({ onPendingChange, onClose, onCredentialLink }) => (
        <InviteFormStep
          inviteMode={inviteMode}
          sendsInvitation={sendsInvitation}
          form={form}
          onPendingChange={onPendingChange}
          onClose={onClose}
          onCredentialLink={(link) => {
            onCredentialLink(link)
            onOpenChange(false)
          }}
        />
      )}
    </CredentialLinkDialog>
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
  const description =
    mode === 'credential_link'
      ? 'Enter their email to create a one-time link for setting their password.'
      : isInvite
        ? 'Enter their email address.'
        : "Enter their email address. This doesn't send an email—they'll join when they sign in through your identity provider."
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
          ? "Couldn't create a one-time link. Remove this member and invite them again."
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
      <EmailField value={email} onChange={setEmail} />
    </ActionDialogContent>
  )
}

function NewCredentialLinkDialog({
  target,
  currentUser,
  onClose,
  form,
}: {
  target: NewLinkTarget | null
  currentUser: string
  onClose: () => void
  form: FormContext
}) {
  const self = target?.membership.profile.user === currentUser
  return (
    <CredentialLinkDialog
      open={target !== null}
      onClose={onClose}
      finalFocus={target?.trigger}
      self={self}
    >
      {({ onPendingChange, onClose: closeAll, onCredentialLink }) =>
        target && (
          <NewLinkConfirmStep
            membership={target.membership}
            self={self}
            form={form}
            onPendingChange={onPendingChange}
            onClose={closeAll}
            onCredentialLink={onCredentialLink}
          />
        )
      }
    </CredentialLinkDialog>
  )
}

function passwordAction({ hasSignInCredential }: OrganizationMembershipView) {
  if (hasSignInCredential === undefined) {
    return { title: 'Set or reset password', verb: 'set or reset' }
  }
  return hasSignInCredential
    ? { title: 'Reset password', verb: 'reset' }
    : { title: 'Set up password', verb: 'set' }
}

function NewLinkConfirmStep({
  membership,
  self,
  form,
  onPendingChange,
  onClose,
  onCredentialLink,
}: {
  membership: OrganizationMembershipView
  self: boolean
  form: FormContext
  onPendingChange: (pending: boolean) => void
  onClose: () => void
  onCredentialLink: (link: string) => void
}) {
  const [requestForm] = useState<FormContext>(() => ({
    csrf: form.csrf,
    requestId: crypto.randomUUID(),
  }))
  const { title, verb } = passwordAction(membership)
  const instruction = self
    ? `Create a one-time link to ${verb} your password.`
    : `Create a one-time link for ${personLabel(membership.profile)} to ${verb} their password.`
  const passwordNotice = membership.hasSignInCredential
    ? self
      ? ' Your current password works until you choose a new one.'
      : ' Their current password works until they choose a new one.'
    : ''
  return (
    <ActionDialogContent
      title={title}
      submit="Create one-time link"
      description={`${instruction} Previous links stop working right away.${passwordNotice}`}
      intent="makeCredentialLink"
      name={membership.name}
      form={requestForm}
      onPendingChange={onPendingChange}
      onCancel={onClose}
      validateSuccess={(result) =>
        !result.credential ? "Couldn't create the link. Close this dialog and try again." : null
      }
      onSuccess={(result) => {
        if (result.credential) onCredentialLink(result.credential)
      }}
    />
  )
}

function CredentialLinkStep({
  credentialLink,
  self = false,
  onClose,
}: {
  credentialLink: string
  self?: boolean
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
        Copy this link before closing—you can only view it once.{' '}
        {self
          ? 'Open it to set or reset your password.'
          : 'Share it so they can set or reset their password.'}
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
  canChangeEmail,
  canResend,
  removeBlockedByDirectory,
  resendPending,
  onResend,
  onNewLink,
}: {
  membership: OrganizationMembershipView
  /** The other enabled organization members. */
  candidates: OrganizationPersonView[]
  currentUser: string
  form: FormContext
  canChangeEmail: boolean
  canResend: boolean
  removeBlockedByDirectory: boolean
  resendPending: boolean
  onResend: () => void
  onNewLink: (trigger: React.RefObject<HTMLButtonElement | null>) => void
}) {
  const editableRole = m.role === 'Owner' ? 'owner' : m.role === 'Member' ? 'member' : null
  const [action, setAction] = useState<'email' | 'role' | 'remove' | null>(null)
  const [email, setEmail] = useState(m.profile.email)
  const [role, setRole] = useState<'owner' | 'member'>(editableRole ?? 'member')
  const [transferTo, setTransferTo] = useState('')
  const transfer = m.soleOwnerOf.length > 0
  const self = m.profile.user === currentUser
  const trigger = useRef<HTMLButtonElement>(null)
  const label = personLabel(m.profile)
  const dialog = {
    email: {
      title: self ? 'Change your email' : `Change ${label}'s email`,
      submit: 'Save email',
      intent: 'changeOrganizationMemberEmail',
      destructive: false,
      disabled: !email.trim() || email.trim() === m.profile.email,
      description: self
        ? "You'll use this email address to sign in."
        : "They'll use this email address to sign in.",
      onSuccess: (result: ActionResult) => {
        addToast('success', { title: result.message ?? 'Email changed.' })
      },
    },
    role: {
      title: self ? 'Change your role' : `Change ${label}'s role`,
      submit: 'Save role',
      intent: 'setOrganizationMemberRole',
      destructive: false,
      disabled: false,
      description: self
        ? 'Choose your role in this organization.'
        : 'Choose their role in this organization.',
      onSuccess: undefined,
    },
    remove: {
      title: 'Remove from organization',
      submit: 'Remove from organization',
      intent: 'removeOrganizationMember',
      destructive: true,
      disabled: transfer && !transferTo,
      description: `Removing ${label} revokes access to every workspace along with their connected accounts and private tools. Run history stays available.`,
      onSuccess: undefined,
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
        <Menu.Content fitContent>
          {canResend && (
            <Menu.Item disabled={resendPending} onClick={onResend}>
              Resend invitation
            </Menu.Item>
          )}
          {m.canMakeCredentialLink && (
            <Menu.Item onClick={() => onNewLink(trigger)}>{passwordAction(m).title}</Menu.Item>
          )}
          {canChangeEmail && (
            <Menu.Item
              onClick={() => {
                setEmail(m.profile.email)
                setAction('email')
              }}
            >
              Change email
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
          {removeBlockedByDirectory ? (
            <Menu.Item
              disabled
              description="To remove this member, suspend them in your directory first."
            >
              Remove from organization
            </Menu.Item>
          ) : (
            <Menu.Item
              onClick={() => {
                setTransferTo('')
                setAction('remove')
              }}
            >
              Remove from organization
            </Menu.Item>
          )}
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
        disabled={dialog.disabled}
        onSuccess={dialog.onSuccess}
      >
        {action === 'email' && <EmailField value={email} onChange={setEmail} />}
        {action === 'role' && editableRole !== null && (
          <>
            <div className={styles.roleField}>
              <Typography.BodySmallStrong as="span">Role</Typography.BodySmallStrong>
              <Picker
                ariaLabel={`Role for ${label}`}
                announceValue
                fill
                name="role"
                options={ROLE_OPTIONS}
                value={role}
                onChange={setRole}
              />
            </div>
            {self && editableRole === 'owner' && role === 'member' && (
              <Banner variant="warning">
                Changing to Member removes your organization owner access, while keeping member
                access.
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
              <div className={styles.field}>
                <Typography.BodySmallStrong as="span">New owner</Typography.BodySmallStrong>
                <Picker
                  ariaLabel="New owner"
                  announceValue
                  fill
                  name="transferTo"
                  placeholder="Choose a person"
                  value={transferTo}
                  options={candidates.map((p) => ({
                    value: p.name,
                    label: personName(p.profile, currentUser),
                  }))}
                  onChange={setTransferTo}
                />
              </div>
            ) : (
              <Banner variant="warning">
                Add or enable another member to take over ownership before removing this person.
              </Banner>
            )}
          </>
        )}
      </ActionDialog>
    </>
  )
}

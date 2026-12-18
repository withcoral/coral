import { useEffect, useRef, useState } from 'react'

import { Button, Typography } from '@/wax/components'
import { Picker } from '@/wax/components/picker'

import { ActionDialog, ROLE_OPTIONS } from './forms'
import { PeopleField } from './people-field'
import type { FormContext, InviteModeView, PersonView } from './types'
import * as styles from './management.css'

/**
 * Adds people to a workspace with one role. You can always type an email, or
 * paste several. Organization owners can also pick people from the
 * organization; other owners cannot list it. When the organization invites
 * through its identity provider, an organization owner who adds emails from
 * outside the organization is asked, before the form submits, to invite those
 * people; you can remove any of them there. The form sends the people to
 * invite as `invite`, beside every `email`. Other owners cannot list the
 * organization, so the people Coral cannot find are marked after the add.
 */
export function AddMembersDialog({
  candidates,
  organizationEmails = null,
  disabledEmails = null,
  currentUser,
  disabled,
  form,
  inviteMode = 'none',
  labelClassName,
}: {
  /** Organization members who are not in the workspace, or null when you cannot list them. */
  candidates: PersonView[] | null
  /**
   * The email of every organization member, in any state, when you can invite
   * people from this dialog, or null. An email outside it is someone to invite.
   */
  organizationEmails?: string[] | null
  /**
   * The email of every organization member an external directory disabled,
   * when you can list the organization, or null. Coral cannot add them.
   */
  disabledEmails?: string[] | null
  currentUser: string
  disabled: boolean
  form: FormContext
  inviteMode?: InviteModeView
  /** Styles the button's label, such as a toolbar's `toolbarActionLabel`. */
  labelClassName?: string
}) {
  const [open, setOpen] = useState(false)
  const [emails, setEmails] = useState<string[]>([])
  const [role, setRole] = useState<'member' | 'owner'>('member')
  // The people Coral could not find in the organization at the last add.
  const [notFound, setNotFound] = useState<string[]>([])
  const trigger = useRef<HTMLButtonElement>(null)
  const noun = role === 'owner' ? 'owner' : 'member'

  const canInvite = organizationEmails !== null
  const known = new Set((organizationEmails ?? []).map(key))
  const disabledKeys = new Set((disabledEmails ?? []).map(key))
  const outsiders = canInvite ? emails.filter((e) => !known.has(key(e))) : []
  const one = outsiders.length === 1
  // After you remove a person from the question, the next one takes the focus,
  // so the keyboard keeps its place in the list.
  const questionList = useRef<HTMLUListElement>(null)
  const refocus = useRef<number | null>(null)
  useEffect(() => {
    const index = refocus.current
    if (index === null) return
    refocus.current = null
    const buttons = questionList.current?.querySelectorAll('button')
    if (buttons?.length) buttons[Math.min(index, buttons.length - 1)].focus()
  })

  return (
    <>
      <Button.Container ref={trigger} disabled={disabled} onClick={() => setOpen(true)}>
        <Button.Icon name="Plus" />
        <Button.Text className={labelClassName}>Add members</Button.Text>
      </Button.Container>
      <ActionDialog
        open={open}
        onOpenChange={(next) => {
          setOpen(next)
          if (!next) {
            setEmails([])
            setNotFound([])
            setRole('member')
          }
        }}
        finalFocus={trigger}
        size="l"
        title="Add members"
        description={addMembersDescription(candidates, inviteMode, canInvite)}
        submit={emails.length > 1 ? `Add ${emails.length} ${noun}s` : `Add ${noun}`}
        form={form}
        intent="addMember"
        disabled={disabled || emails.length === 0}
        // A partial add keeps only the refused people, so a retry adds no one twice.
        onError={(result) => {
          if (result.refused?.length) setEmails(result.refused)
          setNotFound(result.notFound ?? [])
        }}
        confirm={
          outsiders.length > 0
            ? {
                title: one ? 'Invite this person?' : `Invite ${outsiders.length} people?`,
                description: one
                  ? 'This person is not in your organization. Invite them to add them to this workspace.'
                  : 'These people are not in your organization. Invite them to add them to this workspace.',
                children: (
                  <ul
                    ref={questionList}
                    className={styles.questionList}
                    aria-label="People to invite"
                  >
                    {outsiders.map((e, index) => (
                      <li key={e} className={styles.questionRow}>
                        <Typography.BodySmall className={styles.questionEmail}>
                          {e}
                        </Typography.BodySmall>
                        <Button.IconButton
                          name="X"
                          variant="bare"
                          size="22"
                          ariaLabel={`Remove ${e}`}
                          onClick={() => {
                            refocus.current = index
                            setEmails((current) => current.filter((c) => key(c) !== key(e)))
                          }}
                        />
                      </li>
                    ))}
                  </ul>
                ),
                primary: true,
                submit: 'Invite and add',
              }
            : null
        }
      >
        <div className={styles.addFields}>
          <PeopleField
            name="email"
            people={(candidates ?? []).map((p) => ({ value: p.email, person: p }))}
            currentUser={currentUser}
            placeholder={candidates?.length ? 'Search people or enter an email' : 'Enter an email'}
            value={emails}
            onChange={setEmails}
            acceptTyped={(text) => (EMAIL.test(text) ? text : null)}
            warning={(value) =>
              disabledKeys.has(key(value))
                ? 'Disabled by an external directory'
                : notFound.some((n) => key(n) === key(value))
                  ? 'Not in your organization'
                  : null
            }
          />
          <div className={styles.addField}>
            <Typography.BodySmallStrong as="span">Role</Typography.BodySmallStrong>
            <Picker
              ariaLabel="Role"
              announceValue
              fill
              name="role"
              options={ROLE_OPTIONS}
              value={role}
              onChange={setRole}
            />
          </div>
        </div>
        {/* Sent only once you choose to invite: the question stops the form before that. */}
        {outsiders.map((e) => (
          <input key={e} type="hidden" name="invite" value={e} />
        ))}
      </ActionDialog>
    </>
  )
}

// The server checks the address; this only tells an email from a search.
const EMAIL = /^[^\s@]+@[^\s@]+$/

/** Emails compare without case. */
const key = (email: string) => email.toLowerCase()

function addMembersDescription(
  candidates: PersonView[] | null,
  inviteMode: InviteModeView,
  canInvite: boolean,
) {
  if (canInvite) return 'Choose people or enter their email.'
  if (inviteMode !== 'none') {
    return candidates
      ? 'Choose people or enter their email. If a person has not signed in yet, ask an organization owner to invite them first.'
      : 'Enter the email of a member of your organization. To add someone new, ask an organization owner to invite them first.'
  }
  return candidates
    ? 'Choose people or enter their email. A person appears here after they sign in to Coral.'
    : 'Enter the email of a member of your organization. They must sign in to Coral before you can add them.'
}

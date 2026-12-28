/** @vitest-environment happy-dom */
import { EditionContext } from '@/lib/edition'
import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import type { ReactNode } from 'react'
import { useLoaderData, useLocation, type ActionFunction } from 'react-router'
import { afterEach, expect, it } from 'vitest'
import { renderRoute } from '@/test-support/route'
import { dismissAllToasts, ToastContainer } from '@/wax/components/toast'
import {
  OrganizationMembersPage,
  type OrganizationMembershipView,
} from './organization-members-page'
import type { ActionResult, InviteModeView, MemberState } from './types'

afterEach(() => {
  dismissAllToasts()
})

function WithToasts({ children }: { children: ReactNode }) {
  return (
    <>
      {children}
      <ToastContainer />
    </>
  )
}

function member(
  id: string,
  name: string,
  state: MemberState,
  role: OrganizationMembershipView['role'] = 'Member',
  flags: {
    canMakeCredentialLink?: boolean
    canChangeEmail?: boolean
    canRemove?: boolean
    isLastEnabledOwner?: boolean
    hasSignInCredential?: boolean
  } = {},
): OrganizationMembershipView {
  return {
    name: `organizationMemberships/${id}`,
    etag: id,
    profile: { user: `users/${id}`, name, email: `${id}@example.com`, local: false },
    role,
    state,
    upstreamDisabled: state === 'Disabled',
    canMakeCredentialLink: flags.canMakeCredentialLink,
    canChangeEmail: flags.canChangeEmail,
    canRemove: flags.canRemove,
    isLastEnabledOwner: flags.isLastEnabledOwner,
    hasSignInCredential: flags.hasSignInCredential,
    soleOwnerOf: [],
  }
}

const form = { csrf: 'test-csrf', requestId: '00000000-0000-4000-8000-0000000000aa' }

function LoadedMembersPage() {
  const memberships = useLoaderData<OrganizationMembershipView[]>()
  return (
    <OrganizationMembersPage
      inviteMode="none"
      memberships={memberships}
      candidates={[]}
      currentUser="users/ada"
      nextPage=""
      form={form}
    />
  )
}

function renderPage(
  inviteMode: InviteModeView,
  action?: ActionFunction,
  options: { canResendInvitation?: boolean; memberships?: OrganizationMembershipView[] } = {},
) {
  return renderRoute(
    <OrganizationMembersPage
      inviteMode={inviteMode}
      canResendInvitation={options.canResendInvitation}
      memberships={options.memberships ?? [member('ada', 'Ada', 'Enabled', 'Owner')]}
      candidates={[]}
      currentUser="users/ada"
      nextPage=""
      form={form}
    />,
    { entry: '/organization/members', action, wrapper: WithToasts },
  )
}

function listedNames() {
  return within(screen.getByRole('table', { name: 'Members' }))
    .queryAllByRole('button', { name: /^Actions for / })
    .map((button) => button.getAttribute('aria-label')?.slice('Actions for '.length))
}

it('shows Active in the Cloud members table and filter, with resend only for Invited members', async () => {
  const user = userEvent.setup()
  renderRoute(
    <EditionContext.Provider value={{ edition: 'enterprise', features: [], cloudManaged: true }}>
      <OrganizationMembersPage
        inviteMode="identity_provider"
        canResendInvitation
        memberships={[member('ada', 'Ada', 'Enabled'), member('ben', 'Ben', 'Invited')]}
        candidates={[]}
        currentUser="users/owner"
        nextPage=""
        form={form}
      />
    </EditionContext.Provider>,
  )
  expect(screen.getByRole('cell', { name: 'Active' })).toBeVisible()
  expect(screen.getByRole('cell', { name: 'Invited' })).toBeVisible()
  await user.click(screen.getByRole('button', { name: 'Actions for Ada' }))
  expect(screen.queryByRole('menuitem', { name: /Resend/ })).toBeNull()
  await user.keyboard('{Escape}')
  await user.click(screen.getByRole('button', { name: 'Actions for Ben' }))
  expect(await screen.findByRole('menuitem', { name: /Resend/ })).toBeVisible()
  await user.keyboard('{Escape}')
  await user.click(screen.getByRole('button', { name: 'Filter members by status: All statuses' }))
  await user.click(await screen.findByRole('menuitemradio', { name: 'Active' }))
  expect(listedNames()).toEqual(['Ada'])
})

// Catches: two States sharing one icon shape, the Members filter missing State,
// or a State option failing to narrow rows.
it('renders each State with its own icon shape and filters members by State', async () => {
  const memberships = [
    member('ada', 'Ada', 'Enabled', 'Owner'),
    member('ben', 'Ben', 'Invited'),
    member('cy', 'Cy', 'Not joined'),
    member('dee', 'Dee', 'Disabled'),
  ]
  renderRoute(
    <OrganizationMembersPage
      inviteMode="none"
      memberships={memberships}
      candidates={[]}
      currentUser="users/ada"
      nextPage=""
      form={form}
    />,
  )
  const table = within(screen.getByRole('table', { name: 'Members' }))
  const states: MemberState[] = ['Enabled', 'Invited', 'Not joined', 'Disabled']
  const shapes = states.map((state) => {
    const cell = table.getByRole('cell', { name: state })
    const svg = cell.querySelector('svg')
    expect(svg).toBeTruthy()
    return svg!.innerHTML
  })
  expect(new Set(shapes).size).toBe(states.length)

  const user = userEvent.setup()
  for (const [choice, expected] of [
    ['Invited', ['Ben']],
    ['Not joined', ['Cy']],
    ['Disabled', ['Dee']],
    ['Enabled', ['Ada']],
    ['All statuses', ['Ada', 'Ben', 'Cy', 'Dee']],
  ] as const) {
    await user.click(screen.getByRole('button', { name: /^Filter members by status:/ }))
    await user.click(await screen.findByRole('menuitemradio', { name: choice }))
    await waitFor(() => expect(listedNames()).toEqual(expected))
  }
})

// Catches: offering Invite, Add member, or the Invited filter when invite_mode is none.
it('hides Invite and Add member and offers Not joined rather than Invited when invite_mode is none', async () => {
  renderPage('none')
  expect(screen.queryByRole('button', { name: 'Invite' })).toBeNull()
  expect(screen.queryByRole('button', { name: 'Add member' })).toBeNull()
  const user = userEvent.setup()
  await user.click(screen.getByRole('button', { name: 'Filter members by status: All statuses' }))
  const choices = (await screen.findAllByRole('menuitemradio')).map((item) => item.textContent)
  expect(choices).toEqual(['All statuses', 'Enabled', 'Not joined', 'Disabled'])
})

// Catches: credential_link mode closing without showing the one-time Credential Link,
// losing focus on Copy link, losing the link on Escape or rolling-upgrade revalidation,
// or offering Not joined in the State filter.
it('shows the Credential Link once with a copy button in credential_link mode', async () => {
  const link = 'https://coral.example.com/oauth/credential?token=one-time'
  const submitted: { intent: FormDataEntryValue | null; email: FormDataEntryValue | null }[] = []
  let mode: InviteModeView = 'credential_link'

  renderRoute(
    () => (
      <OrganizationMembersPage
        inviteMode={mode}
        memberships={[member('ada', 'Ada', 'Enabled', 'Owner')]}
        candidates={[]}
        currentUser="users/ada"
        nextPage=""
        form={form}
      />
    ),
    {
      entry: '/organization/members',
      wrapper: WithToasts,
      action: async ({ request }) => {
        const data = await request.formData()
        submitted.push({ intent: data.get('intent'), email: data.get('email') })
        // Even if revalidation hits an older Coral Instance (invite_mode -> none),
        // the one-time link must stay visible until closed.
        mode = 'none'
        return { error: null, credential: link, message: 'Member invited.' }
      },
    },
  )

  const user = userEvent.setup()
  await user.click(screen.getByRole('button', { name: 'Filter members by status: All statuses' }))
  const choices = (await screen.findAllByRole('menuitemradio')).map((item) => item.textContent)
  expect(choices).toEqual(['All statuses', 'Enabled', 'Invited', 'Disabled'])
  await user.keyboard('{Escape}')

  await user.click(screen.getByRole('button', { name: 'Invite' }))
  const dialog = await screen.findByRole('dialog', { name: 'Invite member' })
  expect(
    within(dialog).getByText(
      'Enter their email to create a one-time link for setting their password.',
    ),
  ).toBeTruthy()
  const submit = within(dialog).getByRole('button', { name: 'Invite' })
  expect(submit).toBeDisabled()

  await user.type(within(dialog).getByLabelText('Email'), 'ben@example.com')
  expect(submit).toBeEnabled()
  await user.click(submit)

  const linkDialog = await screen.findByRole('dialog', { name: 'Save the one-time link' })
  expect(submitted).toEqual([{ intent: 'inviteOrganizationMember', email: 'ben@example.com' }])
  expect(within(linkDialog).getByText(link)).toBeTruthy()
  const copyButton = within(linkDialog).getByRole('button', { name: 'Copy link' })
  expect(document.activeElement).toBe(copyButton)

  // Escape must not dismiss a one-time link before the owner saves it.
  await user.keyboard('{Escape}')
  expect(screen.getByRole('dialog', { name: 'Save the one-time link' })).toBe(linkDialog)

  await user.click(copyButton)
  expect(await navigator.clipboard.readText()).toBe(link)
  expect(within(linkDialog).getByRole('button', { name: 'Copy link: copied' })).toBeTruthy()

  await user.click(within(linkDialog).getByRole('button', { name: 'Close' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
})

// Catches: plain identity_provider mode claiming Coral sends an invite/link,
// showing Invited instead of Not joined in the State filter, or directory-backed
// identity_provider mode losing Invite copy.
it.each([
  {
    label: 'plain identity_provider pre-addition',
    canResendInvitation: false,
    expectedStates: ['All statuses', 'Enabled', 'Not joined', 'Disabled'],
    buttonName: 'Add member',
    absentButtonName: 'Invite',
    dialogTitle: 'Add member',
    submitName: 'Add member',
    description:
      "Enter their email address. This doesn't send an email—they'll join when they sign in through your identity provider.",
    expectedMode: 'add',
    toastMessage: 'Member added.',
  },
  {
    label: 'directory-backed identity_provider invitation',
    canResendInvitation: true,
    expectedStates: ['All statuses', 'Enabled', 'Invited', 'Disabled'],
    buttonName: 'Invite',
    absentButtonName: 'Add member',
    dialogTitle: 'Invite member',
    submitName: 'Invite',
    description: 'Enter their email address.',
    expectedMode: null,
    toastMessage: 'Member invited.',
  },
])(
  'uses honest copy and closes without a link in $label mode',
  async ({
    canResendInvitation,
    expectedStates,
    buttonName,
    absentButtonName,
    dialogTitle,
    submitName,
    description,
    expectedMode,
    toastMessage,
  }) => {
    const submitted: {
      intent: FormDataEntryValue | null
      mode: FormDataEntryValue | null
      email: FormDataEntryValue | null
    }[] = []
    renderPage(
      'identity_provider',
      async ({ request }) => {
        const data = await request.formData()
        submitted.push({
          intent: data.get('intent'),
          mode: data.get('mode'),
          email: data.get('email'),
        })
        return { error: null, credential: null, message: toastMessage }
      },
      { canResendInvitation },
    )

    const user = userEvent.setup()
    expect(screen.queryByRole('button', { name: absentButtonName })).toBeNull()
    await user.click(screen.getByRole('button', { name: 'Filter members by status: All statuses' }))
    const choices = (await screen.findAllByRole('menuitemradio')).map((item) => item.textContent)
    expect(choices).toEqual(expectedStates)
    await user.keyboard('{Escape}')

    await user.click(screen.getByRole('button', { name: buttonName }))
    const dialog = await screen.findByRole('dialog', { name: dialogTitle })
    expect(within(dialog).getByText(description)).toBeTruthy()
    await user.type(within(dialog).getByLabelText('Email'), 'ben@example.com')
    await user.click(within(dialog).getByRole('button', { name: submitName }))

    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
    expect(submitted).toEqual([
      { intent: 'inviteOrganizationMember', mode: expectedMode, email: 'ben@example.com' },
    ])
    expect(await screen.findByText(toastMessage)).toBeTruthy()
    expect(screen.queryByRole('button', { name: /Copy link/ })).toBeNull()
  },
)

// Catches: hiding the Invited filter option in plain identity_provider mode when a row
// still carries the Invited state.
it('keeps Invited in the State filter when a row has that state in plain identity_provider mode', async () => {
  renderPage('identity_provider', undefined, {
    canResendInvitation: false,
    memberships: [member('ada', 'Ada', 'Enabled', 'Owner'), member('ben', 'Ben', 'Invited')],
  })
  const user = userEvent.setup()
  await user.click(screen.getByRole('button', { name: 'Filter members by status: All statuses' }))
  const choices = (await screen.findAllByRole('menuitemradio')).map((item) => item.textContent)
  expect(choices).toEqual(['All statuses', 'Enabled', 'Invited', 'Not joined', 'Disabled'])
})

// Catches: a held-email refusal or a missing Credential Link closing the dialog
// or clearing what the owner typed.
it.each([
  [
    'a member already holds the email',
    {
      error: 'Ada already uses this email address. Enter a different email address.',
    },
    'Ada already uses this email address. Enter a different email address.',
  ],
  [
    'credential_link mode returns no one-time link',
    { error: null, credential: null, message: 'Member invited.' },
    "Couldn't create a one-time link. Remove this member and invite them again.",
  ],
] as const)(
  'keeps the Invite dialog open and shows the error when %s',
  async (_, response, expectedError) => {
    renderPage('credential_link', async () => response)

    const user = userEvent.setup()
    await user.click(screen.getByRole('button', { name: 'Invite' }))
    const dialog = await screen.findByRole('dialog', { name: 'Invite member' })
    const email = within(dialog).getByLabelText('Email') as HTMLInputElement
    await user.type(email, 'ada@example.com')
    await user.click(within(dialog).getByRole('button', { name: 'Invite' }))

    expect(await within(dialog).findByText(expectedError)).toBeTruthy()
    expect(email.value).toBe('ada@example.com')
  },
)

// Catches: showing `Resend invitation` when `canResendInvitation` is false or on
// rows that are not `Invited`, opening a dialog instead of submitting directly,
// reusing `requestId` across resends, or failing to surface 429 rate-limit copy
// and resend confirmation.
it('offers Resend invitation only on Invited rows when enabled and submits directly', async () => {
  const memberships = [
    member('ada', 'Ada', 'Enabled', 'Owner'),
    member('ben', 'Ben', 'Invited'),
    member('cy', 'Cy', 'Not joined'),
    member('dee', 'Dee', 'Disabled'),
  ]
  const user = userEvent.setup()

  const withoutResend = renderRoute(
    <OrganizationMembersPage
      inviteMode="identity_provider"
      canResendInvitation={false}
      memberships={memberships}
      candidates={[]}
      currentUser="users/ada"
      nextPage=""
      form={form}
    />,
    { entry: '/organization/members', wrapper: WithToasts },
  )
  await user.click(screen.getByRole('button', { name: 'Actions for Ben' }))
  expect((await screen.findAllByRole('menuitem')).map((item) => item.textContent)).toEqual([
    'Change role',
    'Remove from organization',
  ])
  withoutResend.unmount()

  const submitted: {
    intent: FormDataEntryValue | null
    name: FormDataEntryValue | null
    requestId: FormDataEntryValue | null
    csrf: FormDataEntryValue | null
  }[] = []
  let failWithRateLimit = true

  renderRoute(
    <OrganizationMembersPage
      inviteMode="identity_provider"
      canResendInvitation
      memberships={memberships}
      candidates={[]}
      currentUser="users/ada"
      nextPage=""
      form={form}
    />,
    {
      entry: '/organization/members',
      wrapper: WithToasts,
      action: async ({ request }) => {
        const data = await request.formData()
        submitted.push({
          intent: data.get('intent'),
          name: data.get('name'),
          requestId: data.get('requestId'),
          csrf: data.get('csrf'),
        })
        if (failWithRateLimit) {
          failWithRateLimit = false
          return {
            error: 'The external directory has too many requests. Wait a moment. Then try again.',
          }
        }
        return { error: null, message: 'Invitation resent.' }
      },
    },
  )

  for (const label of ['Actions for Ada', 'Actions for Cy', 'Actions for Dee']) {
    await user.click(screen.getByRole('button', { name: label }))
    expect((await screen.findAllByRole('menuitem')).map((item) => item.textContent)).toEqual([
      'Change role',
      'Remove from organization',
    ])
    await user.keyboard('{Escape}')
  }

  await user.click(screen.getByRole('button', { name: 'Actions for Ben' }))
  expect((await screen.findAllByRole('menuitem')).map((item) => item.textContent)).toEqual([
    'Resend invitation',
    'Change role',
    'Remove from organization',
  ])
  await user.click(screen.getByRole('menuitem', { name: 'Resend invitation' }))
  expect(screen.queryByRole('dialog')).toBeNull()
  expect(
    await screen.findByText(
      'The external directory has too many requests. Wait a moment. Then try again.',
    ),
  ).toBeTruthy()

  await user.click(screen.getByRole('button', { name: 'Actions for Ben' }))
  await user.click(await screen.findByRole('menuitem', { name: 'Resend invitation' }))
  expect(await screen.findByText('Invitation resent.')).toBeTruthy()
  await waitFor(() =>
    expect(
      screen.queryByText(
        'The external directory has too many requests. Wait a moment. Then try again.',
      ),
    ).toBeNull(),
  )

  expect(submitted).toHaveLength(2)
  expect(submitted[0]).toMatchObject({
    intent: 'resendOrganizationMemberInvitation',
    name: 'organizationMemberships/ben',
    csrf: 'test-csrf',
  })
  expect(submitted[1]).toMatchObject({
    intent: 'resendOrganizationMemberInvitation',
    name: 'organizationMemberships/ben',
    csrf: 'test-csrf',
  })
  expect(typeof submitted[0]!.requestId).toBe('string')
  expect(submitted[0]!.requestId).not.toBe('')
  expect(submitted[1]!.requestId).not.toBe(submitted[0]!.requestId)
})

it('offers both password options when an older server omits the credential flag', async () => {
  const user = userEvent.setup()
  renderRoute(
    <OrganizationMembersPage
      inviteMode="credential_link"
      memberships={[member('ben', 'Ben', 'Enabled', 'Member', { canMakeCredentialLink: true })]}
      candidates={[]}
      currentUser="users/ada"
      nextPage=""
      form={form}
    />,
    { entry: '/organization/members' },
  )
  await user.click(screen.getByRole('button', { name: 'Actions for Ben' }))
  await user.click(await screen.findByRole('menuitem', { name: 'Set or reset password' }))
  const dialog = within(await screen.findByRole('dialog', { name: 'Set or reset password' }))
  expect(
    dialog.getByText(/Create a one-time link for Ben to set or reset their password\./),
  ).toBeVisible()
  expect(dialog.queryByText(/current password/i)).toBeNull()
})

// Catches: showing password links on ineligible rows, issuing a link without
// confirming first, showing or omitting the existing-password notice on the
// wrong branch, losing the revealed link on Escape or revalidation, or minting
// a second requestId on retry / reusing one across separate opens.
it('distinguishes password reset from setup and reveals the one-time link safely', async () => {
  const link = 'https://coral.example.com/oauth/credential?token=reissued'
  let rows = [
    member('ada', 'Ada', 'Enabled', 'Owner', {
      canMakeCredentialLink: true,
      hasSignInCredential: true,
    }),
    member('ben', 'Ben', 'Not joined', 'Member', {
      canMakeCredentialLink: true,
      hasSignInCredential: true,
    }),
    member('cy', 'Cy', 'Invited', 'Member', {
      canMakeCredentialLink: true,
      hasSignInCredential: false,
    }),
    member('dee', 'Dee', 'Enabled', 'Member', {
      canMakeCredentialLink: false,
      hasSignInCredential: false,
    }),
  ]
  const submitted: {
    intent: FormDataEntryValue | null
    name: FormDataEntryValue | null
    requestId: FormDataEntryValue | null
    csrf: FormDataEntryValue | null
  }[] = []
  let nextResponse: ActionResult = {
    error: null,
    credential: link,
    message: 'New link created.',
  }

  renderRoute(<LoadedMembersPage />, {
    entry: '/organization/members',
    wrapper: WithToasts,
    loader: () => rows,
    action: async ({ request }) => {
      const data = await request.formData()
      submitted.push({
        intent: data.get('intent'),
        name: data.get('name'),
        requestId: data.get('requestId'),
        csrf: data.get('csrf'),
      })
      if (!nextResponse.error && nextResponse.credential) {
        // Even if revalidation drops the target row, the one-time link must stay visible.
        rows = rows.filter((row) => row.name !== data.get('name'))
      }
      return nextResponse
    },
  })

  const user = userEvent.setup()

  // Ineligible member (e.g. joined IdP user or email-only post-move user) has no password link action.
  await user.click(await screen.findByRole('button', { name: 'Actions for Dee' }))
  expect((await screen.findAllByRole('menuitem')).map((item) => item.textContent)).toEqual([
    'Change role',
    'Remove from organization',
  ])
  await user.keyboard('{Escape}')

  // Self with an existing password: mentions your current password and cancels cleanly without submitting.
  await user.click(screen.getByRole('button', { name: 'Actions for Ada' }))
  await user.click(await screen.findByRole('menuitem', { name: 'Reset password' }))
  const selfConfirm = await screen.findByRole('dialog', { name: 'Reset password' })
  expect(submitted).toHaveLength(0)
  expect(within(selfConfirm).getByText(/Previous links stop working right away\./)).toBeTruthy()
  expect(
    within(selfConfirm).getByText(/Your current password works until you choose a new one\./),
  ).toBeTruthy()
  await user.click(within(selfConfirm).getByRole('button', { name: 'Cancel' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  expect(submitted).toHaveLength(0)

  // Invited user without a password yet: omits the existing-password sentence.
  await user.click(screen.getByRole('button', { name: 'Actions for Cy' }))
  await user.click(await screen.findByRole('menuitem', { name: 'Set up password' }))
  const invitedConfirm = await screen.findByRole('dialog', { name: 'Set up password' })
  expect(within(invitedConfirm).getByText(/Previous links stop working right away\./)).toBeTruthy()
  expect(
    within(invitedConfirm).getByText(/Create a one-time link for Cy to set their password\./),
  ).toBeTruthy()
  expect(within(invitedConfirm).queryByText(/current password/i)).toBeNull()

  // Refusal keeps the confirmation open and retrying inside it reuses the same requestId.
  nextResponse = {
    error: 'Coral could not make a new link. Coral is not available.',
  }
  await user.click(within(invitedConfirm).getByRole('button', { name: 'Create one-time link' }))
  expect(
    await within(invitedConfirm).findByText(
      'Coral could not make a new link. Coral is not available.',
    ),
  ).toBeTruthy()

  // Missing credential in a non-error response also stays open with recovery guidance.
  nextResponse = { error: null, credential: null, message: 'New link created.' }
  await user.click(within(invitedConfirm).getByRole('button', { name: 'Create one-time link' }))
  expect(
    await within(invitedConfirm).findByText(
      "Couldn't create the link. Close this dialog and try again.",
    ),
  ).toBeTruthy()
  expect(submitted).toHaveLength(2)
  expect(submitted[1]!.requestId).toBe(submitted[0]!.requestId)
  await user.click(within(invitedConfirm).getByRole('button', { name: 'Cancel' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())

  // Member with an existing password: mentions their current password, submits fresh requestId,
  // reveals the one-time link with focus on Copy link, blocks Escape, and survives revalidation.
  nextResponse = { error: null, credential: link, message: 'New link created.' }
  await user.click(screen.getByRole('button', { name: 'Actions for Ben' }))
  await user.click(await screen.findByRole('menuitem', { name: 'Reset password' }))
  const memberConfirm = await screen.findByRole('dialog', { name: 'Reset password' })
  expect(
    within(memberConfirm).getByText(/Create a one-time link for Ben to reset their password\./),
  ).toBeTruthy()
  expect(
    within(memberConfirm).getByText(/Their current password works until they choose a new one\./),
  ).toBeTruthy()
  await user.click(within(memberConfirm).getByRole('button', { name: 'Create one-time link' }))

  const linkDialog = await screen.findByRole('dialog', { name: 'Save the one-time link' })
  // Revalidation has already removed Ben's row from the table behind the open dialog.
  await waitFor(() =>
    expect(screen.queryByRole('button', { name: 'Actions for Ben', hidden: true })).toBeNull(),
  )
  expect(screen.getByRole('button', { name: 'Actions for Ada', hidden: true })).toBeTruthy()
  expect(submitted).toHaveLength(3)
  expect(submitted[2]).toMatchObject({
    intent: 'makeCredentialLink',
    name: 'organizationMemberships/ben',
    csrf: 'test-csrf',
  })
  expect(typeof submitted[2]!.requestId).toBe('string')
  expect(submitted[2]!.requestId).not.toBe('')
  expect(submitted[2]!.requestId).not.toBe(submitted[0]!.requestId)

  expect(within(linkDialog).getByText(link)).toBeTruthy()
  expect(
    within(linkDialog).getByText(/Share it so they can set or reset their password\./),
  ).toBeTruthy()
  const copyButton = within(linkDialog).getByRole('button', { name: 'Copy link' })
  expect(document.activeElement).toBe(copyButton)

  await user.keyboard('{Escape}')
  expect(screen.getByRole('dialog', { name: 'Save the one-time link' })).toBe(linkDialog)

  await user.click(copyButton)
  expect(await navigator.clipboard.readText()).toBe(link)
  expect(within(linkDialog).getByRole('button', { name: 'Copy link: copied' })).toBeTruthy()

  await user.click(within(linkDialog).getByRole('button', { name: 'Close' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  expect(screen.queryByRole('button', { name: 'Actions for Ben' })).toBeNull()
  expect(screen.getByRole('button', { name: 'Actions for Ada' })).toBeTruthy()

  // Self-issued link reveal addresses the owner directly in second person.
  await user.click(screen.getByRole('button', { name: 'Actions for Ada' }))
  await user.click(await screen.findByRole('menuitem', { name: 'Reset password' }))
  const selfConfirmAgain = await screen.findByRole('dialog', { name: 'Reset password' })
  await user.click(within(selfConfirmAgain).getByRole('button', { name: 'Create one-time link' }))
  const selfLinkDialog = await screen.findByRole('dialog', { name: 'Save the one-time link' })
  expect(within(selfLinkDialog).getByText(/Open it to set or reset your password\./)).toBeTruthy()
  await user.click(within(selfLinkDialog).getByRole('button', { name: 'Close' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
})

// Catches: offering Change email when canChangeEmail is false (after a move to
// an identity provider), allowing blank/unchanged submissions, dropping etag,
// closing or wiping input on a named-holder EMAIL_HELD refusal, or hiding the
// confirmation toast after a successful email change.
it('offers Change email only when allowed, surfaces named-holder refusal, and submits etag', async () => {
  const memberships = [
    member('ada', 'Ada', 'Enabled', 'Owner', {
      canMakeCredentialLink: true,
      hasSignInCredential: true,
    }),
    member('ben', 'Ben', 'Not joined', 'Member', {
      canMakeCredentialLink: true,
      hasSignInCredential: true,
    }),
  ]
  const user = userEvent.setup()

  // After a move to an identity provider, password reset stays available to unjoined password
  // holders, while Change email does not appear for anyone.
  const withoutEmailChange = renderRoute(
    <OrganizationMembersPage
      inviteMode="none"
      canChangeEmail={false}
      memberships={memberships}
      candidates={[]}
      currentUser="users/ada"
      nextPage=""
      form={form}
    />,
    { entry: '/organization/members', wrapper: WithToasts },
  )
  await user.click(screen.getByRole('button', { name: 'Actions for Ben' }))
  expect((await screen.findAllByRole('menuitem')).map((item) => item.textContent)).toEqual([
    'Reset password',
    'Change role',
    'Remove from organization',
  ])
  withoutEmailChange.unmount()

  const submitted: {
    intent: FormDataEntryValue | null
    name: FormDataEntryValue | null
    etag: FormDataEntryValue | null
    email: FormDataEntryValue | null
    csrf: FormDataEntryValue | null
  }[] = []
  let failHeld = true

  renderRoute(
    <OrganizationMembersPage
      inviteMode="credential_link"
      canChangeEmail
      memberships={memberships}
      candidates={[]}
      currentUser="users/ada"
      nextPage=""
      form={form}
    />,
    {
      entry: '/organization/members',
      wrapper: WithToasts,
      action: async ({ request }) => {
        const data = await request.formData()
        submitted.push({
          intent: data.get('intent'),
          name: data.get('name'),
          etag: data.get('etag'),
          email: data.get('email'),
          csrf: data.get('csrf'),
        })
        if (failHeld) {
          failHeld = false
          return {
            error: 'Ada already uses this email address. Enter a different email address.',
          }
        }
        return { error: null, message: 'Email changed.' }
      },
    },
  )

  // Self dialog uses second-person title and allows a case-only edit.
  await user.click(screen.getByRole('button', { name: 'Actions for Ada' }))
  expect((await screen.findAllByRole('menuitem')).map((item) => item.textContent)).toEqual([
    'Reset password',
    'Change email',
    'Change role',
    'Remove from organization',
  ])
  await user.click(screen.getByRole('menuitem', { name: 'Change email' }))
  const selfDialog = await screen.findByRole('dialog', { name: 'Change your email' })
  const selfEmail = within(selfDialog).getByLabelText('Email') as HTMLInputElement
  const selfSave = within(selfDialog).getByRole('button', { name: 'Save email' })
  expect(selfEmail.value).toBe('ada@example.com')
  expect(selfSave).toBeDisabled()
  await user.clear(selfEmail)
  await user.type(selfEmail, 'Ada@example.com')
  expect(selfSave).toBeEnabled()
  await user.click(within(selfDialog).getByRole('button', { name: 'Cancel' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())

  // Another member: starts disabled when unchanged or blank, keeps input on
  // named-holder refusal, then closes with toast on success.
  await user.click(screen.getByRole('button', { name: 'Actions for Ben' }))
  await user.click(await screen.findByRole('menuitem', { name: 'Change email' }))
  const dialog = await screen.findByRole('dialog', { name: "Change Ben's email" })
  const email = within(dialog).getByLabelText('Email') as HTMLInputElement
  const save = within(dialog).getByRole('button', { name: 'Save email' })
  expect(email.value).toBe('ben@example.com')
  expect(save).toBeDisabled()

  await user.clear(email)
  expect(save).toBeDisabled()

  await user.type(email, 'ada@example.com')
  expect(save).toBeEnabled()
  await user.click(save)

  expect(
    await within(dialog).findByText(
      'Ada already uses this email address. Enter a different email address.',
    ),
  ).toBeTruthy()
  expect(email.value).toBe('ada@example.com')

  await user.clear(email)
  await user.type(email, 'ben.updated@example.com')
  await user.click(save)

  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  expect(await screen.findByText('Email changed.')).toBeTruthy()
  expect(submitted).toEqual([
    {
      intent: 'changeOrganizationMemberEmail',
      name: 'organizationMemberships/ben',
      etag: 'ben',
      email: 'ada@example.com',
      csrf: 'test-csrf',
    },
    {
      intent: 'changeOrganizationMemberEmail',
      name: 'organizationMemberships/ben',
      etag: 'ben',
      email: 'ben.updated@example.com',
      csrf: 'test-csrf',
    },
  ])
})

// Catches: local fallback sorting interleaving unnamed members with named members
// or failing to reorder columns when `list` is omitted.
it('sorts named members A–Z before unnamed members in local-fallback mode', async () => {
  const memberships = [
    member('brad', '', 'Invited', 'Owner'),
    member('saul', 'Saúl Hernandez', 'Enabled', 'Owner'),
    member('anna', '', 'Invited', 'Member'),
    member('alberto', 'Alberto Morabito', 'Enabled', 'Member'),
  ]
  renderRoute(
    <OrganizationMembersPage
      inviteMode="credential_link"
      memberships={memberships}
      candidates={[]}
      currentUser="users/saul"
      nextPage="next-token"
      form={form}
    />,
    { entry: '/organization/members' },
  )

  expect(listedNames()).toEqual([
    'Alberto Morabito',
    'Saúl Hernandez',
    'anna@example.com',
    'brad@example.com',
  ])

  const user = userEvent.setup()
  await user.click(screen.getByRole('button', { name: 'Sort by name' }))
  expect(listedNames()).toEqual([
    'Saúl Hernandez',
    'Alberto Morabito',
    'brad@example.com',
    'anna@example.com',
  ])

  await user.click(screen.getByRole('button', { name: 'Sort by role' }))
  expect(listedNames()).toEqual([
    'Saúl Hernandez',
    'brad@example.com',
    'Alberto Morabito',
    'anna@example.com',
  ])
})

function LocationSearch() {
  return <output data-testid="location-search">{useLocation().search}</output>
}

// Catches: server-backed list mode re-sorting rows locally instead of preserving
// server order, losing active params on Next members, or failing to update URL
// search params (and clear `page`) when a sort heading is clicked.
it('preserves server order, keeps params on Next members, and updates URL on sort clicks', async () => {
  const memberships = [
    member('saul', 'Saúl Hernandez', 'Enabled', 'Owner'),
    member('alberto', 'Alberto Morabito', 'Enabled', 'Member'),
  ]
  renderRoute(
    <>
      <LocationSearch />
      <OrganizationMembersPage
        inviteMode="credential_link"
        memberships={memberships}
        candidates={[]}
        currentUser="users/saul"
        nextPage="next-token"
        list={{
          column: 'email',
          direction: 'descending',
          role: 'Owner',
          state: 'all',
          query: '',
          serverApplied: true,
        }}
        form={form}
      />
    </>,
    { entry: '/organization/members?sort=email&dir=desc&role=owner&page=p1' },
  )

  // Server order is preserved verbatim (Saúl first, even though Alberto sorts first A–Z).
  expect(listedNames()).toEqual(['Saúl Hernandez', 'Alberto Morabito'])
  expect(screen.getByRole('link', { name: 'Next page' })).toHaveAttribute(
    'href',
    '/organization/members?sort=email&dir=desc&role=owner&page=next-token',
  )

  const user = userEvent.setup()
  await user.click(screen.getByRole('button', { name: 'Sort by role' }))
  expect(screen.getByTestId('location-search')).toHaveTextContent('?sort=role&role=owner')
})

// Catches: applying page-level canChangeEmail to directory-managed rows in a
// mixed Built-in Sign-in organization, or blocking Set up password for a
// directory-provisioned member when invite_mode is none.
it('gates Change email per row in a mixed Built-in Sign-in table and offers Set up password when invite_mode is none', async () => {
  const memberships = [
    member('local', 'Local Member', 'Enabled', 'Member', {
      canMakeCredentialLink: true,
      canChangeEmail: true,
      canRemove: true,
      hasSignInCredential: true,
    }),
    member('managed', 'Managed Member', 'Not joined', 'Member', {
      canMakeCredentialLink: true,
      canChangeEmail: false,
      canRemove: false,
      hasSignInCredential: false,
    }),
  ]
  renderRoute(
    <OrganizationMembersPage
      inviteMode="none"
      canChangeEmail
      memberships={memberships}
      candidates={[]}
      currentUser="users/owner"
      nextPage=""
      form={form}
    />,
    { entry: '/organization/members', wrapper: WithToasts },
  )

  const user = userEvent.setup()
  await user.click(screen.getByRole('button', { name: 'Actions for Local Member' }))
  expect(await screen.findByRole('menuitem', { name: 'Change email' })).toBeVisible()
  expect(screen.getByRole('menuitem', { name: 'Reset password' })).toBeVisible()
  await user.keyboard('{Escape}')

  await user.click(screen.getByRole('button', { name: 'Actions for Managed Member' }))
  expect(await screen.findByRole('menuitem', { name: 'Set up password' })).toBeVisible()
  expect(screen.queryByRole('menuitem', { name: 'Change email' })).toBeNull()
})

// Catches: hiding Remove from organization on active directory-managed members,
// allowing clicks on it, failing to explain the directory suspension rule
// accessibly (WCAG 1.4.1), misclassifying an active directory-managed owner
// when 2+ enabled owners exist, or showing the directory-suspension message on
// the sole enabled organization owner or a suspended member.
it('disables Remove from organization with directory-suspension copy until suspended while keeping sole-owner handling intact', async () => {
  const suspensionReason = 'To remove this member, suspend them in your directory first.'
  const user = userEvent.setup()

  // Two enabled owners: an active directory-managed owner and an active
  // directory-managed member are both blocked by the directory; a suspended
  // directory-managed member can be removed.
  const twoOwners = renderRoute(
    <OrganizationMembersPage
      inviteMode="none"
      memberships={[
        member('ownerLocal', 'Local Owner', 'Enabled', 'Owner', {
          canRemove: true,
          isLastEnabledOwner: false,
        }),
        member('ownerManaged', 'Managed Owner', 'Enabled', 'Owner', {
          canRemove: false,
          isLastEnabledOwner: false,
        }),
        member('memberManaged', 'Managed Member', 'Enabled', 'Member', {
          canRemove: false,
          isLastEnabledOwner: false,
        }),
        member('memberSuspended', 'Suspended Member', 'Disabled', 'Member', {
          canRemove: true,
          isLastEnabledOwner: false,
        }),
      ]}
      candidates={[]}
      currentUser="users/ownerLocal"
      nextPage=""
      form={form}
    />,
    { entry: '/organization/members', wrapper: WithToasts },
  )

  for (const label of ['Actions for Managed Owner', 'Actions for Managed Member']) {
    await user.click(screen.getByRole('button', { name: label }))
    const remove = await screen.findByRole('menuitem', { name: 'Remove from organization' })
    expect(remove).toHaveAttribute('aria-disabled', 'true')
    expect(remove).toHaveAccessibleDescription(suspensionReason)
    expect(screen.getByText(suspensionReason)).toBeVisible()
    await user.click(remove)
    expect(screen.queryByRole('dialog')).toBeNull()
    await user.keyboard('{Escape}')
  }

  // Once suspended, Remove from organization is enabled and opens the dialog.
  await user.click(screen.getByRole('button', { name: 'Actions for Suspended Member' }))
  const suspendedRemove = await screen.findByRole('menuitem', {
    name: 'Remove from organization',
  })
  expect(suspendedRemove).not.toHaveAttribute('aria-disabled', 'true')
  expect(screen.queryByText(suspensionReason)).toBeNull()
  await user.click(suspendedRemove)
  expect(await screen.findByRole('dialog', { name: 'Remove from organization' })).toBeVisible()
  twoOwners.unmount()

  // Sole enabled organization owner (canRemove: false, isLastEnabledOwner: true)
  // keeps existing last-enabled-owner handling rather than showing directory copy.
  renderRoute(
    <OrganizationMembersPage
      inviteMode="credential_link"
      memberships={[
        member('soleOwner', 'Sole Owner', 'Enabled', 'Owner', {
          canRemove: false,
          isLastEnabledOwner: true,
        }),
      ]}
      candidates={[]}
      currentUser="users/soleOwner"
      nextPage=""
      form={form}
    />,
    { entry: '/organization/members', wrapper: WithToasts },
  )
  await user.click(screen.getByRole('button', { name: 'Actions for Sole Owner' }))
  const soleOwnerRemove = await screen.findByRole('menuitem', {
    name: 'Remove from organization',
  })
  expect(soleOwnerRemove).not.toHaveAttribute('aria-disabled', 'true')
  expect(screen.queryByText(suspensionReason)).toBeNull()
})

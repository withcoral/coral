/** @vitest-environment happy-dom */
import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import type { ReactNode } from 'react'
import type { ActionFunction } from 'react-router'
import { afterEach, expect, it } from 'vitest'
import { renderRoute } from '@/test-support/route'
import { dismissAllToasts, ToastContainer } from '@/wax/components/toast'
import {
  OrganizationMembersPage,
  type OrganizationMembershipView,
} from './organization-members-page'
import type { InviteModeView, MemberState } from './types'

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
): OrganizationMembershipView {
  return {
    name: `organizationMemberships/${id}`,
    etag: id,
    profile: { user: `users/${id}`, name, email: `${id}@example.com`, local: false },
    role,
    state,
    upstreamDisabled: state === 'Disabled',
    soleOwnerOf: [],
  }
}

const form = { csrf: 'test-csrf', requestId: '00000000-0000-4000-8000-0000000000aa' }

function renderPage(inviteMode: InviteModeView, action?: ActionFunction) {
  return renderRoute(
    <OrganizationMembersPage
      inviteMode={inviteMode}
      memberships={[member('ada', 'Ada', 'Enabled', 'Owner')]}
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
    ['All states', ['Ada', 'Ben', 'Cy', 'Dee']],
  ] as const) {
    await user.click(screen.getByRole('button', { name: /^Filter members by state:/ }))
    await user.click(await screen.findByRole('menuitemradio', { name: choice }))
    await waitFor(() => expect(listedNames()).toEqual(expected))
  }
})

// Catches: offering Invite or the Invited filter when invite_mode is none.
it('hides Invite and offers Not joined rather than Invited when invite_mode is none', async () => {
  renderPage('none')
  expect(screen.queryByRole('button', { name: 'Invite' })).toBeNull()
  const user = userEvent.setup()
  await user.click(screen.getByRole('button', { name: 'Filter members by state: All states' }))
  const choices = (await screen.findAllByRole('menuitemradio')).map((item) => item.textContent)
  expect(choices).toEqual(['All states', 'Enabled', 'Not joined', 'Disabled'])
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
  await user.click(screen.getByRole('button', { name: 'Filter members by state: All states' }))
  const choices = (await screen.findAllByRole('menuitemradio')).map((item) => item.textContent)
  expect(choices).toEqual(['All states', 'Enabled', 'Invited', 'Disabled'])
  await user.keyboard('{Escape}')

  await user.click(screen.getByRole('button', { name: 'Invite' }))
  const dialog = await screen.findByRole('dialog', { name: 'Invite member' })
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

// Catches: identity_provider mode leaving the dialog open, showing a link, or
// dropping the confirmation after inviting.
it('closes the dialog with confirmation and shows no link in identity_provider mode', async () => {
  renderPage('identity_provider', async () => ({
    error: null,
    credential: null,
    message: 'Member invited.',
  }))

  const user = userEvent.setup()
  await user.click(screen.getByRole('button', { name: 'Invite' }))
  const dialog = await screen.findByRole('dialog', { name: 'Invite member' })
  await user.type(within(dialog).getByLabelText('Email'), 'ben@example.com')
  await user.click(within(dialog).getByRole('button', { name: 'Invite' }))

  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  expect(await screen.findByText('Member invited.')).toBeTruthy()
  expect(screen.queryByRole('button', { name: /Copy link/ })).toBeNull()
})

// Catches: a held-email refusal or a missing Credential Link closing the dialog
// or clearing what the owner typed.
it.each([
  [
    'a member already holds the email',
    {
      error: 'Ada already uses this email address. Enter a different email address.',
      credential: null,
    },
    'Ada already uses this email address. Enter a different email address.',
  ],
  [
    'credential_link mode returns no one-time link',
    { error: null, credential: null, message: 'Member invited.' },
    'Remove this member, then invite them again.',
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
            error:
              'The external directory received too many requests. Wait a moment. Then try again.',
            credential: null,
          }
        }
        return { error: null, credential: null, message: 'Invitation resent.' }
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
      'The external directory received too many requests. Wait a moment. Then try again.',
    ),
  ).toBeTruthy()

  await user.click(screen.getByRole('button', { name: 'Actions for Ben' }))
  await user.click(await screen.findByRole('menuitem', { name: 'Resend invitation' }))
  expect(await screen.findByText('Invitation resent.')).toBeTruthy()
  await waitFor(() =>
    expect(
      screen.queryByText(
        'The external directory received too many requests. Wait a moment. Then try again.',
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

import { Code, ConnectError } from '@connectrpc/connect'
import { beforeEach, expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import {
  OrganizationMembershipOrder,
  OrganizationMemberState,
  OrganizationRole,
} from '@/generated/coral/management/v1/organization_membership_pb'
import { InviteMode, WorkspaceState } from '@/generated/coral/management/v1/workspace_pb'
import { coralRefusal, fakeManagementTransport } from '@/lib/management.test-support'
import { requestIdFor } from '@/lib/management.server'
import { action, loader } from './organization-members'

const coral = vi.hoisted(() => ({ transport: undefined as unknown }))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => coral.transport,
}))
const origin = 'http://127.0.0.1:3000'
const url = `${origin}/organization/members`
const member = (
  id: string,
  enabled = true,
  role = OrganizationRole.MEMBER,
  flags: {
    upstreamDisabled?: boolean
    hasSignInCredential?: boolean
    hasUserIdentifier?: boolean
    activeInDirectory?: boolean
    canChangePassword?: boolean
    canChangeProfileName?: boolean
    canMakeCredentialLink?: boolean
    canChangeEmail?: boolean
    canRemove?: boolean
    displayName?: string
    email?: string
  } = {},
) => ({
  name: `organizationMemberships/${id}`,
  etag: id,
  role,
  enabled,
  profile: {
    user: `users/${id}`,
    displayName: flags.displayName ?? id,
    email: flags.email ?? `${id}@example.com`,
  },
  upstreamDisabled: flags.upstreamDisabled,
  hasSignInCredential: flags.hasSignInCredential,
  hasUserIdentifier: flags.hasUserIdentifier,
  activeInDirectory: flags.activeInDirectory,
  canChangePassword: flags.canChangePassword,
  canChangeProfileName: flags.canChangeProfileName,
  canMakeCredentialLink: flags.canMakeCredentialLink,
  canChangeEmail: flags.canChangeEmail,
  canRemove: flags.canRemove,
})
let inviteMode: InviteMode
let canChangeEmail: boolean
let canResendInvitation: boolean
let listedMemberships: ReturnType<typeof member>[]
let invited: { email: string; requestId: string }[]
let resent: { name: string; requestId: string }[]
let madeLinks: { name: string; requestId: string }[]
let emailChanges: { name: string; etag: string; email: string }[]
let lastListRequest: {
  includeDirectoryStatus: boolean
  pageToken: string
  orderBy: OrganizationMembershipOrder
  role: OrganizationRole
  state: OrganizationMemberState
  query: string
} | null
let appliedOrder: OrganizationMembershipOrder
let credentialLink: string | undefined
let madeCredentialLink: string
let inviteError: Error | null
let resendError: Error | null
let makeLinkError: Error | null
let changeEmailError: Error | null
let extraMembershipsPage: ReturnType<typeof member>[]
let removed: { name: string; etag: string; transferTo: string }[]
let roleUpdates: { name: string; etag: string; role: OrganizationRole }[]
let refuse: string | null
let refuseCode: Code
let currentLookupFailure: boolean

beforeEach(() => {
  inviteMode = InviteMode.UNSPECIFIED
  canChangeEmail = false
  canResendInvitation = false
  listedMemberships = [
    member('ada', true, OrganizationRole.OWNER),
    member('ben'),
    // Unset optional `upstreamDisabled` falls back to `false` (ADR 0046).
    member('cy', false),
    member('dee', false, OrganizationRole.MEMBER, {
      upstreamDisabled: true,
    }),
  ]
  removed = []
  roleUpdates = []
  invited = []
  resent = []
  madeLinks = []
  emailChanges = []
  lastListRequest = null
  appliedOrder = OrganizationMembershipOrder.NAME_ASC
  credentialLink = undefined
  madeCredentialLink = ''
  inviteError = null
  resendError = null
  makeLinkError = null
  changeEmailError = null
  extraMembershipsPage = []
  refuse = null
  refuseCode = Code.FailedPrecondition
  currentLookupFailure = false
  coral.transport = fakeManagementTransport({
    organizationMemberships: {
      listOrganizationMemberships: ({
        pageToken,
        orderBy,
        role,
        state,
        query,
        includeDirectoryStatus,
      }) => {
        if (!lastListRequest) {
          lastListRequest = { pageToken, orderBy, role, state, query, includeDirectoryStatus }
        }
        if (pageToken === 'page-2') {
          return {
            inviteMode,
            canChangeEmail,
            canResendInvitation,
            memberships: extraMembershipsPage,
            appliedOrder,
          }
        }
        return {
          inviteMode,
          canChangeEmail,
          canResendInvitation,
          memberships: listedMemberships,
          nextPageToken: extraMembershipsPage.length > 0 ? 'page-2' : '',
          appliedOrder,
        }
      },
      inviteOrganizationMember: ({ email, requestId }) => {
        if (inviteError) throw inviteError
        invited.push({ email, requestId })
        return {
          membership: member('newbie', true, OrganizationRole.MEMBER, {
            hasSignInCredential: false,
            hasUserIdentifier: false,
          }),
          credentialLink,
        }
      },
      resendOrganizationMemberInvitation: ({ name, requestId }) => {
        if (resendError) throw resendError
        resent.push({ name, requestId })
        return {}
      },
      makeCredentialLink: ({ name, requestId }) => {
        if (makeLinkError) throw makeLinkError
        madeLinks.push({ name, requestId })
        return { credentialLink: madeCredentialLink }
      },
      changeEmail: ({ name, etag, email }) => {
        if (changeEmailError) throw changeEmailError
        emailChanges.push({ name, etag, email })
        const id = name.slice('organizationMemberships/'.length)
        return member(id, true, OrganizationRole.MEMBER, { email })
      },
      getCurrentOrganizationMembership: () => {
        if (currentLookupFailure) throw new ConnectError('UNAVAILABLE', Code.Unavailable)
        return member('ada', true, OrganizationRole.OWNER)
      },
      setOrganizationMembershipRole: ({ name, etag, role }) => {
        if (refuse) throw new ConnectError(refuse, refuseCode)
        roleUpdates.push({ name, etag, role })
        const id = name.slice('organizationMemberships/'.length)
        return member(id, true, role)
      },
      deleteOrganizationMembership: ({ name, etag, transferTo }) => {
        if (refuse) throw new ConnectError(refuse, refuseCode)
        removed.push({ name, etag, transferTo })
        return {}
      },
    },
    organizationWorkspaces: {
      listOrganizationWorkspaces: () => ({
        workspaces: [
          {
            displayName: 'Research',
            state: WorkspaceState.ARCHIVED,
            owners: [{ user: 'users/ben', enabled: true }],
          },
          {
            displayName: 'Operations',
            state: WorkspaceState.ACTIVE,
            owners: [
              { user: 'users/ada', enabled: true },
              { user: 'users/ben', enabled: true },
            ],
          },
        ],
      }),
    },
  })
})

const submit = (intent: string, fields: Record<string, string>, person = 'ben') => {
  const form = new FormData()
  form.set('intent', intent)
  form.set('name', fields.name ?? `organizationMemberships/${person}`)
  form.set('etag', fields.etag ?? person)
  for (const [name, value] of Object.entries(fields)) form.set(name, value)
  return action(
    // A signed-in deployment: a local one has no members page.
    authRouteTestArgs(new Request(url, { method: 'POST', headers: { origin }, body: form }), {}),
  )
}

const remove = (fields: Record<string, string>, person = 'ben') =>
  submit('removeOrganizationMember', fields, person)

const requestId = '00000000-0000-4000-8000-0000000000aa'
const invite = (fields: Record<string, string>) => {
  const form = new FormData()
  form.set('intent', 'inviteOrganizationMember')
  form.set('requestId', fields.requestId ?? requestId)
  for (const [name, value] of Object.entries(fields)) form.set(name, value)
  return action(
    authRouteTestArgs(new Request(url, { method: 'POST', headers: { origin }, body: form }), {}),
  )
}

const memberRequest = (intent: string, fields: Record<string, string> = {}, person = 'ben') => {
  const form = new FormData()
  form.set('intent', intent)
  form.set('name', fields.name ?? `organizationMemberships/${person}`)
  form.set('requestId', fields.requestId ?? requestId)
  for (const [name, value] of Object.entries(fields)) form.set(name, value)
  return action(
    authRouteTestArgs(new Request(url, { method: 'POST', headers: { origin }, body: form }), {}),
  )
}

const resend = (fields: Record<string, string> = {}, person = 'ben') =>
  memberRequest('resendOrganizationMemberInvitation', fields, person)

const makeLink = (fields: Record<string, string> = {}, person = 'ben') =>
  memberRequest('makeCredentialLink', fields, person)

// Catches: the removal dialog missing its transfer step for a sole owner,
// offering a disabled member as the new owner, or losing upstream suspension state.
it('projects roles, upstream disablement, and sole-owner workspaces', async () => {
  const result = await loader(authRouteTestArgs(new Request(url), {}))
  for (const m of result.data.memberships) expect(m).not.toHaveProperty('manuallyDisabled')
  expect(result.data.inviteMode).toBe('none')
  expect(result.data.canChangeEmail).toBe(false)
  expect(result.data.canResendInvitation).toBe(false)
  expect(
    result.data.memberships.map((m) => ({
      name: m.name,
      role: m.role,
      state: m.state,
      upstreamDisabled: m.upstreamDisabled,
      soleOwnerOf: m.soleOwnerOf,
    })),
  ).toEqual([
    {
      name: 'organizationMemberships/ada',
      role: 'Owner',
      state: 'Enabled',
      upstreamDisabled: false,
      soleOwnerOf: [],
    },
    {
      name: 'organizationMemberships/ben',
      role: 'Member',
      state: 'Enabled',
      upstreamDisabled: false,
      soleOwnerOf: ['Research'],
    },
    {
      name: 'organizationMemberships/cy',
      role: 'Member',
      state: 'Disabled',
      upstreamDisabled: false,
      soleOwnerOf: [],
    },
    {
      name: 'organizationMemberships/dee',
      role: 'Member',
      state: 'Disabled',
      upstreamDisabled: true,
      soleOwnerOf: [],
    },
  ])
  expect(result.data.candidates.map((p) => p.name)).toEqual([
    'organizationMemberships/ada',
    'organizationMemberships/ben',
  ])
})

// Catches: unaccepted invitations or post-migration/pre-added unjoined users shown as Enabled,
// plain identity-provider pre-additions labeled as Invited without a directory hook,
// unset credential flags treated as a missing password, Disabled losing precedence,
// or password and email actions diverging from the rules after a move to an identity provider.
it.each([
  {
    label: 'credential_link',
    mode: InviteMode.CREDENTIAL_LINK,
    canResend: false,
    expectedMode: 'credential_link',
    emailEditable: true,
    rows: [
      [
        member('joined', true, OrganizationRole.OWNER, {
          hasSignInCredential: true,
          hasUserIdentifier: false,
        }),
        { state: 'Enabled', canMakeCredentialLink: true, hasSignInCredential: true },
      ],
      [
        member('invited', true, OrganizationRole.MEMBER, {
          hasSignInCredential: false,
          hasUserIdentifier: false,
        }),
        { state: 'Invited', canMakeCredentialLink: true, hasSignInCredential: false },
      ],
      [
        member('invitedNoPasswordCap', true, OrganizationRole.MEMBER, {
          hasSignInCredential: false,
          hasUserIdentifier: false,
          canChangePassword: false,
        }),
        { state: 'Invited', canMakeCredentialLink: true, hasSignInCredential: false },
      ],
      [
        member('suspended', false, OrganizationRole.MEMBER, {
          upstreamDisabled: true,
          hasSignInCredential: false,
          hasUserIdentifier: false,
        }),
        { state: 'Disabled', canMakeCredentialLink: true, hasSignInCredential: false },
      ],
      [
        member('suspendedCred', false, OrganizationRole.MEMBER, {
          upstreamDisabled: true,
          hasSignInCredential: true,
          hasUserIdentifier: false,
        }),
        { state: 'Disabled', canMakeCredentialLink: true, hasSignInCredential: true },
      ],
      [
        member('upstream', true, OrganizationRole.MEMBER, {
          hasSignInCredential: false,
          hasUserIdentifier: true,
        }),
        { state: 'Invited', canMakeCredentialLink: false, hasSignInCredential: false },
      ],
      [
        member('rolling', true, OrganizationRole.MEMBER),
        { state: 'Enabled', canMakeCredentialLink: true, hasSignInCredential: undefined },
      ],
    ] as const,
  },
  {
    label: 'identity_provider (without directory hook)',
    mode: InviteMode.IDENTITY_PROVIDER,
    canResend: false,
    expectedMode: 'identity_provider',
    emailEditable: false,
    rows: [
      [
        member('joined', true, OrganizationRole.OWNER, {
          hasSignInCredential: false,
          hasUserIdentifier: true,
        }),
        { state: 'Enabled', canMakeCredentialLink: false, hasSignInCredential: false },
      ],
      [
        member('unjoinedCred', true, OrganizationRole.MEMBER, {
          hasSignInCredential: true,
          hasUserIdentifier: false,
        }),
        { state: 'Not joined', canMakeCredentialLink: true, hasSignInCredential: true },
      ],
      [
        member('preAdded', true, OrganizationRole.MEMBER, {
          hasSignInCredential: false,
          hasUserIdentifier: false,
        }),
        { state: 'Not joined', canMakeCredentialLink: false, hasSignInCredential: false },
      ],
      [
        member('suspended', false, OrganizationRole.MEMBER, {
          upstreamDisabled: true,
          hasSignInCredential: false,
          hasUserIdentifier: false,
        }),
        { state: 'Disabled', canMakeCredentialLink: false, hasSignInCredential: false },
      ],
      [
        member('rolling', true, OrganizationRole.MEMBER),
        { state: 'Enabled', canMakeCredentialLink: false, hasSignInCredential: undefined },
      ],
    ] as const,
  },
  {
    label: 'identity_provider (with directory hook)',
    mode: InviteMode.IDENTITY_PROVIDER,
    canResend: true,
    expectedMode: 'identity_provider',
    emailEditable: false,
    rows: [
      [
        member('accepted', true, OrganizationRole.MEMBER, {
          hasUserIdentifier: false,
          activeInDirectory: true,
        }),
        { state: 'Enabled', canMakeCredentialLink: false, hasSignInCredential: undefined },
      ],
      [
        member('disabled', false, OrganizationRole.MEMBER, {
          hasUserIdentifier: false,
          activeInDirectory: true,
        }),
        { state: 'Disabled', canMakeCredentialLink: false, hasSignInCredential: undefined },
      ],
      [
        member('joined', true, OrganizationRole.OWNER, {
          hasSignInCredential: false,
          hasUserIdentifier: true,
        }),
        { state: 'Enabled', canMakeCredentialLink: false, hasSignInCredential: false },
      ],
      [
        member('joinedWithCred', true, OrganizationRole.MEMBER, {
          hasSignInCredential: true,
          hasUserIdentifier: true,
        }),
        { state: 'Enabled', canMakeCredentialLink: false, hasSignInCredential: true },
      ],
      [
        member('unjoinedCred', true, OrganizationRole.MEMBER, {
          hasSignInCredential: true,
          hasUserIdentifier: false,
        }),
        { state: 'Invited', canMakeCredentialLink: true, hasSignInCredential: true },
      ],
      [
        member('suspendedCred', false, OrganizationRole.MEMBER, {
          upstreamDisabled: true,
          hasSignInCredential: true,
          hasUserIdentifier: false,
        }),
        { state: 'Disabled', canMakeCredentialLink: true, hasSignInCredential: true },
      ],
      [
        member('invited', true, OrganizationRole.MEMBER, {
          hasSignInCredential: false,
          hasUserIdentifier: false,
        }),
        { state: 'Invited', canMakeCredentialLink: false, hasSignInCredential: false },
      ],
      [
        member('suspended', false, OrganizationRole.MEMBER, {
          upstreamDisabled: true,
          hasSignInCredential: false,
          hasUserIdentifier: false,
        }),
        { state: 'Disabled', canMakeCredentialLink: false, hasSignInCredential: false },
      ],
      [
        member('rolling', true, OrganizationRole.MEMBER),
        { state: 'Enabled', canMakeCredentialLink: false, hasSignInCredential: undefined },
      ],
    ] as const,
  },
  {
    label: 'none (after moving to an identity provider)',
    mode: InviteMode.NONE,
    canResend: false,
    expectedMode: 'none',
    emailEditable: false,
    rows: [
      [
        member('joined', true, OrganizationRole.OWNER, {
          hasSignInCredential: false,
          hasUserIdentifier: true,
        }),
        { state: 'Enabled', canMakeCredentialLink: false, hasSignInCredential: false },
      ],
      [
        member('joinedWithCred', true, OrganizationRole.MEMBER, {
          hasSignInCredential: true,
          hasUserIdentifier: true,
        }),
        { state: 'Enabled', canMakeCredentialLink: false, hasSignInCredential: true },
      ],
      [
        member('unjoinedCred', true, OrganizationRole.MEMBER, {
          hasSignInCredential: true,
          hasUserIdentifier: false,
        }),
        { state: 'Not joined', canMakeCredentialLink: true, hasSignInCredential: true },
      ],
      [
        member('suspendedCred', false, OrganizationRole.MEMBER, {
          upstreamDisabled: true,
          hasSignInCredential: true,
          hasUserIdentifier: false,
        }),
        { state: 'Disabled', canMakeCredentialLink: true, hasSignInCredential: true },
      ],
      [
        member('unjoinedEmail', true, OrganizationRole.MEMBER, {
          hasSignInCredential: false,
          hasUserIdentifier: false,
        }),
        { state: 'Not joined', canMakeCredentialLink: false, hasSignInCredential: false },
      ],
      [
        member('suspended', false, OrganizationRole.MEMBER, {
          upstreamDisabled: true,
          hasSignInCredential: false,
          hasUserIdentifier: false,
        }),
        { state: 'Disabled', canMakeCredentialLink: false, hasSignInCredential: false },
      ],
      [
        member('rolling', true, OrganizationRole.MEMBER),
        { state: 'Enabled', canMakeCredentialLink: false, hasSignInCredential: undefined },
      ],
    ] as const,
  },
])(
  'derives member State and Built-in Sign-in action flags in $label mode',
  async ({ mode, canResend, expectedMode, emailEditable, rows }) => {
    inviteMode = mode
    canResendInvitation = canResend
    canChangeEmail = emailEditable
    listedMemberships = rows.map(([m]) => m)
    const result = await loader(authRouteTestArgs(new Request(url), {}))
    expect(result.data.inviteMode).toBe(expectedMode)
    expect(result.data.canResendInvitation).toBe(canResend)
    expect(result.data.canChangeEmail).toBe(emailEditable)
    expect(
      result.data.memberships.map((m) => [
        m.name.slice('organizationMemberships/'.length),
        {
          state: m.state,
          canMakeCredentialLink: m.canMakeCredentialLink,
          hasSignInCredential: m.hasSignInCredential,
        },
      ]),
    ).toEqual(
      rows.map(([m, expected]) => [m.name.slice('organizationMemberships/'.length), expected]),
    )
  },
)

// Catches: Built-in Sign-in with [auth.provisioning] (invite_mode = NONE)
// showing password-holding members as Not joined because hasUserIdentifier is
// false, hiding New link on provisioned members, leaking page-level
// canChangeEmail onto directory-managed rows, or miscomputing sole-owner status
// across pages.
it('honors per-membership capabilities under Built-in Sign-in with provisioning and rolling-upgrade fallbacks', async () => {
  inviteMode = InviteMode.NONE
  canChangeEmail = true
  listedMemberships = [
    member('ada', true, OrganizationRole.OWNER, {
      hasSignInCredential: true,
      hasUserIdentifier: false,
      canChangePassword: true,
      canMakeCredentialLink: true,
      canChangeEmail: false,
      canRemove: false,
    }),
    member('provisionedActive', true, OrganizationRole.MEMBER, {
      hasSignInCredential: true,
      hasUserIdentifier: false,
      canChangePassword: true,
      canMakeCredentialLink: true,
      canChangeEmail: false,
      canRemove: false,
    }),
    member('provisionedNew', true, OrganizationRole.MEMBER, {
      hasSignInCredential: false,
      hasUserIdentifier: false,
      canChangePassword: true,
      canMakeCredentialLink: true,
      canChangeEmail: false,
      canRemove: false,
    }),
    member('provisionedSuspended', false, OrganizationRole.MEMBER, {
      upstreamDisabled: true,
      hasSignInCredential: false,
      hasUserIdentifier: false,
      canChangePassword: true,
      canMakeCredentialLink: false,
      canChangeEmail: false,
      canRemove: true,
    }),
    member('localMember', true, OrganizationRole.MEMBER, {
      hasSignInCredential: true,
      hasUserIdentifier: false,
      canChangePassword: true,
      canMakeCredentialLink: true,
      canChangeEmail: true,
      canRemove: true,
    }),
  ]
  // Second enabled owner lives on page 2, so Ada is NOT the sole enabled owner.
  extraMembershipsPage = [
    member('owner2', true, OrganizationRole.OWNER, {
      hasSignInCredential: true,
      hasUserIdentifier: false,
      canChangePassword: true,
      canMakeCredentialLink: true,
      canChangeEmail: true,
      canRemove: true,
    }),
  ]

  const result = await loader(authRouteTestArgs(new Request(url), {}))
  expect(
    result.data.memberships.map((m) => [
      m.name.slice('organizationMemberships/'.length),
      {
        state: m.state,
        canMakeCredentialLink: m.canMakeCredentialLink,
        canChangeEmail: m.canChangeEmail,
        canRemove: m.canRemove,
        isLastEnabledOwner: m.isLastEnabledOwner,
      },
    ]),
  ).toEqual([
    [
      'ada',
      {
        state: 'Enabled',
        canMakeCredentialLink: true,
        canChangeEmail: false,
        canRemove: false,
        isLastEnabledOwner: false,
      },
    ],
    [
      'provisionedActive',
      {
        state: 'Enabled',
        canMakeCredentialLink: true,
        canChangeEmail: false,
        canRemove: false,
        isLastEnabledOwner: false,
      },
    ],
    [
      'provisionedNew',
      {
        state: 'Not joined',
        canMakeCredentialLink: true,
        canChangeEmail: false,
        canRemove: false,
        isLastEnabledOwner: false,
      },
    ],
    [
      'provisionedSuspended',
      {
        state: 'Disabled',
        canMakeCredentialLink: false,
        canChangeEmail: false,
        canRemove: true,
        isLastEnabledOwner: false,
      },
    ],
    [
      'localMember',
      {
        state: 'Enabled',
        canMakeCredentialLink: true,
        canChangeEmail: true,
        canRemove: true,
        isLastEnabledOwner: false,
      },
    ],
  ])

  // Rolling upgrade: when all 5 optional booleans are omitted, fall back to
  // result.canChangeEmail and last-enabled-Owner logic.
  extraMembershipsPage = []
  inviteMode = InviteMode.CREDENTIAL_LINK
  canChangeEmail = true
  listedMemberships = [
    member('ada', true, OrganizationRole.OWNER, {
      hasSignInCredential: true,
      hasUserIdentifier: false,
    }),
    member('ben', true, OrganizationRole.MEMBER, {
      hasSignInCredential: false,
      hasUserIdentifier: false,
    }),
  ]
  const legacy = await loader(authRouteTestArgs(new Request(url), {}))
  expect(
    legacy.data.memberships.map((m) => [
      m.name.slice('organizationMemberships/'.length),
      {
        state: m.state,
        canMakeCredentialLink: m.canMakeCredentialLink,
        canChangeEmail: m.canChangeEmail,
        canRemove: m.canRemove,
        isLastEnabledOwner: m.isLastEnabledOwner,
      },
    ]),
  ).toEqual([
    [
      'ada',
      {
        state: 'Enabled',
        canMakeCredentialLink: true,
        canChangeEmail: true,
        canRemove: false,
        isLastEnabledOwner: true,
      },
    ],
    [
      'ben',
      {
        state: 'Invited',
        canMakeCredentialLink: true,
        canChangeEmail: true,
        canRemove: true,
        isLastEnabledOwner: false,
      },
    ],
  ])
})

// Catches: the chosen new owner dropped on the way to Coral, which then
// refuses the removal; or a transfer sent when none was chosen.
// Ben alone owns Research and needs a transfer; Cy owns nothing.
it.each([
  ['a sole owner with the chosen new owner', 'ben', { transferTo: 'organizationMemberships/ada' }],
  ['a member who owns nothing with no transfer', 'cy', {}],
])('removes %s', async (_, person, fields) => {
  const result = await remove(fields, person)
  expect(result).toMatchObject({ data: { error: null } })
  expect(removed).toEqual([
    {
      name: `organizationMemberships/${person}`,
      etag: person,
      transferTo: (fields as { transferTo?: string }).transferTo ?? '',
    },
  ])
})

// Catches: a workspace or owner that changed after the page loaded leaving
// the person with a generic refusal and no next step.
it.each([
  [
    'OWNER_TRANSFER_REQUIRED',
    'This person is the sole owner of at least one workspace. Choose a new owner first.',
  ],
  [
    'OWNER_TARGET_NOT_ENABLED',
    "This person's organization membership isn't active. Choose someone else.",
  ],
  ['DIRECTORY_MANAGED_USER_ACTIVE', 'To remove this member, suspend them in your directory first.'],
])('explains the refusal %s in the form', async (reason, error) => {
  refuse = reason
  const result = await remove({ transferTo: 'organizationMemberships/ada' })
  expect(result).toMatchObject({ init: { status: 409 }, data: { error } })
})

// Catches: a forged form naming something other than an organization member
// as the new owner.
it('refuses a transfer target that is not an organization membership', async () => {
  const thrown = await remove({ transferTo: 'workspaces/x/memberships/ada' }).then(
    () => undefined,
    (error: unknown) => error,
  )
  expect((thrown as Response).status).toBe(400)
  expect(removed).toEqual([])
})

// Catches: role updates sending the wrong enum value or stranding a self-demoted
// owner on an owner-only page that now returns 403.
it('updates another member role in place and redirects when you demote yourself', async () => {
  const promoted = await submit('setOrganizationMemberRole', { role: 'owner' }, 'ben')
  expect(promoted).toMatchObject({
    data: { error: null, message: 'Organization role changed.' },
  })
  const demotedOther = await submit('setOrganizationMemberRole', { role: 'member' }, 'ben')
  expect(demotedOther).toMatchObject({
    data: { error: null, message: 'Organization role changed.' },
  })
  const selfDemoted = (await submit(
    'setOrganizationMemberRole',
    { role: 'member' },
    'ada',
  )) as Response
  expect(selfDemoted).toBeInstanceOf(Response)
  expect(selfDemoted.status).toBe(302)
  expect(selfDemoted.headers.get('Location')).toBe('/')
  expect(roleUpdates).toEqual([
    { name: 'organizationMemberships/ben', etag: 'ben', role: OrganizationRole.OWNER },
    { name: 'organizationMemberships/ben', etag: 'ben', role: OrganizationRole.MEMBER },
    { name: 'organizationMemberships/ada', etag: 'ada', role: OrganizationRole.MEMBER },
  ])

  // Resolving the actor before the role write fails closed on a transient
  // lookup error without mutating, so a committed self-demotion always redirects.
  currentLookupFailure = true
  const beforeCount = roleUpdates.length
  const lookupFailed = await submit('setOrganizationMemberRole', { role: 'member' }, 'ada')
  expect(lookupFailed).toMatchObject({
    init: { status: 503 },
    data: {
      error:
        "Couldn't change this person's role. Coral is temporarily unavailable. Try again in a moment.",
    },
  })
  expect(roleUpdates).toHaveLength(beforeCount)
})

// Catches: last-owner or conflict refusals losing their guidance on role forms.
it.each([
  [
    'LAST_ORGANIZATION_OWNER',
    { role: 'member' },
    Code.FailedPrecondition,
    409,
    'This organization needs at least one active owner. Assign another owner first.',
  ],
  [
    'ETAG_MISMATCH',
    { role: 'owner' },
    Code.Aborted,
    409,
    "Couldn't change this person's role. Someone else updated this. Reload the page to see the latest changes before trying again.",
  ],
] as const)('surfaces role refusal %s', async (reason, fields, code, status, error) => {
  refuse = reason
  refuseCode = code
  const result = await submit('setOrganizationMemberRole', fields, 'ada')
  expect(result).toMatchObject({ init: { status }, data: { error } })
})

// Catches: invite/add submissions dropping Coral's Credential Link, failing to coerce
// an absent link to null, using invite wording for pre-added members, or dropping the
// trimmed email and idempotency key.
it.each([
  [
    'invite with credential link',
    {},
    'https://coral.example.com/oauth/credential?token=once',
    {
      error: null,
      credential: 'https://coral.example.com/oauth/credential?token=once',
      message: 'Member invited.',
    },
  ],
  [
    'invite without credential link',
    {},
    undefined,
    {
      error: null,
      credential: null,
      message: 'Member invited.',
    },
  ],
  [
    'plain identity-provider pre-addition',
    { mode: 'add' },
    undefined,
    {
      error: null,
      credential: null,
      message: 'Member added.',
    },
  ],
] as const)('handles %s', async (_, extraFields, link, expected) => {
  credentialLink = link
  const result = await invite({ email: ' New@Example.com ', ...extraFields })
  expect(result).toMatchObject({ data: expected })
  expect(invited).toEqual([
    { email: 'New@Example.com', requestId: requestIdFor(requestId, 'new@example.com') },
  ])
})

// Catches: editing the email in a still-open Invite dialog after a directory
// refusal reusing the earlier email's Idempotency-Key, or retrying the same
// email minting a different key.
it('derives a per-email idempotency key from the invite dialog requestId', async () => {
  await invite({ email: 'typo@example.com', requestId })
  await invite({ email: 'TYPO@example.com', requestId })
  await invite({ email: 'fixed@example.com', requestId })
  expect(invited.map((entry) => entry.requestId)).toEqual([
    requestIdFor(requestId, 'typo@example.com'),
    requestIdFor(requestId, 'typo@example.com'),
    requestIdFor(requestId, 'fixed@example.com'),
  ])
  expect(invited[2]!.requestId).not.toBe(invited[0]!.requestId)
})

// Catches: an email already held by a current member failing with a generic message
// instead of naming the holder (when named) or explaining the conflict.
it.each([
  [
    'a named current member',
    {},
    coralRefusal(Code.AlreadyExists, 'EMAIL_HELD', { membership: 'organizationMemberships/ada' }),
    409,
    'ada already uses this email. Enter a different one.',
  ],
  [
    'an invited member with no display name yet',
    {},
    coralRefusal(Code.AlreadyExists, 'EMAIL_HELD', {
      membership: 'organizationMemberships/unnamed',
    }),
    409,
    'Another member already uses this email. Enter a different one.',
  ],
  [
    'a deployment whose sign-in mode forbids invitations',
    {},
    coralRefusal(Code.FailedPrecondition, 'NOT_ALLOWED_BY_SIGN_IN'),
    409,
    "This action isn't available with your current sign-in settings. Reload the page.",
  ],
  [
    'an external directory rate limit',
    {},
    coralRefusal(Code.ResourceExhausted, 'DIRECTORY_RATE_LIMITED'),
    429,
    'Your directory is busy right now. Wait a moment and try again.',
  ],
  [
    'a generic outage while inviting',
    {},
    new ConnectError('UNAVAILABLE', Code.Unavailable),
    503,
    "Couldn't invite this person. Coral is temporarily unavailable. Try again in a moment.",
  ],
  [
    'a generic outage while pre-adding a member',
    { mode: 'add' },
    new ConnectError('UNAVAILABLE', Code.Unavailable),
    503,
    "Couldn't add this person. Coral is temporarily unavailable. Try again in a moment.",
  ],
] as const)('surfaces invite refusal for %s', async (_, extraFields, err, status, error) => {
  listedMemberships = [
    ...listedMemberships,
    member('unnamed', true, OrganizationRole.MEMBER, { displayName: '', email: 'u@x.io' }),
  ]
  inviteError = err
  const result = await invite({ email: 'ada@example.com', ...extraFields })
  expect(result).toMatchObject({ init: { status }, data: { error } })
  expect('data' in result && result.data).not.toHaveProperty('credential')
})

// Catches: loader dropping `canResendInvitation`, `resendOrganizationMemberInvitation`
// dropping `name` or `requestId`, or `429` directory rate limits failing to surface
// clear 429 copy on resend and removal.
it('projects canResendInvitation, resends invitations, and surfaces 429 rate-limit copy', async () => {
  canResendInvitation = true
  const loaded = await loader(authRouteTestArgs(new Request(url), {}))
  expect(loaded.data.canResendInvitation).toBe(true)

  const ok = await resend({}, 'ben')
  expect(ok).toMatchObject({
    data: { error: null, message: 'Invitation resent.' },
  })
  expect(resent).toEqual([{ name: 'organizationMemberships/ben', requestId }])

  for (const [err, status, error] of [
    [
      coralRefusal(Code.ResourceExhausted, 'DIRECTORY_RATE_LIMITED'),
      429,
      'Your directory is busy right now. Wait a moment and try again.',
    ],
    [
      coralRefusal(Code.FailedPrecondition, 'NOT_ALLOWED_BY_SIGN_IN'),
      409,
      "This action isn't available with your current sign-in settings. Reload the page.",
    ],
  ] as const) {
    resendError = err
    const failed = await resend({}, 'ben')
    expect(failed).toMatchObject({ init: { status }, data: { error } })
  }

  refuse = 'DIRECTORY_RATE_LIMITED'
  refuseCode = Code.ResourceExhausted
  const rateLimitedRemove = await remove({}, 'cy')
  expect(rateLimitedRemove).toMatchObject({
    init: { status: 429 },
    data: {
      error: 'Your directory is busy right now. Wait a moment and try again.',
    },
  })
})

// Catches: `makeCredentialLink` dropping Coral's one-time Credential Link,
// failing to coerce an empty link to null, or dropping `name` / `requestId`.
it.each([
  [
    'present',
    'https://coral.example.com/oauth/credential?token=fresh',
    {
      error: null,
      credential: 'https://coral.example.com/oauth/credential?token=fresh',
    },
  ],
  [
    'empty',
    '',
    {
      error: null,
      credential: null,
    },
  ],
] as const)(
  'passes Coral credentialLink through on makeCredentialLink when %s',
  async (_, link, expected) => {
    madeCredentialLink = link
    const result = await makeLink({}, 'ben')
    expect(result).toMatchObject({ data: expected })
    expect(madeLinks).toEqual([{ name: 'organizationMemberships/ben', requestId }])
  },
)

// Catches: `makeCredentialLink` refusals losing their guidance or status codes.
it.each([
  [
    'sign-in mode or identity state forbids links',
    coralRefusal(Code.FailedPrecondition, 'NOT_ALLOWED_BY_SIGN_IN'),
    409,
    "This action isn't available with your current sign-in settings. Reload the page.",
  ],
  [
    'a retried request was already applied',
    coralRefusal(Code.FailedPrecondition, 'REQUEST_ALREADY_APPLIED'),
    409,
    'This change was already applied. Check the list before trying again.',
  ],
  [
    'the actor lost owner permission',
    coralRefusal(Code.PermissionDenied, 'PERMISSION_DENIED'),
    403,
    "Couldn't create a new sign-in link. You don't have permission for this action.",
  ],
  [
    'the member was removed concurrently',
    coralRefusal(Code.NotFound, 'NOT_FOUND'),
    404,
    "Couldn't create a new sign-in link. Couldn't find what you're looking for.",
  ],
  [
    'an older Coral Instance during a rolling upgrade',
    new ConnectError('UNIMPLEMENTED', Code.Unimplemented),
    501,
    'An update is in progress. Try again in a few moments.',
  ],
] as const)('surfaces makeCredentialLink refusal when %s', async (_, err, status, error) => {
  makeLinkError = err
  const result = await makeLink({}, 'ben')
  expect(result).toMatchObject({ init: { status }, data: { error } })
  expect('data' in result && result.data).not.toHaveProperty('credential')
})

// Catches: `changeOrganizationMemberEmail` dropping the etag precondition or
// failing to trim the email before calling Coral.
it('updates a member email with its etag precondition', async () => {
  const result = await submit(
    'changeOrganizationMemberEmail',
    { etag: 'v7', email: '  Ben.New@Example.com ' },
    'ben',
  )
  expect(result).toMatchObject({
    data: { error: null, message: 'Email changed.' },
  })
  expect(emailChanges).toEqual([
    { name: 'organizationMemberships/ben', etag: 'v7', email: 'Ben.New@Example.com' },
  ])
})

// Catches: `changeOrganizationMemberEmail` refusals losing the holder name on
// `EMAIL_HELD` (including across pages or unnamed/concurrent fallback) or
// mis-mapping invalid email, stale etag, mode, permission, or upgrade errors.
it.each([
  [
    'a named current member',
    coralRefusal(Code.AlreadyExists, 'EMAIL_HELD', { membership: 'organizationMemberships/ada' }),
    409,
    'ada already uses this email. Enter a different one.',
  ],
  [
    'a named current member on a later page',
    coralRefusal(Code.AlreadyExists, 'EMAIL_HELD', { membership: 'organizationMemberships/zoe' }),
    409,
    'Zoe Patel already uses this email. Enter a different one.',
  ],
  [
    'an invited member with no display name yet',
    coralRefusal(Code.AlreadyExists, 'EMAIL_HELD', {
      membership: 'organizationMemberships/unnamed',
    }),
    409,
    'Another member already uses this email. Enter a different one.',
  ],
  [
    'a holder who was removed concurrently',
    coralRefusal(Code.AlreadyExists, 'EMAIL_HELD', {
      membership: 'organizationMemberships/gone',
    }),
    409,
    'Another member already uses this email. Enter a different one.',
  ],
  [
    'an invalid email address',
    coralRefusal(Code.InvalidArgument, 'INVALID_ARGUMENT'),
    400,
    "Couldn't change this person's email. Check the highlighted fields and try again.",
  ],
  [
    'a stale etag precondition',
    coralRefusal(Code.Aborted, 'ETAG_MISMATCH'),
    409,
    "Couldn't change this person's email. Someone else updated this. Reload the page to see the latest changes before trying again.",
  ],
  [
    'a deployment whose sign-in mode forbids email changes',
    coralRefusal(Code.FailedPrecondition, 'NOT_ALLOWED_BY_SIGN_IN'),
    409,
    "This action isn't available with your current sign-in settings. Reload the page.",
  ],
  [
    'a directory-managed member submitted from a stale tab',
    coralRefusal(Code.FailedPrecondition, 'PROFILE_MANAGED_BY_DIRECTORY'),
    409,
    "Your organization's directory manages this profile. To see the latest settings, reload the page.",
  ],
  [
    'a caller without owner permission',
    coralRefusal(Code.PermissionDenied, 'PERMISSION_DENIED'),
    403,
    "Couldn't change this person's email. You don't have permission for this action.",
  ],
  [
    'a member removed concurrently',
    coralRefusal(Code.NotFound, 'NOT_FOUND'),
    404,
    "Couldn't change this person's email. Couldn't find what you're looking for.",
  ],
  [
    'an older Coral Instance during a rolling upgrade',
    new ConnectError('UNIMPLEMENTED', Code.Unimplemented),
    501,
    'An update is in progress. Try again in a few moments.',
  ],
] as const)(
  'surfaces changeOrganizationMemberEmail refusal for %s',
  async (_, err, status, error) => {
    listedMemberships = [
      ...listedMemberships,
      member('unnamed', true, OrganizationRole.MEMBER, { displayName: '', email: 'u@x.io' }),
    ]
    extraMembershipsPage = [
      member('zoe', true, OrganizationRole.MEMBER, {
        displayName: 'Zoe Patel',
        email: 'zoe@example.com',
      }),
    ]
    changeEmailError = err
    const result = await submit(
      'changeOrganizationMemberEmail',
      { email: 'ada@example.com' },
      'ben',
    )
    expect(result).toMatchObject({ init: { status }, data: { error } })
  },
)

// Catches: unexpected gRPC statuses (such as Code.Unimplemented now that the
// pre-1.17 rolling-upgrade fallback is retired) bypassing actionFailure's 503
// contract and per-intent prefix.
it.each([
  [
    'inviteOrganizationMember',
    () => {
      inviteError = new ConnectError('UNIMPLEMENTED', Code.Unimplemented)
      return invite({ email: 'ada@example.com' })
    },
    "Couldn't invite this person. Coral is temporarily unavailable. Try again in a moment.",
  ],
  [
    'resendOrganizationMemberInvitation',
    () => {
      resendError = new ConnectError('UNIMPLEMENTED', Code.Unimplemented)
      return resend({}, 'ben')
    },
    "Couldn't resend this invitation. Coral is temporarily unavailable. Try again in a moment.",
  ],
  [
    'setOrganizationMemberRole',
    () => {
      refuse = 'UNIMPLEMENTED'
      refuseCode = Code.Unimplemented
      return submit('setOrganizationMemberRole', { role: 'owner' }, 'ben')
    },
    "Couldn't change this person's role. Coral is temporarily unavailable. Try again in a moment.",
  ],
  [
    'removeOrganizationMember',
    () => {
      refuse = 'UNIMPLEMENTED'
      refuseCode = Code.Unimplemented
      return remove({}, 'cy')
    },
    "Couldn't remove this member. Coral is temporarily unavailable. Try again in a moment.",
  ],
] as const)('maps Code.Unimplemented on %s through actionFailure as 503', async (_, run, error) => {
  const result = await run()
  expect(result).toMatchObject({
    init: { status: 503 },
    data: { error },
  })
})

// Catches: forged targets, unknown role strings, blank invite emails, or retired manual enablement
// intents reaching Coral.
it.each([
  ['setOrganizationMemberRole', { name: 'workspaces/x/memberships/ben', role: 'owner' }],
  ['setOrganizationMemberRole', { role: 'admin' }],
  ['setOrganizationMemberEnabled', { state: 'disabled' }],
  ['setOrganizationMemberEnabled', { state: 'enabled' }],
  ['removeOrganizationMember', { name: 'users/ben' }],
  ['resendOrganizationMemberInvitation', { name: 'users/ben', requestId }],
  ['resendOrganizationMemberInvitation', { name: 'organizationMemberships/ben', requestId: '' }],
  ['makeCredentialLink', { name: 'users/ben', requestId }],
  ['makeCredentialLink', { name: 'organizationMemberships/ben', requestId: '' }],
  ['changeOrganizationMemberEmail', { name: 'users/ben', etag: 'ben', email: 'new@example.com' }],
  [
    'changeOrganizationMemberEmail',
    { name: 'organizationMemberships/ben', etag: '', email: 'new@example.com' },
  ],
  [
    'changeOrganizationMemberEmail',
    { name: 'organizationMemberships/ben', etag: 'ben', email: '   ' },
  ],
  [
    'changeOrganizationMemberEmail',
    { name: 'organizationMemberships/ben', etag: 'ben', email: `${'a'.repeat(321)}@x.io` },
  ],
  ['inviteOrganizationMember', { email: '   ', requestId }],
  ['inviteOrganizationMember', { email: `${'a'.repeat(321)}@x.io`, requestId }],
  ['inviteOrganizationMember', { email: 'new@example.com', requestId: '' }],
])('rejects malformed %s submission %j with 400', async (intent, fields) => {
  const senders: Record<string, (fields: Record<string, string>) => ReturnType<typeof action>> = {
    inviteOrganizationMember: invite,
    resendOrganizationMemberInvitation: resend,
    makeCredentialLink: makeLink,
  }
  const send = senders[intent] ?? ((data: Record<string, string>) => submit(intent, data))
  const thrown = await send(fields as Record<string, string>).then(
    () => undefined,
    (error: unknown) => error,
  )
  expect((thrown as Response).status).toBe(400)
  expect(roleUpdates).toEqual([])
  expect(removed).toEqual([])
  expect(invited).toEqual([])
  expect(resent).toEqual([])
  expect(madeLinks).toEqual([])
  expect(emailChanges).toEqual([])
})

// Catches: URL sort/filter/query params not forwarded to Coral, or an older
// Coral Instance leaving applied_order unset during a rolling upgrade (ADR 0046).
it('forwards sort and filter params to Coral and detects legacy servers via appliedOrder', async () => {
  appliedOrder = OrganizationMembershipOrder.EMAIL_DESC
  const sorted = await loader(
    authRouteTestArgs(
      new Request(`${url}?sort=email&dir=desc&role=owner&state=invited&q=brad&page=c1`),
      {},
    ),
  )
  expect(lastListRequest).toEqual({
    includeDirectoryStatus: true,
    pageToken: 'c1',
    orderBy: OrganizationMembershipOrder.EMAIL_DESC,
    role: OrganizationRole.OWNER,
    state: OrganizationMemberState.INVITED,
    query: 'brad',
  })
  expect(sorted.data.list).toEqual({
    column: 'email',
    direction: 'descending',
    role: 'Owner',
    state: 'Invited',
    query: 'brad',
    serverApplied: true,
  })

  lastListRequest = null
  appliedOrder = OrganizationMembershipOrder.UNSPECIFIED
  const legacy = await loader(authRouteTestArgs(new Request(url), {}))
  expect(legacy.data.list.serverApplied).toBe(false)
})

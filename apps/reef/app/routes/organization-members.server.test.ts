import { Code, ConnectError } from '@connectrpc/connect'
import { beforeEach, expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { OrganizationRole } from '@/generated/coral/management/v1/organization_membership_pb'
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
})
let inviteMode: InviteMode
let canResendInvitation: boolean
let listedMemberships: ReturnType<typeof member>[]
let invited: { email: string; requestId: string }[]
let resent: { name: string; requestId: string }[]
let credentialLink: string | undefined
let inviteError: Error | null
let resendError: Error | null
let removed: { name: string; etag: string; transferTo: string }[]
let roleUpdates: { name: string; etag: string; role: OrganizationRole }[]
let refuse: string | null
let refuseCode: Code
let currentLookupFailure: boolean

beforeEach(() => {
  inviteMode = InviteMode.UNSPECIFIED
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
  credentialLink = undefined
  inviteError = null
  resendError = null
  refuse = null
  refuseCode = Code.FailedPrecondition
  currentLookupFailure = false
  coral.transport = fakeManagementTransport({
    organizationMemberships: {
      listOrganizationMemberships: () => ({
        inviteMode,
        canResendInvitation,
        memberships: listedMemberships,
      }),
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

const resend = (fields: Record<string, string> = {}, person = 'ben') => {
  const form = new FormData()
  form.set('intent', 'resendOrganizationMemberInvitation')
  form.set('name', fields.name ?? `organizationMemberships/${person}`)
  form.set('requestId', fields.requestId ?? requestId)
  for (const [name, value] of Object.entries(fields)) form.set(name, value)
  return action(
    authRouteTestArgs(new Request(url, { method: 'POST', headers: { origin }, body: form }), {}),
  )
}

// Catches: the removal dialog missing its transfer step for a sole owner,
// offering a disabled member as the new owner, or losing upstream suspension state.
it('projects roles, upstream disablement, and sole-owner workspaces', async () => {
  const result = await loader(authRouteTestArgs(new Request(url), {}))
  for (const m of result.data.memberships) expect(m).not.toHaveProperty('manuallyDisabled')
  expect(result.data.inviteMode).toBe('none')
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
// unset rolling-upgrade flags shown as Invited/Not joined, or Disabled losing precedence.
it.each([
  {
    label: 'credential_link',
    mode: InviteMode.CREDENTIAL_LINK,
    canResend: false,
    expectedMode: 'credential_link',
    rows: [
      [
        member('joined', true, OrganizationRole.OWNER, {
          hasSignInCredential: true,
          hasUserIdentifier: false,
        }),
        'Enabled',
      ],
      [
        member('invited', true, OrganizationRole.MEMBER, {
          hasSignInCredential: false,
          hasUserIdentifier: false,
        }),
        'Invited',
      ],
      [
        member('suspended', false, OrganizationRole.MEMBER, {
          upstreamDisabled: true,
          hasSignInCredential: false,
        }),
        'Disabled',
      ],
      [member('rolling', true, OrganizationRole.MEMBER), 'Enabled'],
    ] as const,
  },
  {
    label: 'identity_provider (without directory hook)',
    mode: InviteMode.IDENTITY_PROVIDER,
    canResend: false,
    expectedMode: 'identity_provider',
    rows: [
      [member('joined', true, OrganizationRole.OWNER, { hasUserIdentifier: true }), 'Enabled'],
      [
        member('preAdded', true, OrganizationRole.MEMBER, { hasUserIdentifier: false }),
        'Not joined',
      ],
      [
        member('suspended', false, OrganizationRole.MEMBER, {
          upstreamDisabled: true,
          hasUserIdentifier: false,
        }),
        'Disabled',
      ],
      [member('rolling', true, OrganizationRole.MEMBER), 'Enabled'],
    ] as const,
  },
  {
    label: 'identity_provider (with directory hook)',
    mode: InviteMode.IDENTITY_PROVIDER,
    canResend: true,
    expectedMode: 'identity_provider',
    rows: [
      [member('joined', true, OrganizationRole.OWNER, { hasUserIdentifier: true }), 'Enabled'],
      [member('invited', true, OrganizationRole.MEMBER, { hasUserIdentifier: false }), 'Invited'],
      [
        member('suspended', false, OrganizationRole.MEMBER, {
          upstreamDisabled: true,
          hasUserIdentifier: false,
        }),
        'Disabled',
      ],
      [member('rolling', true, OrganizationRole.MEMBER), 'Enabled'],
    ] as const,
  },
  {
    label: 'none (after moving to an identity provider)',
    mode: InviteMode.NONE,
    canResend: false,
    expectedMode: 'none',
    rows: [
      [member('joined', true, OrganizationRole.OWNER, { hasUserIdentifier: true }), 'Enabled'],
      [
        member('unjoinedCred', true, OrganizationRole.MEMBER, {
          hasSignInCredential: true,
          hasUserIdentifier: false,
        }),
        'Not joined',
      ],
      [
        member('unjoinedEmail', true, OrganizationRole.MEMBER, {
          hasSignInCredential: false,
          hasUserIdentifier: false,
        }),
        'Not joined',
      ],
      [
        member('suspended', false, OrganizationRole.MEMBER, {
          upstreamDisabled: true,
          hasUserIdentifier: false,
        }),
        'Disabled',
      ],
      [member('rolling', true, OrganizationRole.MEMBER), 'Enabled'],
    ] as const,
  },
])('derives member State in $label mode', async ({ mode, canResend, expectedMode, rows }) => {
  inviteMode = mode
  canResendInvitation = canResend
  listedMemberships = rows.map(([m]) => m)
  const result = await loader(authRouteTestArgs(new Request(url), {}))
  expect(result.data.inviteMode).toBe(expectedMode)
  expect(result.data.canResendInvitation).toBe(canResend)
  expect(
    result.data.memberships.map((m) => [m.name.slice('organizationMemberships/'.length), m.state]),
  ).toEqual(rows.map(([m, state]) => [m.name.slice('organizationMemberships/'.length), state]))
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
    'This person is the only owner of a workspace. Choose a person to take over their workspaces.',
  ],
  [
    'OWNER_TARGET_NOT_ENABLED',
    'This person does not have an enabled organization membership. Choose another person.',
  ],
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
    data: { error: "Coral could not change this person's role. Coral is not available." },
  })
  expect(roleUpdates).toHaveLength(beforeCount)
})

// Catches: last-owner, conflict, or rolling-upgrade `UNIMPLEMENTED` refusals
// losing their guidance on role forms.
it.each([
  [
    'LAST_ORGANIZATION_OWNER',
    { role: 'member' },
    Code.FailedPrecondition,
    409,
    'This organization must keep one enabled owner. Assign another owner first.',
  ],
  [
    'ETAG_MISMATCH',
    { role: 'owner' },
    Code.Aborted,
    409,
    "Coral could not change this person's role. This item changed. Reload the page. Review the changes before you try again.",
  ],
  [
    'UNIMPLEMENTED',
    { role: 'owner' },
    Code.Unimplemented,
    501,
    'Wait for the Coral upgrade to finish. Then try again.',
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
    'ada already uses this email address. Enter a different email address.',
  ],
  [
    'an invited member with no display name yet',
    {},
    coralRefusal(Code.AlreadyExists, 'EMAIL_HELD', {
      membership: 'organizationMemberships/unnamed',
    }),
    409,
    'Another member already uses this email address. Enter a different email address.',
  ],
  [
    'a deployment whose sign-in mode forbids invitations',
    {},
    coralRefusal(Code.FailedPrecondition, 'NOT_ALLOWED_BY_SIGN_IN'),
    409,
    'Your sign-in settings do not allow this action. Reload the page.',
  ],
  [
    'an older Coral Instance during a rolling upgrade',
    {},
    new ConnectError('UNIMPLEMENTED', Code.Unimplemented),
    501,
    'Wait for the Coral upgrade to finish. Then try again.',
  ],
  [
    'an external directory rate limit',
    {},
    coralRefusal(Code.ResourceExhausted, 'DIRECTORY_RATE_LIMITED'),
    429,
    'The external directory has too many requests. Wait a moment. Then try again.',
  ],
  [
    'a generic outage while inviting',
    {},
    new ConnectError('UNAVAILABLE', Code.Unavailable),
    503,
    'Coral could not invite this person. Coral is not available.',
  ],
  [
    'a generic outage while pre-adding a member',
    { mode: 'add' },
    new ConnectError('UNAVAILABLE', Code.Unavailable),
    503,
    'Coral could not add this person. Coral is not available.',
  ],
] as const)('surfaces invite refusal for %s', async (_, extraFields, err, status, error) => {
  listedMemberships = [
    ...listedMemberships,
    member('unnamed', true, OrganizationRole.MEMBER, { displayName: '', email: 'u@x.io' }),
  ]
  inviteError = err
  const result = await invite({ email: 'ada@example.com', ...extraFields })
  expect(result).toMatchObject({ init: { status }, data: { error, credential: null } })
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
    data: { error: null, credential: null, message: 'Invitation resent.' },
  })
  expect(resent).toEqual([{ name: 'organizationMemberships/ben', requestId }])

  for (const [err, status, error] of [
    [
      coralRefusal(Code.ResourceExhausted, 'DIRECTORY_RATE_LIMITED'),
      429,
      'The external directory has too many requests. Wait a moment. Then try again.',
    ],
    [
      coralRefusal(Code.FailedPrecondition, 'NOT_ALLOWED_BY_SIGN_IN'),
      409,
      'Your sign-in settings do not allow this action. Reload the page.',
    ],
    [
      new ConnectError('UNIMPLEMENTED', Code.Unimplemented),
      501,
      'Wait for the Coral upgrade to finish. Then try again.',
    ],
  ] as const) {
    resendError = err
    const failed = await resend({}, 'ben')
    expect(failed).toMatchObject({ init: { status }, data: { error, credential: null } })
  }

  refuse = 'DIRECTORY_RATE_LIMITED'
  refuseCode = Code.ResourceExhausted
  const rateLimitedRemove = await remove({}, 'cy')
  expect(rateLimitedRemove).toMatchObject({
    init: { status: 429 },
    data: {
      error: 'The external directory has too many requests. Wait a moment. Then try again.',
      credential: null,
    },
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
  ['inviteOrganizationMember', { email: '   ', requestId }],
  ['inviteOrganizationMember', { email: `${'a'.repeat(321)}@x.io`, requestId }],
  ['inviteOrganizationMember', { email: 'new@example.com', requestId: '' }],
])('rejects malformed %s submission %j with 400', async (intent, fields) => {
  const thrown = await (
    intent === 'inviteOrganizationMember'
      ? invite(fields as Record<string, string>)
      : intent === 'resendOrganizationMemberInvitation'
        ? resend(fields as Record<string, string>)
        : submit(intent, fields as Record<string, string>)
  ).then(
    () => undefined,
    (error: unknown) => error,
  )
  expect((thrown as Response).status).toBe(400)
  expect(roleUpdates).toEqual([])
  expect(removed).toEqual([])
  expect(invited).toEqual([])
  expect(resent).toEqual([])
})

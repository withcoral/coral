import { ConnectError, Code } from '@connectrpc/connect'
import { beforeEach, expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { WorkspaceMembershipOrder } from '@/generated/coral/management/v1/membership_pb'
import { OrganizationRole } from '@/generated/coral/management/v1/organization_membership_pb'
import {
  InviteMode,
  WorkspaceRole,
  WorkspaceState,
} from '@/generated/coral/management/v1/workspace_pb'
import { fakeManagementTransport } from '@/lib/management.test-support'
import { action, loader } from './workspace-members'

const coral = vi.hoisted(() => ({ transport: undefined as unknown }))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => coral.transport,
}))
const workspace = '00000000-0000-4000-8000-000000000001'
const requestId = '00000000-0000-4000-8000-0000000000aa'
const origin = 'http://127.0.0.1:3000'
const url = `${origin}/workspaces/${workspace}/members`
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/
const person = (id: string, email: string, enabled = true) => ({
  enabled,
  profile: { user: `users/${id}`, displayName: id, email },
})
let added: { email: string; requestId: string }[]
let invited: { email: string; requestId: string }[]
// Invites and adds in the order the action makes them.
let calls: string[]
let refuse: Set<string>
let refuseInvite: Set<string>
// How Coral refuses to invite someone already invited, by email.
let alreadyInvited: Map<string, ConnectError>
// The workspace was deleted, or you lost access to it, after the page loaded.
let workspaceGone: boolean
// People Coral cannot find in the organization.
let unknown: Set<string>
let inviteMode: InviteMode
let canResendInvitation: boolean | undefined
let currentRole: OrganizationRole
let listOrganization: () => { memberships: ReturnType<typeof person>[] }
let lastMembersRequest: {
  pageToken: string
  orderBy: WorkspaceMembershipOrder
  role: WorkspaceRole
  query: string
} | null
let appliedMembersOrder: WorkspaceMembershipOrder

beforeEach(() => {
  added = []
  invited = []
  calls = []
  refuse = new Set()
  refuseInvite = new Set()
  alreadyInvited = new Map()
  workspaceGone = false
  unknown = new Set()
  inviteMode = InviteMode.UNSPECIFIED
  canResendInvitation = undefined
  currentRole = OrganizationRole.MEMBER
  lastMembersRequest = null
  appliedMembersOrder = WorkspaceMembershipOrder.NAME_ASC
  listOrganization = () => ({
    memberships: [
      person('ada', 'ada@example.com'),
      person('ben', 'ben@example.com'),
      person('cy', 'cy@example.com', false),
      person('dee', ''),
      person('eli', 'eli@example.com'),
    ],
  })
  coral.transport = fakeManagementTransport({
    workspaces: {
      getWorkspace: ({ name }) => {
        if (workspaceGone) throw new ConnectError('not found', Code.NotFound)
        return {
          name,
          effectiveRole: WorkspaceRole.OWNER,
          state: WorkspaceState.ACTIVE,
          inviteMode,
          canResendInvitation,
        }
      },
    },
    memberships: {
      // Ada is on the first page of members and Ben on the second.
      listWorkspaceMemberships: ({ pageToken, orderBy, role, query }) => {
        if (!lastMembersRequest) {
          lastMembersRequest = { pageToken, orderBy, role, query }
        }
        const id = pageToken ? 'ben' : 'ada'
        return {
          memberships: [
            {
              name: `workspaces/${workspace}/memberships/${id}`,
              user: `users/${id}`,
              role: WorkspaceRole.MEMBER,
            },
          ],
          nextPageToken: pageToken ? '' : 'page-2',
          appliedOrder: appliedMembersOrder,
        }
      },
      listWorkspaceOwners: () => ({
        owners: [
          { user: 'users/ada', enabled: true },
          { user: 'users/cy', enabled: false },
        ],
      }),
      // Ada is the last owner.
      deleteWorkspaceMembership: () => {
        throw new ConnectError('LAST_WORKSPACE_OWNER', Code.FailedPrecondition)
      },
      updateWorkspaceMembership: () => {
        throw new ConnectError('LAST_WORKSPACE_OWNER', Code.FailedPrecondition)
      },
      createWorkspaceMembership: (request) => {
        const { email } = request
        if (refuse.has(email)) throw new ConnectError('exists', Code.AlreadyExists)
        if (unknown.has(email)) throw new ConnectError('not found', Code.NotFound)
        added.push({ email, requestId: request.requestId })
        calls.push(`add ${email}`)
        return { profile: { displayName: email.split('@')[0] } }
      },
    },
    organizationMemberships: {
      listOrganizationMemberships: () => listOrganization(),
      inviteOrganizationMember: (request) => {
        const { email } = request
        if (refuseInvite.has(email)) throw new ConnectError('denied', Code.PermissionDenied)
        const refusal = alreadyInvited.get(email)
        if (refusal) throw refusal
        invited.push({ email, requestId: request.requestId })
        calls.push(`invite ${email}`)
        return {}
      },
      getCurrentOrganizationMembership: () => ({ role: currentRole, inviteMode }),
    },
  })
})

// A signed-in deployment: a local one has no members page.
const load = () => loader(authRouteTestArgs(new Request(url), { workspace }))
const add = (...emails: string[]) => addAndInvite(emails, [])
const addAndInvite = (emails: string[], invites: string[], mode?: 'add') => {
  const form = new FormData()
  form.set('intent', 'addMember')
  form.set('role', 'member')
  form.set('requestId', requestId)
  if (mode) form.set('mode', mode)
  for (const email of emails) form.append('email', email)
  for (const email of invites) form.append('invite', email)
  return action(
    authRouteTestArgs(new Request(url, { method: 'POST', headers: { origin }, body: form }), {
      workspace,
    }),
  )
}

const change = (fields: Record<string, string>) => {
  const form = new FormData()
  form.set('name', `workspaces/${workspace}/memberships/ada`)
  form.set('etag', 'etag')
  for (const [name, value] of Object.entries(fields)) form.set(name, value)
  return action(
    authRouteTestArgs(new Request(url, { method: 'POST', headers: { origin }, body: form }), {
      workspace,
    }),
  )
}

// Catches: a disabled owner reaching the page as enabled, so the members list
// and the owner directory cannot mark them.
it('tells the page which owners are disabled', async () => {
  const result = await load()
  expect(result.data.owners.map((o) => [o.user, o.enabled])).toEqual([
    ['users/ada', true],
    ['users/cy', false],
  ])
})

// Catches: the last owner told only that "the current settings do not allow
// this change", with no way to know they must assign another owner.
it.each([
  ['leaving', { intent: 'leave' }],
  ['removal', { intent: 'membership', operation: 'remove' }],
  ['demotion', { intent: 'membership', operation: 'update', role: 'member' }],
])('explains why Coral refuses the %s of the last owner', async (_, fields) => {
  const result = await change(fields)
  expect(result).toMatchObject({
    init: { status: 409 },
    data: {
      error: 'This workspace must keep one owner. Assign another owner first.',
    },
  })
})

// Catches: offering people who are already members on any page, disabled, or
// have no email to add them by.
it('offers enabled organization members with an email who are not members yet', async () => {
  const result = await load()
  expect(result.data.candidates?.map((p) => p.email)).toEqual(['eli@example.com'])
})

// Catches: a workspace owner who cannot list the organization losing the page,
// or losing invite_mode / optional can_resend_invitation needed for the Add members dialog hint.
it.each([
  ['none (unspecified)', InviteMode.UNSPECIFIED, undefined, 'none'],
  ['credential_link', InviteMode.CREDENTIAL_LINK, false, 'credential_link'],
  [
    'identity_provider (older Coral, field unset)',
    InviteMode.IDENTITY_PROVIDER,
    undefined,
    'identity_provider',
  ],
  [
    'identity_provider (without directory hook)',
    InviteMode.IDENTITY_PROVIDER,
    false,
    'identity_provider',
  ],
  [
    'identity_provider (with directory hook)',
    InviteMode.IDENTITY_PROVIDER,
    true,
    'identity_provider',
  ],
] as const)(
  'falls back to typed emails and projects invite capabilities for %s when you cannot list the organization',
  async (_, mode, canResend, expectedMode) => {
    inviteMode = mode
    canResendInvitation = canResend
    listOrganization = () => {
      throw new ConnectError('denied', Code.PermissionDenied)
    }
    const result = await load()
    expect(result.data.candidates).toBeNull()
    expect(result.data.organizationEmails).toBeNull()
    expect(result.data.disabledEmails).toBeNull()
    expect(result.data.inviteMode).toBe(expectedMode)
    expect(result.data.canResendInvitation).toBe(canResend)
  },
)

// Catches: a disabled member or one already in the workspace offered as
// someone to invite, or an offer to invite where Coral cannot.
it.each([
  ['identity_provider', InviteMode.IDENTITY_PROVIDER, ['ada', 'ben', 'cy', 'eli']],
  ['credential_link', InviteMode.CREDENTIAL_LINK, null],
  ['none', InviteMode.UNSPECIFIED, null],
] as const)('gives organization owners every organization email for %s', async (_, mode, ids) => {
  inviteMode = mode
  const result = await load()
  expect(result.data.organizationEmails).toEqual(ids?.map((id) => `${id}@example.com`) ?? null)
})

// Catches: a disabled member's email entered with no mark until Coral refuses
// it, in any invite mode.
it.each([
  ['identity_provider', InviteMode.IDENTITY_PROVIDER],
  ['credential_link', InviteMode.CREDENTIAL_LINK],
  ['none', InviteMode.UNSPECIFIED],
] as const)('tells organization owners which members are disabled for %s', async (_, mode) => {
  inviteMode = mode
  const result = await load()
  expect(result.data.disabledEmails).toEqual(['cy@example.com'])
})

// Catches: an add before its invite, which Coral refuses as someone it cannot
// find, or an invite that shares the add's idempotency key or changes when the
// form is resent.
it('invites the people the form names before adding them, each with keys of their own', async () => {
  await addAndInvite(['ben@example.com', 'New@example.com'], ['new@example.com'])
  expect(calls).toEqual(['add ben@example.com', 'invite New@example.com', 'add New@example.com'])
  const keys = [...invited, ...added].map((c) => c.requestId)
  expect(new Set(keys).size).toBe(3)
  for (const key of keys) expect(key).toMatch(UUID)

  invited = []
  await addAndInvite(['ben@example.com', 'New@example.com'], ['new@example.com'])
  expect(invited.map((i) => i.requestId)).toEqual([keys[0]])
})

// Catches: a form that invites someone it does not add.
it('refuses to invite someone the form does not add', async () => {
  await expect(addAndInvite(['ben@example.com'], ['new@example.com'])).rejects.toMatchObject({
    status: 400,
  })
  expect(calls).toEqual([])
})

// Catches: an add tried after its invite failed, or a failed invite/pre-add
// reported with the wrong verb.
it.each([
  ['invite', undefined, /^Coral added ben\. new@example\.com: Coral could not invite/],
  [
    'plain identity provider pre-add',
    'add',
    /^Coral added ben\. new@example\.com: Coral could not add/,
  ],
] as const)('does not add someone whose %s fails', async (_, mode, expectedError) => {
  refuseInvite = new Set(['new@example.com'])
  const result = await addAndInvite(
    ['ben@example.com', 'new@example.com'],
    ['new@example.com'],
    mode,
  )
  expect(calls).toEqual(['add ben@example.com'])
  expect(result).toMatchObject({
    data: {
      error: expect.stringMatching(expectedError),
      refused: ['new@example.com'],
      notFound: [],
    },
  })
})

// Catches: someone invited meanwhile, in another tab or by another owner, or
// an invite that already ran before a retry, reported as a failed invite and
// never added.
it.each([
  [
    'the organization already holds their email',
    new ConnectError('EMAIL_HELD', Code.AlreadyExists),
  ],
  [
    'their invite already ran',
    new ConnectError('REQUEST_ALREADY_APPLIED', Code.FailedPrecondition),
  ],
])('adds someone when %s', async (_, refusal) => {
  alreadyInvited = new Map([['new@example.com', refusal]])
  const result = await addAndInvite(['new@example.com'], ['new@example.com'])
  expect(calls).toEqual(['add new@example.com'])
  expect(result).toMatchObject({ data: { error: null } })
})

// Catches: one person sent twice, in two cases, so the second invite or add
// replays the first one's key and fails.
it('adds an email once whatever its case', async () => {
  await addAndInvite(['New@example.com', 'new@example.com'], ['new@example.com'])
  expect(calls).toEqual(['invite New@example.com', 'add New@example.com'])
})

// Catches: a workspace you can no longer reach shown as people who are not in
// the organization, with their chips marked.
it('reports a workspace you can no longer reach as an error, not as missing people', async () => {
  unknown = new Set(['ana@example.com', 'bo@example.com'])
  workspaceGone = true
  const result = await add('ana@example.com', 'bo@example.com')
  expect(result).toMatchObject({
    data: { refused: ['ana@example.com', 'bo@example.com'], notFound: [] },
  })
  expect(result).not.toMatchObject({ data: { warning: true } })
})

// Catches: people Coral cannot find shown as an error, left unmarked, or told
// to do what their organization role or invite mode does not allow.
it.each([
  [
    'a member, where an identity provider invites (directory hook)',
    OrganizationRole.MEMBER,
    InviteMode.IDENTITY_PROVIDER,
    true,
    'To add someone new, ask an organization owner to invite them.',
  ],
  [
    'an owner, where an identity provider invites (directory hook)',
    OrganizationRole.OWNER,
    InviteMode.IDENTITY_PROVIDER,
    true,
    'To add someone new, invite them to your organization first.',
  ],
  [
    'a member, where a plain identity provider pre-adds',
    OrganizationRole.MEMBER,
    InviteMode.IDENTITY_PROVIDER,
    false,
    'To add someone new, ask an organization owner to add them.',
  ],
  [
    'an owner, where a plain identity provider pre-adds',
    OrganizationRole.OWNER,
    InviteMode.IDENTITY_PROVIDER,
    false,
    'To add someone new, add them to your organization first.',
  ],
  [
    'a member, against an older Coral Instance leaving canResendInvitation unset',
    OrganizationRole.MEMBER,
    InviteMode.IDENTITY_PROVIDER,
    undefined,
    'To add someone new, ask an organization owner to invite them.',
  ],
  [
    'anyone, where nobody invites',
    OrganizationRole.OWNER,
    InviteMode.UNSPECIFIED,
    false,
    'To add someone new, ask them to sign in to Coral first.',
  ],
] as const)('warns %s about people Coral cannot find', async (_, role, mode, canResend, hint) => {
  currentRole = role
  inviteMode = mode
  canResendInvitation = canResend
  unknown = new Set(['ana@example.com', 'bo@example.com'])
  const result = await add('ben@example.com', 'ana@example.com', 'bo@example.com')
  // Nothing failed, so the answer is not an error status.
  expect(result).toMatchObject({ init: null })
  expect(result).toMatchObject({
    data: {
      error: `Coral added ben. 2 people are not in your organization. Check their emails. ${hint}`,
      warning: true,
      refused: ['ana@example.com', 'bo@example.com'],
      notFound: ['ana@example.com', 'bo@example.com'],
    },
  })
})

// Catches: an organization owner told to invite someone who is already in the
// organization, but whom an external directory disabled, or an enabled member
// whom Coral cannot add called disabled.
it.each([
  [
    'a disabled member',
    ['cy@example.com'],
    'An external directory lists cy as disabled. You cannot add them.',
  ],
  [
    'disabled members',
    ['cy@example.com', 'Dan@example.com'],
    'An external directory lists 2 people as disabled. You cannot add them.',
  ],
  [
    'a disabled member and someone outside the organization',
    ['cy@example.com', 'ana@example.com'],
    'An external directory lists cy as disabled. You cannot add them. ana@example.com is not in your organization. Check the email. To add someone new, invite them to your organization first.',
  ],
  [
    'an enabled member Coral cannot add',
    ['ben@example.com'],
    'ben@example.com is not in your organization. Check the email. To add someone new, invite them to your organization first.',
  ],
])('names %s to an organization owner', async (_, emails, warning) => {
  currentRole = OrganizationRole.OWNER
  inviteMode = InviteMode.IDENTITY_PROVIDER
  listOrganization = () => ({
    memberships: [
      person('ben', 'ben@example.com'),
      person('cy', 'cy@example.com', false),
      person('dan', 'dan@example.com', false),
    ],
  })
  unknown = new Set(emails)
  const result = await add(...emails)
  expect(result).toMatchObject({
    data: { error: warning, warning: true, refused: emails, notFound: emails },
  })
})

it('names a disabled member beside the people Coral added', async () => {
  currentRole = OrganizationRole.OWNER
  unknown = new Set(['cy@example.com'])
  const result = await add('ben@example.com', 'cy@example.com')
  expect(result).toMatchObject({
    data: {
      error: 'Coral added ben. An external directory lists cy as disabled. You cannot add them.',
    },
  })
})

// Catches: a disabled member told to get an invite when Reef cannot tell who
// is disabled.
it('drops the hint about inviting when Reef cannot tell who is disabled', async () => {
  currentRole = OrganizationRole.OWNER
  inviteMode = InviteMode.IDENTITY_PROVIDER
  listOrganization = () => {
    throw new ConnectError('unavailable', Code.Unavailable)
  }
  unknown = new Set(['cy@example.com'])
  const result = await add('cy@example.com')
  expect(result).toMatchObject({
    data: { error: 'cy@example.com is not in your organization. Check the email.', warning: true },
  })
})

// Catches: a member, who cannot list the organization, losing the warning.
it('warns a member about a disabled person as someone Coral cannot find', async () => {
  currentRole = OrganizationRole.MEMBER
  inviteMode = InviteMode.IDENTITY_PROVIDER
  unknown = new Set(['cy@example.com'])
  const result = await add('cy@example.com')
  expect(result).toMatchObject({
    data: {
      error:
        'cy@example.com is not in your organization. Check the email. To add someone new, ask an organization owner to invite them.',
      warning: true,
    },
  })
})

it('names the one person Coral cannot find', async () => {
  unknown = new Set(['ana@example.com'])
  const result = await add('ana@example.com')
  expect(result).toMatchObject({
    data: {
      error:
        'ana@example.com is not in your organization. Check the email. To add someone new, ask them to sign in to Coral first.',
      warning: true,
    },
  })
})

// Catches: a refusal that is not about finding the person hidden in a warning.
it('reports other refusals beside people Coral cannot find as an error', async () => {
  refuse = new Set(['cy@example.com'])
  unknown = new Set(['ana@example.com'])
  const result = await add('cy@example.com', 'ana@example.com')
  expect(result).toMatchObject({
    data: { refused: ['cy@example.com', 'ana@example.com'], notFound: ['ana@example.com'] },
  })
  expect(result).not.toMatchObject({ data: { warning: true } })
})

// Catches: one idempotency key shared across several adds, which the server
// would treat as one request, or keys that change when the form is resent.
it('gives each added person a stable request ID of their own', async () => {
  await add('ben@example.com', 'cy@example.com')
  const first = added.map((a) => a.requestId)
  added = []
  await add('ben@example.com', 'cy@example.com')
  expect(added.map((a) => a.requestId)).toEqual(first)
  expect(new Set(first).size).toBe(2)
  for (const id of first) expect(id).toMatch(UUID)

  added = []
  await add('ben@example.com')
  expect(added).toEqual([{ email: 'ben@example.com', requestId }])
})

it.each([
  {
    name: 'everyone added',
    emails: ['ben@example.com', 'cy@example.com'],
    refused: [],
    expected: { error: null, message: '2 people added to the workspace.' },
  },
  {
    name: 'one refused of two',
    emails: ['ben@example.com', 'cy@example.com'],
    refused: ['cy@example.com'],
    expected: {
      error: expect.stringMatching(
        /^Coral added ben\. cy@example\.com: Coral could not add this person\. This person is already/,
      ),
      refused: ['cy@example.com'],
    },
  },
  {
    name: 'the only person refused',
    emails: ['cy@example.com'],
    refused: ['cy@example.com'],
    expected: {
      error: expect.stringMatching(
        /^Coral could not add this person\. This person is already a member/,
      ),
      refused: ['cy@example.com'],
    },
  },
])('reports $name and which people to retry', async ({ emails, refused, expected }) => {
  refuse = new Set(refused)
  const result = await add(...emails)
  expect(result).toMatchObject({ data: expected })
  expect(added.map((a) => a.email)).toEqual(emails.filter((e) => !refuse.has(e)))
})

it('forwards sort, role, and query params to Coral and reports serverApplied', async () => {
  appliedMembersOrder = WorkspaceMembershipOrder.ROLE_DESC
  const result = await loader(
    authRouteTestArgs(new Request(`${url}?sort=role&dir=desc&role=member&q=ben&members=page-2`), {
      workspace,
    }),
  )
  expect(lastMembersRequest).toEqual({
    pageToken: 'page-2',
    orderBy: WorkspaceMembershipOrder.ROLE_DESC,
    role: WorkspaceRole.MEMBER,
    query: 'ben',
  })
  expect(result.data.list).toEqual({
    column: 'role',
    direction: 'descending',
    role: 'Member',
    query: 'ben',
    serverApplied: true,
  })

  lastMembersRequest = null
  appliedMembersOrder = WorkspaceMembershipOrder.UNSPECIFIED
  const legacy = await load()
  expect(legacy.data.list.serverApplied).toBe(false)
})

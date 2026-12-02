import { Code, ConnectError } from '@connectrpc/connect'
import { beforeEach, expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import {
  OrganizationMembershipState,
  OrganizationRole,
} from '@/generated/coral/management/v1/organization_membership_pb'
import { WorkspaceState } from '@/generated/coral/management/v1/workspace_pb'
import { fakeManagementTransport } from '@/lib/management.test-support'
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
  flags: { manuallyDisabled?: boolean; upstreamDisabled?: boolean } = {},
) => ({
  name: `organizationMemberships/${id}`,
  etag: id,
  role,
  enabled,
  profile: { user: `users/${id}`, displayName: id },
  ...flags,
})
let removed: { name: string; etag: string; transferTo: string }[]
let roleUpdates: { name: string; etag: string; role: OrganizationRole }[]
let stateUpdates: { name: string; etag: string; state: OrganizationMembershipState }[]
let refuse: string | null
let refuseCode: Code
let currentLookupFailure: boolean

beforeEach(() => {
  removed = []
  roleUpdates = []
  stateUpdates = []
  refuse = null
  refuseCode = Code.FailedPrecondition
  currentLookupFailure = false
  coral.transport = fakeManagementTransport({
    organizationMemberships: {
      listOrganizationMemberships: () => ({
        memberships: [
          member('ada', true, OrganizationRole.OWNER),
          member('ben'),
          // Unset optional flags fall back to `!enabled` and `false` (ADR 0046).
          member('cy', false),
          // Upstream-suspended without manual disablement stays distinct.
          member('dee', false, OrganizationRole.MEMBER, {
            manuallyDisabled: false,
            upstreamDisabled: true,
          }),
        ],
      }),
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
      setOrganizationMembershipEnabled: ({ name, etag, state }) => {
        if (refuse) throw new ConnectError(refuse, refuseCode)
        stateUpdates.push({ name, etag, state })
        const id = name.slice('organizationMemberships/'.length)
        const manuallyDisabled = state === OrganizationMembershipState.DISABLED
        return member(id, !manuallyDisabled, OrganizationRole.MEMBER, {
          manuallyDisabled,
          upstreamDisabled: false,
        })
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

// Catches: the removal dialog missing its transfer step for a sole owner,
// offering a disabled member as the new owner, or conflating upstream
// suspension with manual disablement.
it('projects roles, manual vs upstream disablement, and sole-owner workspaces', async () => {
  const result = await loader(authRouteTestArgs(new Request(url), {}))
  expect(
    result.data.memberships.map((m) => ({
      name: m.name,
      role: m.role,
      enabled: m.enabled,
      manuallyDisabled: m.manuallyDisabled,
      upstreamDisabled: m.upstreamDisabled,
      soleOwnerOf: m.soleOwnerOf,
    })),
  ).toEqual([
    {
      name: 'organizationMemberships/ada',
      role: 'Owner',
      enabled: true,
      manuallyDisabled: false,
      upstreamDisabled: false,
      soleOwnerOf: [],
    },
    {
      name: 'organizationMemberships/ben',
      role: 'Member',
      enabled: true,
      manuallyDisabled: false,
      upstreamDisabled: false,
      soleOwnerOf: ['Research'],
    },
    {
      name: 'organizationMemberships/cy',
      role: 'Member',
      enabled: false,
      manuallyDisabled: true,
      upstreamDisabled: false,
      soleOwnerOf: [],
    },
    {
      name: 'organizationMemberships/dee',
      role: 'Member',
      enabled: false,
      manuallyDisabled: false,
      upstreamDisabled: true,
      soleOwnerOf: [],
    },
  ])
  expect(result.data.candidates.map((p) => p.name)).toEqual([
    'organizationMemberships/ada',
    'organizationMemberships/ben',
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

// Catches: disabling or enabling a member sending the wrong state enum.
it('disables and enables a member', async () => {
  const disabled = await submit('setOrganizationMemberEnabled', { state: 'disabled' }, 'ben')
  expect(disabled).toMatchObject({
    data: { error: null, message: 'Member disabled.' },
  })

  const enabled = await submit('setOrganizationMemberEnabled', { state: 'enabled' }, 'cy')
  expect(enabled).toMatchObject({
    data: { error: null, message: 'Member enabled.' },
  })

  expect(stateUpdates).toEqual([
    {
      name: 'organizationMemberships/ben',
      etag: 'ben',
      state: OrganizationMembershipState.DISABLED,
    },
    {
      name: 'organizationMemberships/cy',
      etag: 'cy',
      state: OrganizationMembershipState.ENABLED,
    },
  ])
})

// Catches: last-owner, conflict, or rolling-upgrade `UNIMPLEMENTED` refusals
// losing their guidance on role and state forms.
it.each([
  [
    'setOrganizationMemberRole',
    { role: 'member' },
    'LAST_ORGANIZATION_OWNER',
    Code.FailedPrecondition,
    409,
    'This organization must keep one enabled owner. Assign another owner first.',
  ],
  [
    'setOrganizationMemberEnabled',
    { state: 'disabled' },
    'LAST_ORGANIZATION_OWNER',
    Code.FailedPrecondition,
    409,
    'This organization must keep one enabled owner. Assign another owner first.',
  ],
  [
    'setOrganizationMemberEnabled',
    { state: 'disabled' },
    'ETAG_MISMATCH',
    Code.Aborted,
    409,
    "Coral could not change this person's access. This item changed. Reload the page. Review the changes before you try again.",
  ],
  [
    'setOrganizationMemberRole',
    { role: 'owner' },
    'UNIMPLEMENTED',
    Code.Unimplemented,
    501,
    'Wait for the Coral upgrade to finish. Then try again.',
  ],
  [
    'setOrganizationMemberEnabled',
    { state: 'disabled' },
    'UNIMPLEMENTED',
    Code.Unimplemented,
    501,
    'Wait for the Coral upgrade to finish. Then try again.',
  ],
] as const)('surfaces %s refusal %s', async (intent, fields, reason, code, status, error) => {
  refuse = reason
  refuseCode = code
  const result = await submit(intent, fields, 'ada')
  expect(result).toMatchObject({ init: { status }, data: { error } })
})

// Catches: forged targets or unknown role/state strings reaching Coral.
it.each([
  ['setOrganizationMemberRole', { name: 'workspaces/x/memberships/ben', role: 'owner' }],
  ['setOrganizationMemberRole', { role: 'admin' }],
  ['setOrganizationMemberEnabled', { name: 'users/ben', state: 'disabled' }],
  ['setOrganizationMemberEnabled', { state: 'paused' }],
  ['removeOrganizationMember', { name: 'users/ben' }],
])('rejects malformed %s submission %j with 400', async (intent, fields) => {
  const thrown = await submit(intent, fields).then(
    () => undefined,
    (error: unknown) => error,
  )
  expect((thrown as Response).status).toBe(400)
  expect(roleUpdates).toEqual([])
  expect(stateUpdates).toEqual([])
  expect(removed).toEqual([])
})

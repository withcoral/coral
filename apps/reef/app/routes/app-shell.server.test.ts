import type { ShouldRevalidateFunctionArgs } from 'react-router'
import { Code, ConnectError } from '@connectrpc/connect'
import { expect, it, vi } from 'vitest'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { hostedRuntimeConfig } from '@/auth/test-config'
import {
  CloudExecutionsPausedReason,
  Edition,
  EnterpriseFeatureState,
} from '@/generated/coral/management/v1/edition_pb'
import { OrganizationRole } from '@/generated/coral/management/v1/organization_membership_pb'
import {
  InviteMode,
  WorkspaceRole,
  WorkspaceState,
} from '@/generated/coral/management/v1/workspace_pb'
import { fakeManagementTransport } from '@/lib/management.test-support'
import { loader, shouldRevalidate } from './app-shell'

const transport = fakeManagementTransport({
  workspaces: {
    listWorkspaces: ({ pageToken }) => {
      if (noWorkspaces) return { workspaces: [], nextPageToken: '' }
      return pageToken === ''
        ? {
            workspaces: [workspace(1), workspace(2, WorkspaceState.ARCHIVED)],
            nextPageToken: 'p2',
          }
        : { workspaces: [workspace(3)], nextPageToken: '' }
    },
  },
  organizationMemberships: {
    getCurrentOrganizationMembership: () => {
      if (membershipUnavailable) throw new ConnectError('down', Code.Unavailable)
      return { role, inviteMode, canChangePassword }
    },
  },
  secretStores: {
    listSecretStores: () => {
      if (secretStores === 'unavailable') throw new ConnectError('down', Code.Unavailable)
      return { secretStores: [], disabled: secretStores === 'off' }
    },
  },
  editions: {
    getEdition: () => {
      if (edition === 'unavailable') throw new ConnectError('down', Code.Unavailable)
      return { ...edition, features: [...edition.features] }
    },
  },
  releases: {
    getNewerRelease: () => {
      if (release === 'unavailable') throw new ConnectError('down', Code.Unavailable)
      return { release }
    },
  },
})
let role = OrganizationRole.UNSPECIFIED
let inviteMode = InviteMode.UNSPECIFIED
let canChangePassword: boolean | undefined
let membershipUnavailable = false
let noWorkspaces = false
let release: { version: string; notesUrl: string } | undefined | 'unavailable'
let edition:
  | {
      edition: Edition
      features: readonly { id: string; displayName: string; state: EnterpriseFeatureState }[]
      cloudManaged?: boolean
      executionsPausedReason?: CloudExecutionsPausedReason
      organizationName?: string
    }
  | 'unavailable' = { edition: Edition.COMMUNITY, features: [] }
let secretStores: 'none defined' | 'off' | 'unavailable' = 'none defined'
vi.mock('@/lib/coral-request.server', () => ({ managementTransportForRequest: () => transport }))

function workspace(id: number, state = WorkspaceState.ACTIVE) {
  return {
    name: `workspaces/00000000-0000-4000-8000-00000000000${id}`,
    displayName: `Workspace ${id}`,
    state,
    effectiveRole: WorkspaceRole.MEMBER,
    mcpEndpoint: `https://coral.example.com/mcp/${id}`,
    etag: `etag-${id}`,
  }
}

// What the sidebar shows for the fixture Workspace `id`.
function sidebarEntry(id: number, state: 'active' | 'archived') {
  return {
    displayName: `Workspace ${id}`,
    path: `/workspaces/00000000-0000-4000-8000-00000000000${id}`,
    effectiveRole: 'member',
    mcpEndpoint: `https://coral.example.com/mcp/${id}`,
    etag: `etag-${id}`,
    state,
  }
}

// Catches: a workspace on a later page missing from the switcher, or an archived
// one listed among the workspaces you can work in.
it('lists the active Workspaces across pages, and no archived one', async () => {
  const result = await loader(authRouteTestArgs(new Request('http://reef/activity'), {}, null))
  expect(result.data.workspaces).toEqual([sidebarEntry(1, 'active'), sidebarEntry(3, 'active')])
})

it.each([
  ['an owner, with a newer release', OrganizationRole.OWNER, '1.4.0', true],
  ['a member, with a newer release', OrganizationRole.MEMBER, '1.4.0', false],
  ['an owner, with nothing newer', OrganizationRole.OWNER, undefined, false],
  ['an owner, when Coral cannot answer', OrganizationRole.OWNER, 'unavailable', false],
] as const)(
  'offers the release notes to %s only when an owner can act on them',
  async (_case, caseRole, version, shown) => {
    role = caseRole
    const notesUrl = 'https://github.com/withcoral/coral/releases/tag/v1.4.0'
    release = version === '1.4.0' ? { version, notesUrl } : version
    const result = await loader(authRouteTestArgs(new Request('http://reef/activity'), {}, null))
    expect(result.data.newerRelease).toEqual(shown ? { version: '1.4.0', notesUrl } : undefined)
  },
)

// Catches: an owner losing the section while their deployment defines no store
// yet, which hides how to define one, or Desktop, which turned them off, keeping it.
it.each([
  ['an owner, with none defined', OrganizationRole.OWNER, 'none defined', true],
  ['an owner, when Coral cannot answer', OrganizationRole.OWNER, 'unavailable', true],
  ['an owner, where the deployment turned them off', OrganizationRole.OWNER, 'off', false],
  ['a member', OrganizationRole.MEMBER, 'none defined', false],
] as const)(
  'offers secret stores to %s only while the deployment has them',
  async (_case, caseRole, stores, shown) => {
    role = caseRole
    secretStores = stores
    const result = await loader(authRouteTestArgs(new Request('http://reef/activity'), {}, null))
    expect(result.data.secretStoresEnabled).toBe(shown)
  },
)

const feature = { id: 'example-feature', displayName: 'Example feature' }

// Catches: a page that cannot tell whether an Enterprise Feature works, or one
// that shows a feature as missing when Coral could not answer.
it.each([
  [
    'a source build',
    { edition: Edition.COMMUNITY, features: [] },
    { edition: 'community', features: [] },
  ],
  [
    'a released build without a license',
    {
      edition: Edition.COMMUNITY,
      features: [{ ...feature, state: EnterpriseFeatureState.NEEDS_ENTERPRISE }],
    },
    { edition: 'community', features: [{ ...feature, state: 'needs_enterprise' }] },
  ],
  [
    'a released build with a license',
    {
      edition: Edition.ENTERPRISE,
      features: [{ ...feature, state: EnterpriseFeatureState.ENABLED }],
    },
    { edition: 'enterprise', features: [{ ...feature, state: 'enabled' }] },
  ],
  [
    'a managed Cloud organization with paused executions',
    {
      edition: Edition.ENTERPRISE,
      features: [{ ...feature, state: EnterpriseFeatureState.ENABLED }],
      cloudManaged: true,
      executionsPausedReason: CloudExecutionsPausedReason.SPEND_LIMIT_REACHED,
      organizationName: 'acme',
    },
    {
      edition: 'enterprise',
      features: [{ ...feature, state: 'enabled' }],
      cloudManaged: true,
      executionsPausedReason: 'spend_limit_reached',
      organizationName: 'acme',
    },
  ],
  ['Coral when it cannot answer', 'unavailable', null],
] as const)('gives every page the edition of %s', async (_case, answer, expected) => {
  edition = answer
  const result = await loader(authRouteTestArgs(new Request('http://reef/activity'), {}, null))
  expect(result.data.edition).toEqual(expected)
})

// Catches: losing the configured console URL between bootstrap runtime context and the shell.
it.each([
  [
    'when configured',
    { ...hostedRuntimeConfig, consoleUrl: 'https://console.withcoral.com' },
    'https://console.withcoral.com',
  ],
  ['when unset', hostedRuntimeConfig, null],
] as const)('projects consoleUrl %s', async (_case, runtime, expected) => {
  const result = await loader(
    authRouteTestArgs(new Request('http://reef/activity'), {}, 'test-coral-token', runtime),
  )
  expect(result.data.consoleUrl).toBe(expected)
})

// Catches: hiding Profile from a Built-in Sign-in member with 0 workspaces or
// when [auth.provisioning] sets invite_mode to NONE, exposing Profile in local
// mode or under an identity provider, or breaking the rolling-upgrade fallback
// when an older Coral Instance omits canChangePassword (ADR 0046).
it.each([
  [
    'a Built-in Sign-in member with no workspaces (rolling upgrade)',
    'test-coral-token',
    OrganizationRole.MEMBER,
    InviteMode.CREDENTIAL_LINK,
    undefined,
    true,
    false,
    true,
  ],
  [
    'a Built-in Sign-in owner (rolling upgrade)',
    'test-coral-token',
    OrganizationRole.OWNER,
    InviteMode.CREDENTIAL_LINK,
    undefined,
    false,
    false,
    true,
  ],
  [
    'a Built-in Sign-in member when provisioning sets invite_mode none',
    'test-coral-token',
    OrganizationRole.MEMBER,
    InviteMode.NONE,
    true,
    true,
    false,
    true,
  ],
  [
    'a member whose server sets canChangePassword false despite credential_link',
    'test-coral-token',
    OrganizationRole.MEMBER,
    InviteMode.CREDENTIAL_LINK,
    false,
    false,
    false,
    false,
  ],
  [
    'an identity-provider member (rolling upgrade)',
    'test-coral-token',
    OrganizationRole.MEMBER,
    InviteMode.IDENTITY_PROVIDER,
    undefined,
    false,
    false,
    false,
  ],
  [
    'a deployment with invite_mode none (rolling upgrade)',
    'test-coral-token',
    OrganizationRole.MEMBER,
    InviteMode.NONE,
    undefined,
    false,
    false,
    false,
  ],
  [
    'an older Coral Instance with unset invite_mode and capability flag',
    'test-coral-token',
    OrganizationRole.MEMBER,
    InviteMode.UNSPECIFIED,
    undefined,
    false,
    false,
    false,
  ],
  [
    'an unavailable membership response',
    'test-coral-token',
    OrganizationRole.MEMBER,
    InviteMode.CREDENTIAL_LINK,
    true,
    false,
    true,
    false,
  ],
  [
    'a local deployment even if canChangePassword and invite_mode were set',
    null,
    OrganizationRole.OWNER,
    InviteMode.CREDENTIAL_LINK,
    true,
    false,
    false,
    false,
  ],
] as const)(
  'projects builtInSignIn for %s',
  async (_case, token, caseRole, mode, passwordCapable, emptyWorkspaces, unavailable, expected) => {
    role = caseRole
    inviteMode = mode
    canChangePassword = passwordCapable
    noWorkspaces = emptyWorkspaces
    membershipUnavailable = unavailable
    try {
      const result = await loader(
        authRouteTestArgs(
          new Request('http://reef/'),
          {},
          token,
          token === null ? undefined : hostedRuntimeConfig,
        ),
      )
      expect(result.data.builtInSignIn).toBe(expected)
      if (emptyWorkspaces) expect(result.data.workspaces).toEqual([])
    } finally {
      noWorkspaces = false
      membershipUnavailable = false
      inviteMode = InviteMode.UNSPECIFIED
      canChangePassword = undefined
    }
  },
)

// Catches: saving a profile name not revalidating the shell's sidebar account label and avatar.
it('revalidates the shell after a POST from /profile', () => {
  expect(
    shouldRevalidate({
      currentUrl: new URL('/profile', 'http://reef.test'),
      nextUrl: new URL('/profile', 'http://reef.test'),
      formMethod: 'POST',
      defaultShouldRevalidate: false,
    } as ShouldRevalidateFunctionArgs),
  ).toBe(true)
})

// A row opens its review through the query. The sidebar must not reload for it, but a refresh
// and a move to another page must still read the shell.
it.each([
  ['opening a review', '/workspaces/one/approvals', '/workspaces/one/approvals?request=a', false],
  ['closing a review', '/workspaces/one/approvals?request=a', '/workspaces/one/approvals', false],
  ['refreshing the open review', '/workspaces/one/approvals?request=a', '', true],
  ['leaving for another page', '/workspaces/one/approvals', '/workspaces/one/activity', true],
  // A tool's drawer opens over its group, a provider or the private tools.
  ['opening a tool', '/workspaces/one/providers/p', '/workspaces/one/providers/p/tools/t', false],
  [
    'opening a private tool',
    '/workspaces/one/tools/private',
    '/workspaces/one/tools/private/t',
    false,
  ],
  [
    'opening provider settings',
    '/workspaces/one/providers/p',
    '/workspaces/one/providers/p/settings',
    true,
  ],
  ['changing group', '/workspaces/one/tools/private', '/workspaces/one/providers/p', true],
  [
    'changing the query of another page',
    '/workspaces/one/activity',
    '/workspaces/one/activity?x=1',
    true,
  ],
])('%s', (_, from, to, expected) => {
  const currentUrl = new URL(from, 'http://reef.test')
  const nextUrl = new URL(to || from, 'http://reef.test')
  expect(
    shouldRevalidate({
      currentUrl,
      nextUrl,
      defaultShouldRevalidate: true,
    } as ShouldRevalidateFunctionArgs),
  ).toBe(expected)
})

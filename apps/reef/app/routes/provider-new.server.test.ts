import { create } from '@bufbuild/protobuf'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import {
  CredentialMethod,
  ProviderPublicationOutcome,
  ProviderSetupInputKind,
  ProviderSetupSchema,
  ProviderSetupState,
} from '@/generated/coral/management/v1/provider_pb'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { fakeManagement } from '@/lib/management.test-support'
import { loader } from './provider-new'

const mocks = vi.hoisted(() => ({ workspace: vi.fn() }))
vi.mock('@/lib/workspace-route.server', () => ({ authorizedWorkspace: mocks.workspace }))

const workspaceId = '11111111-1111-4111-8111-111111111111'
const setupId = '22222222-2222-4222-8222-222222222222'
const providerId = '33333333-3333-4333-8333-333333333333'
const requestId = '44444444-4444-4444-8444-444444444444'
const parent = `workspaces/${workspaceId}`
const workspacePath = `/${parent}`
const setupName = `${parent}/providerSetups/${setupId}`
const providerName = `${parent}/providers/${providerId}`

function load(search: string) {
  return loader(
    authRouteTestArgs(
      new Request(`http://127.0.0.1:3000${workspacePath}/providers/new?${search}`),
      { workspace: workspaceId },
      null,
    ) as never,
  )
}

describe('provider-new loader background publication redirect', () => {
  const listProviders = vi.fn()
  const getProviderSetup = vi.fn()

  beforeEach(() => {
    vi.resetAllMocks()
    listProviders.mockResolvedValue({ providers: [], nextPageToken: '' })
    mocks.workspace.mockResolvedValue({
      api: fakeManagement({
        setups: { getProviderSetup },
        providers: { listProviders },
      }),
      workspace: {
        name: parent,
        path: workspacePath,
        effectiveRole: 'owner',
        state: 'active',
      },
    })
  })

  // Catches: a waiting device-code or loopback stepper tab staying stuck on a
  // consumed setup after Coral publishes the provider in the background.
  it('redirects to the added provider when an accepted draft setup published in the background', async () => {
    getProviderSetup.mockResolvedValue(
      create(ProviderSetupSchema, {
        name: setupName,
        inputKind: ProviderSetupInputKind.MCP,
        state: ProviderSetupState.CONSUMED,
        credentialMethod: CredentialMethod.OAUTH_DEVICE_CODE,
        publicationResult: {
          outcome: ProviderPublicationOutcome.SUCCEEDED,
          provider: providerName,
        },
      }),
    )

    const result = await load(`setup=${setupId}&toolsAccepted=1`)

    expect(result).toBeInstanceOf(Response)
    expect((result as Response).headers.get('Location')).toBe(
      `${workspacePath}/providers/${providerId}`,
    )
    expect(listProviders).not.toHaveBeenCalled()
  })

  // Catches: redirecting past tool review when tools were never accepted, hiding
  // a background publication failure on the stepper, or preempting frozen recovery.
  it.each([
    [
      'tools are not accepted yet',
      `setup=${setupId}`,
      {
        outcome: ProviderPublicationOutcome.SUCCEEDED,
        provider: providerName,
      },
      { outcome: 'succeeded', provider: providerName, diagnostic: '' },
    ],
    [
      'background publication failed',
      `setup=${setupId}&toolsAccepted=1`,
      {
        outcome: ProviderPublicationOutcome.FAILED,
        diagnostic: { message: 'Namespace already exists.' },
      },
      { outcome: 'failed', provider: '', diagnostic: 'Namespace already exists.' },
    ],
    [
      'the attempt is frozen for recovery',
      `setup=${setupId}&toolsAccepted=1&namespace=weather&account=none&requestId=${requestId}&configurationRevision=1`,
      {
        outcome: ProviderPublicationOutcome.SUCCEEDED,
        provider: providerName,
      },
      { outcome: 'succeeded', provider: providerName, diagnostic: '' },
    ],
  ])('stays on the stepper when %s', async (_, search, publicationResult, expectedResult) => {
    getProviderSetup.mockResolvedValue(
      create(ProviderSetupSchema, {
        name: setupName,
        inputKind: ProviderSetupInputKind.MCP,
        state: ProviderSetupState.CONSUMED,
        credentialMethod: CredentialMethod.OAUTH_DEVICE_CODE,
        publicationResult,
      }),
    )

    const result = await load(search)

    expect(result).not.toBeInstanceOf(Response)
    const loaded = (
      result as {
        data: { setup: { state: string; publicationResult: unknown } }
      }
    ).data.setup
    expect(loaded.state).toBe('consumed')
    expect(loaded.publicationResult).toEqual(expectedResult)
  })
})

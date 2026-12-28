import { Code, ConnectError } from '@connectrpc/connect'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { authClientId } from '@/auth/config.server'
import { csrfTokenForRequest } from '@/auth/csrf.server'
import { requestAuthContext } from '@/auth/server-context'
import { authRouteTestArgs, authTestContext } from '@/auth/server-context.test-helper'
import { commitCoralWebSession } from '@/auth/session.server'
import { hostedRuntimeConfig, requiredAuthConfig } from '@/auth/test-config'
import { OrganizationRole } from '@/generated/coral/management/v1/organization_membership_pb'
import { InviteMode } from '@/generated/coral/management/v1/workspace_pb'
import { coralRefusal, fakeManagementTransport } from '@/lib/management.test-support'
import { action, loader } from './profile'

const coral = vi.hoisted(() => ({
  transport: undefined as unknown,
  transportError: null as Error | null,
}))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => {
    if (coral.transportError) throw coral.transportError
    return coral.transport
  },
}))

const { issuer, publicUrl } = requiredAuthConfig
const url = `${publicUrl}/profile`
const SESSION_HANDLE = 'coral_ws_profile-test-handle'
const SESSION_ENDPOINT = `${issuer}/oauth/session`

let inviteMode: InviteMode
let canChangePassword: boolean | undefined
let canChangeProfileName: boolean | undefined
let role: OrganizationRole
let displayName: string
let email: string
let includeProfile: boolean
let loadError: Error | null
let setNameError: Error | null
let savedNames: string[]

beforeEach(() => {
  inviteMode = InviteMode.CREDENTIAL_LINK
  canChangePassword = undefined
  canChangeProfileName = undefined
  role = OrganizationRole.MEMBER
  displayName = 'Ada Lovelace'
  email = 'ada@example.test'
  includeProfile = true
  loadError = null
  setNameError = null
  savedNames = []
  coral.transportError = null
  coral.transport = fakeManagementTransport({
    organizationMemberships: {
      getCurrentOrganizationMembership: () => {
        if (loadError) throw loadError
        return {
          name: 'organizationMemberships/ada',
          etag: '1',
          role,
          enabled: true,
          inviteMode,
          canChangePassword,
          canChangeProfileName,
          ...(includeProfile
            ? {
                profile: {
                  user: 'users/ada',
                  displayName,
                  email,
                  local: false,
                },
              }
            : {}),
        }
      },
      setCurrentUserProfileName: ({ displayName: next }) => {
        if (setNameError) throw setNameError
        savedNames.push(next)
        displayName = next.trim()
        return {
          name: 'organizationMemberships/ada',
          etag: '1',
          role,
          enabled: true,
          inviteMode,
          canChangePassword,
          canChangeProfileName,
          profile: {
            user: 'users/ada',
            displayName,
            email,
            local: false,
          },
        }
      },
    },
  })
})

afterEach(() => {
  vi.unstubAllGlobals()
})

async function hostedPostArgs(
  fields: Record<string, string>,
  options: { origin?: string; includeCsrf?: boolean } = {},
) {
  const { origin = publicUrl, includeCsrf = true } = options
  const context = authTestContext('test-coral-token', hostedRuntimeConfig)
  const auth = context.get(requestAuthContext)
  if (auth.mode !== 'required') throw new Error('expected hosted auth')
  const { setCookie: csrfSetCookie, token: csrf } = await csrfTokenForRequest(
    new Request(publicUrl),
    requiredAuthConfig,
    auth.session,
  )
  const sessionSetCookie = await commitCoralWebSession(
    { endpoint: SESSION_ENDPOINT, expiresIn: 3600, handle: SESSION_HANDLE },
    requiredAuthConfig,
  )
  const cookies: string[] = [sessionSetCookie.split(';', 1)[0]]
  if (includeCsrf && csrfSetCookie) {
    cookies.push(csrfSetCookie.split(';', 1)[0])
  }
  const form = new FormData()
  if (includeCsrf) form.set('csrf', csrf)
  for (const [key, value] of Object.entries(fields)) form.set(key, value)
  const request = new Request(url, {
    method: 'POST',
    headers: {
      ...(origin ? { origin } : {}),
      ...(cookies.length ? { cookie: cookies.join('; ') } : {}),
    },
    body: form,
  })
  return {
    context,
    params: {},
    pattern: '/profile',
    request,
    url: new URL(url),
  }
}

async function thrownResponse(promise: Promise<unknown>): Promise<Response> {
  const thrown = await promise.then(
    () => undefined,
    (error: unknown) => error,
  )
  expect(thrown).toBeInstanceOf(Response)
  return thrown as Response
}

// Catches: /profile opening for non-Built-in Sign-in modes or older Coral
// Instances without invite_mode, blocking Built-in Sign-in when provisioning
// sets invite_mode to NONE, or dropping per-member canChangeProfileName.
it.each([
  [
    'a Built-in Sign-in member (rolling upgrade)',
    OrganizationRole.MEMBER,
    InviteMode.CREDENTIAL_LINK,
    undefined,
    undefined,
    true,
  ],
  [
    'a Built-in Sign-in owner (rolling upgrade)',
    OrganizationRole.OWNER,
    InviteMode.CREDENTIAL_LINK,
    undefined,
    undefined,
    true,
  ],
  [
    'a Directory-managed Built-in Sign-in member when invite_mode is none',
    OrganizationRole.MEMBER,
    InviteMode.NONE,
    true,
    false,
    false,
  ],
  [
    'a locally managed Built-in Sign-in member when invite_mode is none',
    OrganizationRole.MEMBER,
    InviteMode.NONE,
    true,
    true,
    true,
  ],
] as const)(
  'loads the profile for %s without exposing session handles',
  async (_, caseRole, mode, passwordCapable, nameCapable, expectedNameEditable) => {
    role = caseRole
    inviteMode = mode
    canChangePassword = passwordCapable
    canChangeProfileName = nameCapable
    const result = await loader(
      authRouteTestArgs(new Request(url), {}, 'test-coral-token', hostedRuntimeConfig),
    )
    expect(result.data).toMatchObject({
      canChangeProfileName: expectedNameEditable,
      displayName: 'Ada Lovelace',
      email: 'ada@example.test',
      form: { csrf: 'test-csrf-token', requestId: expect.any(String) },
    })
    const serialized = JSON.stringify(result.data)
    expect(serialized).not.toContain('coral_ws_')
    expect(serialized).not.toContain('lastSignIn')
  },
)

it.each([
  ['invite_mode is none (rolling upgrade)', InviteMode.NONE, undefined],
  ['invite_mode is identity_provider (rolling upgrade)', InviteMode.IDENTITY_PROVIDER, undefined],
  ['invite_mode is unset (older Coral Instance)', InviteMode.UNSPECIFIED, undefined],
  ['canChangePassword is false despite credential_link', InviteMode.CREDENTIAL_LINK, false],
] as const)('refuses /profile with 404 when %s', async (_, mode, passwordCapable) => {
  inviteMode = mode
  canChangePassword = passwordCapable
  const response = await thrownResponse(
    loader(authRouteTestArgs(new Request(url), {}, 'test-coral-token', hostedRuntimeConfig)),
  )
  expect(response.status).toBe(404)
})

it('reports missing profile metadata as 503 when loading /profile', async () => {
  includeProfile = false
  const response = await thrownResponse(
    loader(authRouteTestArgs(new Request(url), {}, 'test-coral-token', hostedRuntimeConfig)),
  )
  expect(response.status).toBe(503)
})

it('reports Coral outages through managementFailure when loading /profile', async () => {
  loadError = new ConnectError('UNAVAILABLE', Code.Unavailable)
  const response = await thrownResponse(
    loader(authRouteTestArgs(new Request(url), {}, 'test-coral-token', hostedRuntimeConfig)),
  )
  expect(response.status).toBe(503)
})

// Catches: direct POSTs to /profile bypassing the Built-in Sign-in 404 gate
// when Built-in Sign-in is off or an older Coral Instance omits invite_mode.
it.each([
  [
    'invite_mode is none (setProfileName, rolling upgrade)',
    InviteMode.NONE,
    undefined,
    { intent: 'setProfileName', displayName: '' },
  ],
  [
    'invite_mode is unset (changePassword, rolling upgrade)',
    InviteMode.UNSPECIFIED,
    undefined,
    { intent: 'changePassword' },
  ],
  [
    'canChangePassword is false despite credential_link (changePassword)',
    InviteMode.CREDENTIAL_LINK,
    false,
    { intent: 'changePassword' },
  ],
] as const)('refuses /profile POST with 404 when %s', async (_, mode, passwordCapable, fields) => {
  inviteMode = mode
  canChangePassword = passwordCapable
  const fetch = vi.fn<typeof globalThis.fetch>()
  vi.stubGlobal('fetch', fetch)

  const response = await thrownResponse(action(await hostedPostArgs(fields)))

  expect(response.status).toBe(404)
  expect(savedNames).toEqual([])
  expect(fetch).not.toHaveBeenCalled()
})

// Catches: membership check outages/auth failures crashing the form action instead
// of returning an inline notice.
it.each([
  [
    'setProfileName outage',
    { intent: 'setProfileName', displayName: 'Grace' },
    new ConnectError('UNAVAILABLE', Code.Unavailable),
    503,
    "Couldn't save your name. Coral is temporarily unavailable. Try again in a moment.",
  ],
  [
    'changePassword unauthenticated',
    { intent: 'changePassword' },
    new ConnectError('UNAUTHENTICATED', Code.Unauthenticated),
    401,
    'Sign in again to continue.',
  ],
  [
    'changePassword outage',
    { intent: 'changePassword' },
    new ConnectError('UNAVAILABLE', Code.Unavailable),
    503,
    "Couldn't open the password page right now. Try again in a moment.",
  ],
] as const)(
  'returns an inline notice when membership verification fails (%s)',
  async (_, fields, err, status, error) => {
    loadError = err
    const errorLog = vi.spyOn(console, 'error').mockImplementation(() => {})
    try {
      const result = await action(await hostedPostArgs(fields))
      expect(result).toMatchObject({
        init: { status },
        data: { error },
      })
      expect(errorLog).not.toHaveBeenCalled()
    } finally {
      errorLog.mockRestore()
    }
  },
)

// Catches: unexpected Reef defects during action membership checks hiding
// behind a 503 outage notice without being logged.
it('logs unexpected non-ConnectError failures during /profile actions', async () => {
  const defect = new TypeError('unexpected Reef defect')
  coral.transportError = defect
  const errorLog = vi.spyOn(console, 'error').mockImplementation(() => {})
  try {
    const result = await action(await hostedPostArgs({ intent: 'changePassword' }))
    expect(result).toMatchObject({
      init: { status: 503 },
      data: { error: "Couldn't open the password page right now. Try again in a moment." },
    })
    expect(errorLog).toHaveBeenCalledWith('Unexpected failure in a Reef action:', defect)
  } finally {
    errorLog.mockRestore()
  }
})

// Catches: CSRF or Origin bypass on /profile mutations.
it.each([
  ['missing CSRF token', { includeCsrf: false }],
  ['foreign origin', { origin: 'https://evil.example' }],
] as const)('enforces mutationForm on /profile (%s)', async (_, options) => {
  const response = await thrownResponse(
    action(await hostedPostArgs({ intent: 'setProfileName', displayName: 'Grace' }, options)),
  )
  expect(response.status).toBe(403)
  expect(savedNames).toEqual([])
})

// Catches: saving a name not trimming surrounding spaces, rejecting 256
// multi-byte Unicode scalar values, or failing to return confirmation.
it.each([
  ['trimmed name', '  Grace Hopper  ', 'Grace Hopper'],
  ['256 multi-byte Unicode scalar values', '😀'.repeat(256), '😀'.repeat(256)],
] as const)('saves a valid %s via SetCurrentUserProfileName', async (_, submitted, expected) => {
  const result = await action(
    await hostedPostArgs({ intent: 'setProfileName', displayName: submitted }),
  )
  expect(result).toMatchObject({
    data: { error: null, message: 'Name saved.' },
  })
  expect(savedNames).toEqual([expected])
})

// Catches: empty, over-long (>256 scalar values), or control-character names
// slipping through or crashing with a raw error page instead of a 400 notice.
it.each([
  ['whitespace only', '   \t\n  ', 'Enter your name.'],
  [
    'oversized input that trims to a valid name',
    ' '.repeat(4096) + 'Ada',
    'Use at most 256 characters.',
  ],
  ['257 multi-byte Unicode scalar values', '😀'.repeat(257), 'Use at most 256 characters.'],
  [
    'embedded null control character',
    'Ada\u0000Lovelace',
    'Remove unsupported characters from your name.',
  ],
  [
    'embedded newline control character',
    'Ada\nLovelace',
    'Remove unsupported characters from your name.',
  ],
  ['DEL control character', 'Ada\u007fLovelace', 'Remove unsupported characters from your name.'],
  ['C1 control character', 'Ada\u0085Lovelace', 'Remove unsupported characters from your name.'],
] as const)('rejects %s before calling Coral', async (_, badName, expectedError) => {
  const result = await action(
    await hostedPostArgs({ intent: 'setProfileName', displayName: badName }),
  )
  expect(result).toMatchObject({
    init: { status: 400 },
    data: { error: expectedError },
  })
  expect(savedNames).toEqual([])
})

// Catches: Coral refusals on SetCurrentUserProfileName losing their status or copy.
it.each([
  [
    'invalid argument from Coral',
    coralRefusal(Code.InvalidArgument, 'INVALID_ARGUMENT'),
    400,
    "Couldn't save your name. Check the highlighted fields and try again.",
  ],
  [
    'directory-managed profile submitted from a stale tab',
    coralRefusal(Code.FailedPrecondition, 'PROFILE_MANAGED_BY_DIRECTORY'),
    409,
    "Your organization's directory manages this profile. To see the latest settings, reload the page.",
  ],
  [
    'older Coral Instance during rolling upgrade',
    new ConnectError('UNIMPLEMENTED', Code.Unimplemented),
    501,
    'An update is in progress. Try again in a few moments.',
  ],
] as const)('surfaces SetCurrentUserProfileName refusal for %s', async (_, err, status, error) => {
  setNameError = err
  const result = await action(
    await hostedPostArgs({ intent: 'setProfileName', displayName: 'Grace Hopper' }),
  )
  expect(result).toMatchObject({
    init: { status },
    data: { error },
  })
})

// Catches: blocking password changes when provisioning sets invite_mode to NONE
// and locks profile names for a Directory-managed Built-in Sign-in user.
it('allows changePassword when canChangePassword is true even with invite_mode none and locked profile name', async () => {
  inviteMode = InviteMode.NONE
  canChangePassword = true
  canChangeProfileName = false
  const passwordUrl = `${issuer}/change-password?ticket=dir-sealed-ticket`
  const fetch = vi
    .fn<typeof globalThis.fetch>()
    .mockResolvedValueOnce(
      new Response(
        JSON.stringify({ expires_in: 300, ticket: 'dir-sealed-ticket', url: passwordUrl }),
        { headers: { 'content-type': 'application/json' }, status: 200 },
      ),
    )
  vi.stubGlobal('fetch', fetch)

  const result = (await action(await hostedPostArgs({ intent: 'changePassword' }))) as Response

  expect(result).toBeInstanceOf(Response)
  expect(result.status).toBe(303)
  expect(result.headers.get('Location')).toBe(passwordUrl)
})

// Catches: password-change handoff failing to mint a fresh ticket server-side,
// exposing coral_ws_ in the redirect, omitting Referrer-Policy / no-store, or
// using a non-303 redirect status.
it('mints a password-change ticket server-side and redirects with 303', async () => {
  const passwordUrl = `${issuer}/change-password?ticket=fresh-sealed-ticket`
  const fetch = vi
    .fn<typeof globalThis.fetch>()
    .mockResolvedValueOnce(
      new Response(
        JSON.stringify({ expires_in: 300, ticket: 'fresh-sealed-ticket', url: passwordUrl }),
        { headers: { 'content-type': 'application/json' }, status: 200 },
      ),
    )
  vi.stubGlobal('fetch', fetch)

  const result = (await action(await hostedPostArgs({ intent: 'changePassword' }))) as Response

  expect(result).toBeInstanceOf(Response)
  expect(result.status).toBe(303)
  expect(result.headers.get('Location')).toBe(passwordUrl)
  expect(result.headers.get('Location')).not.toContain(SESSION_HANDLE)
  expect(result.headers.get('Cache-Control')).toBe('private, no-store')
  expect(result.headers.get('Vary')).toBe('Cookie')
  expect(result.headers.get('Referrer-Policy')).toBe('no-referrer')
  const [endpoint, init] = fetch.mock.calls[0] as [string, RequestInit]
  expect(endpoint).toBe(`${SESSION_ENDPOINT}/password-ticket`)
  expect(Object.fromEntries(init.body as URLSearchParams)).toEqual({
    client_id: authClientId(requiredAuthConfig),
    session: SESSION_HANDLE,
  })
})

// Catches: password-ticket errors crashing the page instead of returning safe
// actionable errors or triggering 401 re-authentication on expired sessions.
it.each([
  [
    'expired or invalid session (invalid_grant)',
    () =>
      Promise.resolve(
        new Response(JSON.stringify({ error: 'invalid_grant' }), {
          headers: { 'content-type': 'application/json' },
          status: 400,
        }),
      ),
    401,
    'Sign in again to continue.',
  ],
  [
    'Built-in Sign-in disabled (404)',
    () => Promise.resolve(new Response(null, { status: 404 })),
    409,
    "Password changes aren't available with your sign-in method. Reload the page.",
  ],
  [
    'authorization server unavailable (503)',
    () => Promise.resolve(new Response(null, { status: 503 })),
    503,
    "Couldn't open the password page right now. Try again in a moment.",
  ],
] as const)(
  'handles password-ticket failure when %s',
  async (_label, response, expectedStatus, expectedError) => {
    vi.stubGlobal('fetch', vi.fn<typeof globalThis.fetch>().mockImplementationOnce(response))

    const result = await action(await hostedPostArgs({ intent: 'changePassword' }))

    expect(result).toMatchObject({
      init: { status: expectedStatus },
      data: { error: expectedError },
    })
    expect(JSON.stringify(result)).not.toContain(SESSION_HANDLE)
  },
)

it('rejects an unknown action intent with 400', async () => {
  const response = await thrownResponse(action(await hostedPostArgs({ intent: 'other' })))
  expect(response.status).toBe(400)
})

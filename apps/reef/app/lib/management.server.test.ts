import { Code, ConnectError } from '@connectrpc/connect'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { csrfTokenForRequest } from '@/auth/csrf.server'
import { requestAuthContext } from '@/auth/server-context'
import { authTestContext, localRuntimeConfig } from '@/auth/server-context.test-helper'
import { hostedRuntimeConfig, pullingPostRequest, requiredAuthConfig } from '@/auth/test-config'

import {
  actionFailure,
  collectPages,
  management,
  managementFailure,
  mutationForm,
} from './management.server'

afterEach(() => vi.restoreAllMocks())

const { publicUrl } = requiredAuthConfig

/** A POST of `fields` to `url`, with `headers`. */
function post(url: string, headers: Record<string, string>, fields: Record<string, string> = {}) {
  return new Request(url, { method: 'POST', headers, body: new URLSearchParams(fields) })
}

/** Hosted request context, and the cookie and token of its current CSRF pair. */
async function hostedCsrf() {
  const context = authTestContext('coral-token', hostedRuntimeConfig)
  const auth = context.get(requestAuthContext)
  if (auth.mode !== 'required') throw new Error('expected hosted auth')
  const { setCookie, token } = await csrfTokenForRequest(
    new Request(publicUrl),
    requiredAuthConfig,
    auth.session,
  )
  return { context, cookie: setCookie!.split(';', 1)[0], token }
}

function thrownBy(action: () => unknown): unknown {
  try {
    action()
  } catch (error) {
    return error
  }
  throw new Error('expected a throw')
}

async function refusal(promise: Promise<unknown>) {
  const thrown = await promise.then(
    () => undefined,
    (error: unknown) => error,
  )
  expect(thrown).toBeInstanceOf(Response)
  return thrown as Response
}

describe('management', () => {
  // Catches: rebuilding 2 gRPC transports and 19 clients in every parallel loader
  // of a request, or sharing clients across requests with different credentials.
  it('reuses one client bundle per request context and refreshes when auth changes', () => {
    const context = authTestContext('token-a', hostedRuntimeConfig)
    const first = management(context)
    expect(management(context)).toBe(first)
    expect(management(authTestContext('token-a', hostedRuntimeConfig))).not.toBe(first)

    context.set(requestAuthContext, { accessToken: null, mode: 'disabled' })
    expect(management(context)).not.toBe(first)
  })
})

describe('collectPages', () => {
  // Catches: stopping after the first page and dropping items behind nextPageToken.
  it('reads every page instead of truncating at the first nextPageToken', async () => {
    const seen: string[] = []
    const items = await collectPages(
      async (pageToken) => {
        seen.push(pageToken)
        return pageToken === ''
          ? { values: ['a', 'b'], nextPageToken: 'p2' }
          : { values: ['c'], nextPageToken: '' }
      },
      (page) => page.values,
    )
    expect(seen).toEqual(['', 'p2'])
    expect(items).toEqual(['a', 'b', 'c'])
  })
})

describe('mutationForm', () => {
  it('returns the form of a same-origin local POST', async () => {
    const form = await mutationForm(
      post('http://127.0.0.1:5173/workspaces', { origin: 'http://127.0.0.1:5173' }, { a: 'b' }),
      authTestContext(null, localRuntimeConfig),
    )
    expect(form.get('a')).toBe('b')
  })

  // Catches: reading a cross-origin upload stream before origin validation rejects it,
  // or attempting to re-read FormData after CSRF validation already consumed the stream.
  it('rejects a foreign origin without pulling the body stream and returns multipart FormData from a single stream read', async () => {
    const { context, cookie, token } = await hostedCsrf()
    const body = new FormData()
    body.set('csrf', token)
    body.set('icon', new File(['<svg/>'], 'icon.svg', { type: 'image/svg+xml' }))

    const badOrigin = await pullingPostRequest(`${publicUrl}/workspaces`, body, {
      origin: 'https://evil.example',
      cookie,
    })
    expect((await refusal(mutationForm(badOrigin.request, context))).status).toBe(403)
    expect(badOrigin.pulls()).toBe(0)
    expect(badOrigin.request.bodyUsed).toBe(false)

    const valid = await pullingPostRequest(`${publicUrl}/workspaces`, body, {
      origin: publicUrl,
      cookie,
    })
    const parsed = await mutationForm(valid.request, context)
    expect(valid.pulls()).toBe(1)
    expect(valid.request.bodyUsed).toBe(true)
    expect((parsed.get('icon') as File | null)?.name).toBe('icon.svg')
  })

  it.each(['GET', 'PUT', 'DELETE'])('refuses a %s with 405', async (method) => {
    const response = await refusal(
      mutationForm(
        new Request('http://127.0.0.1:5173/workspaces', {
          method,
          headers: { origin: 'http://127.0.0.1:5173' },
        }),
        authTestContext(null),
      ),
    )
    expect(response.status).toBe(405)
  })

  it.each([
    ['a missing origin', {}],
    ['a foreign origin', { origin: 'https://evil.example' }],
  ])('refuses %s with 403', async (_, headers) => {
    const response = await refusal(
      mutationForm(post('http://127.0.0.1:5173/workspaces', headers), authTestContext(null)),
    )
    expect(response.status).toBe(403)
    expect(await response.text()).toBe('Invalid request origin')
  })

  // Behind a proxy Reef sees its internal address; only the public URL is the browser's origin.
  it.each([
    ['the public URL', publicUrl, 200],
    ['the request address', 'http://reef.internal:3000', 403],
  ])('under required auth, accepts only %s as the origin', async (_, origin, status) => {
    const { context, cookie, token } = await hostedCsrf()
    const result = mutationForm(
      post('http://reef.internal:3000/workspaces', { origin, cookie }, { csrf: token }),
      context,
    )
    if (status === 200) await expect(result).resolves.toBeInstanceOf(FormData)
    else expect((await refusal(result)).status).toBe(status)
  })

  it.each([
    ['a missing CSRF token', (cookie: string) => ({ headers: { cookie }, fields: {} })],
    [
      'a wrong CSRF token',
      (cookie: string) => ({ headers: { cookie }, fields: { csrf: 'forged' } }),
    ],
    [
      'a CSRF token without its cookie',
      (_cookie: string, token: string) => ({ headers: {}, fields: { csrf: token } }),
    ],
  ])('refuses %s with 403 under required auth', async (_, attempt) => {
    const { context, cookie, token } = await hostedCsrf()
    const { headers, fields } = attempt(cookie, token)
    const response = await refusal(
      mutationForm(
        post(`${publicUrl}/workspaces`, { origin: publicUrl, ...headers }, fields),
        context,
      ),
    )
    expect(response.status).toBe(403)
    expect(await response.text()).toBe('Your session check failed. Reload the page and try again.')
  })
})

const coralFailures = [
  [Code.NotFound, 404, "Couldn't find what you're looking for."],
  [
    Code.AlreadyExists,
    409,
    'This person is already a member. To change their role, use their actions menu.',
  ],
  [Code.PermissionDenied, 403, "You don't have permission for this action."],
  [Code.Unauthenticated, 401, 'Sign in again to continue.'],
  [
    Code.Aborted,
    409,
    'Someone else updated this. Reload the page to see the latest changes before trying again.',
  ],
  [Code.InvalidArgument, 400, 'Check the highlighted fields and try again.'],
  [
    Code.FailedPrecondition,
    409,
    "Current settings don't allow this change. Reload the page to review them before trying again.",
  ],
  [Code.Internal, 503, 'Coral is temporarily unavailable. Try again in a moment.'],
  [Code.Unavailable, 503, 'Coral is temporarily unavailable. Try again in a moment.'],
] as const

describe('managementFailure', () => {
  it.each(coralFailures)('turns Coral code %s into %s', async (code, status, message) => {
    const response = await refusal(
      Promise.resolve().then(() => managementFailure(new ConnectError('detail', code))),
    )
    expect(response.status).toBe(status)
    expect(await response.text()).toBe(message)
  })

  it('reports a failure in Reef itself as unavailable, and logs it', async () => {
    const log = vi.spyOn(console, 'error').mockImplementation(() => {})
    const defect = new TypeError('undefined is not a function')
    const response = await refusal(Promise.resolve().then(() => managementFailure(defect)))
    expect(response.status).toBe(503)
    expect(await response.text()).toBe('Coral is temporarily unavailable. Try again in a moment.')
    expect(log).toHaveBeenCalledWith(expect.any(String), defect)
  })

  it('rethrows a route response unchanged', () => {
    const redirect = new Response(null, { status: 302, headers: { Location: '/login' } })
    expect(thrownBy(() => managementFailure(redirect))).toBe(redirect)
  })
})

describe('actionFailure', () => {
  it('prefixes a generic failure with the action that failed', () => {
    const result = actionFailure(
      new ConnectError('detail', Code.PermissionDenied),
      'Cannot add it. ',
    )
    expect(result.init?.status).toBe(403)
    expect(result.data.error).toBe("Cannot add it. You don't have permission for this action.")
  })

  it('reports a failure that is not from Coral as unavailable, and logs it', () => {
    const log = vi.spyOn(console, 'error').mockImplementation(() => {})
    const defect = new Error('detail')
    const result = actionFailure(defect)
    expect(result.init?.status).toBe(503)
    expect(result.data.error).toBe(
      "Couldn't complete this action. Coral is temporarily unavailable. Try again in a moment.",
    )
    expect(log).toHaveBeenCalledWith(expect.any(String), defect)
  })

  it.each([
    [
      'NOT_ALLOWED_BY_SIGN_IN',
      "This action isn't available with your current sign-in settings. Reload the page.",
    ],
    [
      'PROFILE_MANAGED_BY_DIRECTORY',
      "Your organization's directory manages this profile. To see the latest settings, reload the page.",
    ],
    [
      'DIRECTORY_MANAGED_USER_ACTIVE',
      'To remove this member, suspend them in your directory first.',
    ],
    [
      'AMBIGUOUS_EMAIL',
      'Multiple people share this email, so no access was granted. Contact your administrator.',
    ],
    ['WORKSPACE_ARCHIVED', 'This workspace is archived. To make changes, restore it first.'],
    [
      'LAST_WORKSPACE_OWNER',
      'This workspace needs at least one owner. Assign another owner first.',
    ],
    [
      'LAST_ORGANIZATION_OWNER',
      'This organization needs at least one active owner. Assign another owner first.',
    ],
    [
      'OWNER_TRANSFER_REQUIRED',
      'This person is the sole owner of at least one workspace. Choose a new owner first.',
    ],
    [
      'OWNER_TARGET_NOT_ENABLED',
      "This person's organization membership isn't active. Choose someone else.",
    ],
    [
      'MEMBER_TARGET_NOT_ENABLED',
      "This person's organization membership isn't active. Choose someone else.",
    ],
    [
      'REQUEST_ALREADY_APPLIED',
      'This change was already applied. Check the list before trying again.',
    ],
    [
      'EXECUTIONS_PAUSED',
      'To resume runs, ask an organization owner to raise or remove the monthly overage limit in Billing (/organization/billing).',
    ],
  ])('words the known reason %s instead of its code', (reason, message) => {
    const result = actionFailure(
      new ConnectError(reason, Code.FailedPrecondition),
      'Coral could not add it. ',
    )
    expect(result.init?.status).toBe(409)
    expect(result.data.error).toBe(message)
  })

  it('names what was not found when the caller says', () => {
    const result = actionFailure(
      new ConnectError('detail', Code.NotFound),
      'Coral could not add it. ',
      'The workspace was removed.',
    )
    expect(result.init?.status).toBe(404)
    expect(result.data.error).toBe('Coral could not add it. The workspace was removed.')
    // Other codes keep their own message.
    expect(
      actionFailure(new ConnectError('detail', Code.Aborted), '', 'The workspace was removed.').data
        .error,
    ).toMatch(/^Someone else updated this/)
  })

  it('rethrows a route response unchanged', () => {
    const response = new Response('Invalid form', { status: 400 })
    expect(thrownBy(() => actionFailure(response))).toBe(response)
  })
})

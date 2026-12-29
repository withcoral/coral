import { Code, ConnectError } from '@connectrpc/connect'
import { beforeEach, expect, it, vi } from 'vitest'
import { csrfTokenForRequest } from '@/auth/csrf.server'
import { authRouteTestArgs } from '@/auth/server-context.test-helper'
import { hostedRuntimeConfig, requiredAuthConfig } from '@/auth/test-config'
import { Edition } from '@/generated/coral/management/v1/edition_pb'
import { OrganizationRole } from '@/generated/coral/management/v1/organization_membership_pb'
import { fakeManagementTransport } from '@/lib/management.test-support'
import { action, loader } from './organization-general'

const coral = vi.hoisted(() => ({ transport: undefined as unknown }))
vi.mock('@/lib/coral-request.server', () => ({
  managementTransportForRequest: () => coral.transport,
}))

let cloudManaged = true
let organizationName = 'acme'
let role = OrganizationRole.OWNER
const deleteOrg = vi.fn()

beforeEach(() => {
  vi.resetAllMocks()
  cloudManaged = true
  organizationName = 'acme'
  role = OrganizationRole.OWNER
  coral.transport = fakeManagementTransport({
    editions: {
      getEdition: () => ({
        edition: Edition.COMMUNITY,
        features: [],
        cloudManaged,
        organizationName,
      }),
    },
    organizationMemberships: {
      getCurrentOrganizationMembership: () => ({ role }),
    },
    cloud: {
      deleteCloudOrganization: (request) => {
        if (request.confirmName !== organizationName) {
          throw new ConnectError('INVALID_ARGUMENT', Code.InvalidArgument)
        }
        deleteOrg(request.confirmName)
        return {}
      },
    },
  })
})

const localOrigin = 'http://127.0.0.1:3000'
const localUrl = `${localOrigin}/organization/general`

// Catches: self-hosted or Desktop installs exposing `/organization/general`.
it('returns 404 when [cloud] is unset and 403 for non-owner members', async () => {
  cloudManaged = false
  const notFound: unknown = await loader(authRouteTestArgs(new Request(localUrl), {}, null)).catch(
    (error: unknown) => error,
  )
  expect(notFound).toBeInstanceOf(Response)
  expect((notFound as Response).status).toBe(404)
  expect(await (notFound as Response).text()).toBe('Not found')

  cloudManaged = true
  role = OrganizationRole.MEMBER
  const forbidden: unknown = await loader(authRouteTestArgs(new Request(localUrl), {}, null)).catch(
    (error: unknown) => error,
  )
  expect(forbidden).toMatchObject({ status: 403 })

  role = OrganizationRole.OWNER
  const loaded = await loader(authRouteTestArgs(new Request(localUrl), {}, null))
  expect(loaded.data.organizationName).toBe('acme')
})

it('rejects mismatched confirmation without deleting or clearing the session', async () => {
  const form = new FormData()
  form.set('intent', 'deleteOrganization')
  form.set('confirmName', 'wrong-org')
  const result = await action(
    authRouteTestArgs(
      new Request(localUrl, { method: 'POST', headers: { origin: localOrigin }, body: form }),
      {},
      null,
    ),
  )
  expect(result).toMatchObject({
    data: {
      error: "Couldn't delete this organization. Check the highlighted fields and try again.",
    },
    init: { status: 400 },
  })
  expect(deleteOrg).not.toHaveBeenCalled()
})

it('returns 404 Not found if deletion hits an unmanaged Coral Instance', async () => {
  coral.transport = fakeManagementTransport({})
  const form = new FormData()
  form.set('intent', 'deleteOrganization')
  form.set('confirmName', 'acme')
  const failure: unknown = await action(
    authRouteTestArgs(
      new Request(localUrl, { method: 'POST', headers: { origin: localOrigin }, body: form }),
      {},
      null,
    ),
  ).catch((error: unknown) => error)
  expect(failure).toBeInstanceOf(Response)
  const response = failure as Response
  expect(response.status).toBe(404)
  expect(await response.text()).toBe('Not found')
})

// Catches: Delete organization leaving active Reef cookies behind or redirecting
// to the wrong post-deletion destination with and without `CORAL_WEB_CONSOLE_URL`.
it.each([
  [
    'navigates to the web console organizations list when CORAL_WEB_CONSOLE_URL is set',
    { ...hostedRuntimeConfig, consoleUrl: 'https://console.withcoral.com' },
    'https://console.withcoral.com/organizations',
  ],
  [
    'navigates to the signed-out login screen when CORAL_WEB_CONSOLE_URL is unset',
    { ...hostedRuntimeConfig, consoleUrl: null },
    '/login?signedOut=1',
  ],
] as const)('%s and clears Reef session cookies', async (_case, runtime, expectedLocation) => {
  const hostedOrigin = new URL(requiredAuthConfig.publicUrl).origin
  const hostedUrl = `${hostedOrigin}/organization/general`
  const issuedCsrf = await csrfTokenForRequest(new Request(hostedUrl), requiredAuthConfig, {
    handle: 'coral_ws_test-session',
  })
  const form = new FormData()
  form.set('csrf', issuedCsrf.token)
  form.set('intent', 'deleteOrganization')
  form.set('confirmName', 'acme')

  const response = await action(
    authRouteTestArgs(
      new Request(hostedUrl, {
        method: 'POST',
        headers: {
          origin: hostedOrigin,
          cookie: `${issuedCsrf.setCookie!.split(';')[0]}; __Host-coral_web_session=coral_ws_test-session`,
        },
        body: form,
      }),
      {},
      'test-coral-token',
      runtime,
    ),
  )
  expect(response).toBeInstanceOf(Response)
  const redirectResponse = response as Response
  expect(redirectResponse.status).toBe(302)
  expect(redirectResponse.headers.get('location')).toBe(expectedLocation)
  expect(deleteOrg).toHaveBeenCalledExactlyOnceWith('acme')
  const setCookies = redirectResponse.headers.getSetCookie()
  expect(
    setCookies.some(
      (cookie) =>
        cookie.startsWith(`${requiredAuthConfig.cookieName}=`) && cookie.includes('Max-Age=0'),
    ),
  ).toBe(true)
})

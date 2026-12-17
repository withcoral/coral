/** @vitest-environment happy-dom */

import { screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, it, vi } from 'vitest'
import { renderRoute } from '@/test-support/route'

import { StepperPage } from './stepper-page'
import type { SetupView } from './types'

vi.mock('@/wax/components/toast', () => ({ addToast: vi.fn() }))

const basePath = '/workspaces/demo/providers/new'
const typed = 'https://records.example.com/mcp?token=secret'
const setup: SetupView = {
  id: '11111111-1111-4111-8111-111111111111',
  kind: 'mcp',
  state: 'expired',
  credentialMethod: 'none',
  credentialFields: [],
  authorized: false,
  grantedScope: '',
  authorization: null,
  discoveryFailure: '',
  expiresAt: '',
  sourceLabel: typed,
  sourceHost: 'records.example.com',
  serverName: '',
  allowedRoutes: [],
  connectAvailable: false,
  connectLaterAvailable: false,
}

// Catches: a typed URL, which can hold a token, sent in the action's address
// where access logs keep it; or a failed Start again with no way to fix the source.
it('starts a typed URL again without it in the address, and offers the source form after a refusal', async () => {
  const posts: { url: URL; sourceUrl: FormDataEntryValue | null }[] = []
  renderRoute(
    <StepperPage
      workspace={{
        name: 'workspaces/demo',
        displayName: 'Demo',
        state: 'active',
        etag: 'workspace-etag',
        effectiveRole: 'owner',
        currentUser: 'users/test',
        profile: { user: 'users/test', name: 'Test', email: '', local: true },
        mcpEndpoint: '',
        connectEndpoint: '',
        path: '/workspaces/demo',
      }}
      basePath={basePath}
      cancelPath="/workspaces/demo/providers"
      setup={setup}
      attempt={{
        state: 'draft',
        kind: 'workspace',
        setupId: setup.id,
        configure: false,
        toolsAccepted: false,
        account: null,
        namespace: '',
      }}
      callbackUrl=""
      form={{ csrf: 'test-csrf', requestId: 'test-request' }}
    />,
    {
      entry: `${basePath}?setup=${setup.id}`,
      action: async ({ request }) => {
        const fields = await request.formData()
        posts.push({ url: new URL(request.url), sourceUrl: fields.get('sourceUrl') })
        return { error: 'Coral cannot reach this server.' }
      },
    },
  )
  expect(screen.queryByRole('link', { name: 'Choose a source' })).not.toBeInTheDocument()

  await userEvent.click(screen.getByRole('button', { name: 'Start again' }))
  const choose = await screen.findByRole('link', { name: 'Choose a source' })
  expect(posts).toHaveLength(1)
  expect(posts[0].url.pathname).toBe(basePath)
  expect(posts[0].url.search).not.toContain('records.example.com')
  expect(posts[0].sourceUrl).toBe(typed)
  expect(choose).toHaveAttribute('href', basePath)
  expect(screen.getByRole('button', { name: 'Start again' })).toBeEnabled()
})

const github = 'https://raw.githubusercontent.com/PaddleHQ/paddle-openapi/main/openapi.yaml'
const document: SetupView = {
  ...setup,
  kind: 'openapi',
  state: 'awaiting_configuration',
  sourceLabel: github,
  sourceHost: 'raw.githubusercontent.com',
  configuration: {
    revision: '1',
    confirmed: false,
    authenticationMethods: ['none'],
    discoveryAuthorizationRequired: false,
    automaticClientAvailable: true,
    issuer: '',
    resource: '',
    differences: [],
    interruptsAccess: null,
    updating: false,
    values: {
      displayName: 'Paddle API',
      authentication: 'none',
      headers: [],
      parameters: [],
      basic: {
        username: { source: 'literal', value: '' },
        password: { source: 'literal', value: '' },
      },
      credentialFields: {},
      authorizationUrl: '',
      tokenUrl: '',
      scopes: [],
      servers: [],
    },
    authenticationStatus: 'supported',
    documentDisplayName: 'Paddle API',
    servers: [],
    destinations: {},
    toolCount: null,
    tools: [],
    unavailableTools: [],
    diagnostic: '',
    readable: true,
    errors: {},
  },
}

function renderConfiguration(namespace = '') {
  renderRoute(
    <StepperPage
      workspace={{
        name: 'workspaces/demo',
        displayName: 'Demo',
        state: 'active',
        etag: 'workspace-etag',
        effectiveRole: 'owner',
        currentUser: 'users/test',
        profile: { user: 'users/test', name: 'Test', email: '', local: true },
        mcpEndpoint: '',
        connectEndpoint: '',
        path: '/workspaces/demo',
      }}
      basePath={basePath}
      cancelPath="/workspaces/demo/providers"
      setup={document}
      attempt={{
        state: 'draft',
        kind: 'workspace',
        setupId: document.id,
        configure: false,
        toolsAccepted: false,
        account: null,
        namespace,
      }}
      callbackUrl=""
      form={{ csrf: 'test-csrf', requestId: 'test-request' }}
    />,
    { entry: `${basePath}?setup=${document.id}` },
  )
  return {
    displayName: screen.getByRole('textbox', { name: /Display name/ }),
    namespace: screen.getByRole('textbox', { name: /Namespace/ }),
  }
}

// Catches: a namespace named after the host that serves the document, such as
// `raw` for a spec on raw.githubusercontent.com, rather than after the service.
it("suggests the namespace from the document's name, not the host that serves it", () => {
  expect(renderConfiguration().namespace).toHaveValue('paddle_api')
})

// Catches: a renamed provider that keeps the old name's namespace, or a
// namespace the person chose that a later rename overwrites.
it.each([
  { case: 'the offered namespace', namespace: '', typed: null, expected: 'paddle_billing' },
  { case: 'a namespace typed first', namespace: '', typed: 'payments', expected: 'payments' },
  { case: 'a namespace of their own', namespace: 'billing', typed: null, expected: 'billing' },
])('follows the display name only while nobody chose the namespace: $case', async (row) => {
  const fields = renderConfiguration(row.namespace)
  if (row.typed !== null) {
    await userEvent.clear(fields.namespace)
    await userEvent.type(fields.namespace, row.typed)
  }
  await userEvent.clear(fields.displayName)
  await userEvent.type(fields.displayName, 'Paddle Billing')
  expect(fields.namespace).toHaveValue(row.expected)
})

const githubOAuthClient = {
  defaultClientId: 'Iv23liJHis6Bs8NO1DAI',
  hintMarkdown:
    "[Install Coral's GitHub App](https://github.com/apps/coral) on your GitHub account or organization to grant repository access. Or enter your own GitHub App client ID.",
}

// Catches: someone choosing a GitHub recipe and following their nose past Setup
// onto Discovery (MCP) or Account (OpenAPI) without ever seeing that they must
// install Coral's GitHub App, or seeing that hint after replacing Client ID.
it.each([
  {
    step: 'MCP discovery sign-in with the recipe client ID',
    kind: 'mcp' as const,
    state: 'awaiting_authorization' as const,
    configure: false,
    toolsAccepted: false,
    clientId: 'Iv23liJHis6Bs8NO1DAI',
    showsHint: true,
  },
  {
    step: 'OpenAPI account sign-in with the recipe client ID',
    kind: 'openapi' as const,
    state: 'ready' as const,
    configure: false,
    toolsAccepted: true,
    clientId: 'Iv23liJHis6Bs8NO1DAI',
    showsHint: true,
  },
  {
    step: 'revisiting confirmed Setup via Back',
    kind: 'openapi' as const,
    state: 'ready' as const,
    configure: true,
    toolsAccepted: false,
    clientId: 'Iv23liJHis6Bs8NO1DAI',
    showsHint: true,
  },
  {
    step: 'OpenAPI account sign-in with a custom client ID',
    kind: 'openapi' as const,
    state: 'ready' as const,
    configure: false,
    toolsAccepted: true,
    clientId: 'Iv23liOwnerGitHubApp1',
    showsHint: false,
  },
])('surfaces the recipe OAuth client hint on $step', (row) => {
  const githubSetup: SetupView = {
    ...document,
    kind: row.kind,
    state: row.state,
    credentialMethod: 'device',
    allowedRoutes: ['caller', 'fixed'],
    connectAvailable: true,
    connectLaterAvailable: true,
    configuration: {
      ...document.configuration!,
      confirmed: true,
      authenticationMethods: ['device', 'bearer'],
      automaticClientAvailable: false,
      values: {
        ...document.configuration!.values,
        displayName: 'GitHub',
        authentication: 'device',
        authorizationUrl: 'https://github.com/login/device/code',
        tokenUrl: 'https://github.com/login/oauth/access_token',
      },
      application: {
        mode: 'manual',
        clientId: row.clientId,
        authentication: 'none',
        pkce: 's256',
        parameters: '',
      },
    },
  }
  renderRoute(
    <StepperPage
      workspace={{
        name: 'workspaces/demo',
        displayName: 'Demo',
        state: 'active',
        etag: 'workspace-etag',
        effectiveRole: 'owner',
        currentUser: 'users/test',
        profile: { user: 'users/test', name: 'Test', email: '', local: true },
        mcpEndpoint: '',
        connectEndpoint: '',
        path: '/workspaces/demo',
      }}
      basePath={basePath}
      cancelPath="/workspaces/demo/providers"
      setup={githubSetup}
      recipeOAuthClient={githubOAuthClient}
      attempt={{
        state: 'draft',
        kind: 'workspace',
        setupId: githubSetup.id,
        recipe: 'github',
        configure: row.configure,
        toolsAccepted: row.toolsAccepted,
        account: null,
        namespace: 'github',
      }}
      callbackUrl="https://coral.test/callback"
      form={{ csrf: 'test-csrf', requestId: 'test-request' }}
    />,
    { entry: `${basePath}?setup=${githubSetup.id}` },
  )
  const link = screen.queryByRole('link', { name: "Install Coral's GitHub App" })
  expect(link !== null).toBe(row.showsHint)
  if (link) expect(link).toHaveAttribute('href', 'https://github.com/apps/coral')
})

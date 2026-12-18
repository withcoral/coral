import { execFile } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { mkdir } from 'node:fs/promises'
import { dirname, join } from 'node:path'

import {
  auth,
  Client,
  StreamableHTTPClientTransport,
  type OAuthClientProvider,
  type OAuthDiscoveryState,
  type StoredOAuthClientInformation,
  type StoredOAuthTokens,
} from '@modelcontextprotocol/client'
import { request, type BrowserContextOptions, type Locator, type Page } from 'playwright'
import { expect, inject, test } from 'vitest'

import { provisionSiblingDatabase } from '../../../../../../scripts/postgres.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { copiedBy } from '../../../support/clipboard.ts'
import { pickPerson } from '../../../support/members.ts'
import { breadcrumb } from '../../../support/providers.ts'
import { backToWorkspace, openSettings, sidebarNav } from '../../../support/settings.ts'
import { startStack } from '../../../support/stack.ts'

const SIGN_IN_REDIRECT = { timeout: 30_000 }
const RECOVER_OWNER_NOTICE = 'This link works once, for 7 days.'

async function gotoAndAssertOk(page: Page, url: string) {
  const response = await page.goto(url, SIGN_IN_REDIRECT)
  expect(response?.status()).toBe(200)
}

function assertCredentialLink(rawLink: string, issuerURL: string) {
  const parsed = new URL(rawLink)
  expect(parsed.origin).toBe(issuerURL)
  expect(parsed.pathname).toBe('/credential-link')
  expect(parsed.searchParams.get('value')).toMatch(/^coral_cl_/)
}

async function copyCredentialLinkFromDialog(
  page: Page,
  dialog: Locator,
  issuerURL: string,
): Promise<string> {
  await dialog.getByRole('heading', { name: 'Save the one-time link', exact: true }).waitFor()
  const link = await copiedBy(page, dialog.getByRole('button', { name: 'Copy link', exact: true }))
  assertCredentialLink(link, issuerURL)
  await dialog.getByRole('button', { name: 'Close', exact: true }).click()
  await dialog.waitFor({ state: 'detached' })
  return link
}

async function submitBuiltInSignIn(page: Page, issuerURL: string, email: string, password: string) {
  await page.waitForURL(
    (url) => url.origin === issuerURL && url.pathname === '/auth/built-in/sign-in',
    SIGN_IN_REDIRECT,
  )
  await page.getByRole('heading', { name: 'Sign in to Coral', exact: true }).waitFor()
  await page.getByLabel('Email', { exact: true }).fill(email)
  await page.getByLabel('Password', { exact: true }).fill(password)
  await page.getByRole('button', { name: 'Sign in', exact: true }).click(SIGN_IN_REDIRECT)
}

async function assertBuiltInPasswordRejected(
  page: Page,
  issuerURL: string,
  email: string,
  wrongPassword: string,
) {
  await submitBuiltInSignIn(page, issuerURL, email, wrongPassword)
  await page
    .getByRole('alert')
    .filter({ hasText: 'The email or the password is not correct.' })
    .waitFor(SIGN_IN_REDIRECT)
}

async function waitForReefLanding(page: Page, baseURL: string, displayName: string) {
  await page.waitForURL(
    (url) =>
      url.origin === baseURL &&
      (url.pathname === '/' || /^\/workspaces\/[^/]+$/.test(url.pathname)),
    SIGN_IN_REDIRECT,
  )
  await page
    .getByRole('button', { name: `Open account menu for ${displayName}`, exact: true })
    .waitFor(SIGN_IN_REDIRECT)
}

async function signInAfterCredentialLinkReplacement(
  page: Page,
  {
    issuerURL,
    baseURL,
    email,
    displayName,
    rejectedPassword,
    newPassword,
    workspaceName,
  }: {
    issuerURL: string
    baseURL: string
    email: string
    displayName: string
    rejectedPassword: string
    newPassword: string
    workspaceName: string
  },
) {
  await page.getByRole('link', { name: 'Sign in', exact: true }).click(SIGN_IN_REDIRECT)
  await assertBuiltInPasswordRejected(page, issuerURL, email, rejectedPassword)
  await submitBuiltInSignIn(page, issuerURL, email, newPassword)
  await waitForReefLanding(page, baseURL, displayName)
  await breadcrumb(page, workspaceName).waitFor()
}

async function runRecoverOwner({
  coralBinary,
  childEnv,
  sqliteFile,
  postgresURL,
  issuerURL,
  email,
}: {
  coralBinary: string
  childEnv: NodeJS.ProcessEnv
  sqliteFile: string
  postgresURL?: string
  issuerURL: string
  email: string
}): Promise<string> {
  const stateDir = dirname(sqliteFile)
  const homeDir = join(dirname(stateDir), 'home')
  const outcome = await new Promise<
    { ok: true; stdout: string } | { ok: false; code: number | string; detail: string }
  >((resolve) => {
    execFile(
      coralBinary,
      ['recover-owner', email],
      {
        env: {
          ...childEnv,
          HOME: homeDir,
          XDG_CONFIG_HOME: homeDir,
          CORAL_CONFIG_DIR: stateDir,
          ...(postgresURL ? { E2E_STACK_POSTGRES_URL: postgresURL } : {}),
        },
        timeout: 30_000,
      },
      (error, stdout, stderr) => {
        if (!error) {
          resolve({ ok: true, stdout })
          return
        }
        const rawDetail = stderr.trim() || error.message || String(error)
        // Connection strings remain outside Reel artifacts and failure messages.
        const detail = postgresURL ? rawDetail.replaceAll(postgresURL, '[redacted]') : rawDetail
        resolve({ ok: false, code: error.code ?? 'error', detail })
      },
    )
  })
  if (!outcome.ok) {
    throw new Error(`coral recover-owner exited with ${String(outcome.code)}: ${outcome.detail}`)
  }

  const lines = outcome.stdout.trimEnd().split(/\r?\n/)
  expect(lines).toHaveLength(2)
  const [link, notice] = lines
  expect(notice).toBe(RECOVER_OWNER_NOTICE)
  assertCredentialLink(link, issuerURL)
  return link
}

async function completeReplacementCredentialLink(
  page: Page,
  link: string,
  email: string,
  expectedName: string,
  newPassword: string,
) {
  await gotoAndAssertOk(page, link)
  await page.getByRole('heading', { name: 'Set a new password', exact: true }).waitFor()
  await page.getByText(`Use ${email} to sign in.`, { exact: true }).waitFor()
  await page.getByText('Every connected client signs in again.', { exact: true }).waitFor()
  expect(await page.getByLabel('Name', { exact: true }).inputValue()).toBe(expectedName)
  await page.getByLabel('Password', { exact: true }).fill(newPassword)
  await page.getByRole('button', { name: 'Set password', exact: true }).click()

  await page
    .getByRole('heading', { name: 'Your password is set', exact: true })
    .waitFor(SIGN_IN_REDIRECT)
  await page.getByText('Sign in with your email and new password.', { exact: true }).waitFor()
  await page.getByRole('link', { name: 'Sign in', exact: true }).waitFor()

  // The Credential Link is single-use.
  const reuse = await page.request.get(link)
  expect(reuse.status()).toBe(400)
  expect(await reuse.text()).toContain('This link cannot be used')
}

async function assertWebSessionEnded(
  baseURL: string,
  storageState: BrowserContextOptions['storageState'],
  path: string,
) {
  const replay = await request.newContext({ baseURL, storageState })
  try {
    const response = await replay.get(path, { maxRedirects: 0 })
    expect(response.status()).toBe(302)
    expect(response.headers().location).toMatch(/^\/login\?.*sessionExpired=1/)
  } finally {
    await replay.dispose()
  }
}

function mcpClientProvider(redirect: string, clientName: string) {
  let information: StoredOAuthClientInformation | undefined
  let tokens: StoredOAuthTokens | undefined
  let discovery: OAuthDiscoveryState | undefined
  let verifier = ''
  let authorization: URL | undefined
  let currentState = ''
  const invalidatedScopes: string[] = []
  const provider: OAuthClientProvider = {
    redirectUrl: redirect,
    clientMetadata: {
      client_name: clientName,
      redirect_uris: [redirect],
      grant_types: ['authorization_code', 'refresh_token'],
      response_types: ['code'],
      token_endpoint_auth_method: 'none',
    },
    state: () => {
      currentState = randomUUID()
      return currentState
    },
    discoveryState: () => discovery,
    saveDiscoveryState: (value) => {
      discovery = value
    },
    clientInformation: () => information,
    saveClientInformation: (value) => {
      information = value
    },
    tokens: () => tokens,
    saveTokens: (value) => {
      tokens = value
    },
    codeVerifier: () => verifier,
    saveCodeVerifier: (value) => {
      verifier = value
    },
    redirectToAuthorization: (value) => {
      authorization = value
    },
    invalidateCredentials: (scope) => {
      invalidatedScopes.push(scope)
      if (scope === 'all' || scope === 'tokens') tokens = undefined
      if (scope === 'all' || scope === 'client') information = undefined
      if (scope === 'all' || scope === 'verifier') verifier = ''
      if (scope === 'all' || scope === 'discovery') discovery = undefined
    },
  }
  return {
    provider,
    state: () => currentState,
    invalidatedScopes: () => [...invalidatedScopes],
    authorization: () => {
      if (!authorization) throw new Error('SDK did not start authorization')
      return authorization
    },
  }
}

interface McpAuthorizationContext {
  client: ReturnType<typeof mcpClientProvider>
  clientName: string
  resource: string
  issuerURL: string
  callbackOrigin: string
  email: string
  workspaceName: string
  workspaceId: string
}

async function authorizeAndListMcpTools(
  page: Page,
  mcpContext: McpAuthorizationContext,
  { password, rejectedPassword }: { password: string; rejectedPassword?: string },
): Promise<string> {
  const {
    client,
    clientName,
    resource,
    issuerURL,
    callbackOrigin,
    email,
    workspaceName,
    workspaceId,
  } = mcpContext

  await gotoAndAssertOk(page, client.authorization().href)
  await page.getByText(`Sign in to continue to ${clientName}.`, { exact: true }).waitFor()
  if (rejectedPassword) {
    await assertBuiltInPasswordRejected(page, issuerURL, email, rejectedPassword)
  }
  await submitBuiltInSignIn(page, issuerURL, email, password)

  await page
    .getByRole('heading', { name: `Connect ${clientName} to Coral`, exact: true })
    .waitFor(SIGN_IN_REDIRECT)
  await page.getByText(`Signed in as ${email}`, { exact: true }).waitFor()
  await page.getByRole('radio', { name: new RegExp(`^${workspaceName}`) }).check()
  await page.getByRole('button', { name: 'Connect', exact: true }).click(SIGN_IN_REDIRECT)

  await page.waitForURL(
    (url) => url.origin === callbackOrigin && url.pathname === '/fixture/callback',
    SIGN_IN_REDIRECT,
  )
  await page.getByRole('heading', { name: 'Fixture authorization received' }).waitFor()

  const result = new URL(page.url())
  expect(result.searchParams.get('state')).toBe(client.state())
  const iss = result.searchParams.get('iss') ?? undefined
  const code = result.searchParams.get('code')
  expect(code).toBeTruthy()

  expect(await auth(client.provider, { serverUrl: resource, authorizationCode: code!, iss })).toBe(
    'AUTHORIZED',
  )
  const tokens = await client.provider.tokens()
  expect(tokens?.refresh_token).toMatch(/^coral_rt_/)
  const claims = JSON.parse(Buffer.from(tokens!.access_token.split('.')[1], 'base64url').toString())
  expect(claims).toMatchObject({
    aud: resource,
    workspace_id: workspaceId,
  })

  const mcp = new Client({ name: clientName, version: '1' })
  try {
    await mcp.connect(
      new StreamableHTTPClientTransport(new URL(resource), { authProvider: client.provider }),
    )
    expect(mcp.getServerVersion()?.title).toBe(`Coral · ${workspaceName}`)
    const tools = await mcp.listTools()
    expect(tools.tools.map((tool) => tool.name)).toContain('exec')
  } finally {
    await mcp.close()
  }

  return tokens!.refresh_token!
}

test('Built-in Sign-in recovers an Organization Owner beside the live server, issues a replacement Credential Link, and changes a password from Profile while ending other clients', async (context) => {
  const config = inject('reel')
  const bootstrap = inject('reelBootstrap')
  const runDir = join(config.runDir, config.target.name, 'built-in-recovery')
  await mkdir(runDir, { recursive: true })

  const isolatedDb = await provisionSiblingDatabase(
    bootstrap.database === 'postgres' ? bootstrap.postgresURL : undefined,
    bootstrap.childEnv,
  )
  let stack: Awaited<ReturnType<typeof startStack>> | undefined
  context.onTestFinished(async () => {
    try {
      await stack?.stop()
    } finally {
      await isolatedDb.close()
    }
  })

  stack = await startStack({
    ...bootstrap,
    postgresURL: isolatedDb.postgresURL,
    runDir,
    authenticated: true,
    builtIn: true,
  })

  const target = { ...stack.target, authentication: stack.target.authentication! }
  const issuerURL = target.authentication.issuerURL
  expect(stack.claimURL, 'Unclaimed Built-in Sign-in must print a claim link').toBeTruthy()
  const claimURL = stack.claimURL!

  const owner = {
    name: 'Ada Lovelace',
    email: 'ada@example.test',
    initialPassword: 'correct-horse-battery',
    recoveredPassword: 'recovered-owner-compass',
  }
  const member = {
    name: 'Grace Hopper',
    email: 'grace@example.test',
    initialPassword: 'staple-mountain-river',
    replacedPassword: 'replacement-cedar-harbor',
    changedPassword: 'profile-lantern-meadow',
  }
  const workspaceName = 'General'

  let workspaceId = ''
  let initialCredentialLink = ''
  let replacementCredentialLink = ''
  let adaInitialStorageState: BrowserContextOptions['storageState']
  let gracePrimaryStorageState: BrowserContextOptions['storageState']
  let graceOtherStorageState: BrowserContextOptions['storageState']

  await withBrowserSession(
    context,
    async ({ page: adaPage, step }) => {
      await step(
        'Claim the deployment, create a workspace, and invite Grace to the workspace',
        async () => {
          await gotoAndAssertOk(adaPage, claimURL)
          await adaPage.getByRole('heading', { name: 'Claim Coral', exact: true }).waitFor()
          await adaPage.getByLabel('Email', { exact: true }).fill(owner.email)
          await adaPage.getByLabel('Name', { exact: true }).fill(owner.name)
          await adaPage.getByLabel('Password', { exact: true }).fill(owner.initialPassword)
          await adaPage.getByRole('button', { name: 'Create owner', exact: true }).click()
          await adaPage
            .getByRole('heading', { name: 'Your password is set', exact: true })
            .waitFor(SIGN_IN_REDIRECT)

          await adaPage.getByRole('link', { name: 'Sign in', exact: true }).click(SIGN_IN_REDIRECT)
          await submitBuiltInSignIn(adaPage, issuerURL, owner.email, owner.initialPassword)
          await waitForReefLanding(adaPage, target.baseURL, owner.name)

          const main = adaPage.getByRole('main')
          await main.getByRole('button', { name: 'Create workspace', exact: true }).click()
          const workspaceDialog = adaPage.getByRole('dialog')
          await workspaceDialog.getByLabel('Workspace name', { exact: true }).fill(workspaceName)
          await workspaceDialog
            .getByRole('button', { name: 'Create workspace', exact: true })
            .click()
          await breadcrumb(adaPage, workspaceName).waitFor()
          await adaPage.waitForURL((url) => /^\/workspaces\/[0-9a-f-]{36}$/.test(url.pathname))
          workspaceId = new URL(adaPage.url()).pathname.split('/')[2]

          await openSettings(adaPage, 'Members')
          await adaPage.getByRole('button', { name: 'Invite', exact: true }).click()
          const inviteDialog = adaPage.getByRole('dialog')
          await inviteDialog.getByRole('heading', { name: 'Invite member', exact: true }).waitFor()
          await inviteDialog.getByLabel('Email', { exact: true }).fill(member.email)
          await inviteDialog.getByRole('button', { name: 'Invite', exact: true }).click()
          initialCredentialLink = await copyCredentialLinkFromDialog(
            adaPage,
            inviteDialog,
            issuerURL,
          )

          await backToWorkspace(adaPage)
          await breadcrumb(adaPage, workspaceName).waitFor()
          await sidebarNav(adaPage).getByRole('link', { name: 'Members', exact: true }).click()
          await adaPage.getByRole('button', { name: 'Add members', exact: true }).click()
          await pickPerson(adaPage, member.email)
          await adaPage
            .getByRole('dialog')
            .getByRole('button', { name: 'Add member', exact: true })
            .click()
          await adaPage.getByRole('dialog').waitFor({ state: 'detached' })
          await adaPage
            .getByRole('row')
            .filter({ has: adaPage.getByTitle(member.email) })
            .waitFor()

          adaInitialStorageState = await adaPage.context().storageState()
        },
      )
    },
    { target, actor: owner.name, label: 'Claim, create workspace, and invite', purpose: 'setup' },
  )

  await withBrowserSession(
    context,
    async ({ page: gracePage, step }) => {
      await step('Accept the initial Credential Link and sign in to Reef as Grace', async () => {
        await gotoAndAssertOk(gracePage, initialCredentialLink)
        await gracePage.getByRole('heading', { name: 'Set your password', exact: true }).waitFor()
        await gracePage.getByText(`Use ${member.email} to sign in.`, { exact: true }).waitFor()
        await gracePage.getByLabel('Name', { exact: true }).fill(member.name)
        await gracePage.getByLabel('Password', { exact: true }).fill(member.initialPassword)
        await gracePage.getByRole('button', { name: 'Set password', exact: true }).click()
        await gracePage
          .getByRole('heading', { name: 'Your password is set', exact: true })
          .waitFor(SIGN_IN_REDIRECT)

        await gracePage.getByRole('link', { name: 'Sign in', exact: true }).click(SIGN_IN_REDIRECT)
        await submitBuiltInSignIn(gracePage, issuerURL, member.email, member.initialPassword)
        await waitForReefLanding(gracePage, target.baseURL, member.name)
        await breadcrumb(gracePage, workspaceName).waitFor()
      })
    },
    { target, actor: member.name, label: 'Initial Credential Link sign-in', purpose: 'setup' },
  )

  await withBrowserSession(
    context,
    async ({ page: adaPage, step }) => {
      await step(
        'Run coral recover-owner beside the live server and set a new Owner password',
        async () => {
          const recoveryCredentialLink = await runRecoverOwner({
            coralBinary: bootstrap.coralBinary,
            childEnv: bootstrap.childEnv,
            sqliteFile: stack!.sqliteFile,
            postgresURL: isolatedDb.postgresURL,
            issuerURL,
            email: owner.email,
          })
          await completeReplacementCredentialLink(
            adaPage,
            recoveryCredentialLink,
            owner.email,
            owner.name,
            owner.recoveredPassword,
          )
          await assertWebSessionEnded(
            target.baseURL,
            adaInitialStorageState,
            `/workspaces/${workspaceId}`,
          )
        },
      )

      await step(
        'Sign in as Ada with the recovered password and make a new Credential Link for Grace',
        async () => {
          await signInAfterCredentialLinkReplacement(adaPage, {
            issuerURL,
            baseURL: target.baseURL,
            email: owner.email,
            displayName: owner.name,
            rejectedPassword: owner.initialPassword,
            newPassword: owner.recoveredPassword,
            workspaceName,
          })

          await openSettings(adaPage, 'Members')
          const graceRow = adaPage
            .getByRole('row')
            .filter({ has: adaPage.getByTitle(member.email) })
          await graceRow.waitFor()
          await graceRow.getByText('Enabled', { exact: true }).waitFor()
          await graceRow
            .getByRole('button', { name: `Actions for ${member.name}`, exact: true })
            .click()
          await adaPage.getByRole('menuitem', { name: 'New link', exact: true }).click()

          const dialog = adaPage.getByRole('dialog')
          await dialog.getByRole('heading', { name: 'Make a new link', exact: true }).waitFor()
          await dialog
            .getByText('Their current password still works until they use the new link.')
            .waitFor()
          await dialog.getByRole('button', { name: 'Make new link', exact: true }).click()

          replacementCredentialLink = await copyCredentialLinkFromDialog(adaPage, dialog, issuerURL)
          expect(replacementCredentialLink).not.toBe(initialCredentialLink)
        },
      )
    },
    { target, actor: owner.name, label: 'Recover Owner and issue member Credential Link' },
  )

  await withBrowserSession(
    context,
    async ({ page: gracePage, step }) => {
      await step(
        'Use the Owner-issued Credential Link to set Grace’s replacement password and sign in to Reef',
        async () => {
          await completeReplacementCredentialLink(
            gracePage,
            replacementCredentialLink,
            member.email,
            member.name,
            member.replacedPassword,
          )
          await signInAfterCredentialLinkReplacement(gracePage, {
            issuerURL,
            baseURL: target.baseURL,
            email: member.email,
            displayName: member.name,
            rejectedPassword: member.initialPassword,
            newPassword: member.replacedPassword,
            workspaceName,
          })
          gracePrimaryStorageState = await gracePage.context().storageState()
        },
      )
    },
    { target, actor: member.name, label: 'Replace password from Owner Credential Link' },
  )

  await withBrowserSession(
    context,
    async ({ page: otherReefPage, step }) => {
      await step('Start a second Reef Web Session for Grace', async () => {
        await gotoAndAssertOk(otherReefPage, target.baseURL)
        await submitBuiltInSignIn(otherReefPage, issuerURL, member.email, member.replacedPassword)
        await waitForReefLanding(otherReefPage, target.baseURL, member.name)
        await breadcrumb(otherReefPage, workspaceName).waitFor()
        graceOtherStorageState = await otherReefPage.context().storageState()
      })
    },
    {
      target,
      actor: member.name,
      label: 'Second Reef Web Session before password change',
      purpose: 'setup',
    },
  )

  const mcpClientName = 'Built-in recovery MCP client'
  const mcpResource = `${target.mcpURL}/mcp`
  const callbackOrigin = target.authentication.oidcURL
  const mcpContext: McpAuthorizationContext = {
    client: mcpClientProvider(`${callbackOrigin}/fixture/callback`, mcpClientName),
    clientName: mcpClientName,
    resource: mcpResource,
    issuerURL,
    callbackOrigin,
    email: member.email,
    workspaceName,
    workspaceId,
  }
  let initialMcpRefreshToken = ''

  await withBrowserSession(
    context,
    async ({ page: mcpPage, step }) => {
      await step('Connect an MCP client as Grace before changing her password', async () => {
        expect(await auth(mcpContext.client.provider, { serverUrl: mcpResource })).toBe('REDIRECT')
        initialMcpRefreshToken = await authorizeAndListMcpTools(mcpPage, mcpContext, {
          password: member.replacedPassword,
        })
      })
    },
    {
      target,
      actor: member.name,
      label: 'Connect MCP client before password change',
      purpose: 'setup',
    },
  )

  await withBrowserSession(
    context,
    async ({ page: gracePage, step }) => {
      await step(
        'Change Grace’s password from the Profile page and keep her initiating Web Session signed in',
        async () => {
          await gotoAndAssertOk(gracePage, `/workspaces/${workspaceId}`)
          await breadcrumb(gracePage, workspaceName).waitFor()

          await gracePage
            .getByRole('button', { name: `Open account menu for ${member.name}`, exact: true })
            .click()
          await gracePage.getByRole('menuitem', { name: 'Profile', exact: true }).click()

          const changePasswordButton = gracePage.getByRole('button', {
            name: 'Change password',
            exact: true,
          })
          await changePasswordButton.waitFor()
          expect(new URL(gracePage.url()).pathname).toBe('/profile')
          await gracePage.getByText(member.email, { exact: true }).waitFor()
          await changePasswordButton.click(SIGN_IN_REDIRECT)

          await gracePage.waitForURL(
            (url) =>
              url.origin === issuerURL &&
              url.pathname === '/change-password' &&
              Boolean(url.searchParams.get('ticket')),
            SIGN_IN_REDIRECT,
          )
          await gracePage
            .getByRole('heading', { name: 'Change your password', exact: true })
            .waitFor()
          await gracePage
            .getByText('Every other connected client signs in again.', { exact: true })
            .waitFor()
          await gracePage
            .getByLabel('Current password', { exact: true })
            .fill(member.replacedPassword)
          await gracePage.getByLabel('New password', { exact: true }).fill(member.changedPassword)
          await gracePage
            .getByRole('button', { name: 'Change password', exact: true })
            .click(SIGN_IN_REDIRECT)

          await gracePage
            .getByRole('heading', { name: 'Your password is changed', exact: true })
            .waitFor(SIGN_IN_REDIRECT)
          await gracePage
            .getByText('Every other connected client signs in again.', { exact: true })
            .waitFor()
          await gracePage
            .getByRole('link', { name: 'Back to Coral', exact: true })
            .click(SIGN_IN_REDIRECT)

          // The Web Session in which Grace changed her password stays signed in.
          await waitForReefLanding(gracePage, target.baseURL, member.name)
          await breadcrumb(gracePage, workspaceName).waitFor()
          expect(new URL(gracePage.url()).pathname).toBe(`/workspaces/${workspaceId}`)
          const direct = await gracePage.request.get(`/workspaces/${workspaceId}`, {
            maxRedirects: 0,
          })
          expect(direct.status()).toBe(200)
        },
      )
    },
    {
      target,
      actor: member.name,
      label: 'Change password from Profile',
      storageState: gracePrimaryStorageState,
    },
  )

  await withBrowserSession(
    context,
    async ({ page: otherReefPage, step }) => {
      await step(
        'Grace’s other Reef Web Session ended and signs in again with the new password',
        async () => {
          await assertWebSessionEnded(
            target.baseURL,
            graceOtherStorageState,
            `/workspaces/${workspaceId}`,
          )
          await gotoAndAssertOk(otherReefPage, `/workspaces/${workspaceId}`)
          await otherReefPage
            .getByRole('heading', { name: 'Your session expired', exact: true })
            .waitFor(SIGN_IN_REDIRECT)
          await otherReefPage
            .getByRole('button', { name: 'Sign in', exact: true })
            .click(SIGN_IN_REDIRECT)
          await submitBuiltInSignIn(otherReefPage, issuerURL, member.email, member.changedPassword)
          await waitForReefLanding(otherReefPage, target.baseURL, member.name)
          await breadcrumb(otherReefPage, workspaceName).waitFor()
        },
      )
    },
    {
      target,
      actor: member.name,
      label: 'Other Reef Web Session signs in again',
      storageState: graceOtherStorageState,
    },
  )

  await withBrowserSession(
    context,
    async ({ page: mcpPage, step }) => {
      await step(
        'Grace’s connected MCP client Refresh Grant ended and signs in again with the new password',
        async () => {
          const refreshOutcomes: { status: number; error?: string }[] = []
          const refreshResult = await auth(mcpContext.client.provider, {
            serverUrl: mcpResource,
            fetchFn: async (input, init) => {
              const response = await fetch(input, init)
              if (new URL(response.url).pathname === '/oauth/token') {
                const payload = (await response
                  .clone()
                  .json()
                  .catch(() => ({}))) as { error?: string }
                refreshOutcomes.push({ status: response.status, error: payload.error })
              }
              return response
            },
          })

          expect(refreshResult).toBe('REDIRECT')
          expect(refreshOutcomes).toEqual([{ status: 400, error: 'invalid_grant' }])
          expect(mcpContext.client.invalidatedScopes()).toEqual(['tokens'])
          expect(await mcpContext.client.provider.tokens()).toBeUndefined()

          const renewedRefreshToken = await authorizeAndListMcpTools(mcpPage, mcpContext, {
            rejectedPassword: member.replacedPassword,
            password: member.changedPassword,
          })
          expect(renewedRefreshToken).not.toBe(initialMcpRefreshToken)
        },
      )
    },
    { target, actor: member.name, label: 'MCP client signs in again' },
  )
})

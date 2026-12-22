import { randomUUID } from 'node:crypto'
import { mkdir } from 'node:fs/promises'
import { join } from 'node:path'

import {
  auth,
  Client,
  StreamableHTTPClientTransport,
  type OAuthClientProvider,
  type OAuthDiscoveryState,
  type StoredOAuthClientInformation,
  type StoredOAuthTokens,
} from '@modelcontextprotocol/client'
import type { Page } from 'playwright'
import { expect, inject, test } from 'vitest'

import { provisionSiblingDatabase } from '../../../../../../scripts/postgres.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { copiedBy } from '../../../support/clipboard.ts'
import { pickPerson } from '../../../support/members.ts'
import { breadcrumb } from '../../../support/providers.ts'
import { backToWorkspace, openSettings, sidebarNav } from '../../../support/settings.ts'
import { showsOwnerPages } from '../../../support/sidebar.ts'
import { startStack } from '../../../support/stack.ts'

const SIGN_IN_REDIRECT = { timeout: 30_000 }

async function gotoAndAssertOk(page: Page, url: string) {
  const response = await page.goto(url, SIGN_IN_REDIRECT)
  expect(response?.status()).toBe(200)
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

function mcpClientProvider(redirect: string, clientName: string) {
  let information: StoredOAuthClientInformation | undefined
  let tokens: StoredOAuthTokens | undefined
  let discovery: OAuthDiscoveryState | undefined
  let verifier = ''
  let authorization: URL | undefined
  const state = randomUUID()
  const provider: OAuthClientProvider = {
    redirectUrl: redirect,
    clientMetadata: {
      client_name: clientName,
      redirect_uris: [redirect],
      grant_types: ['authorization_code', 'refresh_token'],
      response_types: ['code'],
      token_endpoint_auth_method: 'none',
    },
    state: () => state,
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
  }
  return {
    provider,
    state,
    authorization: () => {
      if (!authorization) throw new Error('SDK did not start authorization')
      return authorization
    },
  }
}

test('Built-in Sign-in claims the deployment, signs the Owner in, invites a person, accepts in a second browser, and signs in from Reef and MCP', async (context) => {
  const config = inject('reel')
  const bootstrap = inject('reelBootstrap')
  const runDir = join(config.runDir, config.target.name, 'built-in-sign-in')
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
  const parsedClaim = new URL(claimURL)
  expect(parsedClaim.origin).toBe(issuerURL)
  expect(parsedClaim.pathname).toBe('/claim')
  expect(parsedClaim.searchParams.get('value')).toBeTruthy()

  const owner = {
    name: 'Ada Lovelace',
    email: 'ada@example.test',
    password: 'correct-horse-battery',
  }
  const invitee = {
    name: 'Grace Hopper',
    email: 'grace@example.test',
    password: 'staple-mountain-river',
  }
  const workspaceName = 'General'

  let workspaceId = ''
  let credentialLink = ''

  await withBrowserSession(
    context,
    async ({ page: adaPage, step }) => {
      await step('Claim the deployment from the stdout link', async () => {
        await gotoAndAssertOk(adaPage, claimURL)
        await adaPage
          .getByRole('heading', { name: 'Set up your Coral organization', exact: true })
          .waitFor()
        await adaPage.getByLabel('Email', { exact: true }).fill(owner.email)
        await adaPage.getByLabel('Name', { exact: true }).fill(owner.name)
        await adaPage.getByLabel('Password', { exact: true }).fill(owner.password)
        await adaPage.getByRole('button', { name: 'Create owner account', exact: true }).click()

        await adaPage
          .getByRole('heading', { name: 'Your owner account is ready', exact: true })
          .waitFor(SIGN_IN_REDIRECT)
        await adaPage
          .getByText('Sign in with your email and password to get started.', { exact: true })
          .waitFor()
        await adaPage.getByRole('link', { name: 'Sign in', exact: true }).waitFor()

        // Once claimed, the deployment retires its in-memory claim link immediately.
        const secondClaim = await adaPage.request.get(claimURL)
        expect(secondClaim.status()).toBe(400)
        expect(await secondClaim.text()).toContain('This setup link isn&#39;t valid')
      })

      await step(
        'Sign in to Reef as the first Organization Owner and create a workspace',
        async () => {
          await adaPage.getByRole('link', { name: 'Sign in', exact: true }).click(SIGN_IN_REDIRECT)
          await submitBuiltInSignIn(adaPage, issuerURL, owner.email, owner.password)
          await waitForReefLanding(adaPage, target.baseURL, owner.name)

          const main = adaPage.getByRole('main')
          await main.getByText('No workspaces yet', { exact: true }).waitFor()
          await main.getByRole('button', { name: 'Create workspace', exact: true }).click()
          const dialog = adaPage.getByRole('dialog')
          await dialog.getByLabel('Workspace name', { exact: true }).fill(workspaceName)
          await dialog.getByRole('button', { name: 'Create workspace', exact: true }).click()
          await breadcrumb(adaPage, workspaceName).waitFor()
          await adaPage.waitForURL((url) => /^\/workspaces\/[0-9a-f-]{36}$/.test(url.pathname))
          workspaceId = new URL(adaPage.url()).pathname.split('/')[2]

          await openSettings(adaPage, 'Members')
          const adaRow = adaPage.getByRole('row').filter({ has: adaPage.getByTitle(owner.email) })
          await adaRow.waitFor()
          await adaRow.getByText('Owner', { exact: true }).waitFor()
          await adaRow.getByText('Enabled', { exact: true }).waitFor()
        },
      )

      await step(
        'Invite a person from Settings -> Members and add them to the workspace',
        async () => {
          await adaPage.getByRole('button', { name: 'Invite', exact: true }).click()
          const dialog = adaPage.getByRole('dialog')
          await dialog.getByRole('heading', { name: 'Invite member', exact: true }).waitFor()
          await dialog.getByLabel('Email', { exact: true }).fill(invitee.email)
          await dialog.getByRole('button', { name: 'Invite', exact: true }).click()

          await dialog
            .getByRole('heading', { name: 'Save the one-time link', exact: true })
            .waitFor()
          credentialLink = await copiedBy(
            adaPage,
            dialog.getByRole('button', { name: 'Copy link', exact: true }),
          )
          const parsedLink = new URL(credentialLink)
          expect(parsedLink.origin).toBe(issuerURL)
          expect(parsedLink.pathname).toBe('/credential-link')
          expect(parsedLink.searchParams.get('value')).toBeTruthy()

          await dialog.getByRole('button', { name: 'Close', exact: true }).click()
          await dialog.waitFor({ state: 'detached' })

          const graceRow = adaPage
            .getByRole('row')
            .filter({ has: adaPage.getByTitle(invitee.email) })
          await graceRow.waitFor()
          await graceRow.getByText('Member', { exact: true }).waitFor()
          await graceRow.getByText('Invited', { exact: true }).waitFor()

          // An invited Member can join a Workspace before setting their password.
          await backToWorkspace(adaPage)
          await breadcrumb(adaPage, workspaceName).waitFor()
          await sidebarNav(adaPage).getByRole('link', { name: 'Members', exact: true }).click()
          await adaPage.getByRole('button', { name: 'Add members', exact: true }).click()
          await pickPerson(adaPage, invitee.email)
          await adaPage
            .getByRole('dialog')
            .getByRole('button', { name: 'Add member', exact: true })
            .click()
          await adaPage.getByRole('dialog').waitFor({ state: 'detached' })
          await adaPage
            .getByRole('row')
            .filter({ has: adaPage.getByTitle(invitee.email) })
            .waitFor()
        },
      )
    },
    { target, actor: owner.name, label: 'Claim, sign in, and invite' },
  )

  await withBrowserSession(
    context,
    async ({ page: gracePage, step }) => {
      await step('Accept the one-time Credential Link in a second browser', async () => {
        await gotoAndAssertOk(gracePage, credentialLink)
        await gracePage.getByRole('heading', { name: 'Set your password', exact: true }).waitFor()
        await gracePage.getByText(`Use ${invitee.email} to sign in.`, { exact: true }).waitFor()
        await gracePage.getByLabel('Name', { exact: true }).fill(invitee.name)
        await gracePage.getByLabel('Password', { exact: true }).fill(invitee.password)
        await gracePage.getByRole('button', { name: 'Set password', exact: true }).click()

        await gracePage
          .getByRole('heading', { name: 'Your password is set', exact: true })
          .waitFor(SIGN_IN_REDIRECT)
        await gracePage.getByRole('link', { name: 'Sign in', exact: true }).waitFor()

        // The Credential Link is single-use.
        const reuse = await gracePage.request.get(credentialLink)
        expect(reuse.status()).toBe(400)
        expect(await reuse.text()).toContain('This link is no longer valid')
      })

      await step('Sign in to Reef as the invited person with Member authority', async () => {
        await gotoAndAssertOk(gracePage, target.baseURL)
        await submitBuiltInSignIn(gracePage, issuerURL, invitee.email, invitee.password)
        await waitForReefLanding(gracePage, target.baseURL, invitee.name)

        await breadcrumb(gracePage, workspaceName).waitFor()
        expect(new URL(gracePage.url()).pathname).toBe(`/workspaces/${workspaceId}`)
        expect(await showsOwnerPages(gracePage)).toBe(false)

        await gracePage
          .getByRole('button', { name: `Open account menu for ${invitee.name}`, exact: true })
          .click()
        await gracePage.getByRole('menuitem', { name: 'Settings', exact: true }).click()
        await sidebarNav(gracePage)
          .getByRole('link', { name: 'Back to workspace', exact: true })
          .waitFor()
        await sidebarNav(gracePage)
          .getByRole('group', { name: 'Your account', exact: true })
          .waitFor()
        // A regular Member sees personal Settings only, never the Organization group.
        expect(
          await sidebarNav(gracePage)
            .getByRole('group', { name: 'Organization', exact: true })
            .count(),
        ).toBe(0)
        expect(
          await sidebarNav(gracePage).getByRole('link', { name: 'Members', exact: true }).count(),
        ).toBe(0)
      })
    },
    { target, actor: invitee.name, label: 'Accept link and Reef sign-in' },
  )

  await withBrowserSession(
    context,
    async ({ page: mcpPage, step }) => {
      const clientName = 'Built-in MCP client'
      const resource = `${target.mcpURL}/mcp`
      const callbackOrigin = target.authentication.oidcURL
      const redirect = `${callbackOrigin}/fixture/callback`
      const client = mcpClientProvider(redirect, clientName)

      await step(
        'Discover OAuth from /mcp and sign in with Built-in Sign-in in a fresh browser',
        async () => {
          expect(await auth(client.provider, { serverUrl: resource })).toBe('REDIRECT')
          expect(client.authorization().searchParams.get('resource')).toBe(resource)
          expect(client.authorization().searchParams.get('code_challenge_method')).toBe('S256')

          await gotoAndAssertOk(mcpPage, client.authorization().href)
          await mcpPage
            .getByText(`Sign in to continue to ${clientName}.`, { exact: true })
            .waitFor()
          await submitBuiltInSignIn(mcpPage, issuerURL, invitee.email, invitee.password)

          await mcpPage
            .getByRole('heading', { name: `Connect ${clientName} to Coral`, exact: true })
            .waitFor(SIGN_IN_REDIRECT)
          await mcpPage.getByText(`Signed in as ${invitee.email}`, { exact: true }).waitFor()
          await mcpPage.getByRole('radio', { name: new RegExp(`^${workspaceName}`) }).check()
          await mcpPage
            .getByRole('button', { name: 'Connect', exact: true })
            .click(SIGN_IN_REDIRECT)

          await mcpPage.waitForURL(
            (url) => url.origin === callbackOrigin && url.pathname === '/fixture/callback',
            SIGN_IN_REDIRECT,
          )
          await mcpPage.getByRole('heading', { name: 'Fixture authorization received' }).waitFor()
        },
      )

      await step('Complete PKCE token exchange and list tools over MCP', async () => {
        const result = new URL(mcpPage.url())
        expect(result.searchParams.get('state')).toBe(client.state)
        const iss = result.searchParams.get('iss') ?? undefined
        const code = result.searchParams.get('code')
        expect(code).toBeTruthy()

        expect(
          await auth(client.provider, { serverUrl: resource, authorizationCode: code!, iss }),
        ).toBe('AUTHORIZED')
        const tokens = await client.provider.tokens()
        expect(tokens?.refresh_token).toMatch(/^coral_rt_/)
        const claims = JSON.parse(
          Buffer.from(tokens!.access_token.split('.')[1], 'base64url').toString(),
        )
        expect(claims).toMatchObject({
          aud: resource,
          workspace_id: workspaceId,
        })
        expect(typeof claims.sub).toBe('string')
        expect(claims.sub.length).toBeGreaterThan(0)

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
      })
    },
    { target, actor: invitee.name, label: 'MCP client sign-in' },
  )
})

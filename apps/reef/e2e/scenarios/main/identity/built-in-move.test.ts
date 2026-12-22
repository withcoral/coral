import { createHash, randomBytes } from 'node:crypto'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import type { Page } from 'playwright'
import { expect, inject, test } from 'vitest'

import { provisionSiblingDatabase } from '../../../../../../scripts/postgres.ts'
import { OrganizationRole } from '../../../generated/coral/management/v1/organization_membership_pb.ts'
import { WorkspaceRole } from '../../../generated/coral/management/v1/workspace_pb.ts'
import { browserOAuthIdentity } from '../../../support/actors.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { copiedBy } from '../../../support/clipboard.ts'
import type { Target } from '../../../support/config.ts'
import { managementClients } from '../../../support/management.ts'
import { pickPerson } from '../../../support/members.ts'
import type { SyntheticUser } from '../../../support/oidc-fixture.ts'
import { breadcrumb } from '../../../support/providers.ts'
import { backToWorkspace, openSettings, sidebarNav } from '../../../support/settings.ts'
import { showsOwnerPages } from '../../../support/sidebar.ts'
import { startStack } from '../../../support/stack.ts'

const SIGN_IN_REDIRECT = { timeout: 30_000 }

type AuthenticatedTarget = Target & {
  authentication: NonNullable<Target['authentication']>
}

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

/**
 * Mints a genuine Reef-audience bearer credential in Built-in Sign-in mode via
 * a temporary browser tab. Built-in Sign-in keeps no authorization-server
 * session, so each OAuth client authorization submits email and password once.
 */
async function builtInReefIdentity(
  page: Page,
  target: AuthenticatedTarget,
  email: string,
  password: string,
): Promise<{ accessToken: string; userId: string }> {
  const { issuerURL, oidcURL } = target.authentication
  const verifier = randomBytes(32).toString('base64url')
  const state = randomBytes(32).toString('base64url')
  const clientId = `${oidcURL}/.well-known/oauth-client`
  const redirectUri = `${oidcURL}/fixture/callback`
  const authorization = new URL('/oauth/authorize', issuerURL)
  authorization.search = new URLSearchParams({
    response_type: 'code',
    client_id: clientId,
    redirect_uri: redirectUri,
    resource: target.baseURL,
    state,
    code_challenge: createHash('sha256').update(verifier).digest('base64url'),
    code_challenge_method: 'S256',
  }).toString()

  let callback: URL
  const oauthPage = await page.context().newPage()
  try {
    await gotoAndAssertOk(oauthPage, authorization.toString())
    await submitBuiltInSignIn(oauthPage, issuerURL, email, password)
    await oauthPage.waitForURL(
      (url) => url.origin === oidcURL && url.pathname === '/fixture/callback',
      SIGN_IN_REDIRECT,
    )
    callback = new URL(oauthPage.url())
  } finally {
    await oauthPage.close()
  }

  const code = callback.searchParams.get('code')
  if (
    callback.origin !== oidcURL ||
    callback.pathname !== '/fixture/callback' ||
    callback.searchParams.get('state') !== state ||
    !code ||
    callback.searchParams.has('error')
  ) {
    const reason = callback.searchParams.get('error')
    throw new Error(
      `Built-in fixture OAuth callback failed at ${callback.origin}${callback.pathname}` +
        `${reason ? `, error ${reason}` : ''}`,
    )
  }

  const response = await page.request.post(`${issuerURL}/oauth/token`, {
    form: {
      grant_type: 'authorization_code',
      code,
      client_id: clientId,
      redirect_uri: redirectUri,
      resource: target.baseURL,
      code_verifier: verifier,
      coral_audience: 'reef',
    },
  })
  if (!response.ok()) {
    throw new Error(`Built-in fixture OAuth exchange failed: HTTP ${response.status()}`)
  }
  const body = await response.json()
  if (body.token_type !== 'Bearer' || typeof body.access_token !== 'string') {
    throw new Error('Built-in fixture OAuth exchange returned no bearer credential')
  }
  const claims = JSON.parse(
    Buffer.from((body.access_token as string).split('.')[1], 'base64url').toString(),
  )
  if (typeof claims.sub !== 'string' || !claims.sub) {
    throw new Error('Coral issued no User identity')
  }
  return { accessToken: body.access_token as string, userId: claims.sub }
}

async function inviteMember(page: Page, issuerURL: string, email: string): Promise<string> {
  await page.getByRole('button', { name: 'Invite', exact: true }).click()
  const dialog = page.getByRole('dialog')
  await dialog.getByRole('heading', { name: 'Invite member', exact: true }).waitFor()
  await dialog.getByLabel('Email', { exact: true }).fill(email)
  await dialog.getByRole('button', { name: 'Invite', exact: true }).click()

  await dialog.getByRole('heading', { name: 'Save the one-time link', exact: true }).waitFor()
  const credentialLink = await copiedBy(
    page,
    dialog.getByRole('button', { name: 'Copy link', exact: true }),
  )
  const parsedLink = new URL(credentialLink)
  expect(parsedLink.origin).toBe(issuerURL)
  expect(parsedLink.pathname).toBe('/credential-link')
  expect(parsedLink.searchParams.get('value')).toBeTruthy()

  await dialog.getByRole('button', { name: 'Close', exact: true }).click()
  await dialog.waitFor({ state: 'detached' })

  const row = page.getByRole('row').filter({ has: page.getByTitle(email) })
  await row.waitFor()
  await row.getByText('Member', { exact: true }).waitFor()
  await row.getByText('Invited', { exact: true }).waitFor()
  return credentialLink
}

async function registerOidcAccount(
  oidcURL: string,
  account: { label: string; email: string; emailVerified: boolean },
  signal: AbortSignal,
): Promise<SyntheticUser> {
  const response = await fetch(`${oidcURL}/fixture/accounts`, {
    method: 'POST',
    signal,
    headers: { 'Content-Type': 'application/json', Origin: oidcURL },
    body: JSON.stringify(account),
  })
  if (!response.ok) {
    throw new Error(`Could not register stub OIDC account: HTTP ${response.status}`)
  }
  return (await response.json()) as SyntheticUser
}

async function startOidcSignIn(page: Page, target: AuthenticatedTarget, account: SyntheticUser) {
  await gotoAndAssertOk(page, `${target.baseURL}/`)
  await page.waitForURL(
    (url) =>
      url.origin === target.authentication.oidcURL && url.pathname.startsWith('/interaction/'),
    SIGN_IN_REDIRECT,
  )
  await page.getByRole('heading', { name: 'Synthetic identity provider', exact: true }).waitFor()
  await page.locator(`button[value="${account.subject}"]`).click(SIGN_IN_REDIRECT)
}

async function completePasswordJoin(
  page: Page,
  issuerURL: string,
  expectedPrefilledEmail: string,
  builtInEmail: string,
  password: string,
) {
  await page.waitForURL(
    (url) => url.origin === issuerURL && url.pathname === '/auth/oidc/callback',
    SIGN_IN_REDIRECT,
  )
  await page.getByRole('heading', { name: 'Link your existing account', exact: true }).waitFor()
  await page.locator('form[action="/oauth/join"]').waitFor()
  const emailField = page.getByLabel('Email', { exact: true })
  expect(await emailField.inputValue()).toBe(expectedPrefilledEmail)
  if (builtInEmail !== expectedPrefilledEmail) {
    await emailField.fill(builtInEmail)
  }
  await page.getByLabel('Password', { exact: true }).fill(password)
  await page
    .getByRole('button', { name: 'Link your existing account', exact: true })
    .click(SIGN_IN_REDIRECT)
}

async function verifyJoinedMemberAccess(
  page: Page,
  target: AuthenticatedTarget,
  workspaceName: string,
  workspaceId: string,
  expectedUserId: string,
) {
  await breadcrumb(page, workspaceName).waitFor()
  expect(new URL(page.url()).pathname).toBe(`/workspaces/${workspaceId}`)
  expect(await showsOwnerPages(page)).toBe(false)

  // A follow-up OAuth authorization completes via OIDC with no password prompt.
  const minted = await browserOAuthIdentity(page, target)
  expect(minted.userId).toBe(expectedUserId)

  const api = managementClients(minted.accessToken, target)
  const current = await api.organizationMemberships.getCurrentOrganizationMembership({})
  expect(current.profile?.user).toBe(`users/${expectedUserId}`)
  expect(current.role).toBe(OrganizationRole.MEMBER)

  const wsMembership = await api.memberships.getWorkspaceMembership({
    name: `workspaces/${workspaceId}/memberships/${expectedUserId}`,
  })
  expect(wsMembership.user).toBe(`users/${expectedUserId}`)
  expect(wsMembership.role).toBe(WorkspaceRole.MEMBER)
}

function summarizeOrgMemberships(
  memberships: readonly {
    profile?: { user?: string }
    role: OrganizationRole
    hasSignInCredential?: boolean
    hasUserIdentifier?: boolean
  }[],
) {
  return memberships
    .map((m) => ({
      user: m.profile?.user ?? '',
      role: m.role,
      hasSignInCredential: m.hasSignInCredential,
      hasUserIdentifier: m.hasUserIdentifier,
    }))
    .toSorted((a, b) => a.user.localeCompare(b.user))
}

function summarizeWorkspaceMemberships(
  memberships: readonly { user: string; role: WorkspaceRole }[],
) {
  return memberships
    .map((m) => ({ user: m.user, role: m.role }))
    .toSorted((a, b) => a.user.localeCompare(b.user))
}

test('Moving a Built-in Sign-in deployment to an identity provider joins password and invited users, preserves memberships, and refuses returning to built-in', async (context) => {
  const config = inject('reel')
  const bootstrap = inject('reelBootstrap')
  const runDir = join(config.runDir, config.target.name, 'built-in-move')
  const builtInRunDir = join(runDir, 'built-in')
  const oidcRunDir = join(runDir, 'oidc')
  const refusedRunDir = join(runDir, 'built-in-refused')
  await Promise.all([
    mkdir(builtInRunDir, { recursive: true }),
    mkdir(oidcRunDir, { recursive: true }),
    mkdir(refusedRunDir, { recursive: true }),
  ])

  const rootDir = await mkdtemp(join(tmpdir(), 'coral-reel-built-in-move-'))
  const isolatedDb = await provisionSiblingDatabase(
    bootstrap.database === 'postgres' ? bootstrap.postgresURL : undefined,
    bootstrap.childEnv,
  )
  let activeStack: Awaited<ReturnType<typeof startStack>> | undefined
  context.onTestFinished(async () => {
    let stopFailed = false
    try {
      await activeStack?.stop()
    } catch (error) {
      stopFailed = true
      throw error
    } finally {
      try {
        await isolatedDb.close()
      } finally {
        if (!stopFailed) await rm(rootDir, { recursive: true, force: true })
      }
    }
  })

  const ada = {
    name: 'Ada Lovelace',
    email: 'ada@example.test',
    idpEmail: 'ada.idp@example.test',
    password: 'correct-horse-battery',
  }
  const grace = {
    name: 'Grace Hopper',
    email: 'grace@example.test',
    password: 'staple-mountain-river',
  }
  const charles = {
    name: 'Charles Babbage',
    email: 'charles@example.test',
  }
  const workspaceName = 'General'

  let workspaceId = ''
  let adaUserId = ''
  let adaBuiltInToken = ''
  let graceUserId = ''
  let charlesUserId = ''
  let graceCredentialLink = ''

  // Phase 1: Built-in Sign-in — claim Owner, create Workspace, invite Grace (sets password) & Charles (never opens link).
  const builtInStack = await startStack({
    ...bootstrap,
    postgresURL: isolatedDb.postgresURL,
    rootDir,
    runDir: builtInRunDir,
    authenticated: true,
    builtIn: true,
  })
  activeStack = builtInStack
  const builtInTarget: AuthenticatedTarget = {
    ...builtInStack.target,
    authentication: builtInStack.target.authentication!,
  }
  const builtInIssuerURL = builtInTarget.authentication.issuerURL
  expect(builtInStack.claimURL, 'Unclaimed Built-in Sign-in must print a claim link').toBeTruthy()
  const claimURL = builtInStack.claimURL!

  await withBrowserSession(
    context,
    async ({ page: adaPage, step }) => {
      await step('Claim the deployment as Owner and create a workspace', async () => {
        await gotoAndAssertOk(adaPage, claimURL)
        await adaPage
          .getByRole('heading', { name: 'Set up your Coral organization', exact: true })
          .waitFor()
        await adaPage.getByLabel('Email', { exact: true }).fill(ada.email)
        await adaPage.getByLabel('Name', { exact: true }).fill(ada.name)
        await adaPage.getByLabel('Password', { exact: true }).fill(ada.password)
        await adaPage.getByRole('button', { name: 'Create owner account', exact: true }).click()

        await adaPage
          .getByRole('heading', { name: 'Your owner account is ready', exact: true })
          .waitFor(SIGN_IN_REDIRECT)
        await adaPage.getByRole('link', { name: 'Sign in', exact: true }).click(SIGN_IN_REDIRECT)
        await submitBuiltInSignIn(adaPage, builtInIssuerURL, ada.email, ada.password)
        await waitForReefLanding(adaPage, builtInTarget.baseURL, ada.name)

        const main = adaPage.getByRole('main')
        await main.getByText('No workspaces yet', { exact: true }).waitFor()
        await main.getByRole('button', { name: 'Create workspace', exact: true }).click()
        const dialog = adaPage.getByRole('dialog')
        await dialog.getByLabel('Workspace name', { exact: true }).fill(workspaceName)
        await dialog.getByRole('button', { name: 'Create workspace', exact: true }).click()
        await breadcrumb(adaPage, workspaceName).waitFor()
        await adaPage.waitForURL((url) => /^\/workspaces\/[0-9a-f-]{36}$/.test(url.pathname))
        workspaceId = new URL(adaPage.url()).pathname.split('/')[2]

        const minted = await builtInReefIdentity(adaPage, builtInTarget, ada.email, ada.password)
        adaUserId = minted.userId
        adaBuiltInToken = minted.accessToken
        const current = await managementClients(
          adaBuiltInToken,
          builtInTarget,
        ).organizationMemberships.getCurrentOrganizationMembership({})
        expect(current.profile?.user).toBe(`users/${adaUserId}`)
        expect(current.role).toBe(OrganizationRole.OWNER)
      })

      await step(
        'Invite Grace and Charles on Settings -> Members and add both to the workspace',
        async () => {
          await openSettings(adaPage, 'Members')
          graceCredentialLink = await inviteMember(adaPage, builtInIssuerURL, grace.email)
          // Invite Charles and discard his Credential Link without opening it.
          await inviteMember(adaPage, builtInIssuerURL, charles.email)

          await backToWorkspace(adaPage)
          await breadcrumb(adaPage, workspaceName).waitFor()
          await sidebarNav(adaPage).getByRole('link', { name: 'Members', exact: true }).click()
          await adaPage.getByRole('button', { name: 'Add members', exact: true }).click()
          await pickPerson(adaPage, grace.email)
          await pickPerson(adaPage, charles.email)
          await adaPage
            .getByRole('dialog')
            .getByRole('button', { name: 'Add 2 members', exact: true })
            .click()
          await adaPage.getByRole('dialog').waitFor({ state: 'detached' })
          await adaPage
            .getByRole('row')
            .filter({ has: adaPage.getByTitle(grace.email) })
            .waitFor()
          await adaPage
            .getByRole('row')
            .filter({ has: adaPage.getByTitle(charles.email) })
            .waitFor()
        },
      )
    },
    { target: builtInTarget, actor: ada.name, label: 'Built-in claim, workspace, and invites' },
  )

  await withBrowserSession(
    context,
    async ({ page: gracePage, step }) => {
      await step('Set Grace’s password via her Credential Link and sign in to Reef', async () => {
        await gotoAndAssertOk(gracePage, graceCredentialLink)
        await gracePage.getByRole('heading', { name: 'Set your password', exact: true }).waitFor()
        await gracePage.getByLabel('Name', { exact: true }).fill(grace.name)
        await gracePage.getByLabel('Password', { exact: true }).fill(grace.password)
        await gracePage.getByRole('button', { name: 'Set password', exact: true }).click()
        await gracePage
          .getByRole('heading', { name: 'Your password is set', exact: true })
          .waitFor(SIGN_IN_REDIRECT)

        await gotoAndAssertOk(gracePage, builtInTarget.baseURL)
        await submitBuiltInSignIn(gracePage, builtInIssuerURL, grace.email, grace.password)
        await waitForReefLanding(gracePage, builtInTarget.baseURL, grace.name)
        await breadcrumb(gracePage, workspaceName).waitFor()
        expect(new URL(gracePage.url()).pathname).toBe(`/workspaces/${workspaceId}`)

        const minted = await builtInReefIdentity(
          gracePage,
          builtInTarget,
          grace.email,
          grace.password,
        )
        graceUserId = minted.userId
        expect(graceUserId).not.toBe(adaUserId)
        const current = await managementClients(
          minted.accessToken,
          builtInTarget,
        ).organizationMemberships.getCurrentOrganizationMembership({})
        expect(current.profile?.user).toBe(`users/${graceUserId}`)
        expect(current.role).toBe(OrganizationRole.MEMBER)
      })
    },
    { target: builtInTarget, actor: grace.name, label: 'Built-in link acceptance and sign-in' },
  )

  const preMoveApi = managementClients(adaBuiltInToken, builtInTarget)
  const preMoveOrg = await preMoveApi.organizationMemberships.listOrganizationMemberships({})
  expect(preMoveOrg.memberships).toHaveLength(3)
  const charlesPreMove = preMoveOrg.memberships.find((m) => m.profile?.email === charles.email)
  expect(charlesPreMove?.profile?.user).toMatch(/^users\/.+/)
  charlesUserId = charlesPreMove!.profile!.user.slice('users/'.length)
  expect(charlesUserId).not.toBe(adaUserId)
  expect(charlesUserId).not.toBe(graceUserId)
  expect(summarizeOrgMemberships(preMoveOrg.memberships)).toEqual(
    [
      {
        user: `users/${adaUserId}`,
        role: OrganizationRole.OWNER,
        hasSignInCredential: true,
        hasUserIdentifier: false,
      },
      {
        user: `users/${graceUserId}`,
        role: OrganizationRole.MEMBER,
        hasSignInCredential: true,
        hasUserIdentifier: false,
      },
      {
        user: `users/${charlesUserId}`,
        role: OrganizationRole.MEMBER,
        hasSignInCredential: false,
        hasUserIdentifier: false,
      },
    ].toSorted((a, b) => a.user.localeCompare(b.user)),
  )

  const preMoveWs = await preMoveApi.memberships.listWorkspaceMemberships({
    parent: `workspaces/${workspaceId}`,
  })
  const expectedWorkspaceMemberships = [
    { user: `users/${adaUserId}`, role: WorkspaceRole.OWNER },
    { user: `users/${graceUserId}`, role: WorkspaceRole.MEMBER },
    { user: `users/${charlesUserId}`, role: WorkspaceRole.MEMBER },
  ].toSorted((a, b) => a.user.localeCompare(b.user))
  expect(summarizeWorkspaceMemberships(preMoveWs.memberships)).toEqual(expectedWorkspaceMemberships)

  await builtInStack.stop()
  activeStack = undefined

  // Phase 2: Restart on the same state/database with the stub OIDC identity provider.
  const oidcStack = await startStack({
    ...bootstrap,
    postgresURL: isolatedDb.postgresURL,
    rootDir,
    runDir: oidcRunDir,
    authenticated: true,
  })
  activeStack = oidcStack
  const oidcTarget: AuthenticatedTarget = {
    ...oidcStack.target,
    authentication: oidcStack.target.authentication!,
  }
  const oidcIssuerURL = oidcTarget.authentication.issuerURL
  const oidcURL = oidcTarget.authentication.oidcURL

  // Ada's IdP address differs from her Built-in claim email (ADR 0045); Grace's
  // verified IdP email matches her Built-in email yet still requires password proof.
  const [adaIdp, graceIdp, charlesIdp] = await Promise.all([
    registerOidcAccount(
      oidcURL,
      { label: ada.name, email: ada.idpEmail, emailVerified: true },
      context.signal,
    ),
    registerOidcAccount(
      oidcURL,
      { label: grace.name, email: grace.email, emailVerified: true },
      context.signal,
    ),
    registerOidcAccount(
      oidcURL,
      { label: charles.name, email: charles.email, emailVerified: true },
      context.signal,
    ),
  ])

  let adaOidcToken = ''

  await withBrowserSession(
    context,
    async ({ page: adaPage, step }) => {
      await step(
        'Sign Owner in through OIDC, type Built-in email and password once, and keep Owner role and Workspace Membership',
        async () => {
          await startOidcSignIn(adaPage, oidcTarget, adaIdp)
          await completePasswordJoin(adaPage, oidcIssuerURL, ada.idpEmail, ada.email, ada.password)
          await waitForReefLanding(adaPage, oidcTarget.baseURL, ada.name)

          await breadcrumb(adaPage, workspaceName).waitFor()
          expect(new URL(adaPage.url()).pathname).toBe(`/workspaces/${workspaceId}`)
          expect(await showsOwnerPages(adaPage)).toBe(true)

          // A follow-up OAuth authorization completes via OIDC with no second password prompt.
          const minted = await browserOAuthIdentity(adaPage, oidcTarget)
          expect(minted.userId).toBe(adaUserId)
          adaOidcToken = minted.accessToken

          const current = await managementClients(
            adaOidcToken,
            oidcTarget,
          ).organizationMemberships.getCurrentOrganizationMembership({})
          expect(current.profile?.user).toBe(`users/${adaUserId}`)
          expect(current.profile?.email).toBe(ada.idpEmail)
          expect(current.role).toBe(OrganizationRole.OWNER)

          await openSettings(adaPage, 'Members')
          const adaRow = adaPage.getByRole('row').filter({ has: adaPage.getByTitle(ada.idpEmail) })
          await adaRow.waitFor()
          await adaRow.getByText('Owner', { exact: true }).waitFor()
          await adaRow.getByText('Enabled', { exact: true }).waitFor()
        },
      )
    },
    { target: oidcTarget, actor: ada.name, label: 'OIDC join as Owner with password' },
  )

  // Charles signs in while Grace still holds an unjoined Sign-in Credential, proving
  // an invited person without a password joins directly by verified email even while
  // the password-join page remains active for other Users.
  await withBrowserSession(
    context,
    async ({ page: charlesPage, step }) => {
      await step(
        'Sign invited no-password person in through OIDC without a password prompt and keep their User ID and Workspace Membership',
        async () => {
          const joinPosts: string[] = []
          let callbackStatus: number | undefined
          const onResponse = (response: { url(): string; status(): number }) => {
            const url = new URL(response.url())
            if (url.origin !== oidcIssuerURL) return
            if (url.pathname === '/auth/oidc/callback') callbackStatus = response.status()
            if (url.pathname === '/oauth/join') joinPosts.push(url.pathname)
          }
          charlesPage.on('response', onResponse)
          try {
            await startOidcSignIn(charlesPage, oidcTarget, charlesIdp)
            await waitForReefLanding(charlesPage, oidcTarget.baseURL, charles.name)
          } finally {
            charlesPage.off('response', onResponse)
          }
          expect(
            callbackStatus,
            'Invited person without a password must redirect straight past /auth/oidc/callback',
          ).toBe(302)
          expect(joinPosts).toEqual([])

          await verifyJoinedMemberAccess(
            charlesPage,
            oidcTarget,
            workspaceName,
            workspaceId,
            charlesUserId,
          )
        },
      )
    },
    { target: oidcTarget, actor: charles.name, label: 'OIDC join invited user without password' },
  )

  await withBrowserSession(
    context,
    async ({ page: gracePage, step }) => {
      await step(
        'Sign second password-holding person in through OIDC, type password once, and keep User ID and Workspace Membership',
        async () => {
          await startOidcSignIn(gracePage, oidcTarget, graceIdp)
          await completePasswordJoin(
            gracePage,
            oidcIssuerURL,
            grace.email,
            grace.email,
            grace.password,
          )
          await waitForReefLanding(gracePage, oidcTarget.baseURL, grace.name)

          await verifyJoinedMemberAccess(
            gracePage,
            oidcTarget,
            workspaceName,
            workspaceId,
            graceUserId,
          )
        },
      )
    },
    { target: oidcTarget, actor: grace.name, label: 'OIDC join as Member with password' },
  )

  // Confirm no duplicate Users were created and every Organization & Workspace Membership stayed intact.
  const postMoveApi = managementClients(adaOidcToken, oidcTarget)
  const postMoveOrg = await postMoveApi.organizationMemberships.listOrganizationMemberships({})
  expect(postMoveOrg.memberships).toHaveLength(3)
  expect(summarizeOrgMemberships(postMoveOrg.memberships)).toEqual(
    [
      {
        user: `users/${adaUserId}`,
        role: OrganizationRole.OWNER,
        hasSignInCredential: false,
        hasUserIdentifier: true,
      },
      {
        user: `users/${graceUserId}`,
        role: OrganizationRole.MEMBER,
        hasSignInCredential: false,
        hasUserIdentifier: true,
      },
      {
        user: `users/${charlesUserId}`,
        role: OrganizationRole.MEMBER,
        hasSignInCredential: false,
        hasUserIdentifier: true,
      },
    ].toSorted((a, b) => a.user.localeCompare(b.user)),
  )

  const postMoveWs = await postMoveApi.memberships.listWorkspaceMemberships({
    parent: `workspaces/${workspaceId}`,
  })
  expect(summarizeWorkspaceMemberships(postMoveWs.memberships)).toEqual(
    expectedWorkspaceMemberships,
  )

  await oidcStack.stop()
  activeStack = undefined

  // Phase 3: Returning to Built-in Sign-in is refused once any User holds an Identity Provider identifier.
  let refused: Error | undefined
  try {
    const unexpected = await startStack({
      ...bootstrap,
      postgresURL: isolatedDb.postgresURL,
      rootDir,
      runDir: refusedRunDir,
      authenticated: true,
      builtIn: true,
    })
    activeStack = unexpected
  } catch (error) {
    refused = error as Error
  }
  expect(
    refused,
    'Coral must refuse to start with Built-in Sign-in once a User holds an Identity Provider identifier',
  ).toBeInstanceOf(Error)
  expect(refused!.message).toMatch(/exited \(1\) during startup/)
  expect(refused!.message).toContain('Identity Provider')
  expect(refused!.message).toContain('Built-in Sign-in')
  expect(refused!.message).toContain('[auth.provider]')
})

import { mkdir } from 'node:fs/promises'
import { join } from 'node:path'

import type { BrowserContextOptions, Page } from 'playwright'
import { expect, inject, test } from 'vitest'

import { provisionSiblingDatabase } from '../../../../../../scripts/postgres.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { copiedBy } from '../../../support/clipboard.ts'
import { pickPerson } from '../../../support/members.ts'
import { breadcrumb } from '../../../support/providers.ts'
import { backToWorkspace, openSettings, sidebarNav } from '../../../support/settings.ts'
import { startStack } from '../../../support/stack.ts'

const SIGN_IN_REDIRECT = { timeout: 30_000 }
const SCIM_CONTENT_TYPE = /^application\/scim\+json\b/i
const SCIM_USER_SCHEMA = 'urn:ietf:params:scim:schemas:core:2.0:User'
const SCIM_PATCH_OP_SCHEMA = 'urn:ietf:params:scim:api:messages:2.0:PatchOp'
const SCIM_ERROR_SCHEMA = 'urn:ietf:params:scim:api:messages:2.0:Error'
const DIRECTORY_PROFILE_BANNER = "Your organization's directory manages your name and email."
const DIRECTORY_REMOVE_REASON = 'To remove this member, suspend them in your directory first.'
const DIRECTORY_DISABLED_TITLE = 'Disabled by your directory'

interface ScimEndpoint {
  url: string
  token: string
}

interface ScimUserResponse {
  schemas?: string[]
  id?: string
  externalId?: string
  userName?: string
  displayName?: string
  name?: {
    formatted?: string
    givenName?: string
    familyName?: string
  }
  emails?: { value?: string; type?: string; primary?: boolean }[]
  active?: boolean
  meta?: {
    resourceType?: string
    location?: string
  }
}

interface ScimErrorResponse {
  schemas?: string[]
  status?: string
  detail?: string
}

async function scimRequest<T>(
  scim: ScimEndpoint,
  method: 'GET' | 'POST' | 'PATCH',
  path: string,
  body?: unknown,
): Promise<{ status: number; headers: Headers; body: T }> {
  const headers: Record<string, string> = {
    Authorization: `Bearer ${scim.token}`,
    Accept: 'application/scim+json',
  }
  if (body !== undefined) {
    headers['Content-Type'] = 'application/scim+json'
  }
  const response = await fetch(`${scim.url}${path}`, {
    method,
    headers,
    ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
  })
  return {
    status: response.status,
    headers: response.headers,
    body: (await response.json()) as T,
  }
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

async function openMemberRow(page: Page, email: string) {
  await gotoAndAssertOk(page, '/organization/members')
  await page.getByRole('heading', { name: 'Members', level: 1, exact: true }).waitFor()
  const row = page.getByRole('row').filter({ has: page.getByTitle(email) })
  await row.waitFor()
  return row
}

async function assertRemoveBlockedByDirectory(page: Page) {
  const removeItem = page.getByRole('menuitem', {
    name: 'Remove from organization',
    exact: true,
  })
  await removeItem.waitFor()
  expect(await removeItem.getAttribute('aria-disabled')).toBe('true')
  const description = removeItem.getByText(DIRECTORY_REMOVE_REASON, { exact: true })
  await description.waitFor()
  const describedBy = await removeItem.getAttribute('aria-describedby')
  expect(describedBy).toBeTruthy()
  expect(describedBy).toBe(await description.getAttribute('id'))
}

test('SCIM provisioning creates a Directory-managed Member, enforces Profile and Members locks, suspends sessions, removes cleanly, and restores the stable User ID on re-push', async (context) => {
  const config = inject('reel')
  const bootstrap = inject('reelBootstrap')
  const runDir = join(config.runDir, config.target.name, 'scim-provisioning')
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
    scim: { allowOwnerInvitations: false },
  })

  const target = { ...stack.target, authentication: stack.target.authentication! }
  const issuerURL = target.authentication.issuerURL
  expect(stack.claimURL, 'Unclaimed Built-in Sign-in must print a claim link').toBeTruthy()
  expect(stack.scim, 'SCIM stack must return endpoint URL and bearer token').toBeTruthy()
  const claimURL = stack.claimURL!
  const scim = stack.scim!
  expect(scim.url).toBe(`${issuerURL}/scim/v2`)

  const owner = {
    name: 'Ada Lovelace',
    email: 'ada@example.test',
    password: 'correct-horse-battery',
  }
  const member = {
    givenName: 'Grace',
    familyName: 'Hopper',
    name: 'Grace Hopper',
    userName: 'grace@example.test',
    externalId: 'dir-ext-grace-1',
    email: 'grace@example.test',
    initialPassword: 'staple-mountain-river',
    changedPassword: 'lantern-harbor-meadow',
  }
  const scimUserPayload = {
    schemas: [SCIM_USER_SCHEMA],
    userName: member.userName,
    externalId: member.externalId,
    name: {
      givenName: member.givenName,
      familyName: member.familyName,
    },
    emails: [
      {
        value: member.email,
        type: 'work',
        primary: true,
      },
    ],
    active: true,
  }
  const workspaceName = 'General'

  let workspaceId = ''
  let scimUserId = ''
  let credentialLink = ''
  let adaStorageState: BrowserContextOptions['storageState']
  let graceStorageState: BrowserContextOptions['storageState']

  await withBrowserSession(
    context,
    async ({ page: adaPage, step }) => {
      await step(
        'Claim the deployment, create a workspace, and verify Invite is hidden while allow_owner_invitations is false',
        async () => {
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

          await adaPage.getByRole('link', { name: 'Sign in', exact: true }).click(SIGN_IN_REDIRECT)
          await submitBuiltInSignIn(adaPage, issuerURL, owner.email, owner.password)
          await waitForReefLanding(adaPage, target.baseURL, owner.name)

          const main = adaPage.getByRole('main')
          await main.getByRole('button', { name: 'Create workspace', exact: true }).click()
          const dialog = adaPage.getByRole('dialog')
          await dialog.getByLabel('Workspace name', { exact: true }).fill(workspaceName)
          await dialog.getByRole('button', { name: 'Create workspace', exact: true }).click()
          await breadcrumb(adaPage, workspaceName).waitFor()
          await adaPage.waitForURL((url) => /^\/workspaces\/[0-9a-f-]{36}$/.test(url.pathname))
          workspaceId = new URL(adaPage.url()).pathname.split('/')[2]

          await openSettings(adaPage, 'Members')
          await adaPage.getByRole('heading', { name: 'Members', level: 1, exact: true }).waitFor()
          const adaRow = adaPage.getByRole('row').filter({ has: adaPage.getByTitle(owner.email) })
          await adaRow.waitFor()
          await adaRow.getByText('Owner', { exact: true }).waitFor()
          await adaRow.getByText('Enabled', { exact: true }).waitFor()

          // Non-directory Built-in members still keep Change email; Directory-managed members do not.
          await adaRow
            .getByRole('button', { name: `Actions for ${owner.name}`, exact: true })
            .click()
          const adaChangeEmail = adaPage.getByRole('menuitem', {
            name: 'Change email',
            exact: true,
          })
          await adaChangeEmail.waitFor()
          await adaPage.keyboard.press('Escape')
          await adaChangeEmail.waitFor({ state: 'hidden' })

          expect(await adaPage.getByRole('button', { name: 'Invite', exact: true }).count()).toBe(0)
          expect(
            await adaPage.getByRole('button', { name: 'Add member', exact: true }).count(),
          ).toBe(0)
        },
      )

      await step(
        'Provision Grace via SCIM, inspect Directory locks in Members, issue a Credential Link, and add her to the workspace',
        async () => {
          const created = await scimRequest<ScimUserResponse>(
            scim,
            'POST',
            '/Users',
            scimUserPayload,
          )
          expect(created.status).toBe(201)
          expect(created.headers.get('content-type')).toMatch(SCIM_CONTENT_TYPE)
          expect(created.body.id).toBeTruthy()
          scimUserId = created.body.id!
          const expectedLocation = `${scim.url}/Users/${scimUserId}`
          expect(created.headers.get('location')).toBe(expectedLocation)
          expect(created.body).toMatchObject({
            schemas: [SCIM_USER_SCHEMA],
            id: scimUserId,
            externalId: member.externalId,
            userName: member.userName,
            displayName: member.name,
            name: {
              formatted: member.name,
              givenName: member.givenName,
              familyName: member.familyName,
            },
            emails: [{ value: member.email, type: 'work', primary: true }],
            active: true,
            meta: {
              resourceType: 'User',
              location: expectedLocation,
            },
          })

          const graceRow = await openMemberRow(adaPage, member.email)
          await graceRow.getByText(member.name, { exact: true }).waitFor()
          await graceRow.getByText('Member', { exact: true }).waitFor()
          await graceRow.getByText('Not joined', { exact: true }).waitFor()

          await graceRow
            .getByRole('button', { name: `Actions for ${member.name}`, exact: true })
            .click()
          const setPasswordItem = adaPage.getByRole('menuitem', {
            name: 'Set up password',
            exact: true,
          })
          await setPasswordItem.waitFor()
          expect(
            await adaPage.getByRole('menuitem', { name: 'Change email', exact: true }).count(),
          ).toBe(0)
          await assertRemoveBlockedByDirectory(adaPage)

          await setPasswordItem.click()
          const dialog = adaPage.getByRole('dialog')
          await dialog.getByRole('heading', { name: 'Set up password', exact: true }).waitFor()
          await dialog.getByRole('button', { name: 'Create one-time link', exact: true }).click()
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
          expect(parsedLink.searchParams.get('value')).toMatch(/^coral_cl_/)

          await dialog.getByRole('button', { name: 'Close', exact: true }).click()
          await dialog.waitFor({ state: 'detached' })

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

          adaStorageState = await adaPage.context().storageState()
        },
      )
    },
    { target, actor: owner.name, label: 'Claim, SCIM provision, and Credential Link' },
  )

  await withBrowserSession(
    context,
    async ({ page: gracePage, step }) => {
      await step(
        'Accept the Credential Link, set Grace’s password, and sign in to Reef',
        async () => {
          await gotoAndAssertOk(gracePage, credentialLink)
          await gracePage.getByRole('heading', { name: 'Set your password', exact: true }).waitFor()
          await gracePage.getByText(`Use ${member.email} to sign in.`, { exact: true }).waitFor()
          expect(await gracePage.getByLabel('Name', { exact: true }).inputValue()).toBe(member.name)
          await gracePage.getByLabel('Password', { exact: true }).fill(member.initialPassword)
          await gracePage.getByRole('button', { name: 'Set password', exact: true }).click()
          await gracePage
            .getByRole('heading', { name: 'Your password is set', exact: true })
            .waitFor(SIGN_IN_REDIRECT)

          await gracePage
            .getByRole('link', { name: 'Sign in', exact: true })
            .click(SIGN_IN_REDIRECT)
          await submitBuiltInSignIn(gracePage, issuerURL, member.email, member.initialPassword)
          await waitForReefLanding(gracePage, target.baseURL, member.name)
          await breadcrumb(gracePage, workspaceName).waitFor()
          expect(new URL(gracePage.url()).pathname).toBe(`/workspaces/${workspaceId}`)
        },
      )

      await step(
        'Open /profile, verify Name and Email are read-only under Directory control, and change password',
        async () => {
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

          const main = gracePage.getByRole('main')
          await main.getByText(DIRECTORY_PROFILE_BANNER, { exact: true }).waitFor()
          await main.getByText(member.name, { exact: true }).waitFor()
          await main.getByText(member.email, { exact: true }).waitFor()
          await main.getByText('You use this email to sign in.', { exact: true }).waitFor()
          expect(await main.getByRole('textbox', { name: 'Name', exact: true }).count()).toBe(0)
          expect(await main.getByRole('button', { name: 'Save', exact: true }).count()).toBe(0)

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
            .getByLabel('Current password', { exact: true })
            .fill(member.initialPassword)
          await gracePage.getByLabel('New password', { exact: true }).fill(member.changedPassword)
          await gracePage
            .getByRole('button', { name: 'Change password', exact: true })
            .click(SIGN_IN_REDIRECT)

          await gracePage
            .getByRole('heading', { name: 'Your password has been updated', exact: true })
            .waitFor(SIGN_IN_REDIRECT)
          await gracePage
            .getByRole('link', { name: 'Back to Coral', exact: true })
            .click(SIGN_IN_REDIRECT)

          await waitForReefLanding(gracePage, target.baseURL, member.name)
          await breadcrumb(gracePage, workspaceName).waitFor()
          expect(
            (
              await gracePage.request.get(`/workspaces/${workspaceId}`, { maxRedirects: 0 })
            ).status(),
          ).toBe(200)
          expect((await gracePage.request.get('/profile', { maxRedirects: 0 })).status()).toBe(200)
          graceStorageState = await gracePage.context().storageState()
        },
      )
    },
    { target, actor: member.name, label: 'Credential Link, Profile lock, and password change' },
  )

  await withBrowserSession(
    context,
    async ({ page: adaPage, step }) => {
      await step(
        'Verify Grace is Enabled in Members and Remove from organization remains disabled under Directory control',
        async () => {
          const graceRow = await openMemberRow(adaPage, member.email)
          await graceRow.getByText('Enabled', { exact: true }).waitFor()

          await graceRow
            .getByRole('button', { name: `Actions for ${member.name}`, exact: true })
            .click()
          const resetPasswordItem = adaPage.getByRole('menuitem', {
            name: 'Reset password',
            exact: true,
          })
          await resetPasswordItem.waitFor()
          expect(
            await adaPage.getByRole('menuitem', { name: 'Change email', exact: true }).count(),
          ).toBe(0)
          await assertRemoveBlockedByDirectory(adaPage)
          await adaPage.keyboard.press('Escape')
          await resetPasswordItem.waitFor({ state: 'hidden' })
        },
      )
    },
    {
      target,
      actor: owner.name,
      label: 'Verify Directory lock on Enabled Member',
      storageState: adaStorageState,
    },
  )

  await withBrowserSession(
    context,
    async ({ page: gracePage, step }) => {
      await step(
        'Suspend Grace via SCIM PATCH and verify her active Reef session is revoked and sign-in is refused',
        async () => {
          const suspended = await scimRequest<ScimUserResponse>(
            scim,
            'PATCH',
            `/Users/${scimUserId}`,
            {
              schemas: [SCIM_PATCH_OP_SCHEMA],
              Operations: [{ op: 'replace', value: { active: false } }],
            },
          )
          expect(suspended.status).toBe(200)
          expect(suspended.headers.get('content-type')).toMatch(SCIM_CONTENT_TYPE)
          expect(suspended.body.id).toBe(scimUserId)
          expect(suspended.body.active).toBe(false)

          for (const protectedPath of [`/workspaces/${workspaceId}`, '/profile']) {
            const probe = await gracePage.request.get(protectedPath, { maxRedirects: 0 })
            expect(probe.status()).toBe(302)
            expect(probe.headers().location).toMatch(/^\/login\?.*sessionExpired=1/)
          }

          await gotoAndAssertOk(gracePage, `/workspaces/${workspaceId}`)
          await gracePage
            .getByRole('heading', { name: 'Your session expired', exact: true })
            .waitFor(SIGN_IN_REDIRECT)

          await gracePage
            .getByRole('button', { name: 'Sign in', exact: true })
            .click(SIGN_IN_REDIRECT)
          await submitBuiltInSignIn(gracePage, issuerURL, member.email, member.changedPassword)
          await gracePage.waitForURL(
            (url) =>
              url.origin === target.baseURL &&
              url.pathname === '/auth/callback' &&
              url.searchParams.get('error') === 'access_denied',
            SIGN_IN_REDIRECT,
          )
          expect(new URL(gracePage.url()).searchParams.get('error_description')).toBe(
            'access is disabled',
          )
          await gracePage
            .getByRole('heading', { name: "Couldn't sign you in", exact: true })
            .waitFor(SIGN_IN_REDIRECT)
        },
      )
    },
    {
      target,
      actor: member.name,
      label: 'Suspension revokes session and blocks sign-in',
      storageState: graceStorageState,
    },
  )

  await withBrowserSession(
    context,
    async ({ page: adaPage, step }) => {
      await step(
        'Verify Grace is Disabled by your directory, remove her from Members, confirm SCIM 404, and re-push preserving her User ID',
        async () => {
          const graceRow = await openMemberRow(adaPage, member.email)
          const disabledBadge = graceRow.getByTitle(DIRECTORY_DISABLED_TITLE, { exact: true })
          await disabledBadge.waitFor()
          expect(await disabledBadge.textContent()).toContain('Disabled')

          await graceRow
            .getByRole('button', { name: `Actions for ${member.name}`, exact: true })
            .click()
          const removeItem = adaPage.getByRole('menuitem', {
            name: 'Remove from organization',
            exact: true,
          })
          await removeItem.waitFor()
          expect(await removeItem.getAttribute('aria-disabled')).not.toBe('true')
          expect(await removeItem.getByText(DIRECTORY_REMOVE_REASON, { exact: true }).count()).toBe(
            0,
          )

          await removeItem.click()
          const dialog = adaPage.getByRole('dialog', {
            name: 'Remove from organization',
            exact: true,
          })
          await dialog.waitFor()
          await dialog
            .getByRole('button', { name: 'Remove from organization', exact: true })
            .click()
          await dialog.waitFor({ state: 'detached' })
          await expect.poll(() => graceRow.count()).toBe(0)

          const afterRemoval = await scimRequest<ScimErrorResponse>(
            scim,
            'GET',
            `/Users/${scimUserId}`,
          )
          expect(afterRemoval.status).toBe(404)
          expect(afterRemoval.headers.get('content-type')).toMatch(SCIM_CONTENT_TYPE)
          expect(afterRemoval.body.schemas).toContain(SCIM_ERROR_SCHEMA)
          expect(afterRemoval.body.status).toBe('404')

          const recreated = await scimRequest<ScimUserResponse>(
            scim,
            'POST',
            '/Users',
            scimUserPayload,
          )
          expect(recreated.status).toBe(201)
          expect(recreated.headers.get('content-type')).toMatch(SCIM_CONTENT_TYPE)
          expect(recreated.body.id).toBe(scimUserId)
          expect(recreated.headers.get('location')).toBe(`${scim.url}/Users/${scimUserId}`)
          expect(recreated.body.active).toBe(true)
          expect(recreated.body.externalId).toBe(member.externalId)
          expect(recreated.body.userName).toBe(member.userName)

          const restoredRow = await openMemberRow(adaPage, member.email)
          await restoredRow.getByText(member.name, { exact: true }).waitFor()
        },
      )
    },
    {
      target,
      actor: owner.name,
      label: 'Remove suspended Member and SCIM re-push',
      storageState: adaStorageState,
    },
  )
})

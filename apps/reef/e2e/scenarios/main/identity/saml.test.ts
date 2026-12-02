import { mkdir } from 'node:fs/promises'
import { join } from 'node:path'
import { request, type Page } from 'playwright'
import { afterAll, beforeAll, expect, inject, test } from 'vitest'

import { provisionSiblingDatabase } from '../../../../../../scripts/postgres.ts'
import { OrganizationRole } from '../../../generated/coral/management/v1/organization_membership_pb.ts'
import { browserOAuthIdentity } from '../../../support/actors.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { managementClients } from '../../../support/management.ts'
import { openSettings } from '../../../support/settings.ts'
import { startStack } from '../../../support/stack.ts'

const SIGN_IN_REDIRECT = { timeout: 30_000 }

async function gotoAndAssertOk(page: Page, url: string) {
  const response = await page.goto(url, SIGN_IN_REDIRECT)
  expect(response?.status()).toBe(200)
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

let isolatedDb: Awaited<ReturnType<typeof provisionSiblingDatabase>> | undefined
let stack: Awaited<ReturnType<typeof startStack>> | undefined

beforeAll(async () => {
  const config = inject('reel')
  const bootstrap = inject('reelBootstrap')
  const runDir = join(config.runDir, config.target.name, 'saml-sign-in')
  await mkdir(runDir, { recursive: true })
  isolatedDb = await provisionSiblingDatabase(
    bootstrap.database === 'postgres' ? bootstrap.postgresURL : undefined,
    bootstrap.childEnv,
  )
  stack = await startStack({
    ...bootstrap,
    postgresURL: isolatedDb.postgresURL,
    runDir,
    authenticated: true,
    saml: {
      tlsDirectory: config.tlsDirectory,
      ownerNameId: '00u1ada',
    },
  })
}, 120_000)

afterAll(async () => {
  try {
    await stack?.stop()
  } finally {
    await isolatedDb?.close()
  }
}, 120_000)

test('SAML 2.0 sign-in provisions the first Owner and Members, preserves NameID identity, reports refusals, and completes tile replacement', async (context) => {
  const activeStack = stack!
  const idp = activeStack.saml!
  const target = { ...activeStack.target, authentication: activeStack.target.authentication! }
  const spkiPins = idp.spkiPinBase64 ? [idp.spkiPinBase64] : undefined

  await withBrowserSession(
    context,
    async ({ page: adaPage, step: adaStep }) => {
      let adaUserId = ''
      let adaToken = ''
      let graceUserId = ''

      await adaStep(
        'Sign in as bootstrap_owner_name_id by SAML and become Organization Owner',
        async () => {
          idp.stageUser(idp.owner)
          await gotoAndAssertOk(adaPage, target.baseURL)
          await waitForReefLanding(adaPage, target.baseURL, 'Ada Lovelace')

          expect(idp.requests.length).toBe(1)
          expect(idp.requests[0]).toMatchObject({
            acsURL: `${target.authentication.issuerURL}/auth/saml/acs`,
            issuer: `${target.authentication.issuerURL}/auth/saml/metadata`,
          })

          await openSettings(adaPage, 'Members')
          const adaRow = adaPage
            .getByRole('row')
            .filter({ has: adaPage.getByTitle(idp.owner.email) })
          await adaRow.waitFor()
          await adaRow.getByText('Owner', { exact: true }).waitFor()

          const minted = await browserOAuthIdentity(adaPage, target)
          adaUserId = minted.userId
          adaToken = minted.accessToken
          const current = await managementClients(
            adaToken,
            target,
          ).organizationMemberships.getCurrentOrganizationMembership({})
          expect(current.role).toBe(OrganizationRole.OWNER)
          expect(current.profile?.user).toBe(`users/${adaUserId}`)
        },
      )

      await withBrowserSession(
        context,
        async ({ page: gracePage, step: graceStep }) => {
          await graceStep('Sign a second person in by SAML as an Organization Member', async () => {
            idp.stageUser({
              nameId: '00u2grace',
              name: 'Grace Hopper',
              email: 'grace@example.test',
            })
            await gotoAndAssertOk(gracePage, target.baseURL)
            await waitForReefLanding(gracePage, target.baseURL, 'Grace Hopper')

            await gracePage
              .getByRole('button', { name: 'Open account menu for Grace Hopper', exact: true })
              .click()
            expect(
              await gracePage.getByRole('menuitem', { name: 'Settings', exact: true }).count(),
            ).toBe(0)

            const minted = await browserOAuthIdentity(gracePage, target)
            graceUserId = minted.userId
            expect(graceUserId).not.toBe(adaUserId)

            const listed = await managementClients(
              adaToken,
              target,
            ).organizationMemberships.listOrganizationMemberships({})
            expect(listed.memberships).toHaveLength(2)
            const graceMembership = listed.memberships.find(
              (m) => m.profile?.user === `users/${graceUserId}`,
            )
            expect(graceMembership?.role).toBe(OrganizationRole.MEMBER)
          })
        },
        { target, actor: 'Grace Hopper', spkiPins },
      )

      await withBrowserSession(
        context,
        async ({ page: repeatPage, step: repeatStep }) => {
          await repeatStep(
            'Sign in again with the same NameID and resolve to the same Coral User',
            async () => {
              idp.stageUser({
                nameId: '00u2grace',
                name: 'Grace B. Hopper',
                email: 'grace@example.test',
              })
              await gotoAndAssertOk(repeatPage, target.baseURL)
              await waitForReefLanding(repeatPage, target.baseURL, 'Grace B. Hopper')

              const minted = await browserOAuthIdentity(repeatPage, target)
              expect(minted.userId).toBe(graceUserId)

              const listed = await managementClients(
                adaToken,
                target,
              ).organizationMemberships.listOrganizationMemberships({})
              expect(listed.memberships).toHaveLength(2)
              const graceMembership = listed.memberships.find(
                (m) => m.profile?.user === `users/${graceUserId}`,
              )
              expect(graceMembership?.profile?.displayName).toBe('Grace B. Hopper')
            },
          )
        },
        { target, actor: 'Grace B. Hopper', spkiPins },
      )

      await withBrowserSession(
        context,
        async ({ page: refusedPage, step: refusedStep }) => {
          await refusedStep(
            'Show the refusal code and UTC time on Reef when Coral refuses a SAML response',
            async () => {
              idp.stageStatusFailureOnce()
              await gotoAndAssertOk(refusedPage, target.baseURL)
              await refusedPage.waitForURL(
                (url) => url.origin === target.baseURL && url.pathname === '/auth/callback',
                SIGN_IN_REDIRECT,
              )
              await refusedPage
                .getByRole('heading', { name: 'Sign-in failed', exact: true })
                .waitFor()
              await refusedPage
                .getByText('Give this code and time to your administrator.', { exact: true })
                .waitFor()
              await refusedPage.getByText('Code', { exact: true }).waitFor()
              await refusedPage.getByText('saml_status', { exact: true }).waitFor()
              await refusedPage.getByText('Time', { exact: true }).waitFor()
              await refusedPage.getByText(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/).waitFor()
            },
          )
        },
        { target, actor: 'Refused sign-in', spkiPins },
      )

      await adaStep(
        'Replace Ada’s active Reef session from an unsolicited SAML tile POST and end the replaced Web Session',
        async () => {
          await gotoAndAssertOk(adaPage, '/')
          await adaPage
            .getByRole('button', { name: 'Open account menu for Ada Lovelace', exact: true })
            .waitFor()
          const adaProtectedPath = new URL(adaPage.url()).pathname

          const adaStorageBeforeTile = await adaPage.context().storageState()
          const activeCheck = await request.newContext({
            baseURL: target.baseURL,
            storageState: adaStorageBeforeTile,
          })
          try {
            const beforeResponse = await activeCheck.get(adaProtectedPath, { maxRedirects: 0 })
            expect(beforeResponse.status()).toBe(200)
          } finally {
            await activeCheck.dispose()
          }

          idp.stageUser({
            nameId: '00u2grace',
            name: 'Grace B. Hopper',
            email: 'grace@example.test',
          })
          const requestsBeforeTile = idp.requests.length
          await gotoAndAssertOk(adaPage, idp.tileURL)
          await waitForReefLanding(adaPage, target.baseURL, 'Grace B. Hopper')
          expect(
            idp.requests.length,
            'Coral turns the unsolicited tile POST into a fresh AuthnRequest',
          ).toBe(requestsBeforeTile + 1)

          const revokedCheck = await request.newContext({
            baseURL: target.baseURL,
            storageState: adaStorageBeforeTile,
          })
          try {
            const afterResponse = await revokedCheck.get(adaProtectedPath, { maxRedirects: 0 })
            expect(afterResponse.status()).toBe(302)
            expect(afterResponse.headers().location).toMatch(/^\/login\?/)
          } finally {
            await revokedCheck.dispose()
          }
        },
      )
    },
    { target, actor: 'Ada Lovelace', spkiPins },
  )
})

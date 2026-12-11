import { mkdir } from 'node:fs/promises'
import { join } from 'node:path'

import { Code, ConnectError } from '@connectrpc/connect'
import { expect, inject, test } from 'vitest'

import { provisionSiblingDatabase } from '../../../../../../scripts/postgres.ts'
import { loginActor, newUser } from '../../../support/actors.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { managementClients } from '../../../support/management.ts'
import { startPushService } from '../../../support/push-service.ts'
import { supplyPushSubscription } from '../../../support/push-subscription.ts'
import { startStack } from '../../../support/stack.ts'
import { trustedTlsFixtures } from '../../../support/tls-fixture.ts'

test('A User turns notifications on from Settings, sends a test push, and a second User in the same browser profile takes over that subscription', async (context) => {
  const config = inject('reel')
  const bootstrap = inject('reelBootstrap')
  const runDir = join(config.runDir, config.target.name, 'notifications-opt-in-and-test')
  await mkdir(runDir, { recursive: true })

  const isolatedDb = await provisionSiblingDatabase(
    bootstrap.database === 'postgres' ? bootstrap.postgresURL : undefined,
    bootstrap.childEnv,
  )
  const pushService = await startPushService({
    tlsFixtures: trustedTlsFixtures(bootstrap.tlsDirectory, bootstrap.fixtures),
  })
  let stack: Awaited<ReturnType<typeof startStack>> | undefined
  context.onTestFinished(async () => {
    try {
      await stack?.stop()
    } finally {
      await pushService.close()
      await isolatedDb.close()
    }
  })

  const pushHost = new URL(pushService.origin).hostname
  stack = await startStack({
    ...bootstrap,
    postgresURL: isolatedDb.postgresURL,
    runDir,
    authenticated: true,
    httpsWeb: true,
    loopbackAccess: 'https',
    privateNetworkAccess: 'https',
    notifications: { pushHosts: [pushHost] },
    extraCaPems: [pushService.caPem],
  })

  const target = { ...stack.target, authentication: stack.target.authentication! }
  const owner = await loginActor(context, target.authentication.owner, target)
  const secondIdentity = await newUser(context, 'Second Member', true, undefined, target)
  const secondUser = await loginActor(context, secondIdentity, target)

  // One browser profile's push subscription, shared when the second User turns
  // notifications on in the same browser profile.
  const supplied = pushService.createSubscription()

  await withBrowserSession(
    context,
    async ({ page, step }) => {
      await supplyPushSubscription(page.context(), supplied, {
        permission: 'default',
        requestPermissionResult: 'granted',
      })

      await step('Open Settings from the account menu and land on Notifications', async () => {
        const response = await page.goto('/')
        expect(response?.status()).toBe(200)
        await page
          .getByRole('button', { name: `Open account menu for ${owner.label}`, exact: true })
          .click()
        await page.getByRole('menuitem', { name: 'Settings', exact: true }).click()
        await page.waitForURL((url) => url.pathname === '/settings/notifications')
        await page.getByRole('heading', { name: 'Notifications', exact: true }).waitFor()
      })

      await step('Turn notifications on and send a test notification', async () => {
        const toggle = page.getByRole('switch', {
          name: 'Notifications in this browser',
          exact: true,
        })
        const sendTest = page.getByRole('button', { name: 'Send a test', exact: true })
        await expect.poll(() => toggle.getAttribute('aria-checked')).toBe('false')
        expect(await sendTest.isDisabled()).toBe(true)

        await toggle.click()
        await expect.poll(() => toggle.getAttribute('aria-checked')).toBe('true')
        await expect.poll(() => sendTest.isDisabled()).toBe(false)

        await sendTest.click()
        await page.getByText('Test notification sent.', { exact: true }).waitFor()
      })

      await step(
        'Verify the fake push service decrypted one Declarative Web Push test',
        async () => {
          const pushes = pushService.pushes()
          expect(pushes).toHaveLength(1)
          const [received] = pushes
          expect(received.decryptionError).toBeUndefined()
          expect(received.status).toBe(201)
          expect(received.urgency).toBe('high')
          expect(received.contentEncoding).toBe('aes128gcm')
          expect(received.authorization).toMatch(/^vapid t=.+, k=.+$/)
          const payload = JSON.parse(received.text) as {
            web_push: number
            notification: { title: string; body: string; navigate: string; tag: string }
          }
          expect(payload.web_push).toBe(8030)
          expect(payload.notification.title).toBe('Test notification')
          expect(payload.notification.navigate).toBe('/settings/notifications')
        },
      )
    },
    { target, actor: owner.label, storageState: owner.storageState },
  )

  await withBrowserSession(
    context,
    async ({ page, step }) => {
      await supplyPushSubscription(page.context(), supplied, { permission: 'granted' })

      await step(
        'A second User opens Settings from the account menu and turns notifications on in the same browser profile',
        async () => {
          const response = await page.goto('/')
          expect(response?.status()).toBe(200)
          await page
            .getByRole('button', { name: `Open account menu for ${secondUser.label}`, exact: true })
            .click()
          await page.getByRole('menuitem', { name: 'Settings', exact: true }).click()
          await page.waitForURL((url) => url.pathname === '/settings/notifications')
          await page.getByRole('heading', { name: 'Notifications', exact: true }).waitFor()

          const toggle = page.getByRole('switch', {
            name: 'Notifications in this browser',
            exact: true,
          })
          const sendTest = page.getByRole('button', { name: 'Send a test', exact: true })
          await toggle.click()
          await expect.poll(() => toggle.getAttribute('aria-checked')).toBe('true')
          await expect.poll(() => sendTest.isDisabled()).toBe(false)

          await sendTest.click()
          await page.getByText('Test notification sent.', { exact: true }).waitFor()
          expect(pushService.pushes()).toHaveLength(2)
        },
      )
    },
    { target, actor: secondUser.label, storageState: secondUser.storageState },
  )

  // The first User no longer owns the shared browser subscription, so sending a
  // test to them is refused and nothing arrives at the fake push service.
  const firstUserApi = managementClients(owner.accessToken, target)
  const refusal = await firstUserApi.notifications
    .sendTestWebPushNotification({ endpoint: supplied.endpoint })
    .then(
      () => null,
      (error: unknown) => error,
    )
  expect(refusal).toBeInstanceOf(ConnectError)
  expect((refusal as ConnectError).code).toBe(Code.NotFound)
  expect(pushService.pushes()).toHaveLength(2)
})

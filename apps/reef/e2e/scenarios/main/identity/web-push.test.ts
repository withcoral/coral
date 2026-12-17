import type { Page } from 'playwright'
import { expect, test } from 'vitest'
import { loginActor, newUser, signIn } from '../../../support/actors.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { managementClients } from '../../../support/management.ts'
import {
  deliverPush,
  displayedNotifications,
  supplyBrowser,
  webPushStack,
} from '../../../support/web-push.ts'

test('Disabling or removing a member ends Web Push in both signed-in browsers', async (context) => {
  const { target, registered, sync } = await webPushStack(context)
  const owner = await loginActor(context, target.authentication.owner, target)
  const members = managementClients(owner.accessToken, target).organizationMemberships
  const member = await newUser(context, 'Mira', true, undefined, target)
  const endpoints = ['phone', 'laptop'].map((name) => `https://fcm.googleapis.com/send/${name}`)
  const before = await registered()
  for (const change of ['disable', 'remove']) {
    for (const endpoint of endpoints) {
      await withBrowserSession(
        context,
        async ({ page, step }) => {
          await step('Sign in and register this browser for Web Push', async () => {
            await signIn(page, member, target)
            await page.getByRole('button', { name: /^Open account menu for / }).click()
            const csrf = await page
              .locator('form[action="/logout"] input[name="csrf"]')
              .inputValue()
            const status = await page.evaluate(
              async (form) => {
                const result = await fetch('/notifications/web-push', {
                  method: 'POST',
                  body: new URLSearchParams(form),
                })
                return result.status
              },
              {
                csrf,
                intent: 'register',
                endpoint,
                p256dh:
                  'BLn9b-VR0ca83knDNZ32dCHGyjJp-1riX9ZTN40MqV8K_LpQmLqxC_DoHvqvFXO_nGdAB4W9dogZb_sM-uV4JbY',
                auth: '_ordMnz7uTCmrpBTeUV4Bw',
              },
            )
            expect(status).toBe(204)
          })
        },
        { actor: member.label, target, label: `${change} · ${endpoint.split('/').at(-1)}` },
      )
    }
    expect(await registered()).toBe(before + endpoints.length)
    if (change === 'disable') {
      expect(await sync(member.subject, true)).toMatchObject({ outcome: 'updated', enabled: false })
      expect(await registered()).toBe(before)
      expect(await sync(member.subject, false)).toMatchObject({ outcome: 'updated', enabled: true })
    } else {
      const { memberships } = await members.listOrganizationMemberships({})
      const { name, etag } = memberships.find((row) => row.profile?.email === member.email)!
      await members.deleteOrganizationMembership({ name, etag })
    }
    expect(await registered()).toBe(before)
  }
})

function waitForRenewal(page: Page) {
  return page.waitForResponse(
    (response) =>
      response.url().endsWith('/notifications/web-push') &&
      new URLSearchParams(response.request().postData() ?? '').get('intent') === 'renew',
  )
}

const toggle = (page: Page) => page.getByRole('switch', { name: 'Notifications in this browser' })
const prompts = (page: Page) => page.evaluate(() => Number(sessionStorage.getItem('prompts')))
const menu = (page: Page) => page.getByRole('button', { name: /^Open account menu for / })
const accepted = (page: Page) =>
  page.getByRole('status').filter({ hasText: 'The push service accepted your test notification.' })

const offer = (page: Page) =>
  page.getByRole('status').filter({ hasText: 'Get a notification when a request needs you.' })

async function openNotifications(page: Page, enabled = false) {
  await menu(page).click()
  await page.getByRole('menuitem', { name: 'Settings' }).click()
  await page.getByRole('heading', { name: 'Preferences', level: 1 }).waitFor()
  await toggle(page).waitFor()
  expect(await toggle(page).isChecked()).toBe(enabled)
}

test('A member manages Web Push separately in two browsers', async (context) => {
  const { target, registered, service } = await webPushStack(context)
  await loginActor(context, target.authentication.owner, target)
  const member = await newUser(context, 'Sam', true, undefined, target)
  const before = await registered()

  async function supply(page: Page, name: string, permission: NotificationPermission) {
    await supplyBrowser(
      page,
      [service.browser(name), service.browser(name + '-new'), service.browser(name + '-fresh')],
      permission,
    )
    await signIn(page, member, target)
    await offer(page).waitFor()
    expect(await prompts(page)).toBe(0)
  }

  await withBrowserSession(
    context,
    async ({ page, step }) => {
      await step('Decline the offer, then allow notifications with the switch', async () => {
        await supply(page, 'first', 'default')
        await offer(page).getByRole('button', { name: 'Not now' }).click()
        await offer(page).waitFor({ state: 'detached' })
        await page.reload()
        // The switch and the bar wait for the same key, so an offer would show by now.
        await openNotifications(page)
        expect(await offer(page).count()).toBe(0)
        expect(await prompts(page)).toBe(0)
        expect(await registered()).toBe(before)
        await toggle(page).click()
        await expect.poll(() => toggle(page).isChecked()).toBe(true)
        expect(await prompts(page)).toBe(1)
        expect(await registered()).toBe(before + 1)
      })
      await withBrowserSession(
        context,
        async ({ page: other, step: otherStep }) => {
          await otherStep('Accept the offer and allow notifications', async () => {
            await supply(other, 'second', 'default')
            await offer(other).getByRole('button', { name: 'Turn on' }).click()
            await expect.poll(registered).toBe(before + 2)
            await offer(other).waitFor({ state: 'detached' })
            expect(await prompts(other)).toBe(1)
            await openNotifications(other, true)
          })
          await step('Send one encrypted test to the first browser only', async () => {
            await page.getByRole('button', { name: 'Send a test' }).click()
            await accepted(page).waitFor()
            expect(service.requests).toEqual(['/send/first'])
            const notification = {
              title: 'Coral test notification',
              body: 'Notifications are on in this browser.',
              tag: 'coral-test',
              navigate: target.baseURL + '/settings/notifications',
              icon: target.baseURL + '/notification-icon.png',
            }
            expect(service.messages).toEqual([{ web_push: 8030, notification }])
            await deliverPush(page, service.messages[0])
            await expect.poll(() => displayedNotifications(page)).toEqual([notification])
          })
          await otherStep('Refuse a redirect and keep the second browser registered', async () => {
            service.status = 307
            await other.getByRole('button', { name: 'Send a test' }).click()
            await other
              .getByRole('alert')
              .filter({ hasText: 'The push service cannot accept the test notification.' })
              .waitFor()
            expect(service.requests).toEqual(['/send/first', '/send/second'])
            expect(await registered()).toBe(before + 2)
          })
          await step(
            'Renew on a signed-in page outside Settings with a changed browser key',
            async () => {
              const expectedKey = await page.evaluate(() => {
                const original = localStorage.getItem('pushKey')
                localStorage.setItem('pushKey', '[1,2,3]')
                return original
              })
              const renewal = waitForRenewal(page)
              const response = await page.goto(target.baseURL)
              expect(response?.status()).toBe(200)
              expect((await renewal).status()).toBe(204)
              expect(await page.evaluate(() => localStorage.getItem('pushKey'))).toBe(expectedKey)
              expect(await prompts(page)).toBe(1)
              expect(await registered()).toBe(before + 2)
            },
          )
          await otherStep('Turn off just the second browser and enable it again', async () => {
            await toggle(other).click()
            await expect.poll(() => toggle(other).isChecked()).toBe(false)
            expect(await registered()).toBe(before + 1)
            await toggle(other).click()
            await expect.poll(() => toggle(other).isChecked()).toBe(true)
            expect(await registered()).toBe(before + 2)
          })
          await step('Sign out and sign in again with notifications off', async () => {
            await menu(page).click()
            await page.getByRole('menuitem', { name: 'Sign out' }).click()
            await page.getByRole('heading', { name: 'You are signed out' }).waitFor()
            expect(await registered()).toBe(before + 1)
            // The identity provider still has its session and skips the account picker.
            await page.getByRole('button', { name: 'Sign in', exact: true }).click()
            await openNotifications(page)
            expect(await offer(page).count()).toBe(0)
          })
          await otherStep('Replace a gone subscription even if another tab renews it', async () => {
            const tab = await other.context().newPage()
            const renewal = waitForRenewal(tab)
            service.status = renewal.then(() => 410)
            const send = other.getByRole('button', { name: 'Send a test' })
            await send.click()
            await expect.poll(() => service.requests.at(-1)).toBe('/send/second-new')
            await tab.goto(target.baseURL)
            expect((await renewal).status()).toBe(204)
            await tab.close()
            await other
              .getByRole('alert')
              .filter({ hasText: 'This subscription has expired. Reload the page.' })
              .waitFor()
            expect(await registered()).toBe(before)
            service.status = 201
            await other.reload()
            await expect.poll(registered).toBe(before + 1)
            await send.click()
            await accepted(other).waitFor()
            expect(service.requests).toEqual([
              '/send/first',
              '/send/second',
              '/send/second-new',
              '/send/second-fresh',
            ])
            await toggle(other).click()
            await expect.poll(() => toggle(other).isChecked()).toBe(false)
            expect(await registered()).toBe(before)
          })
        },
        { target, label: 'Second browser' },
      )
    },
    { target, label: 'First browser', channel: 'chromium' },
  )
})

test('A deployment with Web Push off refuses even a direct test request', async (context) => {
  const { target, service } = await webPushStack(context, false)
  const owner = await loginActor(context, target.authentication.owner, target)
  const { endpoint } = service.browser('disabled')
  const { activity } = managementClients(owner.accessToken, target)
  await expect(activity.sendWebPushTest({ endpoint })).rejects.toMatchObject({
    rawMessage: 'WEB_PUSH_DISABLED',
  })
  expect(service.requests).toEqual([])
})

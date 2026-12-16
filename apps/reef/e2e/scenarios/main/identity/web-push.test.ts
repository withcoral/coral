import type { Page } from 'playwright'
import { expect, test } from 'vitest'
import { loginActor, newUser, signIn } from '../../../support/actors.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { managementClients } from '../../../support/management.ts'
import { webPushStack } from '../../../support/web-push.ts'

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

// Keep the real HTTPS origin and Service Worker. Supply the two browser APIs
// that would otherwise need a person and a vendor push service.
async function supplyBrowser(
  page: Page,
  subscriptions: PushSubscriptionJSON[],
  initial: NotificationPermission,
) {
  // Tabs in the same browser share one PushManager subscription.
  await page.context().addInitScript(
    ({ addresses, permission }) => {
      if (!window.PushManager || !window.Notification) return
      const grant = () => sessionStorage.getItem('permission') ?? permission
      Object.defineProperties(Notification, {
        permission: { get: grant },
        requestPermission: {
          value: async () => {
            sessionStorage.setItem('prompts', String(Number(sessionStorage.getItem('prompts')) + 1))
            sessionStorage.setItem('permission', 'granted')
            return 'granted'
          },
        },
      })
      function current() {
        const key = localStorage.getItem('pushKey')
        if (!key) return null
        const generation = Number(localStorage.getItem('generation'))
        const browser = addresses[generation]
        return {
          endpoint: browser.endpoint,
          options: { applicationServerKey: new Uint8Array(JSON.parse(key)).buffer },
          toJSON: () => browser,
          unsubscribe: async () => {
            localStorage.removeItem('pushKey')
            localStorage.setItem('generation', String(generation + 1))
            return true
          },
        }
      }
      Object.defineProperties(PushManager.prototype, {
        getSubscription: { value: async () => current() },
        subscribe: {
          value: async (options: PushSubscriptionOptionsInit) => {
            if (grant() !== 'granted' || !options.userVisibleOnly || current())
              throw new Error('Invalid subscription')
            const key = options.applicationServerKey as Uint8Array
            if (key.length !== 65 || key[0] !== 4) throw new Error('Invalid server key')
            localStorage.setItem('pushKey', JSON.stringify([...key]))
            return current()
          },
        },
      })
    },
    { addresses: subscriptions, permission: initial },
  )
}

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

// Chromium takes over where the fake push service stops. Deliver the decrypted
// payload through the registered worker and read back the browser notification.
async function deliverPush(page: Page, payload: { notification: { tag: string } }) {
  const { origin } = new URL(page.url())
  await page.context().grantPermissions(['notifications'], { origin })
  const session = await page.context().newCDPSession(page)
  const notifications = { service: 'notifications' } as const
  try {
    let registrationId = ''
    session.on('ServiceWorker.workerRegistrationUpdated', ({ registrations }) => {
      const worker = registrations.find((row) => !row.isDeleted && row.scopeURL === origin + '/')
      if (worker) registrationId = worker.registrationId
    })
    await session.send('ServiceWorker.enable')
    await expect.poll(() => registrationId).toBeTruthy()

    // Reading getNotifications() while Chromium is displaying a push can leave
    // the list empty for good. Wait for Chromium's display event first. It
    // replays recorded events, and a retry can reuse the same tag.
    await session.send('BackgroundService.clearEvents', notifications)
    await session.send('BackgroundService.startObserving', notifications)
    await session.send('BackgroundService.setRecording', { ...notifications, shouldRecord: true })
    let displayedTag: string | undefined
    session.on(
      'BackgroundService.backgroundServiceEventReceived',
      ({ backgroundServiceEvent: event }) => {
        if (event.eventName === 'Notification displayed') displayedTag = event.instanceId
      },
    )
    await session.send('ServiceWorker.deliverPushMessage', {
      origin,
      registrationId,
      data: JSON.stringify(payload),
    })
    await expect.poll(() => displayedTag, { timeout: 15_000 }).toBe(payload.notification.tag)
  } finally {
    await session.send('BackgroundService.setRecording', { ...notifications, shouldRecord: false })
    await session.detach()
  }
}

function displayedNotifications(page: Page) {
  return page.evaluate(async () => {
    const registration = await navigator.serviceWorker.ready
    const notifications = await registration.getNotifications()
    return notifications.map(({ title, body, tag, icon, data }) => ({
      title,
      body,
      tag,
      navigate: data?.navigate,
      icon,
    }))
  })
}

async function openNotifications(page: Page) {
  await menu(page).click()
  await page.getByRole('menuitem', { name: 'Settings' }).click()
  await toggle(page).waitFor()
  expect(await toggle(page).isChecked()).toBe(false)
}

test('A member manages Web Push separately in two browsers', async (context) => {
  const { target, registered, service } = await webPushStack(context)
  await loginActor(context, target.authentication.owner, target)
  const member = await newUser(context, 'Sam', true, undefined, target)
  const before = await registered()

  async function enable(page: Page, name: string, permission: NotificationPermission) {
    await supplyBrowser(
      page,
      [service.browser(name), service.browser(name + '-new'), service.browser(name + '-fresh')],
      permission,
    )
    await signIn(page, member, target)
    await openNotifications(page)
    expect(await prompts(page)).toBe(0)
    await toggle(page).click()
    await expect.poll(() => toggle(page).isChecked()).toBe(true)
    expect(await prompts(page)).toBe(permission === 'default' ? 1 : 0)
  }

  await withBrowserSession(
    context,
    async ({ page, step }) => {
      await step('Allow notifications in this browser', async () => {
        await enable(page, 'first', 'default')
        expect(await registered()).toBe(before + 1)
      })
      await withBrowserSession(
        context,
        async ({ page: other, step: otherStep }) => {
          await otherStep('Use an existing permission in the other browser', async () => {
            await enable(other, 'second', 'granted')
            expect(await registered()).toBe(before + 2)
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

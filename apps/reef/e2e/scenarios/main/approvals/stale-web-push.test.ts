import type { Page } from 'playwright'
import { expect, test } from 'vitest'

import { WorkspaceRole } from '../../../generated/coral/management/v1/workspace_pb.ts'
import { approvalPush } from '../../../support/approval-push.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { waitForNoAccount } from '../../../support/providers.ts'
import {
  clickNotification,
  deliverPush,
  displayedNotifications,
  turnOnNotifications,
} from '../../../support/web-push.ts'

const review = (page: Page) =>
  page.getByRole('region', { name: 'Review coral.providers.ledger.charge' })

/** The approval that a notification opens. */
const approval = ({ navigate }: { navigate: string }) => new URL(navigate).pathname.slice(1)

async function shownTags(page: Page): Promise<string[]> {
  return (await displayedNotifications(page)).map(({ tag }) => tag).toSorted()
}

test('An open Reef page closes only the notifications of requests that left your queue', async (context) => {
  const { api, owner, member, browser, service, ask, changeRole, target } =
    await approvalPush(context)
  const alex = await member('Alex', WorkspaceRole.OWNER)
  await ask(3)
  const pushes = () =>
    service.deliveries.filter((row) => row.path === '/send/Alex').map((row) => row.message)
  await expect.poll(() => pushes().length, { timeout: 15_000 }).toBe(3)
  const [first, second, third] = pushes()
    .map(({ notification }) => notification)
    .toSorted((a, b) => a.tag.localeCompare(b.tag))

  await withBrowserSession(
    context,
    async ({ page, step }) => {
      await step('Turn notifications on and receive three pushes', async () => {
        await turnOnNotifications(page, service.browser('alex-chromium'))
        for (const message of pushes()) await deliverPush(page, message)
        await expect.poll(() => shownTags(page)).toEqual([first.tag, second.tag, third.tag])
      })
      await step('Open Reef after one request was approved elsewhere', async () => {
        await page.goto('about:blank')
        await api.activity.decideApproval({ name: approval(first), decision: 'approve' })
        expect((await page.goto(target.baseURL))?.status()).toBe(200)
        await expect
          .poll(() => shownTags(page), { timeout: 15_000 })
          .toEqual([second.tag, third.tag])
      })
      await step('Another Owner approves a request in their browser', async () => {
        await browser(owner, async (other) => {
          expect((await other.goto(second.navigate))?.status()).toBe(200)
          await review(other).getByRole('button', { name: 'Approve', exact: true }).click()
        })
        await expect.poll(() => shownTags(page), { timeout: 15_000 }).toEqual([third.tag])
      })
      await step('Click a stale notification while signed out', async () => {
        // A page outside the app looks at no queue, so the stale notification stays.
        await page.goto(target.baseURL + '/notification-icon.png')
        await deliverPush(
          page,
          pushes().find(({ notification }) => notification.tag === first.tag),
        )
        await expect.poll(() => shownTags(page)).toEqual([first.tag, third.tag].toSorted())
        await page.context().clearCookies()
        const opened = await clickNotification(page, first.tag)
        expect(opened).toBe(first.navigate)
        await page.goto(opened!)
        await page.waitForURL(
          (url) =>
            url.origin === target.authentication.oidcURL &&
            url.pathname.startsWith('/interaction/'),
        )
        await page.locator(`button[value="${alex.subject}"]`).click()
        // The short address opens the Approvals page with the request in review.
        const opens = new URL(first.navigate)
        await page.waitForURL(
          (url) =>
            url.origin === opens.origin &&
            url.pathname === opens.pathname.replace(/\/[^/]+$/, '') &&
            url.searchParams.get('request') === approval(first),
        )
        await review(page).getByText('Approved', { exact: true }).waitFor()
        expect(
          await review(page)
            .getByRole('button', { name: /^(Approve|Decline)$/ })
            .count(),
        ).toBe(0)
        expect(await shownTags(page)).toEqual([third.tag])
      })
      await step('Keep the notification when the queue cannot be read', async () => {
        let failed = 0
        await page.route('**/notifications/web-push', async (route) => {
          const form = new URLSearchParams(route.request().postData() ?? '')
          if (form.get('intent') !== 'current') return route.fallback()
          await route.abort()
          failed += 1
        })
        // A Member no longer decides an Agent's request, so it leaves the queue.
        await changeRole(alex, WorkspaceRole.MEMBER)
        await expect.poll(() => failed, { timeout: 15_000 }).toBeGreaterThan(0)
        expect(await shownTags(page)).toEqual([third.tag])
        await page.unroute('**/notifications/web-push')
      })
      await step('Close it at the next complete read', async () => {
        expect((await page.reload())?.status()).toBe(200)
        await expect.poll(() => shownTags(page), { timeout: 15_000 }).toEqual([])
      })
    },
    { target, actor: alex.label, storageState: alex.storageState, channel: 'chromium' },
  )
})

test('An open Reef page closes the notification of a connection request that left, and a stale one opens your account page', async (context) => {
  const { api, owner, enable, service, accountProvider, connect, target, workspace } =
    await approvalPush(context)
  const provider = await accountProvider()
  const account = `/workspaces/${workspace}/accounts/${provider}`
  const pushes = () =>
    service.deliveries.filter((row) => row.path === '/send/desk').map((row) => row.message)

  await enable(owner, 'desk', async ({ page, step }) => {
    let run = ''
    await step('Receive the push of your own connection request', async () => {
      expect((await page.goto(target.baseURL))?.status()).toBe(200)
      run = await connect()
      await expect.poll(() => pushes().length, { timeout: 30_000 }).toBe(1)
      await deliverPush(page, pushes()[0])
      // The worker can be asleep after the hold, and a slow runner wakes it late.
      await expect
        .poll(() => shownTags(page), { timeout: 15_000 })
        .toEqual([pushes()[0].notification.tag])
    })
    await step('The request leaves your queue while Reef is open', async () => {
      await api.activity.cancelActivityRun({ name: run })
      await expect.poll(() => shownTags(page), { timeout: 15_000 }).toEqual([])
    })
    await step('Click a stale notification to open your account page', async () => {
      // A page outside the app looks at no queue, so the stale notification stays.
      await page.goto(target.baseURL + '/notification-icon.png')
      const [{ notification }] = pushes()
      await deliverPush(page, pushes()[0])
      await expect.poll(() => shownTags(page)).toEqual([notification.tag])
      const opened = await clickNotification(page, notification.tag)
      expect(opened).toBe(target.baseURL + account)
      await page.goto(opened!)
      await page.waitForURL((url) => url.pathname === account)
      await waitForNoAccount(page)
      expect(await shownTags(page)).toEqual([])
    })
  })
})

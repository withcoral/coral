import type { Page } from 'playwright'
import { expect, test } from 'vitest'

import { WorkspaceRole } from '../../../generated/coral/management/v1/workspace_pb.ts'
import { approvalPush } from '../../../support/approval-push.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { deliverPush, displayedNotifications, supplyBrowser } from '../../../support/web-push.ts'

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
      await supplyBrowser(page, [service.browser('alex-chromium')], 'granted')
      await step('Turn notifications on and receive three pushes', async () => {
        expect((await page.goto('/settings/notifications'))?.status()).toBe(200)
        const toggle = page.getByRole('switch', { name: 'Notifications in this browser' })
        await toggle.click()
        await expect.poll(() => toggle.isChecked()).toBe(true)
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
      await step('Open a settled approval from a stale notification', async () => {
        expect((await page.goto(first.navigate))?.status()).toBe(200)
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

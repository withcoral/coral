import type { Locator, Page } from 'playwright'
import { expect, test } from 'vitest'

import type { ActivityRequiredAction } from '../../../generated/coral/management/v1/activity_pb.ts'
import { WorkspaceRole } from '../../../generated/coral/management/v1/workspace_pb.ts'
import { approvalPush } from '../../../support/approval-push.ts'
import {
  clickNotification,
  deliverPush,
  displayedNotifications,
} from '../../../support/web-push.ts'

function approvalName({ action }: ActivityRequiredAction): string {
  const request = action?.request?.request
  if (request?.case !== 'approval') throw new Error('Expected an approval')
  return request.value
}

async function openReview(page: Page, url: string): Promise<Locator> {
  await page.goto(url)
  return page.getByRole('region', { name: 'Review coral.providers.ledger.charge' })
}

test('Only the enabled Owners receive the exact Agent approval while Reef is closed', async (context) => {
  const { api, owner, member, enable, service, ask, changeRole, target, name, workspace, browser } =
    await approvalPush(context)
  const other = await member('Alex', WorkspaceRole.OWNER)
  await member('Pat', WorkspaceRole.MEMBER)

  await ask()
  await expect.poll(() => service.deliveries.length, { timeout: 10_000 }).toBe(2)
  const { actions: initial } = await api.activity.browseRequiredActions({ workspace: name })
  const approval = approvalName(initial[0])
  const notification = {
    title: 'Billing needs approval',
    body: 'Ledger: coral.providers.ledger.charge · Invoices',
    navigate: target.baseURL + '/' + approval,
    data: { approval },
    tag: `${workspace}/approval/${approval.split('/').at(-1)}`,
    icon: target.baseURL + '/notification-icon.png',
  }
  expect(service.requests.toSorted()).toEqual(['/send/Alex', '/send/owner'])
  for (const { message, ttl, urgency } of service.deliveries) {
    expect(message).toEqual({ web_push: 8030, notification })
    expect(urgency).toBe('high')
    expect(ttl).toBeGreaterThan(0)
  }

  async function pendingLinks(): Promise<string[]> {
    const { actions } = await api.activity.browseRequiredActions({ workspace: name, pageSize: 100 })
    return actions.map((action) => target.baseURL + '/' + approvalName(action)).toSorted()
  }

  function deliveredLinks(device: string, start: number): string[] {
    return service.deliveries
      .slice(start)
      .filter((row) => row.path === '/send/' + device)
      .map((row) => row.message.notification.navigate)
      .toSorted()
  }

  await enable(owner, 'late')
  await changeRole(other, WorkspaceRole.MEMBER)
  // More than one delivery batch. Only the two browsers of the remaining Owner qualify.
  const batch = 17
  const beforeBatch = service.deliveries.length
  await ask(batch)
  await expect.poll(pendingLinks, { timeout: 15_000 }).toHaveLength(batch + 1)
  const all = await pendingLinks()
  const fresh = all.filter((url) => url !== notification.navigate)
  for (const device of ['late', 'owner']) {
    await expect.poll(() => deliveredLinks(device, beforeBatch), { timeout: 15_000 }).toEqual(fresh)
  }
  expect(service.deliveries.length - beforeBatch).toBe(2 * batch)

  const beforePromotion = service.deliveries.length
  await changeRole(other, WorkspaceRole.OWNER)
  await expect.poll(() => deliveredLinks('Alex', beforePromotion), { timeout: 15_000 }).toEqual(all)

  // The Owner's push shows in a browser, and a click on it opens the request.
  await enable(owner, 'desk', async ({ page }) => {
    await deliverPush(page, service.deliveries[0].message)
    await expect.poll(() => displayedNotifications(page)).toEqual([notification])
    const opened = await clickNotification(page, notification.tag)
    expect(opened).toBe(notification.navigate)
    const review = await openReview(page, opened!)
    await review
      .getByText(/private argument/)
      .first()
      .waitFor()
    await review.getByRole('button', { name: 'Approve', exact: true }).click()
    await expect
      .poll(async () => (await api.activity.inspectApproval({ name: approval })).state)
      .toBe('approved')
  })
  await browser(other, async (page) => {
    const review = await openReview(page, notification.navigate)
    await review.getByText('Approved', { exact: true }).waitFor()
    expect(await review.getByRole('button', { name: /^(Approve|Decline)$/ }).count()).toBe(0)
  })
  expect(service.deliveries.length - beforePromotion).toBe(all.length)
  expect(deliveredLinks('Pat', 0)).toEqual([])
})

test('An Owner approves an Agent request from the notification without opening Reef', async (context) => {
  const { api, owner, enable, service, ask, name } = await approvalPush(context)
  await ask()
  await expect.poll(() => service.messages.length, { timeout: 10_000 }).toBe(1)
  const { actions } = await api.activity.browseRequiredActions({ workspace: name })
  const approval = approvalName(actions[0])
  const [message] = service.messages
  await enable(owner, 'desk', async ({ page }) => {
    await deliverPush(page, message)
    expect(await clickNotification(page, message.notification.tag, 'approve')).toBeUndefined()
    expect((await api.activity.inspectApproval({ name: approval })).state).toBe('approved')
    await expect.poll(() => displayedNotifications(page)).toEqual([])
  })
})

/** How many of `paths` are one browser's. */
function count(paths: string[], device: string): number {
  return paths.filter((path) => path === '/send/' + device).length
}

/** How far `read` has grown since this call. */
function growth(read: () => number): () => number {
  const before = read()
  return () => read() - before
}

test('A failing push service delays only its own browser, and a gone browser receives nothing more', async (context) => {
  const { member, enable, service, ask, registered } = await approvalPush(context)
  const alex = await member('Alex', WorkspaceRole.OWNER)
  await member('Sam', WorkspaceRole.OWNER)
  const accepted = (device: string) => count(service.accepted, device)
  const sent = (device: string) => count(service.requests, device)

  // Sam's subscription has ended at the push service.
  service.statuses.set('/send/Sam', 410)
  const browsers = await registered()
  const toSam = growth(() => sent('Sam'))
  const toHealthy = growth(() => accepted('owner') + accepted('Alex'))
  await ask()
  await expect.poll(toHealthy, { timeout: 10_000 }).toBe(2)
  await expect.poll(registered, { timeout: 10_000 }).toBe(browsers - 1)
  expect(toSam()).toBe(1)

  // Alex's push service takes each POST and does not answer.
  let recover!: (status: number) => void
  service.statuses.set('/send/Alex', new Promise((resolve) => (recover = resolve)))
  const toAlex = growth(() => sent('Alex'))
  /** Whether the Owner's push of a new request arrived before Coral gave up on a POST to Alex. */
  async function ownerIsNotHeldUp(): Promise<boolean> {
    const before = service.ended.length
    const toOwner = growth(() => accepted('owner'))
    await ask()
    await expect.poll(toOwner, { timeout: 30_000 }).toBe(1)
    const since = service.ended.slice(before)
    const arrived = since.findIndex((post) => post.path === '/send/owner' && post.accepted)
    return !since.slice(0, arrived).some((post) => post.path === '/send/Alex' && !post.accepted)
  }
  let asked = 1
  await ownerIsNotHeldUp()
  await expect.poll(toAlex, { timeout: 10_000 }).toBe(1)
  // The next request does not wait for that POST. A pass that waited for its sends would
  // start the Owner's push only after it gave up on Alex's POST, every time. Coral gives up
  // on a POST after ten seconds, so a slow run can see one end first by chance: ask again.
  let notHeldUp = false
  for (; !notHeldUp && asked < 4; asked++) notHeldUp = await ownerIsNotHeldUp()
  expect(notHeldUp).toBe(true)
  expect(toSam()).toBe(1)

  // The service answers new POSTs again. Each POST that got no answer times out, and its
  // notification arrives on a retry, with no new activity.
  const recovered = growth(() => accepted('Alex'))
  service.statuses.delete('/send/Alex')
  context.onTestFinished(() => recover(503))
  await expect.poll(recovered, { timeout: 60_000 }).toBe(asked)
  const tags = (device: string) =>
    new Set(
      service.deliveries
        .filter((row) => row.path === '/send/' + device)
        .map((row) => row.message.notification.tag),
    )
  // A retry keeps the notification's id, so the browser replaces, not repeats.
  expect(tags('Alex')).toEqual(tags('owner'))
  expect(toSam()).toBe(1)

  // Alex's browser shows one notification for each request, however many POSTs carried it.
  await enable(alex, 'desk', async ({ page }) => {
    const posts = service.deliveries.filter((row) => row.path === '/send/Alex')
    expect(posts.length).toBeGreaterThan(tags('Alex').size)
    for (const { message } of posts) await deliverPush(page, message)
    await expect
      .poll(async () => (await displayedNotifications(page)).map(({ tag }) => tag).toSorted())
      .toEqual([...tags('owner')].toSorted())
  })
})

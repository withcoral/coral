import type { Locator, Page } from 'playwright'
import { expect, test } from 'vitest'

import type { ActivityRequiredAction } from '../../../generated/coral/management/v1/activity_pb.ts'
import { WorkspaceRole } from '../../../generated/coral/management/v1/workspace_pb.ts'
import { approvalPush } from '../../../support/approval-push.ts'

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

  await browser(owner, async (page) => {
    const review = await openReview(page, notification.navigate)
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

test('A failing push service delays only its own browser, and a gone browser receives nothing more', async (context) => {
  const { member, service, ask, registered } = await approvalPush(context)
  await member('Alex', WorkspaceRole.OWNER)
  await member('Sam', WorkspaceRole.OWNER)
  const count = (paths: string[], device: string) =>
    paths.filter((path) => path === '/send/' + device).length
  const accepted = (device: string) => count(service.accepted, device)
  const sent = (device: string) => count(service.requests, device)

  // Sam's subscription has ended at the push service.
  service.statuses.set('/send/Sam', 410)
  const browsers = await registered()
  await ask()
  await expect.poll(() => accepted('owner') + accepted('Alex'), { timeout: 10_000 }).toBe(2)
  await expect.poll(registered, { timeout: 10_000 }).toBe(browsers - 1)
  expect(sent('Sam')).toBe(1)

  // Alex's push service takes each POST and does not answer.
  let recover!: (status: number) => void
  service.statuses.set('/send/Alex', new Promise((resolve) => (recover = resolve)))
  await ask()
  await expect.poll(() => accepted('owner'), { timeout: 10_000 }).toBe(2)
  await expect.poll(() => sent('Alex'), { timeout: 10_000 }).toBe(2)
  // A POST waits ten seconds for its answer. The next request does not wait for it.
  await ask()
  await expect.poll(() => accepted('owner'), { timeout: 8_000 }).toBe(3)
  expect(sent('Sam')).toBe(1)

  // The service answers new POSTs again. Each POST that got no answer times out, and its
  // notification arrives on a retry, with no new activity.
  service.statuses.delete('/send/Alex')
  context.onTestFinished(() => recover(503))
  await expect.poll(() => accepted('Alex'), { timeout: 60_000 }).toBe(3)
  const tags = (device: string) =>
    new Set(
      service.deliveries
        .filter((row) => row.path === '/send/' + device)
        .map((row) => row.message.notification.tag),
    )
  // A retry keeps the notification's id, so the browser replaces, not repeats.
  expect(tags('Alex')).toEqual(tags('owner'))
  expect(sent('Sam')).toBe(1)
})

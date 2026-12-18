import { setTimeout as delay } from 'node:timers/promises'
import { expect, test } from 'vitest'

import { approvalPush } from '../../../support/approval-push.ts'
import { waitForNoAccount } from '../../../support/providers.ts'
import {
  clickNotification,
  deliverPush,
  displayedNotifications,
} from '../../../support/web-push.ts'

// Coral holds a User's own request for about ten seconds before a push.
const HOLD = 10_000

test(
  'Your own request sends one push only if it still waits after the hold',
  { timeout: 150_000 },
  async (context) => {
    const {
      api,
      owner,
      enable,
      service,
      askOwn,
      sentAt,
      target,
      name,
      workspace,
      accountProvider,
      connect,
    } = await approvalPush(context)
    const provider = await accountProvider()

    async function pending(kind: 'approval' | 'accountConnection'): Promise<string[]> {
      const { actions } = await api.activity.browseRequiredActions({ workspace: name })
      return actions.flatMap(({ action }) => {
        const request = action?.request?.request
        return request?.case === kind ? [request.value] : []
      })
    }
    const waitsOnAccount = (count: number) =>
      expect.poll(() => pending('accountConnection'), { timeout: 15_000 }).toHaveLength(count)

    // A connection request that leaves during its hold sends nothing.
    const left = await connect()
    await waitsOnAccount(1)
    await api.activity.cancelActivityRun({ name: left })
    await waitsOnAccount(0)

    // A quick answer through the assistant's link also sends nothing.
    await askOwn()
    await expect.poll(() => pending('approval'), { timeout: 15_000 }).toHaveLength(1)
    const [answered] = await pending('approval')
    await api.activity.decideApproval({ name: answered, decision: 'approve' })

    await askOwn()
    // From the send of the program, not from the setup before it.
    const asked = sentAt()
    await expect.poll(() => pending('approval'), { timeout: 15_000 }).toHaveLength(1)
    const [approval] = await pending('approval')
    await expect.poll(() => service.deliveries.length, { timeout: 30_000 }).toBe(1)
    expect(Date.now() - asked).toBeGreaterThanOrEqual(HOLD)
    const ownApproval = {
      title: 'Approve a tool call',
      body: 'Ledger: coral.providers.ledger.charge · Invoices',
      navigate: target.baseURL + '/' + approval,
      data: { approval },
      tag: `${workspace}/approval/${approval.split('/').at(-1)}`,
      icon: target.baseURL + '/notification-icon.png',
    }
    expect(service.messages).toEqual([{ web_push: 8030, notification: ownApproval }])

    // The same connection request returns with another Run and starts a new hold.
    const returned = await connect()
    await waitsOnAccount(1)
    const [connection] = await pending('accountConnection')
    // A browser turned on during the hold gets no backlog.
    await enable(owner, 'late')
    await expect.poll(() => service.deliveries.length, { timeout: 30_000 }).toBe(2)
    const account = `/workspaces/${workspace}/accounts/${provider}`
    expect(service.messages[1]).toEqual({
      web_push: 8030,
      notification: {
        title: 'Connect your Connections account',
        body: 'Invoices',
        navigate: target.baseURL + account,
        tag: `${workspace}/connection/${connection.split('/').at(-1)}`,
        icon: target.baseURL + '/notification-icon.png',
      },
    })

    // Another Run on the same request, and a change of the Run shown beside
    // it, send no second push.
    await connect()
    await api.activity.cancelActivityRun({ name: returned })
    await waitsOnAccount(1)
    // The push shows in a browser, and a click on it opens the account page.
    await enable(owner, 'desk', async ({ page }) => {
      const { notification } = service.messages[1]
      await deliverPush(page, service.messages[1])
      await expect.poll(() => displayedNotifications(page)).toEqual([notification])
      const opened = await clickNotification(page, notification.tag)
      expect(opened).toBe(target.baseURL + account)
      await page.goto(opened!)
      await page.waitForURL((url) => url.pathname === account)
      await waitForNoAccount(page)
    })
    // A wrong second push would come only after a full hold.
    await delay(HOLD + 2_000)
    expect(service.requests).toEqual(['/send/owner', '/send/owner'])
  },
)

import { createServer } from 'node:http'

import type { Page } from 'playwright'
import { expect, test } from 'vitest'

import { ToolAccessState } from '../../../generated/coral/management/v1/policy_pb.ts'
import { loginActor, mcpToken, newUser } from '../../../support/actors.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { joinAsOwner, managementClients } from '../../../support/management.ts'
import { startNotificationStack } from '../../../support/notifications.ts'
import { listen, openApiDocument } from '../../../support/provider-fixtures.ts'
import {
  addProviderFromFile,
  createWorkspace,
  observeRun,
  programRunner,
} from '../../../support/providers.ts'
import type { RecordedPush } from '../../../support/push-service.ts'
import { supplyPushSubscription } from '../../../support/push-subscription.ts'

const APPROVAL_CALL = 'return await coral.providers.approvalsFixture.read();'
const APPROVAL_CALL_PATH = 'coral.providers.approvalsFixture.read'
const CONNECTION_CALL = 'return await coral.providers.connections.listEntries({});'

interface DecryptedNotification {
  title: string
  body: string
  navigate: string
}

async function enableBrowserNotifications(page: Page) {
  const response = await page.goto('/settings/notifications')
  expect(response?.status()).toBe(200)
  await page.getByRole('heading', { name: 'Notifications', exact: true }).waitFor()
  const toggle = page.getByRole('switch', {
    name: 'Notifications in this browser',
    exact: true,
  })
  await expect.poll(() => toggle.getAttribute('aria-checked')).toBe('false')
  await toggle.click()
  await expect.poll(() => toggle.getAttribute('aria-checked')).toBe('true')
}

function readDecryptedNotification(received: RecordedPush): DecryptedNotification {
  expect(received.decryptionError).toBeUndefined()
  expect(received.status).toBe(201)
  const payload = JSON.parse(received.text) as { notification: DecryptedNotification }
  return payload.notification
}

async function setupApprovalAgent(
  page: Page,
  target: Parameters<typeof programRunner>[1],
  api: ReturnType<typeof managementClients>,
  workspace: string,
  upstreamOrigin: string,
  agentDisplayName: string,
  taskIntent: string,
) {
  const provider = (
    await addProviderFromFile(
      page,
      workspace,
      openApiDocument(
        'Approvals fixture',
        { read: { summary: 'Read a small response' } },
        { server: upstreamOrigin },
      ),
      'approvalsFixture',
    )
  ).slice(1)
  const tool = (await api.providers.listTools({ parent: provider })).tools[0].name
  await api.policies.updateToolPolicies({
    parent: provider,
    policies: [{ tool, accessState: ToolAccessState.APPROVAL_REQUIRED }],
  })
  const issued = await api.agents.createAgent({
    parent: `workspaces/${workspace}`,
    displayName: agentDisplayName,
    requestId: crypto.randomUUID(),
  })
  return programRunner(page, target, workspace, {
    accessToken: issued.credential,
    waitMs: 1,
    taskIntent,
  })
}

async function openAndApproveRequest(page: Page, navigatePath: string) {
  const response = await page.goto(navigatePath)
  expect(response?.status()).toBe(200)
  const panel = page.getByRole('region', {
    name: `Review ${APPROVAL_CALL_PATH}`,
    exact: true,
  })
  await panel.getByText('This call has no arguments.').waitFor()
  await page.getByRole('button', { name: 'Approve', exact: true }).click()
}

// End-to-end delivery for an Agent's Approval Request: Coral pushes one
// notification to the subscribed Workspace Owner, and its path opens the
// request in Reef for approval.
test('An Agent Run needing approval pushes one notification whose path opens the request for approval', async (context) => {
  let upstreamCalls = 0
  const upstream = await listen(
    context,
    createServer((_request, response) => {
      upstreamCalls++
      response.writeHead(200, { 'content-type': 'application/json' }).end('{"ok":true}')
    }),
  )

  const { target, pushService } = await startNotificationStack(
    context,
    'notifications-agent-approval',
    { loopbackAccess: 'http-and-https', privateNetworkAccess: 'http-and-https' },
  )
  const owner = await loginActor(context, target.authentication.owner, target)
  const supplied = pushService.createSubscription()

  await withBrowserSession(
    context,
    async ({ page, step }) => {
      await supplyPushSubscription(page.context(), supplied, { permission: 'granted' })
      const api = managementClients(owner.accessToken, target)
      const workspaceName = `Notify Approval ${crypto.randomUUID()}`
      let workspace = ''
      let agent!: ReturnType<typeof programRunner>
      let accepted!: Awaited<ReturnType<ReturnType<typeof programRunner>['exec']>>
      let navigatePath = ''

      await step(
        'Turn browser notifications on and create an approval-gated Agent tool',
        async () => {
          await enableBrowserNotifications(page)
          workspace = await createWorkspace(owner.accessToken, workspaceName, target)
          agent = await setupApprovalAgent(
            page,
            target,
            api,
            workspace,
            upstream.origin,
            'Approvals worker',
            'Agent approval push goal',
          )
        },
      )

      await step('Start an Agent Run and verify one Web Push arrives', async () => {
        accepted = await agent.exec(APPROVAL_CALL)
        await expect.poll(() => pushService.pushes().length, { timeout: 15_000 }).toBe(1)
        const [received] = pushService.pushes()
        expect(received.endpoint).toBe(supplied.endpoint)
        const notification = readDecryptedNotification(received)
        expect(notification.title).toBe('Approvals worker needs approval')
        expect(notification.body).toBe(
          `Approvals fixture: ${APPROVAL_CALL_PATH} · ${workspaceName}`,
        )
        expect(notification.navigate).toMatch(
          new RegExp(`^/workspaces/${workspace}/approvals/[0-9a-f-]{36}$`),
        )
        navigatePath = notification.navigate
      })

      await step(
        'Open the notification path, approve the request, and verify the Run finishes',
        async () => {
          await openAndApproveRequest(page, navigatePath)
          await expect.poll(() => upstreamCalls).toBe(1)
          await observeRun(agent, accepted)
        },
      )
    },
    { target, actor: owner.label, storageState: owner.storageState },
  )
})

// End-to-end delivery for an Account Connection Request: Coral pushes one
// notification whose path opens the User's account page for the Provider.
test('A Run needing an Account pushes one notification whose path opens the Provider account page', async (context) => {
  const { target, pushService } = await startNotificationStack(
    context,
    'notifications-account-connection',
  )
  const owner = await loginActor(context, target.authentication.owner, target)
  const supplied = pushService.createSubscription()

  await withBrowserSession(
    context,
    async ({ page, step }) => {
      await supplyPushSubscription(page.context(), supplied, { permission: 'granted' })
      const workspaceName = `Notify Account ${crypto.randomUUID()}`
      let workspace = ''
      let providerId = ''
      let navigatePath = ''

      await step(
        'Turn browser notifications on and add a Provider requiring a User account',
        async () => {
          await enableBrowserNotifications(page)
          workspace = await createWorkspace(owner.accessToken, workspaceName, target)
          const providerPathname = await addProviderFromFile(
            page,
            workspace,
            openApiDocument(
              'Connections',
              { listEntries: { summary: 'List entries', method: 'post' } },
              {},
            ),
            'connections',
            { authentication: 'Bearer token', account: 'own-later' },
          )
          providerId = providerPathname.split('/').at(-1) ?? ''
          expect(providerId).toMatch(/^[0-9a-f-]{36}$/)
        },
      )

      await step('Start a Run needing an Account and receive its push path', async () => {
        const runner = programRunner(page, target, workspace, {
          accessToken: await mcpToken(page, workspace, target),
          waitMs: 1,
          taskIntent: 'Account connection push goal',
        })
        await runner.exec(CONNECTION_CALL)
        await expect.poll(() => pushService.pushes().length, { timeout: 15_000 }).toBe(1)
        const [received] = pushService.pushes()
        expect(received.endpoint).toBe(supplied.endpoint)
        const notification = readDecryptedNotification(received)
        expect(notification.navigate).toBe(`/workspaces/${workspace}/accounts/${providerId}`)
        navigatePath = notification.navigate
      })

      await step(
        'Open the notification path and verify the Provider account page loads',
        async () => {
          const response = await page.goto(navigatePath)
          expect(response?.status()).toBe(200)
          await page.waitForURL(
            (url) => url.pathname === `/workspaces/${workspace}/accounts/${providerId}`,
          )
          await page.getByRole('heading', { name: 'Connections account', exact: true }).waitFor()
        },
      )
    },
    { target, actor: owner.label, storageState: owner.storageState },
  )
})

// Fan-out to multiple Workspace Owners: both subscribed Owners receive a push
// for the same Agent Approval Request, and the first decision settles it.
test('Two Workspace Owners with notifications on both get a push, and the first answer settles the request', async (context) => {
  let upstreamCalls = 0
  const upstream = await listen(
    context,
    createServer((_request, response) => {
      upstreamCalls++
      response.writeHead(200, { 'content-type': 'application/json' }).end('{"ok":true}')
    }),
  )

  const { target, pushService } = await startNotificationStack(
    context,
    'notifications-two-owners',
    {
      loopbackAccess: 'http-and-https',
      privateNetworkAccess: 'http-and-https',
    },
  )
  const ownerOne = await loginActor(context, target.authentication.owner, target)
  const ownerTwoIdentity = await newUser(context, 'Second Owner', true, undefined, target)
  const ownerTwo = await loginActor(context, ownerTwoIdentity, target)

  const subOne = pushService.createSubscription()
  const subTwo = pushService.createSubscription()

  const ownerOneApi = managementClients(ownerOne.accessToken, target)
  const workspaceName = `Dual Owners ${crypto.randomUUID()}`
  const workspace = await createWorkspace(ownerOne.accessToken, workspaceName, target)
  await joinAsOwner(ownerOneApi, `workspaces/${workspace}`, ownerTwo.userId)

  await withBrowserSession(
    context,
    async ({ page, step }) => {
      await supplyPushSubscription(page.context(), subTwo, { permission: 'granted' })
      await step('Second Workspace Owner turns notifications on', async () => {
        await enableBrowserNotifications(page)
      })
    },
    { target, actor: ownerTwo.label, storageState: ownerTwo.storageState },
  )

  let navigatePath = ''

  await withBrowserSession(
    context,
    async ({ page, step }) => {
      await supplyPushSubscription(page.context(), subOne, { permission: 'granted' })
      let agent!: ReturnType<typeof programRunner>
      let accepted!: Awaited<ReturnType<ReturnType<typeof programRunner>['exec']>>

      await step(
        'First Workspace Owner turns notifications on and starts an Agent Run',
        async () => {
          await enableBrowserNotifications(page)
          agent = await setupApprovalAgent(
            page,
            target,
            ownerOneApi,
            workspace,
            upstream.origin,
            'Dual owner worker',
            'Dual owner push goal',
          )
          accepted = await agent.exec(APPROVAL_CALL)
        },
      )

      await step('Verify both Workspace Owners received a push for the same request', async () => {
        await expect.poll(() => pushService.pushes().length, { timeout: 15_000 }).toBe(2)
        const pushes = pushService.pushes()
        const endpoints = new Set(pushes.map((push) => push.endpoint))
        expect(endpoints).toEqual(new Set([subOne.endpoint, subTwo.endpoint]))

        const notifications = pushes.map(readDecryptedNotification)
        expect(notifications[0].navigate).toBe(notifications[1].navigate)
        navigatePath = notifications[0].navigate
      })

      await step('First Workspace Owner opens the push path and settles the request', async () => {
        await openAndApproveRequest(page, navigatePath)
        await expect.poll(() => upstreamCalls).toBe(1)
        await observeRun(agent, accepted)
      })
    },
    { target, actor: ownerOne.label, storageState: ownerOne.storageState },
  )

  await withBrowserSession(
    context,
    async ({ page, step }) => {
      await step(
        'Second Workspace Owner opens their push path and sees the request is settled',
        async () => {
          const response = await page.goto(navigatePath)
          expect(response?.status()).toBe(200)
          await page.getByText('Nothing to approve.', { exact: true }).waitFor()
          const history = page
            .getByRole('table', { name: 'Approval history', exact: true })
            .getByRole('row')
          await history.filter({ hasText: 'Approved' }).first().waitFor()
          expect(await page.getByRole('button', { name: 'Approve', exact: true }).count()).toBe(0)
        },
      )
    },
    { target, actor: ownerTwo.label, storageState: ownerTwo.storageState },
  )
})

import { createServer } from 'node:http'
import type { Page } from 'playwright'
import { expect, type TestContext } from 'vitest'

import type { WorkspaceRole } from '../generated/coral/management/v1/workspace_pb.ts'
import { loginActor, mcpToken, newUser, type Actor } from './actors.ts'
import { withBrowserSession } from './browser-session.ts'
import { managementClients } from './management.ts'
import { listen, openApiDocument } from './provider-fixtures.ts'
import { addProviderFromFile, programRunner, setToolPolicy } from './providers.ts'
import { webPushStack } from './web-push.ts'

/** A program that asks for `count` approvals. */
function charge(count: number): string {
  return `return await Promise.allSettled(Array.from({length:${count}}, () => coral.providers.ledger.charge({marker:"private argument"})));`
}

export async function approvalPush(context: TestContext) {
  const { target, service, address } = await webPushStack(context)
  const owner = await loginActor(context, target.authentication.owner, target)
  const api = managementClients(owner.accessToken, target)
  const { name } = await api.workspaces.createWorkspace({
    displayName: 'Invoices',
    requestId: crypto.randomUUID(),
  })
  const workspace = name.split('/')[1]
  const agent = await api.agents.createAgent({
    parent: name,
    displayName: 'Billing',
    requestId: crypto.randomUUID(),
  })
  const upstream = await listen(
    context,
    createServer((_req, res) => {
      res.writeHead(200, { 'Content-Type': 'application/json' }).end('{"ok":true}')
    }),
    address,
  )
  const document = JSON.parse(
    openApiDocument('Ledger', { charge: {} }, { server: upstream.origin }).toString(),
  )
  document.paths['/charge'].get.parameters = [
    { name: 'marker', in: 'query', required: true, schema: { type: 'string' } },
  ]

  function browser(actor: Actor, run: (page: Page) => Promise<void>): Promise<void> {
    return withBrowserSession(context, ({ page }) => run(page), {
      target,
      actor: actor.label,
      storageState: actor.storageState,
    })
  }

  await browser(owner, async (page) => {
    const path = await addProviderFromFile(
      page,
      workspace,
      Buffer.from(JSON.stringify(document)),
      'ledger',
      { authentication: 'No authentication' },
    )
    expect((await page.goto(path))?.status()).toBe(200)
    await setToolPolicy(page, 'charge', 'Ask')
  })
  await api.activity.getWebPushKey({})
  await enable(owner, 'owner')

  async function enable(actor: Actor, device: string): Promise<void> {
    const { endpoint, keys } = service.browser(device)
    await browser(actor, async (page) => {
      expect((await page.goto('/'))?.status()).toBe(200)
      await page.getByRole('button', { name: /^Open account menu for / }).click()
      const csrf = await page.locator('form[action="/logout"] input[name="csrf"]').inputValue()
      const status = await page.evaluate(
        async (form) => {
          const response = await fetch('/notifications/web-push', {
            method: 'POST',
            body: new URLSearchParams(form),
          })
          return response.status
        },
        { csrf, intent: 'register', endpoint, ...keys },
      )
      expect(status).toBe(204)
    })
  }

  async function member(label: string, role: WorkspaceRole): Promise<Actor> {
    const user = await newUser(context, label, true, undefined, target)
    const actor = await loginActor(context, user, target)
    await api.memberships.createWorkspaceMembership({
      parent: name,
      email: actor.email,
      role,
      requestId: crypto.randomUUID(),
    })
    await enable(actor, label)
    return actor
  }

  async function changeRole(actor: Actor, role: WorkspaceRole): Promise<void> {
    const current = await api.memberships.getWorkspaceMembership({
      name: `${name}/memberships/${actor.userId}`,
    })
    await api.memberships.updateWorkspaceMembership({
      membership: { name: current.name, etag: current.etag, role },
      updateMask: { paths: ['role'] },
    })
  }

  /** Starts a Run and returns its name. Without a credential the Owner invokes it. */
  let sentAt = 0
  async function start(program: string, accessToken?: string): Promise<string> {
    let run = ''
    await browser(owner, async (page) => {
      const runner = programRunner(page, target, workspace, {
        // This scenario's own stack issues the Owner's token, not the suite's.
        accessToken: accessToken ?? (await mcpToken(page, workspace, target)),
        taskIntent: 'Private intent',
        waitMs: 1,
      })
      sentAt = Date.now()
      const started = await runner.exec(program)
      expect(started.isError).not.toBe(true)
      run = `${name}/runs/${started.structuredContent.run_id}`
    })
    return run
  }

  /** The Agent asks for `count` approvals in one Run. */
  function ask(count = 1): Promise<string> {
    return start(charge(count), agent.credential)
  }

  /** The Owner's own Run, which asks for one approval unless given another program. */
  function askOwn(program = charge(1)): Promise<string> {
    return start(program)
  }

  return {
    owner,
    api,
    target,
    service,
    name,
    workspace,
    browser,
    member,
    changeRole,
    enable,
    ask,
    askOwn,
    /** When the last Run's program was sent: no request of that Run is older. */
    sentAt: () => sentAt,
  }
}

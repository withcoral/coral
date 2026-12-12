import { request, type IncomingMessage } from 'node:http'
import { createInterface } from 'node:readline'
import { expect, test } from 'vitest'
import { withBrowserSession } from '../../support/browser-session.ts'
import { openApiDocument } from '../../support/provider-fixtures.ts'
import {
  createWorkspace,
  pausedForApproval,
  programRunner,
  publishWorkspaceProvider,
} from '../../support/providers.ts'

// A separate loopback reader has no browser cookies. Node's HTTP client also
// lets the test send a Host that differs from the address it connected to.
function connect(baseURL: string, headers: Record<string, string>, signal: AbortSignal) {
  return new Promise<IncomingMessage>((resolve, reject) => {
    request(`${baseURL}/activity/notifications`, { method: 'POST', headers, signal }, resolve)
      .on('error', reject)
      .end()
  })
}

async function* lists(origin: string, workspace: string, signal: AbortSignal) {
  const response = await connect(origin, { origin }, signal)
  try {
    expect(response.statusCode).toBe(200)
    expect(response.headers['content-type']).toContain('text/event-stream')
    for await (const line of createInterface({ input: response })) {
      if (!line.startsWith('data: ')) continue
      const event = JSON.parse(line.slice(6))
      if (event.kind === 'heartbeat') continue
      expect(event.kind).toBe('notifications')
      yield event.notifications.filter((item: { actionPath: string }) =>
        item.actionPath.startsWith(`/workspaces/${workspace}/`),
      )
    }
  } finally {
    response.destroy()
  }
}

test('Only a local reader can follow and reconnect to the Owner’s current notifications', async (context) => {
  await withBrowserSession(context, async ({ page, target, step }) => {
    const origin = target.baseURL
    const workspace = await createWorkspace(undefined, 'Local notifications')
    await step('Reject a foreign Host and a foreign or missing Origin', async () => {
      for (const [headers, status] of [
        [{ host: 'foreign.test', origin: 'http://foreign.test' }, 421],
        [{ origin: 'https://foreign.test' }, 403],
        [{}, 403],
      ] as const) {
        const response = await connect(origin, headers, context.signal)
        response.destroy()
        expect(response.statusCode).toBe(status)
      }
    })
    await publishWorkspaceProvider(
      undefined,
      `workspaces/${workspace}`,
      openApiDocument('Mail', { send: { summary: 'Send mail', method: 'post' } }, {}),
      'mail',
    )
    const initial = lists(origin, workspace, context.signal)
    const reconnected = lists(origin, workspace, context.signal)
    try {
      await step('Read the full list, then follow an approval to its review', async () => {
        expect((await initial.next()).value).toEqual([])
        const runner = programRunner(page, target, workspace, { waitMs: 1000 })
        const paused = await pausedForApproval(
          runner,
          'return await coral.providers.mail.send({});',
        )
        const approval = paused.required_actions[0]
        const current = (await initial.next()).value
        expect(current).toEqual([
          {
            id: `${workspace}/approval/${approval.request_id}`,
            title: expect.any(String),
            body: expect.any(String),
            actionPath: new URL(approval.url).pathname,
            delaySeconds: expect.any(Number),
          },
        ])
        await initial.return(undefined)
        expect((await reconnected.next()).value).toEqual(current)
        expect((await page.goto(current[0].actionPath))?.status()).toBe(200)
      })
      await step('Decline the approval and see it leave the list', async () => {
        const review = page.getByRole('region', { name: /^Review .*mail\.send$/ })
        await review.getByRole('button', { name: 'Decline', exact: true }).click()
        await review.getByText('Declined', { exact: true }).waitFor()
        expect((await reconnected.next()).value).toEqual([])
      })
    } finally {
      await initial.return(undefined)
      await reconnected.return(undefined)
    }
  })
})

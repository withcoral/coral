import { createServer } from 'node:http'
import { setTimeout as sleep } from 'node:timers/promises'
import { expect, inject, test } from 'vitest'
import { authenticatedTarget, signIn } from '../../support/actors.ts'
import { withBrowserSession } from '../../support/browser-session.ts'
import { changeInstall } from '../../support/install-change.ts'
import { listen, openApiDocument } from '../../support/provider-fixtures.ts'
import {
  addProviderFromFile,
  createWorkspaceViaUi,
  programRunner,
  type RunUpdate,
} from '../../support/providers.ts'

import { installJourney } from './journey.ts'

// An upgrade rehearsal: the host installed an earlier chart, and upgrades it
// to this run's chart when asked, as a customer would with `helm upgrade
// --wait`. Every pod rolls. While it does, requests keep reaching Reef and
// the MCP endpoint, and a Run keeps calling a provider, so that each pod's
// stop is one a user would see: a Coral Instance's drain, Reef's, and a Run
// Executor's, which must finish the Run it holds.
const { upgradeFrom } = inject('reel')

test.skipIf(!upgradeFrom)(
  'An Install upgrades under load with no failed request and no lost Run, then rolls back, and works after each',
  { timeout: 60 * 60_000 },
  async (context) => {
    await installJourney(context, `Install journey on ${upgradeFrom}`)

    const { owner } = authenticatedTarget().authentication
    // The Run ends once the upgrade is done, or after 4 minutes: within its
    // own 15-minute deadline, and within the 5 minutes an older chart gives
    // a stopping Run Executor, which keeps the old pod's grace period.
    let upgraded = false
    let started = Infinity
    const upstream = await listen(
      context,
      createServer((request, response) => {
        if (request.method !== 'GET' || request.url !== '/getProgress') {
          response.writeHead(404).end()
          return
        }
        // About one call a second, so the Run spans the upgrade without
        // flooding the provider.
        setTimeout(() => {
          response
            .writeHead(200, { 'content-type': 'application/json' })
            .end(JSON.stringify({ done: upgraded || Date.now() - started > 4 * 60_000 }))
        }, 1000)
      }),
    )
    await withBrowserSession(
      context,
      async ({ page, target, step }) => {
        let workspace = ''
        let runner: ReturnType<typeof programRunner> | undefined
        let update: RunUpdate | undefined
        await step('Sign in, and add a provider that reports the upgrade', async () => {
          await signIn(page, owner)
          workspace = await createWorkspaceViaUi(page, `Upgrade ${crypto.randomUUID()}`)
          await addProviderFromFile(
            page,
            workspace,
            openApiDocument(
              'Progress',
              { getProgress: { summary: 'Read whether the upgrade is done' } },
              { server: upstream.origin },
            ),
            'progress',
          )
        })
        await step('Start a run that calls the provider until the upgrade is done', async () => {
          runner = programRunner(page, target, workspace)
          started = Date.now()
          const execed = await runner.exec(
            'let calls = 0;\n' +
              'while (!(await coral.providers.progress.getProgress()).data.done) calls++;\n' +
              'return calls;',
          )
          expect(execed.isError).not.toBe(true)
          update = execed.structuredContent
          expect(update.state).toBe('running')
        })
        await step('Upgrade the chart while requests keep coming', async () => {
          const mcp = programRunner(page, target, workspace)
          const load = sendRequests(async () => {
            const home = await page.request.get(target.baseURL, { timeout: 30_000 })
            if (!home.ok()) {
              // Its body tells Reef's own page from an Envoy reply, such as
              // "no healthy upstream"; the proxies' logs tell which Envoy.
              const headers = home.headers()
              const body = (await home.text().catch(() => '')).slice(0, 160)
              throw new Error(
                `${home.status()} from server=${headers.server ?? '-'} via=${headers.via ?? '-'}: ${JSON.stringify(body)}`,
              )
            }
            await mcp.listTools()
          })
          try {
            await changeInstall('upgrade')
            // The Run may end now, so that its old Run Executor can stop,
            // and the load goes on until every old pod has.
            upgraded = true
            await changeInstall('settle')
          } finally {
            upgraded = true
            await load.stop()
          }
          expect(load.failures, 'requests that failed during the upgrade').toEqual([])
          expect(load.sent).toBeGreaterThan(0)
        })
        await step('The run finishes', async () => {
          const until = Date.now() + 10 * 60_000
          while ((update!.state === 'running' || update!.has_more) && Date.now() < until)
            update = (await runner!.wait(update!)).structuredContent
          expect(update!.state, JSON.stringify(update!.failure)).toBe('succeeded')
          expect(update!.final_value).toMatchObject({ kind: 'value' })
        })
      },
      { actor: owner.label, label: 'Upgrade under load', purpose: 'interaction' },
    )

    await installJourney(context, 'Install journey after the upgrade')
    await changeInstall('rollback')
    await installJourney(context, 'Install journey after the rollback')
  },
)

/**
 * Sends `request` again and again, two at a time, until stopped, and keeps
 * each failure with when it happened.
 */
function sendRequests(request: () => Promise<void>) {
  const stopping = new AbortController()
  let sent = 0
  const failures: string[] = []
  const started = Date.now()
  const loop = async () => {
    while (!stopping.signal.aborted) {
      sent++
      try {
        await request()
      } catch (error) {
        failures.push(`after ${Math.round((Date.now() - started) / 1000)} s: ${String(error)}`)
      }
      await sleep(250)
    }
  }
  const loops = [loop(), loop()]
  return {
    get sent() {
      return sent
    },
    failures,
    async stop() {
      stopping.abort()
      await Promise.all(loops)
    },
  }
}

import type { Page } from 'playwright'
import { expect, test } from 'vitest'
import {
  authenticatedTarget,
  loginActor,
  mcpToken,
  withOwnerSession,
} from '../../../support/actors.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { managementClients } from '../../../support/management.ts'
import {
  addProviderFromFile,
  breadcrumb,
  createWorkspace,
  observeRun,
  programRunner,
  setToolPolicy,
} from '../../../support/providers.ts'
import { openApiDocument } from '../../../support/provider-fixtures.ts'
import { shownPayload } from '../../../support/payloads.ts'
import { openCreateWorkspace } from '../../../support/sidebar.ts'

/** The Activity list anchored at `record` in `run` of `task`, with nothing selected. */
function revealedAt(task: string, run: string, record: string) {
  const query = new URLSearchParams({ anchor: task, tree: '1' })
  query.append('expand', task)
  query.append('expand', run)
  query.set(`anchor.${task}`, run)
  query.set(`anchor.${run}`, record)
  return `/${task.split('/tasks/')[0]}/activity?${query}`
}

/**
 * Waits until the selected discovery Run's return value, the description its Program read
 * with `coral.search` then, shows the recorded source that holds `marker`.
 */
async function openRecordedSource(page: Page, marker: string) {
  await shownPayload(
    page.getByRole('dialog').getByRole('region', { name: 'Return value', exact: true }),
    marker,
  ).waitFor()
}

test('Activity keeps one hierarchy, exact retained evidence, and narrow-screen reading position', async (context) => {
  const actor = await loginActor(context, authenticatedTarget().authentication.owner)
  await withBrowserSession(
    context,
    async ({ page, target, step }) => {
      let first = ''
      const firstName = `Activity first ${crypto.randomUUID()}`
      let second = ''
      let task = ''
      let run = ''
      const intent = `Shared activity goal ${crypto.randomUUID()}`
      const original = 'function snapshot() { return "historical-source-249"; }'
      const replacement = 'function snapshot() { return "replacement-source-249"; }'
      const scrollFillers = 44
      await step('Land on Overview and keep workspace administration reachable', async () => {
        first = await createWorkspace(actor.accessToken, firstName)
        await page.goto('/')
        await breadcrumb(page, 'Overview').waitFor()
        // This Owner is shared, so home may open any of its Workspaces' Overview.
        const landing = new URL(page.url()).pathname
        expect(landing).toMatch(/^\/workspaces\/[^/]+$/)
        expect(
          await page
            .getByRole('navigation', { name: 'Coral', exact: true })
            .getByRole('link', { name: 'Overview', exact: true })
            .getAttribute('aria-current'),
        ).toBe('page')
        await openCreateWorkspace(page)
        await page.getByRole('dialog', { name: 'Create workspace', exact: true }).waitFor()
        await page.keyboard.press('Escape')
        await page.getByRole('dialog').waitFor({ state: 'detached' })
        expect(new URL(page.url()).pathname).toBe(landing)
      })
      await step(
        'Record discovery and an accepted Run before changing the current private tool',
        async () => {
          const execute = programRunner(page, target, first, {
            accessToken: await mcpToken(page, first),
            taskIntent: intent,
          })
          expect(
            (
              await execute.addCustomTool(
                'history.snapshot',
                'Retained history fixture',
                original,
                'snapshot',
              )
            ).isError,
          ).not.toBe(true)
          expect((await execute.describe('coral.private.history.snapshot')).isError).not.toBe(true)
          const observed = await observeRun(
            execute,
            await execute.exec(
              'for (let i = 0; i < 30; i++) coral.emit({i}); return coral.private.history.snapshot();',
            ),
          )
          run = observed.update.run_id
          task = execute.taskId()
          expect(
            (
              await execute.updateCustomTool(
                'history.snapshot',
                'Changed current private tool',
                replacement,
                'snapshot',
              )
            ).isError,
          ).not.toBe(true)
          const rejected = await execute.exec('return { invalid syntax;')
          expect(rejected.isError).toBe(true)
          // Rejected submissions fill the waterfall without starting Runs. The last
          // discovery still records the replacement source at the bottom of the Task.
          for (let index = 0; index < scrollFillers; index++) {
            const filler = await execute.callTool('exec', {
              task_id: task,
              intent: `History scroll fixture ${index + 1}`,
              program: 'return { invalid syntax;',
            })
            expect(filler.error).toBeUndefined()
            expect(filler.result?.isError).toBe(true)
          }
          expect((await execute.describe('coral.private.history.snapshot')).isError).not.toBe(true)
          expect((await execute.endTask('failure', 'No invoice export tool 🪸')).isError).not.toBe(
            true,
          )
          expect((await execute.endTask('success', 'Must not replace feedback')).isError).not.toBe(
            true,
          )
          second = await createWorkspace(
            actor.accessToken,
            `Activity second ${crypto.randomUUID()}`,
          )
          const other = programRunner(page, target, second, {
            accessToken: await mcpToken(page, second),
            taskIntent: intent,
          })
          await observeRun(other, await other.exec('return "second-workspace";'))
        },
      )
      await step(
        'Browse each workspace’s equal-intent goal separately without preloading its source',
        async () => {
          await page.goto(`/workspaces/${first}/activity`)
          await breadcrumb(page, 'Activity').waitFor()
          // Activity sits in its workspace, like the workspace's other pages.
          expect(
            await breadcrumb(page).getByRole('listitem', { includeHidden: true }).allInnerTexts(),
          ).toEqual([firstName, 'Activity'])
          expect(await page.getByRole('button', { name: 'Workspace scope' }).count()).toBe(0)
          const heading = await breadcrumb(page).boundingBox()
          const tableBounds = await page
            .getByRole('table', { name: 'Tasks and runs', exact: true })
            .boundingBox()
          expect(tableBounds!.x).toBe(heading!.x)
          expect(tableBounds!.y).toBeGreaterThan(heading!.y + heading!.height)
          await page.getByRole('heading', { name: 'Your recent activity', exact: true }).waitFor()
          expect(
            await page.getByRole('navigation', { name: 'Activity scope', exact: true }).count(),
          ).toBe(0)
          expect(await page.getByRole('link', { name: /^Scope to / }).count()).toBe(0)
          expect(await page.getByRole('link', { name: 'all', exact: true }).count()).toBe(0)
          // The other workspace's goal has the same intent but belongs to its own Activity.
          const roots = page.getByRole('table', { name: 'Tasks and runs', exact: true })
          expect(await roots.getByRole('link', { name: intent, exact: true }).count()).toBe(1)
          expect(await roots.getByRole('columnheader').allInnerTexts()).toEqual([
            'UTC',
            'RECORD',
            'DUR',
            'CONTEXT',
          ])
          // A goal picked in the list heads its waterfall in the drawer, on one time axis.
          expect(await page.getByRole('dialog').count()).toBe(0)
          await roots.getByRole('link', { name: intent, exact: true }).click()
          await page
            .getByRole('dialog', { name: 'Task activity', exact: true })
            .getByRole('heading', { name: intent, exact: true })
            .waitFor()
          await page.getByRole('radio', { name: 'Call time', exact: true }).waitFor()
          expect(await page.content()).not.toContain('historical-source-249')
          expect(await page.content()).not.toContain('replacement-source-249')
          expect(
            await page.getByRole('table', { name: 'Activity records', exact: true }).innerText(),
          ).not.toContain('No invoice export tool')
          await page.goto(`/workspaces/${second}/activity`)
          await breadcrumb(page, 'Activity').waitFor()
          expect(await roots.getByRole('link', { name: intent, exact: true }).count()).toBe(1)
          expect(await page.content()).not.toContain('historical-source-249')
        },
      )
      await step(
        'Read completion feedback in the exact goal header, not the waterfall',
        async () => {
          await page.goto(
            `/workspaces/${first}/activity?record=${encodeURIComponent(`workspaces/${first}/tasks/${task}`)}`,
          )
          const taskHeader = page.getByRole('region', { name: 'Task', exact: true })
          await taskHeader.getByText('No invoice export tool 🪸', { exact: true }).waitFor()
          await page
            .getByRole('dialog', { name: 'Task activity', exact: true })
            .getByRole('img', { name: 'failure', exact: true })
            .waitFor()
          expect(await page.content()).not.toContain('Must not replace feedback')
          expect(
            await page
              .getByRole('table', { name: 'Activity records', includeHidden: true })
              .innerText(),
          ).not.toContain('No invoice export tool')
        },
      )
      await step('Inspect the recorded description instead of today’s private tool', async () => {
        await page.goto(
          `/workspaces/${first}/activity?${new URLSearchParams({ expand: `workspaces/${first}/tasks/${task}` })}`,
        )
        await page.getByRole('link', { name: 'Find tools', exact: true }).first().click()
        await openRecordedSource(page, 'historical-source-249')
        expect(await page.content()).not.toContain('replacement-source-249')
        // The row states its exact outcome in its description; it keeps no duplicate title.
        const rejectedRows = page
          .getByRole('row', { includeHidden: true })
          .and(page.locator('[aria-description="rejected"]'))
        const rejectedRow = rejectedRows.filter({
          has: page.getByRole('link', {
            name: 'Call one Tool',
            exact: true,
            includeHidden: true,
          }),
        })
        await rejectedRow.waitFor()
        expect(await rejectedRows.count()).toBe(scrollFillers + 1)
        expect(await rejectedRow.getAttribute('aria-description')).toBe('rejected')
        expect(await rejectedRow.getAttribute('title')).toBeNull()
        expect(
          await page.getByRole('button', { name: 'Copy record link', exact: true }).count(),
        ).toBe(0)
      })
      await step(
        'Close detail and use browser navigation without losing the workspace or expansion',
        async () => {
          expect(new URL(page.url()).pathname).toBe(`/workspaces/${first}/activity`)
          expect(new URL(page.url()).searchParams.getAll('expand')).toContain(
            `workspaces/${first}/tasks/${task}`,
          )
          await page.getByRole('button', { name: 'Close details', exact: true }).click()
          await page.waitForURL((url) => !url.searchParams.has('record'))
          // The address changes first; the detail keeps its evidence while it exits.
          await page
            .getByRole('region', { name: 'Activity details', exact: true })
            .waitFor({ state: 'detached' })
          expect(await page.content()).not.toContain('historical-source-249')
          await page.goBack()
          await openRecordedSource(page, 'historical-source-249')
        },
      )
      await step(
        'Close narrow details onto the same continuous history, as far down as they left it',
        async () => {
          await page.setViewportSize({ width: 390, height: 844 })
          await page.goto(
            `/workspaces/${first}/activity?${new URLSearchParams({ expand: `workspaces/${first}/tasks/${task}` })}`,
          )
          const list = page.getByRole('table', {
            name: 'Activity records',
            exact: true,
            includeHidden: true,
          })
          expect(
            await page.getByRole('link', { name: /^(Next|Previous|First) records$/ }).count(),
          ).toBe(0)
          const overflowingAncestors = await list.evaluate((element) => {
            const overflowing = []
            for (
              let ancestor = element.parentElement;
              ancestor;
              ancestor = ancestor.parentElement
            ) {
              if (ancestor.scrollHeight > ancestor.clientHeight + 1) {
                overflowing.push(ancestor.tagName)
              }
            }
            return overflowing
          })
          expect(overflowingAncestors).toEqual([])
          // The waterfall reads the rest of the Task in the background. Read a position only
          // once it holds every record.
          await page
            .getByText(/^Loading records… \d/)
            .waitFor({ state: 'detached', timeout: 30_000 })
          // The Task's drawer slides in as the page opens. A click on a link that still moves
          // makes Playwright scroll the link to the foot of the list first. That moves the
          // list before the record opens, and the list's horizontal scrollbar takes the click.
          // A cancelled slide rejects `finished` and another can start, so check until none runs.
          await page
            .getByRole('dialog', { name: 'Task activity', exact: true })
            .evaluate(async (drawer) => {
              for (;;) {
                const running = drawer
                  .getAnimations()
                  .filter((animation) => animation.playState !== 'finished')
                if (running.length === 0) return
                await Promise.allSettled(running.map((animation) => animation.finished))
              }
            })
          const selectedLink = list.getByRole('link', { name: 'Find tools', exact: true }).last()
          const scrollTop = () => list.evaluate((element) => element.scrollTop)
          const end = () => list.evaluate((element) => element.scrollHeight - element.clientHeight)
          // Whether the link's centre takes a click, under no heading and no scroll bar.
          const shown = () =>
            selectedLink.evaluate((link) => {
              const box = link.getBoundingClientRect()
              const hit = document.elementFromPoint(box.x + box.width / 2, box.y + box.height / 2)
              return hit === link || Boolean(hit && link.contains(hit))
            })
          // The record's row sits near the Task's end. Showing it 20 px above the list's foot
          // keeps it clear of the sideways scroll bar, so the click scrolls nothing. It also
          // leaves the list 20 px short of its end, so a list that goes back on close shows.
          await selectedLink.evaluate((link) => link.scrollIntoView({ block: 'end' }))
          await list.evaluate((element) => {
            element.scrollTop += 20
          })
          await expect.poll(shown).toBe(true)
          const before = await scrollTop()
          const fullHeightEnd = await end()
          expect(before).toBeLessThan(fullHeightEnd - 1)
          await selectedLink.click()
          await openRecordedSource(page, 'replacement-source-249')
          await page.getByRole('region', { name: 'Activity details' }).waitFor()
          expect(await list.isVisible()).toBe(true)
          // The details take the lower part of the screen, so the list moves the row up, past
          // where the list ends at full height.
          await expect.poll(scrollTop).toBeGreaterThan(fullHeightEnd + 1)
          await page.getByRole('button', { name: 'Close details', exact: true }).click()
          await list.waitFor({ state: 'visible' })
          await page
            .getByRole('region', { name: 'Activity details', exact: true })
            .waitFor({ state: 'detached' })
          // At full height again, the list stays as far down as its end allows.
          await expect
            .poll(async () => (await end()) - (await scrollTop()), {
              message: 'Pixels the list stops short of its end',
              timeout: 10_000,
            })
            .toBeLessThan(2)
          await expect.poll(shown).toBe(true)
          expect(new URL(page.url()).searchParams.getAll('expand')).toContain(
            `workspaces/${first}/tasks/${task}`,
          )
          await page.setViewportSize({ width: 1440, height: 900 })
        },
      )
      await step('Reveal an exact emission beyond the first child page', async () => {
        const selected = `workspaces/${first}/runs/${run}/events/31`
        await page.goto(`/workspaces/${first}/activity?record=${encodeURIComponent(selected)}`)
        const table = page.getByRole('table', {
          name: 'Activity records',
          exact: true,
          includeHidden: true,
        })
        await table
          .getByRole('link', { name: 'emission #31', exact: true, includeHidden: true })
          .waitFor()
        await shownPayload(page, '29').waitFor()
        // The list anchored at the emission, as Activity reveals a record, opens the
        // Task's drawer with no record's details.
        await page.goto(
          revealedAt(
            `workspaces/${first}/tasks/${task}`,
            `workspaces/${first}/runs/${run}`,
            selected,
          ),
        )
        await page.waitForURL(
          (url) => url.searchParams.get(`anchor.workspaces/${first}/runs/${run}`) === selected,
        )
        await page.getByRole('dialog', { name: 'Task activity', exact: true }).waitFor()
        await page
          .getByRole('region', { name: 'Activity details', exact: true })
          .waitFor({ state: 'hidden' })
        // With no record selected, no row outside the page shows, so the link
        // below is the revealed page's own row.
        await page
          .getByText('Outside this workspace or page:', { exact: true })
          .waitFor({ state: 'detached' })
        await table.getByRole('link', { name: 'emission #31', exact: true }).waitFor()
        expect(new URL(page.url()).searchParams.has('scope')).toBe(false)
        expect(new URL(page.url()).searchParams.has('record')).toBe(false)
        expect(new URL(page.url()).searchParams.get('anchor')).toBe(
          `workspaces/${first}/tasks/${task}`,
        )
        expect(new URL(page.url()).searchParams.get(`anchor.workspaces/${first}/runs/${run}`)).toBe(
          selected,
        )
        // The waterfall reads the whole Run in the background, so the Run's first emission
        // is a mark on its row too, with no scrolling to load it.
        await table
          .getByRole('link', { name: 'emission #2', exact: true })
          .waitFor({ timeout: 15_000 })
        expect(
          await table.getByRole('link', { name: 'execution accepted', exact: true }).count(),
        ).toBe(0)
        expect(
          await table.getByRole('link', { name: 'execution ended', exact: true }).count(),
        ).toBe(0)
        // The Run's panel shows its return value, so the table neither marks nor repeats it.
        expect(await table.getByRole('img', { name: 'return value', exact: true }).count()).toBe(0)
        expect(await table.getByRole('link', { name: 'return value', exact: true }).count()).toBe(0)
        await table
          .locator(`[data-record-key="workspaces/${first}/runs/${run}"]`)
          .locator('[data-record-link]')
          .click()
        // The Run returns the snapshot's own value, and its panel counts it as its own share.
        await shownPayload(page, 'historical-source-249').waitFor()
        await page
          .getByRole('region', { name: 'Agent context', exact: true })
          .locator('div', { has: page.getByText('Return value sent', { exact: true }) })
          .getByText('23 B', { exact: true })
          .waitFor()
        await page.getByRole('button', { name: 'Close details', exact: true }).click()
        await page.waitForURL((url) => !url.searchParams.has('record'))
      })
      await step('Open a stable Run link in its workspace', async () => {
        await page.goto(`/workspaces/${first}/runs/${run}`)
        // A Run panel leads with its timing; it keeps no source or snapshots.
        const started = page
          .getByRole('region', { name: 'Activity details', exact: true })
          .getByText('Started', { exact: true })
        await started.waitFor()
        // A Run page sits in its workspace, like the workspace's other pages.
        expect(
          await page
            .getByRole('navigation', { name: 'breadcrumb', exact: true, includeHidden: true })
            .getByRole('listitem', { includeHidden: true })
            .allInnerTexts(),
        ).toEqual([firstName, 'Activity'])
        expect(await page.content()).not.toContain('replacement-source-249')
        await page.setViewportSize({ width: 390, height: 844 })
        await started.waitFor()
      })
    },
    { actor: actor.label, storageState: actor.storageState },
  )
})

test('Activity shows exact Invocation evidence and keeps the history of a removed Agent', async (context) => {
  await withOwnerSession(context, async ({ page, target, actor, step }) => {
    const api = managementClients(actor.accessToken)
    const workspaceName = `Activity evidence ${crypto.randomUUID()}`
    const workspace = await createWorkspace(actor.accessToken, workspaceName)
    const accessToken = await mcpToken(page, workspace)
    // Keep unrelated history in the list so the Invocation's byte totals cannot
    // pass when Reef applies them to every Task.
    const earlier = programRunner(page, target, workspace, {
      accessToken,
      taskIntent: 'Previously completed history',
    })
    await observeRun(earlier, await earlier.exec('return "earlier history";'))

    await step('Inspect a real Invocation without preloading its logical arguments', async () => {
      await page.setViewportSize({ width: 1440, height: 900 })
      const providerPath = await addProviderFromFile(
        page,
        workspace,
        openApiDocument(
          'History fixture',
          { lookup: { summary: 'Read one item' } },
          { server: 'https://history-fixture.invalid' },
        ),
        'historyFixture',
      )
      expect((await page.goto(providerPath))?.status()).toBe(200)
      await setToolPolicy(page, 'lookup', 'Block')
      const execute = programRunner(page, target, workspace, {
        accessToken,
        taskIntent: `Inspect an invocation ${crypto.randomUUID()}`,
      })
      const observed = await observeRun(
        execute,
        await execute.exec(
          'try { await coral.providers.historyFixture.lookup({ marker: "exact-arguments-249" }); } catch (error) { return error.code; }',
        ),
      )
      expect(observed.update.final_value).toEqual({
        kind: 'value',
        value: 'tool_disabled',
      })
      const tree = new URLSearchParams()
      tree.append('expand', `workspaces/${workspace}/tasks/${execute.taskId()}`)
      tree.append('expand', `workspaces/${workspace}/runs/${observed.update.run_id}`)
      expect((await page.goto(`/workspaces/${workspace}/activity?${tree}`))?.status()).toBe(200)
      expect(await page.content()).not.toContain('exact-arguments-249')
      const toolLink = page
        .getByRole('table', { name: 'Activity records', exact: true })
        .getByRole('link', {
          name: 'History fixture lookup',
          exact: true,
        })
      const table = page.getByRole('table', { name: 'Activity records', exact: true })
      // The Run returns only the failure code, so its context is that code's JSON: on the
      // Task in the root list and its header, and the Run, and on no row of its own.
      const added = `${JSON.stringify('tool_disabled').length} B added`
      expect(
        await page
          .getByRole('table', { name: 'Tasks and runs', exact: true })
          .getByLabel(added, { exact: true })
          .count(),
      ).toBe(1)
      expect(
        await page
          .getByRole('region', { name: 'Task', exact: true })
          .getByLabel(added, { exact: true })
          .count(),
      ).toBe(1)
      expect(await table.getByLabel(added, { exact: true }).count()).toBe(1)
      expect(await table.getByLabel('No net context change', { exact: true }).count()).toBe(1)
      await toolLink.click()
      // The one scalar argument shows under its own field, with its exact JSON spelling.
      // The program beside it spells the same token, so read the record's own detail.
      await page
        .getByRole('region', { name: 'Selected record', exact: true })
        .getByText('"exact-arguments-249"', { exact: true })
        .waitFor()
      await page.getByText('Coral failure: tool_disabled', { exact: true }).waitFor()
    })
    await step(
      'Keep Agent list context and retained history after removing its Registration',
      async () => {
        const issued = await api.agents.createAgent({
          parent: `workspaces/${workspace}`,
          displayName: 'History worker',
          requestId: crypto.randomUUID(),
        })
        const name = issued.agent!.name
        const execute = programRunner(page, target, workspace, {
          accessToken: issued.credential,
          taskIntent: `Agent history ${crypto.randomUUID()}`,
        })
        const observed = await observeRun(
          execute,
          await execute.exec('return "retained-agent-output";'),
        )
        const runName = `workspaces/${workspace}/runs/${observed.update.run_id}`
        const taskName = `workspaces/${workspace}/tasks/${execute.taskId()}`
        expect((await page.goto(`/${name}?expand=${encodeURIComponent(taskName)}`))?.status()).toBe(
          200,
        )
        await page.getByRole('link', { name: 'Call one Tool', exact: true }).click()
        await page.waitForURL((url) => url.searchParams.get('record') === runName)
        expect(new URL(page.url()).pathname).toBe(`/${name}`)
        await page.getByRole('button', { name: 'Close details', exact: true }).click()
        await page.waitForURL((url) => !url.searchParams.has('record'))
        await api.agents.deleteAgent({ name, etag: issued.agent!.etag })
        expect((await page.reload())?.status()).toBe(200)
        await page
          .getByText('This agent cannot start new work', {
            exact: true,
          })
          .waitFor()
        await page.getByRole('link', { name: 'Call one Tool', exact: true }).click()
        await shownPayload(page, 'retained-agent-output').waitFor()
        expect(
          await page
            .getByRole('navigation', { name: 'breadcrumb', exact: true, includeHidden: true })
            .getByRole('listitem', { includeHidden: true })
            .allInnerTexts(),
        ).toEqual([workspaceName, 'Agents', 'History worker'])
        expect(await page.content()).not.toContain(issued.credential)
        expect((await page.goto(`/${runName}?tree=1`))?.status()).toBe(200)
        await shownPayload(page, 'retained-agent-output').waitFor()
      },
    )
  })
})

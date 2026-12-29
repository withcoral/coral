import { expect, test } from 'vitest'
import { withBrowserSession } from '../../support/browser-session.ts'
import { managementClients } from '../../support/management.ts'
import { openApiDocument } from '../../support/provider-fixtures.ts'
import { addProviderFromFile, programRunner, observeRun } from '../../support/providers.ts'
import { shownPayload } from '../../support/payloads.ts'

test('Local activity streams new records without a sign-in ceremony or a load button', async (context) => {
  const api = managementClients()
  const workspace = await api.workspaces.createWorkspace({
    displayName: 'Local live activity',
    requestId: crypto.randomUUID(),
  })
  await withBrowserSession(context, async ({ page, target, step }) => {
    const id = workspace.name.split('/')[1]
    const first = programRunner(page, target, id, { taskIntent: 'First local goal' })
    const accepted = await observeRun(first, await first.exec('return "local-live-value";'))
    expect((await first.endTask('success', 'Local completion 🪸')).isError).not.toBe(true)
    await step('Read exact retained output through local observation', async () => {
      const streams = Promise.all(
        ['count', 'observe'].map((name) =>
          page.waitForResponse(
            (response) => new URL(response.url()).pathname === `/activity/${name}`,
          ),
        ),
      )
      await page.goto(`/${workspace.name}/runs/${accepted.update.run_id}`)
      for (const response of await streams) {
        expect(response.status()).toBe(200)
        expect(response.headers()['content-type']).toContain('text/event-stream')
      }
      await shownPayload(page, 'local-live-value').waitFor()
      const second = programRunner(page, target, id, { taskIntent: 'Second local goal' })
      await observeRun(second, await second.exec('return 42;'))
      await page
        .getByRole('link', { name: 'Second local goal', exact: true, includeHidden: true })
        .waitFor({ timeout: 10_000 })
      expect(await page.getByRole('dialog').count()).toBe(1)
      expect(await page.getByText('Second local goal', { exact: true }).count()).toBe(1)
      await page.getByRole('button', { name: 'Close details', exact: true }).click()
      await page.waitForURL((url) => url.pathname === `/${workspace.name}/activity`)
      // The address changes first; the detail keeps its record while it exits.
      await page
        .getByRole('region', { name: 'Activity details', exact: true })
        .waitFor({ state: 'detached' })
      expect(
        await page.getByRole('button', { name: 'Load newer records', exact: true }).count(),
      ).toBe(0)
      await page.getByRole('link', { name: 'Second local goal', exact: true }).waitFor()
      // Closing the Run leaves its Task and feedback in the persistent header.
      await page
        .getByRole('region', { name: 'Task', exact: true })
        .getByText('Local completion 🪸', { exact: true })
        .waitFor()
    })
    await step('Resolve local approvals and cancel a Run without a sign-in ceremony', async () => {
      await addProviderFromFile(
        page,
        id,
        openApiDocument('Local actions', { read: { summary: 'Read a value', method: 'post' } }, {}),
        'localActions',
      )
      const runner = programRunner(page, target, id, { waitMs: 1000 })
      for (const decision of ['decline', 'approvals-row', 'cancel']) {
        const waiting = await runner.exec(
          'try { await coral.providers.localActions.read({}); } catch (error) { return error.code; }',
        )
        const run = `${workspace.name}/runs/${waiting.structuredContent.run_id}`
        await expect
          .poll(
            async () =>
              (await api.activity.inspectRun({ name: run, pageSize: 1 })).run?.actionPage?.actions
                .length,
          )
          .toBe(1)
        const observed = await runner.wait(waiting.structuredContent)
        const required = observed.structuredContent.required_actions[0]
        expect(new URL(required.url).pathname).toMatch(
          new RegExp(`^/${workspace.name}/approvals/[^/]+$`),
        )
        expect(Date.parse(required.deadline_at) - Date.now()).toBeGreaterThan(10 * 60_000)
        await page.goto(required.url)
        if (decision === 'approvals-row') {
          // Decide from the Approvals row, without opening the review.
          await page.goto(`/${workspace.name}/approvals`)
          await page
            .getByRole('list', { name: 'Pending approvals', exact: true })
            .getByRole('button', { name: /^Decline: / })
            .click()
          await expect
            .poll(
              async () =>
                (await runner.wait(observed.structuredContent)).structuredContent.final_value,
            )
            .toEqual({ kind: 'value', value: 'approval_declined' })
        } else if (decision === 'decline') {
          const review = page.getByRole('region', { name: /^Review .*localActions\.read$/ })
          await review.getByRole('button', { name: 'Decline', exact: true }).click()
          await review.getByText('Declined', { exact: true }).waitFor()
        } else {
          await page.goto(`/${run}`)
          await page.getByRole('button', { name: 'Cancel run', exact: true }).click()
          await page
            .getByRole('dialog', { name: 'Cancel this run?' })
            .getByRole('button', { name: 'Cancel run', exact: true })
            .click()
          // Run owns a five-second shutdown grace before terminal publication.
          await page
            .getByRole('region', { name: 'Activity details' })
            .locator('header')
            .getByText('canceled', { exact: true })
            .waitFor({ timeout: 10_000 })
        }
        await expect
          .poll(
            async () =>
              (await api.activity.browseRequiredActions({ workspace: workspace.name })).actionCount,
          )
          .toBe(0n)
      }
    })
    await step('Read local completion feedback privately with its goal', async () => {
      await page.goto(
        `/${workspace.name}/activity?record=${encodeURIComponent(`${workspace.name}/tasks/${first.taskId()}`)}`,
      )
      await page.getByText('Local completion 🪸', { exact: true }).waitFor()
      // The icon beside the Task's name, which heads the drawer, states its outcome.
      await page
        .getByRole('dialog', { name: 'Task activity', exact: true })
        .getByRole('img', { name: 'success', exact: true })
        .waitFor()
      // Another goal replaces the persistent header and its feedback. A Run opens its
      // details below; closing them must leave the chosen Task visible.
      const taskFacts = page.getByRole('region', { name: 'Task', exact: true })
      const secondHeading = page
        .getByRole('dialog', { name: 'Task activity' })
        .getByRole('heading', {
          name: 'Second local goal',
          exact: true,
        })
      const detail = page.getByRole('region', { name: 'Activity details', exact: true })
      await page
        .getByRole('table', { name: 'Tasks and runs', exact: true })
        .getByRole('link', { name: 'Second local goal', exact: true })
        .click()
      await secondHeading.waitFor()
      expect(await detail.count()).toBe(0)
      expect(await taskFacts.locator('dt:text-is("Feedback")').count()).toBe(0)
      expect(await page.getByText('Local completion 🪸', { exact: true }).count()).toBe(0)
      await page
        .getByRole('table', { name: 'Activity records', exact: true })
        .locator('[data-record-key*="/runs/"]')
        .getByRole('link')
        .first()
        .click()
      await detail.waitFor()
      await page.getByRole('button', { name: 'Close details', exact: true }).click()
      await page.waitForURL((url) => !url.searchParams.has('record'))
      await detail.waitFor({ state: 'detached' })
      await secondHeading.waitFor()
      expect(await detail.count()).toBe(0)
      expect(await taskFacts.locator('dt:text-is("Feedback")').count()).toBe(0)
      await page
        .getByRole('table', { name: 'Tasks and runs', exact: true })
        .getByRole('link', { name: 'First local goal', exact: true })
        .click()
      await taskFacts.getByText('Local completion 🪸', { exact: true }).waitFor()
      expect(await detail.count()).toBe(0)
    })
  })
})

import { expect, test } from 'vitest'
import { loginActor, mcpToken, authenticatedTarget } from '../../../support/actors.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { createWorkspace, observeRun, programRunner } from '../../../support/providers.ts'

test('The task filter finds an old task by typing, says which run matched, and keeps the open task and the filter in the address', async (context) => {
  const actor = await loginActor(context, authenticatedTarget().authentication.owner)
  await withBrowserSession(
    context,
    async ({ page, target, step }) => {
      // A word no other record of this shared Owner holds.
      const word = `zq${crypto.randomUUID().slice(0, 8)}`
      const workspace = await createWorkspace(actor.accessToken, `Filter ${word}`)
      const accessToken = await mcpToken(page, workspace)
      const runner = (taskIntent: string) =>
        programRunner(page, target, workspace, { accessToken, taskIntent })
      const run = async (execute: ReturnType<typeof runner>, intent: string) =>
        observeRun(execute, await execute.exec('return 1;', intent))
      const rotate = `Rotate the ${word.toUpperCase()} keys`
      const exportRun = `Export ${word} invoices`
      await run(runner(rotate), 'Read the key list')
      const chores = runner('Weekly chores')
      await run(chores, exportRun)
      await run(chores, 'Tidy the archive')
      // More newer tasks than the list loads at once, so both lie past its first page.
      for (let index = 0; index < 25; index += 1)
        await run(runner(`Unrelated work ${index}`), 'Unrelated run')
      const newest = 'Unrelated work 24'

      const table = page.getByRole('table', { name: 'Tasks and runs', exact: true })
      const field = page.getByRole('searchbox', { name: 'Filter tasks', exact: true })
      const heading = (name: string) =>
        page
          .getByRole('dialog', { name: 'Task activity', exact: true })
          .getByRole('heading', { name, exact: true })
      const record = (name: string) => table.getByRole('link', { name, exact: true })
      const address = () => new URL(page.url()).searchParams
      await step('Open Activity, where the old tasks are not loaded', async () => {
        await page.goto(`/workspaces/${workspace}/activity`)
        await record(newest).waitFor()
        expect(await record(rotate).count()).toBe(0)
        await record(newest).click()
        await heading(newest).waitFor()
      })
      await step(
        'Type a word, and see the old tasks that match while the task stays open',
        async () => {
          await field.pressSequentially(word, { delay: 50 })
          await record(newest).waitFor({ state: 'detached' })
          await record(rotate).waitFor()
          await record('Weekly chores').waitFor()
          expect(await record(exportRun).count()).toBe(0)
          await heading(newest).waitFor()
          await page.waitForURL((url) => url.searchParams.get('q') === word)
        },
      )
      await step('See a new task that matches arrive in the filtered list', async () => {
        // The drawer covers the rows, so the pointer reaches them only once it closes.
        await page.getByRole('button', { name: 'Close', exact: true }).click()
        await page.getByRole('dialog').waitFor({ state: 'detached' })
        await run(runner(`Late ${word} follow-up`), 'Read the follow-up')
        await record(`Late ${word} follow-up`).waitFor()
        expect(await record(newest).count()).toBe(0)
      })
      await step('See which run matched in the task’s tooltip, and open the task', async () => {
        await record('Weekly chores').hover()
        const tooltip = page.getByRole('tooltip')
        await tooltip.getByText(exportRun).waitFor()
        await record('Weekly chores').click()
        await heading('Weekly chores').waitFor()
        expect(address().get('q')).toBe(word)
      })
      await step('Reload and keep the filter', async () => {
        await page.reload()
        await expect.poll(() => field.inputValue()).toBe(word)
        await record(rotate).waitFor()
        expect(await record(newest).count()).toBe(0)
      })
      await step('Clear the filter, then go Back to it', async () => {
        await field.fill('')
        await record(newest).waitFor()
        expect(address().has('q')).toBe(false)
        await heading('Weekly chores').waitFor()
        await page.goBack()
        await page.waitForURL((url) => url.searchParams.get('q') === word)
        await record(rotate).waitFor()
        await expect.poll(() => field.inputValue()).toBe(word)
      })
    },
    { actor: actor.label, storageState: actor.storageState },
  )
})

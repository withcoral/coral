import { createServer } from 'node:http'
import { expect, test } from 'vitest'
import { createActors, mcpToken, withOwnerSession } from '../../../support/actors.ts'
import { joinAsOwner, managementClients } from '../../../support/management.ts'
import { listen, openApiDocument } from '../../../support/provider-fixtures.ts'
import {
  addProviderFromFile,
  breadcrumb,
  createWorkspace,
  observeRun,
  programRunner,
} from '../../../support/providers.ts'
import { ToolAccessState } from '../../../generated/coral/management/v1/policy_pb.ts'

const CALL = 'return await coral.providers.approvalsFixture.read();'
const CALL_PATH = 'coral.providers.approvalsFixture.read'

// The real change signal, through Coral's watch and Reef's stream, reaches an open page and the
// sidebar on any other. Lower tests cover the revision and the refresh on either side of that
// connection.
test('A request reaches the sidebar on any page, and a decision on the Approvals page continues the run and moves it to history', async (context) => {
  let calls = 0
  const upstream = await listen(
    context,
    createServer((_request, response) => {
      calls++
      response.writeHead(200, { 'content-type': 'application/json' }).end('{"ok":true}')
    }),
  )
  await withOwnerSession(context, async ({ page, target, actor, step }) => {
    const api = managementClients(actor.accessToken)
    const workspaceName = `Approvals ${crypto.randomUUID()}`
    const workspace = await createWorkspace(actor.accessToken, workspaceName)
    const provider = (
      await addProviderFromFile(
        page,
        workspace,
        openApiDocument(
          'Approvals fixture',
          { read: { summary: 'Read a small response' } },
          { server: upstream.origin },
        ),
        'approvalsFixture',
      )
    ).slice(1)
    const tool = (await api.providers.listTools({ parent: provider })).tools[0].name
    await api.policies.updateToolPolicies({
      parent: provider,
      policies: [{ tool, accessState: ToolAccessState.APPROVAL_REQUIRED }],
    })
    const runner = programRunner(page, target, workspace, {
      accessToken: await mcpToken(page, workspace),
      waitMs: 1,
      taskIntent: 'Approvals goal',
    })
    const rows = page
      .getByRole('list', { name: 'Pending approvals', exact: true })
      .getByRole('listitem')
      // Each request's card, which shows the tool after its provider's logo, not its Call Path.
      .filter({ has: page.getByRole('link', { name: /^Review: / }) })
    const history = page
      .getByRole('table', { name: 'Approval history', exact: true })
      .getByRole('row')
      .filter({ has: page.getByRole('link') })
    /** This Workspace's destinations in the sidebar. */
    const destinations = page
      .getByRole('navigation', { name: 'Coral', exact: true })
      .getByRole('group', { name: workspaceName, exact: true })
    /** A reload clears this mark, so the page proves that it stayed mounted. */
    const stillLoaded = () =>
      page.evaluate(() => (window as { approvalsMark?: boolean }).approvalsMark)

    let agent!: typeof runner

    await step('Open the page with nothing to approve', async () => {
      await page.goto(`/workspaces/${workspace}/approvals`)
      await page.getByRole('button', { name: /^Open account menu for / }).waitFor()
      await page.getByText('Nothing to approve.', { exact: true }).waitFor()
      await page.evaluate(() => {
        ;(window as { approvalsMark?: boolean }).approvalsMark = true
      })
    })

    await step('An Agent request appears, and another owner decides it', async () => {
      const name = `workspaces/${workspace}`
      const { alice } = await createActors(context)
      await joinAsOwner(api, name, alice.userId)
      const issued = await api.agents.createAgent({
        parent: name,
        displayName: 'Approvals worker',
        requestId: crypto.randomUUID(),
      })
      agent = programRunner(page, target, workspace, {
        accessToken: issued.credential,
        waitMs: 1,
        taskIntent: 'Agent goal',
      })
      const asked = await agent.exec(CALL)
      await rows.first().waitFor()
      const otherOwner = managementClients(alice.accessToken)
      const { actions } = await otherOwner.activity.browseRequiredActions({ workspace: name })
      const request = actions[0].action?.request?.request
      if (request?.case !== 'approval') throw new Error('Expected an approval')
      await otherOwner.activity.decideApproval({ name: request.value, decision: 'approve' })
      await page.getByText('Nothing to approve.', { exact: true }).waitFor()
      // Owners share one record of Agent decisions.
      await history.first().getByText('Approved', { exact: true }).waitFor()
      // The Agent's call ends here, so the next step counts only its own call.
      await observeRun(agent, asked)
      expect(await stillLoaded()).toBe(true)
    })

    await step(
      'A request counts in the sidebar on Activity, and its row decision continues the run',
      async () => {
        const before = calls
        const settled = await history.count()
        await destinations.getByRole('link', { name: 'Activity', exact: true }).click()
        await breadcrumb(page, 'Activity').waitFor()
        const accepted = await runner.exec(CALL)
        // The count reaches the page you are on, and leads to the request.
        await destinations
          .getByRole('link', { name: 'Approvals. 1 pending approval', exact: true })
          .click()
        await rows.first().waitFor()
        await rows
          .first()
          .getByRole('button', { name: /^Approve: / })
          .click()
        await page.getByText('Nothing to approve.', { exact: true }).waitFor()
        await destinations.getByRole('link', { name: 'Approvals', exact: true }).waitFor()
        await expect.poll(() => calls).toBe(before + 1)
        // The Run ends as it does after an approval: it succeeds.
        await observeRun(runner, accepted)
        await expect.poll(() => history.count()).toBe(settled + 1)
        expect(await stillLoaded()).toBe(true)
      },
    )

    await step('An owner reviews an Agent request and moves to the next request', async () => {
      const before = calls
      const settled = await history.count()
      await agent.exec(CALL)
      await runner.exec(CALL)
      await expect.poll(() => rows.count()).toBe(2)
      await rows.first().getByRole('link').first().click()
      const panel = page.getByRole('region', { name: `Review ${CALL_PATH}`, exact: true })
      await panel.getByText('This call has no arguments.').waitFor()

      await page.reload()
      await panel.getByText('This call has no arguments.').waitFor()

      await panel.locator('summary').filter({ hasText: 'Add a comment' }).click()
      await panel.getByRole('textbox', { name: 'Comment (optional)' }).fill('Reviewed here')
      await page.getByRole('button', { name: 'Approve', exact: true }).click()
      await expect.poll(() => rows.count()).toBe(1)
      await expect.poll(() => calls).toBe(before + 1)
      await page.getByRole('button', { name: 'Decline', exact: true }).click()
      await page.getByText('Nothing to approve.', { exact: true }).waitFor()
      await expect.poll(() => history.count()).toBe(settled + 2)
      await history.first().getByText('Declined', { exact: true }).waitFor()
    })

    // The card and the drawer make one decision: the card's press sends the drawer's draft once,
    // Coral records it, and the drawer moves to the next request.
    await step(
      'An exposed card decides with the drawer comment, and the drawer advances',
      async () => {
        const before = calls
        const settled = await history.count()
        await agent.exec(CALL)
        await runner.exec(CALL)
        await expect.poll(() => rows.count()).toBe(2)
        await rows
          .first()
          .getByRole('link', { name: /^Review: / })
          .click()
        const panel = page.getByRole('region', { name: `Review ${CALL_PATH}`, exact: true })
        await panel.getByText('This call has no arguments.').waitFor()
        const requestInUrl = () => new URL(page.url()).searchParams.get('request')
        // The panel text can be the previous review still leaving: wait for the address.
        await expect.poll(requestInUrl).not.toBeNull()
        const opened = requestInUrl()
        // The remaining card's own request is where the drawer must go, not just away from this one.
        const next = new URL(
          (await rows
            .nth(1)
            .getByRole('link', { name: /^Review: / })
            .getAttribute('href')) ?? '',
          page.url(),
        ).searchParams.get('request')
        expect(next).not.toBeNull()
        expect(next).not.toBe(opened)
        // With the review open, Tab skips both cards' buttons and lands on the next card's Review,
        // which shows that card's review; Shift+Tab comes back.
        await rows
          .first()
          .getByRole('link', { name: /^Review: / })
          .focus()
        await page.keyboard.press('Tab')
        await expect.poll(requestInUrl).toBe(next)
        await page.keyboard.press('Shift+Tab')
        await expect.poll(requestInUrl).toBe(opened)
        // The arrows run on into history, where a row shows its review too.
        const settledHref = await history.first().getByRole('link').first().getAttribute('href')
        const settledRequest = new URL(settledHref ?? '', page.url()).searchParams.get('request')
        expect(settledRequest).not.toBeNull()
        await page.keyboard.press('ArrowDown')
        await expect.poll(requestInUrl).toBe(next)
        await page.keyboard.press('ArrowDown')
        await expect.poll(requestInUrl).toBe(settledRequest)
        await page.keyboard.press('ArrowUp')
        await page.keyboard.press('ArrowUp')
        await expect.poll(requestInUrl).toBe(opened)
        await panel.getByText('This call has no arguments.').waitFor()
        // Enter on the Review link that shows this review goes into the review.
        await page.keyboard.press('Enter')
        await expect
          .poll(() => page.evaluate(() => document.activeElement?.getAttribute('aria-label')))
          .toBe('Close review')
        await panel.locator('summary').filter({ hasText: 'Add a comment' }).click()
        await panel.getByRole('textbox', { name: 'Comment (optional)' }).fill('From the card')
        await rows
          .first()
          .getByRole('button', { name: /^Approve: / })
          .click()
        await expect.poll(() => rows.count()).toBe(1)
        await expect.poll(() => calls).toBe(before + 1)
        await expect.poll(() => new URL(page.url()).searchParams.get('request')).toBe(next)
        await expect
          .poll(() =>
            rows
              .first()
              .getByRole('link', { name: /^Review: / })
              .getAttribute('aria-current'),
          )
          .toBe('true')
        await panel.getByText('This call has no arguments.').waitFor()
        await expect.poll(() => history.count()).toBe(settled + 1)
        await page.keyboard.press('Escape')
        await history.first().getByRole('link').first().click()
        await page.getByText('From the card', { exact: true }).waitFor()
        expect(calls).toBe(before + 1)
        // Settle the card left waiting: a pending request in this workspace puts a count on the
        // workspace switcher of every other test the same Owner runs, and renames its button.
        await rows
          .first()
          .getByRole('button', { name: /^Decline: / })
          .click()
        await expect.poll(() => rows.count()).toBe(0)
      },
    )
  })
})

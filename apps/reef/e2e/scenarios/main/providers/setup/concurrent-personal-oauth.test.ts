import { expect, test } from 'vitest'
import { ProviderAccountScope } from '../../../../generated/coral/management/v1/account_pb.ts'
import { authenticatedTarget, loginActor } from '../../../../support/actors.ts'
import { withBrowserSession } from '../../../../support/browser-session.ts'
import { managementClients } from '../../../../support/management.ts'
import { oauthApiServer } from '../../../../support/provider-fixtures.ts'
import {
  acceptTools,
  chooseAccount,
  chooseFile,
  confirmConfiguration,
  createWorkspace,
  waitForPublication,
} from '../../../../support/providers.ts'

test('Concurrent personal sign-ins preserve each creation choice in the same browser', async (context) => {
  const actor = await loginActor(context, authenticatedTarget().authentication.owner)
  const api = managementClients(actor.accessToken)
  const upstreams = [
    await oauthApiServer(context, `personal-one-${crypto.randomUUID()}`),
    await oauthApiServer(context, `personal-two-${crypto.randomUUID()}`),
  ]
  await withBrowserSession(
    context,
    async ({ page, step }) => {
      const workspace = await createWorkspace(
        actor.accessToken,
        `Concurrent personal ${crypto.randomUUID()}`,
      )
      const flows: { consent: string; setup: string }[] = []
      await step('Start two personal sign-ins before completing either callback', async () => {
        for (const [index, upstream] of upstreams.entries()) {
          await page.goto(`/workspaces/${workspace}/providers/new`)
          await chooseFile(page, 'records.json', upstream.document('Personal records'))
          await page.getByRole('button', { name: 'Read', exact: true }).click()
          await page.getByLabel('Namespace', { exact: true }).fill(`personal${index}`)
          await confirmConfiguration(page)
          await acceptTools(page)
          const setup = `workspaces/${workspace}/providerSetups/${new URL(page.url()).searchParams.get('setup')}`
          await chooseAccount(page, 'own-connect')
          await page.getByRole('button', { name: /^Sign in/ }).click()
          await page.getByRole('link', { name: 'Approve fixture access', exact: true }).waitFor()
          flows.push({ consent: page.url(), setup })
        }
      })
      await step(
        'Each callback completes its own setup publication and promotes only that account',
        async () => {
          for (const [index, flow] of flows.entries()) {
            await page.goto(flow.consent)
            await page.getByRole('link', { name: 'Approve fixture access', exact: true }).click()
            await waitForPublication(page)
            const provider = new URL(page.url()).pathname.slice(1)
            const settled = await api.setups.getProviderSetup({ name: flow.setup })
            expect(settled.publicationResult?.provider).toBe(provider)
            const inspect = (scope: ProviderAccountScope) =>
              api.accounts.getProviderAccount({
                parent: `workspaces/${workspace}`,
                provider,
                scope,
              })
            expect((await inspect(ProviderAccountScope.USER)).account!.id).toBe(
              settled.provisionalGrantId,
            )
            expect((await inspect(ProviderAccountScope.SHARED)).account).toBeUndefined()
            expect(upstreams[index].counts.tokens).toBe(1)
          }
        },
      )
    },
    { actor: actor.label, storageState: actor.storageState },
  )
})

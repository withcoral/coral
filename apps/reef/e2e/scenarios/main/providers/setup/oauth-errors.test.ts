import { expect, test } from 'vitest'
import {
  ProviderAccountScope,
  ProviderAccountState,
} from '../../../../generated/coral/management/v1/account_pb.ts'
import { withOwnerSession } from '../../../../support/actors.ts'
import { managementClients } from '../../../../support/management.ts'
import { oauthApiServer } from '../../../../support/provider-fixtures.ts'
import {
  acceptTools,
  chooseAccount,
  chooseFile,
  confirmConfiguration,
  createWorkspace,
  waitForPublication,
  signInAndShareAccount,
} from '../../../../support/providers.ts'

test('Denied OAuth consent settles the setup and allows a new sign-in', async (context) => {
  const upstream = await oauthApiServer(context, `denied-${crypto.randomUUID()}`)
  await withOwnerSession(context, async ({ page, step, actor }) => {
    const api = managementClients(actor.accessToken)
    let workspace = ''
    await step('Deny access to the shared account', async () => {
      workspace = await createWorkspace(actor.accessToken, `Denied consent ${crypto.randomUUID()}`)
      await page.goto(`/workspaces/${workspace}/providers/new`)
      await chooseFile(page, 'oauth.json', upstream.document('Denied consent'))
      await page.getByRole('button', { name: 'Read', exact: true }).click()
      await confirmConfiguration(page)
      await acceptTools(page)
      await chooseAccount(page, 'shared')
      await signInAndShareAccount(page)
      await page.getByRole('link', { name: 'Deny fixture access', exact: true }).click()
    })
    await step('Retain the terminal result after reload without requesting a token', async () => {
      await page
        .getByText('Access was not granted. To approve access, sign in again.', {
          exact: false,
        })
        .waitFor()
      await page.reload()
      await page
        .getByText('Access was not granted. To approve access, sign in again.', {
          exact: false,
        })
        .waitFor()
      expect(upstream.counts.tokens).toBe(0)
    })
    await step('Start a new authorization and add the provider with it', async () => {
      await signInAndShareAccount(page)
      await page.getByRole('link', { name: 'Approve fixture access', exact: true }).click()
      // The new sign-in answers the account question, so Coral adds the provider on callback.
      await waitForPublication(page)
      expect(upstream.counts.tokens).toBe(1)
      const shared = await api.accounts.getProviderAccount({
        parent: `workspaces/${workspace}`,
        provider: new URL(page.url()).pathname.slice(1),
        scope: ProviderAccountScope.SHARED,
      })
      expect(shared.account?.state).toBe(ProviderAccountState.READY)
    })
  })
})

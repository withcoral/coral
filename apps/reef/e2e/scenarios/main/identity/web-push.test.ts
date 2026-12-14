import { expect, test } from 'vitest'
import { loginActor, newUser, signIn } from '../../../support/actors.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { managementClients } from '../../../support/management.ts'
import { webPushStack } from '../../../support/web-push.ts'

test('Disabling or removing a member ends Web Push in both signed-in browsers', async (context) => {
  const { target, registered, sync } = await webPushStack(context)
  const owner = await loginActor(context, target.authentication.owner, target)
  const members = managementClients(owner.accessToken, target).organizationMemberships
  const member = await newUser(context, 'Mira', true, undefined, target)
  const endpoints = ['phone', 'laptop'].map((name) => `https://fcm.googleapis.com/send/${name}`)
  const before = await registered()
  for (const change of ['disable', 'remove']) {
    for (const endpoint of endpoints) {
      await withBrowserSession(
        context,
        async ({ page, step }) => {
          await step('Sign in and register this browser for Web Push', async () => {
            await signIn(page, member, target)
            await page.getByRole('button', { name: /^Open account menu for / }).click()
            const csrf = await page
              .locator('form[action="/logout"] input[name="csrf"]')
              .inputValue()
            const status = await page.evaluate(
              async (form) => {
                const result = await fetch('/notifications/web-push', {
                  method: 'POST',
                  body: new URLSearchParams(form),
                })
                return result.status
              },
              {
                csrf,
                intent: 'register',
                endpoint,
                p256dh:
                  'BLn9b-VR0ca83knDNZ32dCHGyjJp-1riX9ZTN40MqV8K_LpQmLqxC_DoHvqvFXO_nGdAB4W9dogZb_sM-uV4JbY',
                auth: '_ordMnz7uTCmrpBTeUV4Bw',
              },
            )
            expect(status).toBe(204)
          })
        },
        { actor: member.label, target, label: `${change} · ${endpoint.split('/').at(-1)}` },
      )
    }
    expect(await registered()).toBe(before + endpoints.length)
    if (change === 'disable') {
      expect(await sync(member.subject, true)).toMatchObject({ outcome: 'updated', enabled: false })
      expect(await registered()).toBe(before)
      expect(await sync(member.subject, false)).toMatchObject({ outcome: 'updated', enabled: true })
    } else {
      const { memberships } = await members.listOrganizationMemberships({})
      const { name, etag } = memberships.find((row) => row.profile?.email === member.email)!
      await members.deleteOrganizationMembership({ name, etag })
    }
    expect(await registered()).toBe(before)
  }
})

import { createECDH } from 'node:crypto'
import { mkdir } from 'node:fs/promises'
import { join } from 'node:path'

import { expect, inject, test } from 'vitest'

import { loginActor } from '../../../support/actors.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { encryptWebPushPayload, startPushService } from '../../../support/push-service.ts'
import { supplyPushSubscription } from '../../../support/push-subscription.ts'
import { startStack } from '../../../support/stack.ts'
import { httpsRequestWithCa, trustedTlsFixtures } from '../../../support/tls-fixture.ts'

test('An https: Reef loads signed-in pages in Chromium and supplies the fake push service subscription', async (context) => {
  const config = inject('reel')
  const bootstrap = inject('reelBootstrap')
  const runDir = join(config.runDir, config.target.name, 'web-push-support')
  await mkdir(runDir, { recursive: true })

  const pushService = await startPushService({
    tlsFixtures: trustedTlsFixtures(bootstrap.tlsDirectory, bootstrap.fixtures),
  })
  context.onTestFinished(() => pushService.close())

  // Owns its own SQLite stack so serving Reef over HTTPS does not disturb the shared target.
  const stack = await startStack({
    ...bootstrap,
    postgresURL: undefined,
    runDir,
    authenticated: true,
    httpsWeb: true,
    extraCaPems: [pushService.caPem],
  })
  context.onTestFinished(() => stack.stop())

  const target = { ...stack.target, authentication: stack.target.authentication! }
  expect(new URL(target.baseURL).protocol).toBe('https:')

  const owner = await loginActor(context, target.authentication.owner, target)
  const supplied = pushService.createSubscription()

  // Stand-in VAPID applicationServerKey (65-byte uncompressed P-256 public key).
  const vapid = createECDH('prime256v1')
  vapid.generateKeys()
  const applicationServerKeyBase64Url = vapid.getPublicKey().toString('base64url')

  let browserSubscription:
    | {
        endpoint: string
        p256dh: string
        auth: string
        keyP256dhBase64Url: string
        keyAuthBase64Url: string
        appServerKeyBase64Url: string | null
      }
    | undefined

  await withBrowserSession(
    context,
    async ({ page, step }) => {
      const boundary = await supplyPushSubscription(page.context(), supplied)
      // Reef does not ship its Service Worker yet; serve a minimal worker on the
      // https: origin so Chromium exercises real ServiceWorkerRegistration + PushManager.
      await page.context().route('**/reel-test-sw.js', (route) =>
        route.fulfill({
          status: 200,
          contentType: 'text/javascript; charset=utf-8',
          body: 'self.addEventListener("install", () => self.skipWaiting());',
        }),
      )

      await step('Load a signed-in Reef page on its https: public URL', async () => {
        const response = await page.goto('/')
        expect(response?.status()).toBe(200)
        await page
          .getByRole('button', { name: `Open account menu for ${owner.label}`, exact: true })
          .waitFor()
        const originInfo = await page.evaluate(() => ({
          protocol: window.location.protocol,
          isSecureContext: window.isSecureContext,
        }))
        expect(originInfo).toEqual({ protocol: 'https:', isSecureContext: true })
      })

      await step(
        'Subscribe through PushManager and receive the supplied subscription',
        async () => {
          const raw = await page.evaluate(async (vapidKey) => {
            const registration = await navigator.serviceWorker.register('/reel-test-sw.js')
            const state = await registration.pushManager.permissionState({
              userVisibleOnly: true,
            })
            if (state !== 'granted') throw new Error(`Expected granted permission, got ${state}`)
            const before = await registration.pushManager.getSubscription()
            if (before !== null) throw new Error('Expected no subscription before subscribing')
            const sub = await registration.pushManager.subscribe({
              userVisibleOnly: true,
              applicationServerKey: vapidKey,
            })
            const json = sub.toJSON()
            return {
              endpoint: sub.endpoint,
              p256dh: json.keys?.p256dh ?? '',
              auth: json.keys?.auth ?? '',
              keyP256dh: Array.from(new Uint8Array(sub.getKey('p256dh') ?? new ArrayBuffer(0))),
              keyAuth: Array.from(new Uint8Array(sub.getKey('auth') ?? new ArrayBuffer(0))),
              appServerKey: sub.options.applicationServerKey
                ? Array.from(new Uint8Array(sub.options.applicationServerKey))
                : null,
            }
          }, applicationServerKeyBase64Url)

          browserSubscription = {
            endpoint: raw.endpoint,
            p256dh: raw.p256dh,
            auth: raw.auth,
            keyP256dhBase64Url: Buffer.from(raw.keyP256dh).toString('base64url'),
            keyAuthBase64Url: Buffer.from(raw.keyAuth).toString('base64url'),
            appServerKeyBase64Url: raw.appServerKey
              ? Buffer.from(raw.appServerKey).toString('base64url')
              : null,
          }

          expect(browserSubscription).toEqual({
            endpoint: supplied.endpoint,
            p256dh: supplied.p256dh,
            auth: supplied.auth,
            keyP256dhBase64Url: supplied.p256dh,
            keyAuthBase64Url: supplied.auth,
            appServerKeyBase64Url: applicationServerKeyBase64Url,
          })
          expect(boundary.current()?.subscription.endpoint).toBe(supplied.endpoint)
        },
      )

      await step(
        'Keep the supplied subscription across reload and clear it on unsubscribe',
        async () => {
          const reloadResponse = await page.reload()
          expect(reloadResponse?.status()).toBe(200)
          await page
            .getByRole('button', { name: `Open account menu for ${owner.label}`, exact: true })
            .waitFor()

          const afterReload = await page.evaluate(async () => {
            const registration = await navigator.serviceWorker.getRegistration('/reel-test-sw.js')
            if (!registration) throw new Error('Missing ServiceWorkerRegistration after reload')
            const current = await registration.pushManager.getSubscription()
            const endpoint = current?.endpoint ?? null
            const unsubscribed = current ? await current.unsubscribe() : false
            const afterUnsub = await registration.pushManager.getSubscription()
            return { endpoint, unsubscribed, afterUnsub }
          })
          expect(afterReload).toEqual({
            endpoint: supplied.endpoint,
            unsubscribed: true,
            afterUnsub: null,
          })
          expect(boundary.current()).toBeNull()
        },
      )

      await step(
        'Re-installing the boundary resets Notification.permission to the new setting',
        async () => {
          await supplyPushSubscription(page.context(), supplied, { permission: 'denied' })
          const reloadResponse = await page.reload()
          expect(reloadResponse?.status()).toBe(200)
          const state = await page.evaluate(async () => {
            const registration = await navigator.serviceWorker.getRegistration('/reel-test-sw.js')
            if (!registration) throw new Error('Missing ServiceWorkerRegistration after reload')
            return {
              notificationPermission: Notification.permission,
              pushPermissionState: await registration.pushManager.permissionState({
                userVisibleOnly: true,
              }),
            }
          })
          expect(state).toEqual({
            notificationPermission: 'denied',
            pushPermissionState: 'denied',
          })
        },
      )
    },
    { target, actor: owner.label, storageState: owner.storageState },
  )

  // Encrypt to the subscription the page saw and read it back decrypted from the fake push service.
  const notification = JSON.stringify({
    web_push: 8030,
    notification: { title: 'Approve a tool call', navigate: '/approvals/test' },
  })
  const encrypted = encryptWebPushPayload(notification, browserSubscription!)
  const answer = await httpsRequestWithCa(browserSubscription!.endpoint, pushService.caPem, {
    method: 'POST',
    headers: {
      'content-encoding': 'aes128gcm',
      ttl: '120',
      urgency: 'high',
      authorization: 'vapid t=test.jwt, k=test-key',
    },
    body: encrypted,
  })
  expect(answer.status).toBe(201)
  const [received] = pushService.pushes()
  expect(received.text).toBe(notification)
  expect(received.ttl).toBe('120')
  expect(received.urgency).toBe('high')
  expect(received.authorization).toBe('vapid t=test.jwt, k=test-key')
})

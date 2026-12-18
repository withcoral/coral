import { execFile, type ExecFileException } from 'node:child_process'
import { createDecipheriv, createECDH, hkdfSync, randomBytes, type ECDH } from 'node:crypto'
import { mkdir } from 'node:fs/promises'
import { createServer, request as proxyRequest } from 'node:http'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { buffer } from 'node:stream/consumers'
import { promisify } from 'node:util'
import type { Page } from 'playwright'
import { expect, inject, type TestContext } from 'vitest'

import { provisionSiblingDatabase } from '../../../../scripts/postgres.ts'
import type { FixtureAddress } from './config.ts'
import { listen } from './provider-fixtures.ts'
import { startStack } from './stack.ts'

// Reef exposes no list of browsers. Count registrations in this scenario's
// isolated database without reading a single endpoint or key.
async function registrations(sqliteFile: string, postgresURL?: string) {
  const sql = 'SELECT COUNT(*) AS browsers FROM notification_subscriptions'
  if (postgresURL) {
    const address = new URL(postgresURL)
    const password = decodeURIComponent(address.password)
    address.password = ''
    const { stdout } = await promisify(execFile)('psql', ['-XAtq', '-d', address.href, '-c', sql], {
      env: { ...inject('reelBootstrap').childEnv, PGPASSWORD: password },
      timeout: 10_000,
    }).catch((error: ExecFileException) => {
      // The original message contains the database address.
      const reason = error.killed
        ? 'timed out after 10 seconds'
        : `failed with ${error.code ?? error.signal}`
      throw new Error(`Could not read Web Push registrations. psql ${reason}`)
    })
    return Number.parseInt(stdout, 10)
  }
  const db = new DatabaseSync(sqliteFile, { readOnly: true })
  try {
    return Number(db.prepare(sql).get()!.browsers)
  } finally {
    db.close()
  }
}

interface Delivery {
  path: string
  message: { notification: { navigate: string; tag: string } }
  ttl: number
  urgency: string | string[] | undefined
}

// RFC 8291. Each supplied browser has its own key pair. Only the addressed
// browser can authenticate the single encrypted record and read the JSON.
function decrypt(record: Buffer, receiver: ECDH, auth: Buffer): Delivery['message'] {
  const salt = record.subarray(0, 16)
  const sender = record.subarray(21, 21 + record[20])
  const info = Buffer.concat([Buffer.from('WebPush: info\0'), receiver.getPublicKey(), sender])
  const ikm = Buffer.from(hkdfSync('sha256', receiver.computeSecret(sender), auth, info, 32))
  const derive = (name: string, size: number) =>
    Buffer.from(hkdfSync('sha256', ikm, salt, 'Content-Encoding: ' + name + '\0', size))
  const decipher = createDecipheriv('aes-128-gcm', derive('aes128gcm', 16), derive('nonce', 12))
  decipher.setAuthTag(record.subarray(-16))
  const plaintext = Buffer.concat([
    decipher.update(record.subarray(21 + sender.length, -16)),
    decipher.final(),
  ])
  if (plaintext.at(-1) !== 2 || plaintext.length > 2048) throw new Error('Invalid push record')
  return JSON.parse(plaintext.subarray(0, -1).toString())
}

async function pushService(context: TestContext, address: FixtureAddress) {
  const browsers = new Map<string, { receiver: ECDH; auth: Buffer }>()
  const requests: string[] = []
  const deliveries: Delivery[] = []
  const ended: { path: string; accepted: boolean }[] = []
  const service = {
    get messages() {
      return deliveries.map((row) => row.message)
    },
    status: 201 as number | Promise<number>,
    /** The answer to one browser's path, in place of `status`. */
    statuses: new Map<string, number | Promise<number>>(),
    requests,
    deliveries,
    /** The paths of the POSTs that the service accepted, in the order of their answers. */
    get accepted() {
      return ended.filter((post) => post.accepted).map((post) => post.path)
    },
    /**
     * In one order, each POST that the service accepted and each that the sender gave up on
     * before its answer.
     */
    ended,
  }
  const { origin } = await listen(
    context,
    createServer(async (request, response) => {
      const path = request.url!
      requests.push(path)
      response.once('close', () => {
        if (!response.writableFinished) ended.push({ path, accepted: false })
      })
      try {
        const browser = browsers.get(path)
        if (
          !browser ||
          request.method !== 'POST' ||
          request.headers['content-encoding'] !== 'aes128gcm'
        )
          return response.writeHead(400).end()
        const message = decrypt(await buffer(request), browser.receiver, browser.auth)
        deliveries.push({
          path,
          message,
          ttl: Number(request.headers.ttl),
          urgency: request.headers.urgency,
        })
        const status = await (service.statuses.get(path) ?? service.status)
        if (status >= 200 && status < 300) {
          response.once('finish', () => ended.push({ path, accepted: true }))
        }
        if (status === 307) response.setHeader('Location', '/redirected')
        response.writeHead(status).end('Untrusted service response')
      } catch {
        response.writeHead(400).end()
      }
    }),
    address,
  )
  return Object.assign(service, {
    browser(name: string) {
      const receiver = createECDH('prime256v1')
      const auth = randomBytes(16)
      const p256dh = receiver.generateKeys().toString('base64url')
      const path = '/send/' + name
      browsers.set(path, { receiver, auth })
      return { endpoint: origin + path, keys: { p256dh, auth: auth.toString('base64url') } }
    },
  })
}

export async function webPushStack(context: TestContext, enabled = true) {
  const { fixtures, tlsDirectory, runDir, target: main } = inject('reel')
  const bootstrap = inject('reelBootstrap')
  if (!fixtures || !tlsDirectory)
    throw new Error('Run Web Push acceptance inside the Reel container')
  const logs = join(runDir, main.name, 'web-push')
  await mkdir(logs, { recursive: true })
  let stack: Awaited<ReturnType<typeof startStack>> | undefined
  const address = {
    ...fixtures,
    tls: {
      certFile: join(tlsDirectory, 'trusted.pem'),
      keyFile: join(tlsDirectory, 'trusted.key'),
      caFile: join(tlsDirectory, 'trusted-ca.pem'),
    },
  }
  const service = await pushService(context, address)
  const https = await listen(
    context,
    createServer((incoming, response) => {
      if (!stack) return response.writeHead(503).end()
      const upstream = proxyRequest(
        stack.reefURL,
        {
          method: incoming.method,
          path: incoming.url,
          headers: incoming.headers,
        },
        (reply) => {
          response.writeHead(reply.statusCode!, reply.headers)
          reply.pipe(response)
          response.on('close', () => reply.destroy())
        },
      )
      upstream.on('error', () => response.destroy())
      incoming.pipe(upstream)
    }),
    address,
  )
  const db = await provisionSiblingDatabase(bootstrap.postgresURL, bootstrap.childEnv)
  context.onTestFinished(async () => {
    try {
      await stack?.stop()
    } finally {
      await db.close()
    }
  })
  stack = await startStack({
    ...bootstrap,
    postgresURL: db.postgresURL,
    authenticated: true,
    multiInstance: bootstrap.suite === 'multi-instance',
    runDir: logs,
    webPush: { origin: https.origin, host: address.advertisedHost, enabled },
    privateNetworkAccess: 'https',
  })
  const { sqliteFile, lifecycle } = stack
  const target = { ...stack.target, authentication: stack.target.authentication! }

  if (!lifecycle) throw new Error('Web Push acceptance requires directory sync')
  return {
    target,
    service,
    address,
    registered: () => registrations(sqliteFile, db.postgresURL),
    async sync(subject: string, disabled: boolean) {
      const response = await fetch(`${lifecycle.url}/lifecycle/v1/members/sync`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${lifecycle.token}`, 'Content-Type': 'application/json' },
        body: JSON.stringify({
          idp_iss: target.authentication.oidcURL,
          idp_sub: subject,
          upstream_disabled: disabled,
        }),
        signal: context.signal,
      })

      if (!response.ok) throw new Error(`Directory sync failed with HTTP ${response.status}`)
      return response.json()
    },
  }
}

// Keep the real HTTPS origin and Service Worker. Supply the two browser APIs
// that would otherwise need a person and a vendor push service.
export async function supplyBrowser(
  page: Page,
  subscriptions: PushSubscriptionJSON[],
  initial: NotificationPermission,
) {
  // Tabs in the same browser share one PushManager subscription.
  await page.context().addInitScript(
    ({ addresses, permission }) => {
      if (!window.PushManager || !window.Notification) return
      // A permission belongs to the site, so every tab of the browser reads the same one.
      const grant = () => localStorage.getItem('permission') ?? permission
      Object.defineProperties(Notification, {
        permission: { get: grant },
        requestPermission: {
          value: async () => {
            sessionStorage.setItem('prompts', String(Number(sessionStorage.getItem('prompts')) + 1))
            localStorage.setItem('permission', 'granted')
            return 'granted'
          },
        },
      })
      function current() {
        const key = localStorage.getItem('pushKey')
        if (!key) return null
        const generation = Number(localStorage.getItem('generation'))
        const browser = addresses[generation]
        return {
          endpoint: browser.endpoint,
          options: { applicationServerKey: new Uint8Array(JSON.parse(key)).buffer },
          toJSON: () => browser,
          unsubscribe: async () => {
            localStorage.removeItem('pushKey')
            localStorage.setItem('generation', String(generation + 1))
            return true
          },
        }
      }
      Object.defineProperties(PushManager.prototype, {
        getSubscription: { value: async () => current() },
        subscribe: {
          value: async (options: PushSubscriptionOptionsInit) => {
            if (grant() !== 'granted' || !options.userVisibleOnly || current())
              throw new Error('Invalid subscription')
            const key = options.applicationServerKey as Uint8Array
            if (key.length !== 65 || key[0] !== 4) throw new Error('Invalid server key')
            localStorage.setItem('pushKey', JSON.stringify([...key]))
            return current()
          },
        },
      })
    },
    { addresses: subscriptions, permission: initial },
  )
}

// Chromium takes over where the fake push service stops. Deliver the decrypted
// payload through the registered worker and read back the browser notification.
export async function deliverPush(page: Page, payload: Delivery['message']) {
  const { origin } = new URL(page.url())
  await page.context().grantPermissions(['notifications'], { origin })
  const session = await page.context().newCDPSession(page)
  const notifications = { service: 'notifications' } as const
  try {
    let registrationId = ''
    session.on('ServiceWorker.workerRegistrationUpdated', ({ registrations: workers }) => {
      const worker = workers.find((row) => !row.isDeleted && row.scopeURL === origin + '/')
      if (worker) registrationId = worker.registrationId
    })
    await session.send('ServiceWorker.enable')
    await expect.poll(() => registrationId).toBeTruthy()

    // Reading getNotifications() while Chromium is displaying a push can leave
    // the list empty for good. Wait for Chromium's display event first. It
    // replays recorded events, and a retry can reuse the same tag.
    await session.send('BackgroundService.clearEvents', notifications)
    await session.send('BackgroundService.startObserving', notifications)
    await session.send('BackgroundService.setRecording', { ...notifications, shouldRecord: true })
    let displayedTag: string | undefined
    session.on(
      'BackgroundService.backgroundServiceEventReceived',
      ({ backgroundServiceEvent: event }) => {
        if (event.eventName === 'Notification displayed') displayedTag = event.instanceId
      },
    )
    await session.send('ServiceWorker.deliverPushMessage', {
      origin,
      registrationId,
      data: JSON.stringify(payload),
    })
    await expect.poll(() => displayedTag, { timeout: 15_000 }).toBe(payload.notification.tag)
  } finally {
    await session.send('BackgroundService.setRecording', { ...notifications, shouldRecord: false })
    await session.detach()
  }
}

export function displayedNotifications(page: Page) {
  return page.evaluate(async () => {
    const registration = await navigator.serviceWorker.ready
    const notifications = await registration.getNotifications()
    return notifications.map(({ title, body, tag, icon, data }) => ({
      title,
      body,
      tag,
      navigate: data?.navigate,
      ...(data?.approval && { data: { approval: data.approval } }),
      icon,
    }))
  })
}

/** Turns notifications on with the switch in Settings, for a browser at `subscription`. */
export async function turnOnNotifications(page: Page, subscription: PushSubscriptionJSON) {
  await supplyBrowser(page, [subscription], 'granted')
  expect((await page.goto('/settings/notifications'))?.status()).toBe(200)
  const toggle = page.getByRole('switch', { name: 'Notifications in this browser' })
  await toggle.click()
  await expect.poll(() => toggle.isChecked()).toBe(true)
}

interface ClickedWorker {
  registration: {
    getNotifications(filter: { tag: string }): Promise<{ actions: { action: string }[] }[]>
  }
  clients: { openWindow?: (url: string) => Promise<null> }
  NotificationEvent: new (
    type: string,
    init: { notification: unknown; action: string },
  ) => Event & { waitUntil: (work: Promise<unknown>) => void }
  dispatchEvent(event: Event): boolean
}

/**
 * A person's click on the notification with this tag. Chromium takes no such
 * input, so Reef's worker handles the event itself. Returns the address of the
 * window that the worker asks for, which only a real click may open.
 */
export async function clickNotification(
  page: Page,
  shownTag: string,
  clickedAction = '',
): Promise<string | undefined> {
  const worker = page
    .context()
    .serviceWorkers()
    .find((candidate) => new URL(candidate.url()).pathname === '/sw.js')
  if (!worker) throw new Error('No running Reef worker')
  return worker.evaluate(
    async ({ tag, action }) => {
      const scope = self as unknown as ClickedWorker
      const [notification] = await scope.registration.getNotifications({ tag })
      if (!notification) throw new Error('The browser shows no such notification')
      if (action && !notification.actions.some((button) => button.action === action))
        throw new Error('The notification has no ' + action + ' button')
      let opened: string | undefined
      scope.clients.openWindow = async (url) => {
        opened = url
        return null
      }
      try {
        const event = new scope.NotificationEvent('notificationclick', { notification, action })
        const work: Promise<unknown>[] = []
        // Only an event of the browser's own may extend its life.
        event.waitUntil = (pending) => void work.push(pending)
        scope.dispatchEvent(event)
        await Promise.all(work)
      } finally {
        delete scope.clients.openWindow
      }
      return opened
    },
    { tag: shownTag, action: clickedAction },
  )
}

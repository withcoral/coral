import { mkdir } from 'node:fs/promises'
import { join } from 'node:path'

import { inject, type TestContext } from 'vitest'

import { provisionSiblingDatabase } from '../../../../scripts/postgres.ts'
import { startPushService } from './push-service.ts'
import { startStack } from './stack.ts'
import { trustedTlsFixtures } from './tls-fixture.ts'

export interface NotificationStackOptions {
  loopbackAccess?: 'deny' | 'https' | 'http-and-https'
  privateNetworkAccess?: 'deny' | 'https' | 'http-and-https'
}

/**
 * Starts an isolated HTTPS Coral + Reef stack wired to Reel's fake Web Push
 * service and registers cleanup on `context`.
 */
export async function startNotificationStack(
  context: TestContext,
  slug: string,
  options: NotificationStackOptions = {},
) {
  const config = inject('reel')
  const bootstrap = inject('reelBootstrap')
  const runDir = join(config.runDir, config.target.name, slug)
  await mkdir(runDir, { recursive: true })

  const isolatedDb = await provisionSiblingDatabase(
    bootstrap.database === 'postgres' ? bootstrap.postgresURL : undefined,
    bootstrap.childEnv,
  )
  const pushService = await startPushService({
    tlsFixtures: trustedTlsFixtures(bootstrap.tlsDirectory, bootstrap.fixtures),
  })
  let stack: Awaited<ReturnType<typeof startStack>> | undefined
  context.onTestFinished(async () => {
    try {
      await stack?.stop()
    } finally {
      await pushService.close()
      await isolatedDb.close()
    }
  })

  const pushHost = new URL(pushService.origin).hostname
  stack = await startStack({
    ...bootstrap,
    postgresURL: isolatedDb.postgresURL,
    runDir,
    authenticated: true,
    httpsWeb: true,
    loopbackAccess: options.loopbackAccess ?? 'https',
    privateNetworkAccess: options.privateNetworkAccess ?? 'https',
    notifications: { pushHosts: [pushHost] },
    extraCaPems: [pushService.caPem],
  })

  const target = { ...stack.target, authentication: stack.target.authentication! }
  return { target, pushService }
}

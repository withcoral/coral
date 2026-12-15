import { execFile, type ExecFileException } from 'node:child_process'
import { mkdir } from 'node:fs/promises'
import { createServer, request } from 'node:http'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { promisify } from 'node:util'
import { inject, type TestContext } from 'vitest'
import { provisionSiblingDatabase } from '../../../../scripts/postgres.ts'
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

export async function webPushStack(context: TestContext) {
  const { fixtures, tlsDirectory, runDir, target: main } = inject('reel')
  const bootstrap = inject('reelBootstrap')
  if (!fixtures || !tlsDirectory)
    throw new Error('Run Web Push acceptance inside the Reel container')
  const logs = join(runDir, main.name, 'web-push')
  await mkdir(logs, { recursive: true })
  let stack: Awaited<ReturnType<typeof startStack>> | undefined
  const https = await listen(
    context,
    createServer((incoming, response) => {
      if (!stack) return response.writeHead(503).end()
      const upstream = request(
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
    {
      ...fixtures,
      tls: {
        certFile: join(tlsDirectory, 'trusted.pem'),
        keyFile: join(tlsDirectory, 'trusted.key'),
        caFile: join(tlsDirectory, 'trusted-ca.pem'),
      },
    },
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
    runDir: logs,
    webPushOrigin: https.origin,
    privateNetworkAccess: 'https',
  })
  const { sqliteFile, lifecycle } = stack
  const target = { ...stack.target, authentication: stack.target.authentication! }

  if (!lifecycle) throw new Error('Web Push acceptance requires directory sync')
  return {
    target,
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

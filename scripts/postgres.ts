import { execFile, type ExecFileException } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import { promisify } from 'node:util'

const exec = promisify(execFile)

/** Default Postgres image with pgvector for local tests, CI, and Reel's install cluster. */
export const POSTGRES_IMAGE =
  'docker.io/pgvector/pgvector:0.8.7-pg18-trixie@sha256:ab49524d18df7200b74ac9a475e1db6297fc1eb57da4c214c63d10ecc4b754fa'

/**
 * Say what ended an engine command: no answer within its wait, a signal, a
 * spawn error, or its exit code, then the last lines of its stderr.
 */
function failure(step: string, error: unknown, timeout: number) {
  const { code, killed, signal, stderr } = error as ExecFileException & { stderr?: string }
  const reason = killed
    ? `gave no answer within ${timeout / 1000} seconds`
    : signal
      ? `was ended by ${signal}`
      : typeof code === 'number'
        ? `exited with code ${code}`
        : `did not run (${code ?? 'unknown error'})`
  const output = (stderr ?? '').trim().split('\n').slice(-5).join('\n')
  return `${step} ${reason}${output ? `: ${output}` : ''}`
}

/**
 * Detect `docker` or `podman`, preferring Docker unless `POSTGRES_CONTAINER_ENGINE`
 * overrides it.
 */
export async function selectContainerEngine(
  env: NodeJS.ProcessEnv,
  purpose = 'local Postgres',
): Promise<string> {
  if (env.POSTGRES_CONTAINER_ENGINE) return env.POSTGRES_CONTAINER_ENGINE
  const failures: string[] = []
  for (const candidate of ['docker', 'podman']) {
    try {
      await exec(candidate, ['--version'], {
        env,
        timeout: 5000,
        killSignal: 'SIGKILL',
      })
      return candidate
    } catch (error) {
      // Prefer Docker, then try Podman if it is unavailable.
      failures.push(failure(`${candidate} --version`, error, 5000))
    }
  }
  throw new Error(`Docker or Podman is required for ${purpose}\n${failures.join('\n')}`)
}

/**
 * Own the reusable local test container and its disposable databases. Bootstrap
 * supplies the environment; no process environment or Make recipes are read here.
 */
export class LocalPostgres {
  private readonly env: NodeJS.ProcessEnv
  private readonly container: string
  private readonly image: string
  private engine: Promise<string> | undefined

  constructor(env: NodeJS.ProcessEnv) {
    this.env = { ...env }
    // A container keeps the image it started with, so the default name changes
    // with the image. Universal Search's vector side needs pgvector.
    this.container = env.LOCAL_POSTGRES_CONTAINER || 'coral-test-pgvector-18'
    this.image = env.LOCAL_POSTGRES_IMAGE || POSTGRES_IMAGE
  }

  private selectedEngine() {
    this.engine ??= selectContainerEngine(this.env)
    return this.engine
  }

  private async command(args: string[], timeout = 90_000) {
    const engine = await this.selectedEngine()
    try {
      return await exec(engine, args, { env: this.env, timeout, killSignal: 'SIGKILL' })
    } catch (error) {
      // Name the subcommand and what ended it, never the whole command line.
      // The message carries the engine's stderr: a caller shows it only when
      // its commands print nothing private, and replaces it otherwise.
      const step = `${engine} ${args.slice(0, args[0] === 'container' ? 2 : 1).join(' ')}`
      throw new Error(failure(step, error, timeout))
    }
  }

  private async exists(timeout = 10_000) {
    // Listing distinguishes an absent container from a failed engine. An inspect
    // failure alone cannot tell those apart and must not silently pass cleanup.
    const { stdout } = await this.command(
      ['container', 'ls', '--all', '--format', '{{.Names}}', '--filter', `name=${this.container}`],
      timeout,
    )
    return stdout.split('\n').some((name) => name.trim() === this.container)
  }

  /** Start or reuse the container and wait for readiness before returning its URL. */
  async start() {
    const port = this.env.LOCAL_POSTGRES_PORT || ''
    if (port && (!/^\d+$/.test(port) || Number(port) > 65535))
      throw new Error('LOCAL_POSTGRES_PORT must be a port number from 0 to 65535')
    try {
      // A start is often the first command the engine's daemon answers, and a
      // daemon that starts on demand has taken half a minute on CI runners.
      // Give the listing two minutes here; a stop or a clean keeps the short wait.
      if (await this.exists(120_000)) await this.command(['start', this.container])
      else
        await this.command([
          'run',
          '-d',
          '--name',
          this.container,
          '-e',
          'POSTGRES_PASSWORD=postgres',
          '-p',
          `127.0.0.1:${port}:5432`,
          // Parallel queries and index builds take Postgres' dynamic shared
          // memory from /dev/shm. Docker's 64 MB default fills partway
          // through the Rust suite.
          '--shm-size',
          '1g',
          this.image,
        ])
    } catch (error) {
      // These commands carry no secret, so the engine's own words are safe to show.
      throw new Error(
        `Postgres startup failed; check Docker/Podman and the local Postgres configuration\n${(error as Error).message}`,
      )
    }
    const deadline = Date.now() + 60_000
    while (Date.now() < deadline) {
      let ready = false
      try {
        await this.command(
          ['exec', this.container, 'pg_isready', '-U', 'postgres'],
          Math.max(1, Math.min(5000, deadline - Date.now())),
        )
        ready = true
      } catch {
        /* Postgres can briefly reject connections while starting. */
      }
      if (ready) return this.url()
      await delay(Math.max(0, Math.min(1000, deadline - Date.now())))
    }
    throw new Error('Local Postgres did not become ready within 60 seconds')
  }

  /** Inspect the current loopback mapping without creating or starting anything. */
  async url() {
    try {
      const { stdout } = await this.command(['port', this.container, '5432/tcp'], 10_000)
      const match = /^127\.0\.0\.1:(\d+)$/.exec(stdout.trim())
      if (!match || Number(match[1]) < 1 || Number(match[1]) > 65535) throw new Error()
      return `postgres://postgres:postgres@127.0.0.1:${Number(match[1])}/postgres`
    } catch {
      throw new Error('Local Postgres has no usable loopback port; run make postgres-start')
    }
  }

  async stop() {
    try {
      if (await this.exists()) await this.command(['stop', this.container], 30_000)
    } catch {
      throw new Error('Postgres stop failed; check the container engine')
    }
  }

  async clean() {
    try {
      if (await this.exists()) await this.command(['rm', '-f', this.container], 30_000)
    } catch {
      throw new Error('Postgres container removal failed; check the container engine')
    }
  }

  /** Close after consumer processes stop. An explicit URL remains caller-owned. */
  async provision(url?: string) {
    if (url) {
      try {
        const parsed = new URL(url)
        if (
          !['postgres:', 'postgresql:'].includes(parsed.protocol) ||
          !parsed.hostname ||
          parsed.pathname.length < 2 ||
          parsed.hash
        )
          throw new Error()
      } catch {
        throw new Error('Supply a disposable Postgres database URL')
      }
      return { url, close: async () => {} }
    }
    const address = new URL(await this.start())
    const database = disposableDatabaseName()
    address.pathname = `/${database}`
    const close = await provisionManagedDatabase(
      database,
      () => this.command(['exec', this.container, 'createdb', '-U', 'postgres', database]),
      () =>
        this.command([
          'exec',
          this.container,
          'dropdb',
          '-U',
          'postgres',
          '--if-exists',
          database,
        ]),
      () => this.command(['exec', this.container, 'dropdb', '-U', 'postgres', database]),
    )
    return { url: address.href, close }
  }
}

function disposableDatabaseName() {
  return `coral_test_${randomUUID().replaceAll('-', '_')}`
}

async function provisionManagedDatabase(
  database: string,
  create: () => Promise<unknown>,
  dropIfExists: () => Promise<unknown>,
  drop: () => Promise<unknown>,
) {
  try {
    await create()
  } catch {
    // A timed-out client may still have committed CREATE DATABASE.
    try {
      await dropIfExists()
    } catch {
      throw new Error(`Postgres setup and cleanup failed; remove disposable database ${database}`)
    }
    throw new Error('Postgres database creation failed; the disposable database was removed')
  }
  let closing: Promise<void> | undefined
  return () =>
    (closing ??= drop()
      .then(() => {})
      .catch(() => {
        throw new Error(`Postgres cleanup failed; remove disposable database ${database}`)
      }))
}

function normalizedServer(url: URL) {
  return `${url.hostname.replace(/^\[|\]$/g, '').toLowerCase()}:${url.port || '5432'}`
}

/**
 * Provisions an isolated sibling disposable database on the Postgres server
 * named by `postgresURL` so an independent scenario stack never collides with
 * the runner's shared stack.
 */
export async function provisionSiblingDatabase(
  postgresURL: string | undefined,
  env: NodeJS.ProcessEnv,
): Promise<{ postgresURL: string | undefined; close: () => Promise<void> }> {
  if (!postgresURL) return { postgresURL: undefined, close: async () => {} }
  const base = new URL(postgresURL)
  const password = decodeURIComponent(base.password || '')
  const maintenance = new URL(postgresURL)
  maintenance.password = ''
  const pgEnv = { ...env, ...(password ? { PGPASSWORD: password } : {}) }
  const database = disposableDatabaseName()
  let missingClient = false
  const runDrop = () =>
    exec(
      'dropdb',
      ['--if-exists', '--force', '--maintenance-db', maintenance.href, database],
      { env: pgEnv, timeout: 120_000 },
    )
  try {
    const close = await provisionManagedDatabase(
      database,
      async () => {
        try {
          await exec('createdb', ['--maintenance-db', maintenance.href, database], {
            env: pgEnv,
            timeout: 120_000,
          })
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code === 'ENOENT') missingClient = true
          throw error
        }
      },
      async () => {
        if (missingClient) return
        await runDrop()
      },
      runDrop,
    )
    const isolated = new URL(postgresURL)
    isolated.pathname = `/${database}`
    return { postgresURL: isolated.href, close }
  } catch (error) {
    if (!missingClient) throw error
    const local = new LocalPostgres(env)
    const localUrl = await local.url().catch(() => undefined)
    if (!localUrl || normalizedServer(new URL(localUrl)) !== normalizedServer(base)) {
      throw new Error(
        'Install PostgreSQL client tools (createdb and dropdb) to provision sibling databases against E2E_POSTGRES_URL',
      )
    }
    const provisioned = await local.provision()
    return { postgresURL: provisioned.url, close: provisioned.close }
  }
}

import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import { readFile, writeFile } from 'node:fs/promises'
import { join, resolve } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { promisify } from 'node:util'
import test from 'node:test'
import { LocalPostgres, provisionSiblingDatabase } from './postgres.ts'
import { postgresFixture } from './postgres.fixture.ts'

test('provisioning owns container startup and readiness without Make on PATH', async (context) => {
  const fixture = await postgresFixture(context, { readinessFailures: 1 })
  const lease = await new LocalPostgres(fixture.env).provision()
  const state = await fixture.state()
  assert.deepEqual(state.containers['coral-test-pgvector-18'], {
    running: true,
    image:
      'docker.io/pgvector/pgvector:0.8.7-pg18-trixie@sha256:ab49524d18df7200b74ac9a475e1db6297fc1eb57da4c214c63d10ecc4b754fa',
    publish: '127.0.0.1::5432',
    port: '55432',
    shm: '1g',
  })
  assert.equal(state.readinessFailures, 0)
  assert.equal(new URL(lease.url).host, '127.0.0.1:55432')
  assert.deepEqual(state.databases, [new URL(lease.url).pathname.slice(1)])
  await lease.close()
  assert.deepEqual((await fixture.state()).databases, [])
})

test('a disposable database is closed once after a failed consumer without removing the reusable container', async (context) => {
  const fixture = await postgresFixture(context)
  const lease = await new LocalPostgres(fixture.env).provision()
  try {
    throw new Error('consumer failed')
  } catch {
    await lease.close()
  }
  await lease.close()
  const state = await fixture.state()
  assert.deepEqual(state.databases, [])
  assert.deepEqual(state.dropped, [new URL(lease.url).pathname.slice(1)])
  assert.equal(state.containers['coral-test-pgvector-18'].running, true)
  assert.equal(fixture.env.CORAL_TEST_POSTGRES_URL, undefined)
})

test('independent leases keep each other and the reusable container alive', async (context) => {
  const fixture = await postgresFixture(context)
  const postgres = new LocalPostgres(fixture.env)
  const first = await postgres.provision()
  const second = await postgres.provision()
  assert.notEqual(first.url, second.url)
  await first.close()
  await first.close()
  assert.deepEqual((await fixture.state()).databases, [new URL(second.url).pathname.slice(1)])
  await second.close()
  const state = await fixture.state()
  assert.deepEqual(state.databases, [])
  assert.equal(state.dropped.length, 2)
  assert.equal(Object.keys(state.containers).length, 1)
})

test('a client error after committed database creation still removes the owned database', async (context) => {
  const fixture = await postgresFixture(context, { creationCommittedThenFailed: true })
  await assert.rejects(
    new LocalPostgres(fixture.env).provision(),
    /creation failed; the disposable database was removed/,
  )
  const state = await fixture.state()
  assert.deepEqual(state.databases, [])
  assert.equal(state.dropped.length, 1)
})

test('a failed database creation cleans a possibly committed database and reports cleanup failure safely', async (context) => {
  const fixture = await postgresFixture(context, {
    creationCommittedThenFailed: true,
    fail: ['dropdb'],
  })
  await assert.rejects(new LocalPostgres(fixture.env).provision(), (error) => {
    assert.match(error.message, /cleanup failed.*coral_test_/)
    assert.doesNotMatch(error.message, /private-command-canary|postgres:\/\//)
    return true
  })
  const state = await fixture.state()
  assert.equal(state.databases.length, 1)
  const drops = state.commands.filter(({ args }) => args[2] === 'dropdb')
  assert.deepEqual(drops[0].args.slice(2), [
    'dropdb',
    '-U',
    'postgres',
    '--if-exists',
    state.databases[0],
  ])
})

test('Make shortcuts share container defaults, overrides, reuse and cleanup with the module', async (context) => {
  const fixture = await postgresFixture(context, {}, ['docker', 'podman'])
  const exec = promisify(execFile)
  const make = (target) =>
    exec(
      '/usr/bin/make',
      [
        '--no-print-directory',
        target,
        'LOCAL_POSTGRES_CONTAINER=chosen-postgres',
        'LOCAL_POSTGRES_IMAGE=fixture:18',
        'LOCAL_POSTGRES_PORT=55440',
      ],
      { cwd: resolve(import.meta.dirname, '..'), env: fixture.env, timeout: 15_000 },
    )
  assert.match(
    (await make('postgres-start')).stdout,
    /Postgres is ready at postgres:\/\/postgres:postgres@127.0.0.1:55440\/postgres/,
  )
  assert.equal(
    (await make('postgres-url')).stdout.trim(),
    'postgres://postgres:postgres@127.0.0.1:55440/postgres',
  )
  await make('postgres-stop')
  assert.equal((await fixture.state()).containers['chosen-postgres'].running, false)
  await make('postgres-start')
  const state = await fixture.state()
  assert.deepEqual(state.containers['chosen-postgres'], {
    running: true,
    image: 'fixture:18',
    publish: '127.0.0.1:55440:5432',
    port: '55440',
    shm: '1g',
  })
  assert.equal(state.commands.filter(({ args }) => args[0] === 'run').length, 1)
  assert.ok(
    state.commands.every(({ engine }) => engine === 'docker'),
    'prefer Docker when both are available',
  )
  await make('postgres-clean')
  assert.deepEqual((await fixture.state()).containers, {})
  await make('postgres-stop')
  await make('postgres-clean')
})

test(
  'readiness has a deadline and cannot create a database in an unready container',
  { timeout: 5000 },
  async (context) => {
    const fixture = await postgresFixture(context, { fail: ['pg_isready'] })
    context.mock.timers.enable({ apis: ['Date'], now: 0 })
    const starting = new LocalPostgres(fixture.env).provision()
    void starting.catch(() => {})
    let polled = false
    for (let attempt = 0; attempt < 150; attempt++) {
      const state = await fixture.state().catch(() => undefined)
      if (state?.commands.some(({ args }) => args[2] === 'pg_isready')) {
        polled = true
        break
      }
      await delay(10)
    }
    assert.equal(polled, true)
    context.mock.timers.setTime(60_001)
    await assert.rejects(starting, /did not become ready within 60 seconds/)
    assert.deepEqual((await fixture.state()).databases, [])
  },
)

test('cleanup distinguishes an absent container from an engine failure without leaking command output', async (context) => {
  const fixture = await postgresFixture(context, { fail: ['ls'] })
  const postgres = new LocalPostgres(fixture.env)
  for (const work of [() => postgres.stop(), () => postgres.clean()]) {
    await assert.rejects(work(), (error) => {
      assert.match(error.message, /failed; check the container engine/)
      assert.doesNotMatch(error.message, /private-command-canary/)
      return true
    })
  }
})

test('explicit engine selection overrides Docker preference and requires a real loopback binding', async (context) => {
  const fixture = await postgresFixture(context, { binding: '0.0.0.0:55432' }, ['docker', 'podman'])
  const postgres = new LocalPostgres({ ...fixture.env, POSTGRES_CONTAINER_ENGINE: 'podman' })
  await assert.rejects(postgres.provision(), /no usable loopback port/)
  const state = await fixture.state()
  assert.ok(state.commands.every(({ engine }) => engine === 'podman'))
  assert.deepEqual(state.databases, [])
})

test('Make dry runs have no container side effects and Rust consumer failures close their database', async (context) => {
  const fixture = await postgresFixture(context)
  const exec = promisify(execFile)
  const cwd = resolve(import.meta.dirname, '..')
  await exec(
    '/usr/bin/make',
    ['-n', 'postgres-start', 'postgres-url', 'postgres-stop', 'postgres-clean', 'postgres-tests'],
    { cwd, env: fixture.env },
  )
  assert.deepEqual((await fixture.state()).commands, [])
  const consumer = join(fixture.directory, 'consumer.mjs')
  const observed = join(fixture.directory, 'consumer.json')
  await writeFile(
    consumer,
    `import { writeFileSync } from 'node:fs'; writeFileSync(${JSON.stringify(observed)}, JSON.stringify({ database: process.env.CORAL_TEST_DATABASE, url: process.env.CORAL_TEST_POSTGRES_URL })); process.exit(17)\n`,
  )
  await assert.rejects(
    exec(
      '/usr/bin/make',
      [
        '--no-print-directory',
        'postgres-tests',
        `RUST_WORKSPACE_TESTS=${process.execPath} ${consumer}`,
      ],
      { cwd, env: fixture.env, timeout: 15_000 },
    ),
    (error) => {
      assert.equal(error.code, 2)
      assert.match(error.stderr, /Error 17/)
      return true
    },
  )
  const result = JSON.parse(await readFile(observed, 'utf8'))
  assert.equal(result.database, 'postgres')
  const state = await fixture.state()
  assert.deepEqual(state.databases, [])
  assert.deepEqual(state.dropped, [new URL(result.url).pathname.slice(1)])
})

test('invalid CLI commands and port overrides fail before touching the container engine', async (context) => {
  const fixture = await postgresFixture(context)
  const exec = promisify(execFile)
  for (const args of [['unknown'], ['start', 'unexpected']]) {
    await assert.rejects(
      exec(process.execPath, [resolve(import.meta.dirname, 'postgres-cli.mjs'), ...args], {
        env: fixture.env,
      }),
      /Usage: node scripts\/postgres-cli.mjs/,
    )
  }
  for (const port of ['-1', '65536', 'not-a-port']) {
    await assert.rejects(
      new LocalPostgres({ ...fixture.env, LOCAL_POSTGRES_PORT: port }).start(),
      /LOCAL_POSTGRES_PORT/,
    )
  }
  assert.deepEqual((await fixture.state()).commands, [])
})

test('failed startup and URL inspection never create a disposable database', async (context) => {
  const fixture = await postgresFixture(context, { fail: ['run'] })
  const postgres = new LocalPostgres(fixture.env)
  await assert.rejects(postgres.url(), /no usable loopback port/)
  await assert.rejects(postgres.provision(), /Postgres startup failed/)
  const state = await fixture.state()
  assert.deepEqual(state.containers, {})
  assert.deepEqual(state.databases, [])
})

test('explicit caller-owned Postgres is validated but never provisioned or dropped', async () => {
  const postgres = new LocalPostgres({ PATH: '' })
  const lease = await postgres.provision('postgres://fixture@localhost/disposable')
  assert.equal(lease.url, 'postgres://fixture@localhost/disposable')
  await lease.close()
  for (const url of ['secret', 'https://secret@example.com/db', 'postgres://localhost/']) {
    await assert.rejects(postgres.provision(url), {
      message: 'Supply a disposable Postgres database URL',
    })
  }
})

test('missing Postgres tooling fails setup rather than passing an unrequested suite', async () => {
  await assert.rejects(new LocalPostgres({ PATH: '' }).provision(), /Postgres startup failed/)
})

test('a failed startup names the engine command and what ended it', async (context) => {
  const startup = 'Postgres startup failed; check Docker/Podman and the local Postgres configuration'
  const cases = [
    [
      { fail: ['run'], stderr: 'first\n2\n3\n4\n5\nport is already allocated' },
      'podman run exited with code 1: 2\n3\n4\n5\nport is already allocated',
    ],
    [
      { fail: ['ls'], stderr: 'cannot reach the daemon' },
      'podman container ls exited with code 1: cannot reach the daemon',
    ],
    [{ killed: ['ls'] }, 'podman container ls was ended by SIGKILL'],
  ]
  for (const [initial, cause] of cases) {
    const fixture = await postgresFixture(context, initial)
    await assert.rejects(new LocalPostgres(fixture.env).start(), {
      message: `${startup}\n${cause}`,
    })
    assert.deepEqual((await fixture.state()).containers, {})
  }
  const none = await postgresFixture(context, {}, [])
  await assert.rejects(new LocalPostgres(none.env).start(), {
    message: `${startup}\nDocker or Podman is required for local Postgres\ndocker --version did not run (ENOENT)\npodman --version did not run (ENOENT)`,
  })
  // An engine that is installed but does not run is not reported as missing.
  const broken = await postgresFixture(context, { fail: ['--version'], stderr: 'broken install' })
  await assert.rejects(new LocalPostgres(broken.env).start(), {
    message: `${startup}\nDocker or Podman is required for local Postgres\ndocker --version did not run (ENOENT)\npodman --version exited with code 1: broken install`,
  })
  await assert.rejects(
    new LocalPostgres({ ...none.env, POSTGRES_CONTAINER_ENGINE: 'absent-engine' }).start(),
    { message: `${startup}\nabsent-engine container ls did not run (ENOENT)` },
  )
})

test('sibling provisioning preserves maintenance connection options, keeps passwords off argv, and falls back safely', async (context) => {
  const noop = await provisionSiblingDatabase(undefined, { PATH: '' })
  assert.equal(noop.postgresURL, undefined)
  await noop.close()

  // Without createdb on PATH, a matching local container provisions via Docker/Podman
  // (including when the default port 5432 is omitted on a 5432 container), while a
  // remote URL surfaces the install hint even when no local container exists.
  const none = await postgresFixture(context, {}, [])
  await assert.rejects(
    provisionSiblingDatabase('postgres://secret-pw@db.example.test/custom?sslmode=require', none.env),
    /Install PostgreSQL client tools \(createdb and dropdb\) to provision sibling databases against E2E_POSTGRES_URL/,
  )

  const localFixture = await postgresFixture(context)
  await new LocalPostgres({ ...localFixture.env, LOCAL_POSTGRES_PORT: '5432' }).start()
  const fallback = await provisionSiblingDatabase(
    'postgres://postgres:postgres@127.0.0.1/reel',
    localFixture.env,
  )
  assert.match(fallback.postgresURL, /^postgres:\/\/postgres:postgres@127\.0\.0\.1:5432\/coral_test_/)
  await fallback.close()

  // With createdb/dropdb on PATH, --maintenance-db preserves the maintenance DB
  // and query options while PGPASSWORD carries the password outside argv.
  const binDir = join(localFixture.directory, 'pg-bin')
  const logFile = join(localFixture.directory, 'pg-calls.json')
  const { mkdir, chmod } = await import('node:fs/promises')
  await mkdir(binDir, { recursive: true })
  const stubScript = `#!/usr/bin/env node
import { readFileSync, writeFileSync } from 'node:fs'
const file = ${JSON.stringify(logFile)}
const prev = JSON.parse(readFileSync(file, 'utf8'))
prev.push({ tool: process.argv[1].split('/').pop(), args: process.argv.slice(2), pw: process.env.PGPASSWORD })
writeFileSync(file, JSON.stringify(prev))
if (process.env.FAIL_PG === '1') { console.error('postgres://private-canary@host/db'); process.exit(1) }
`
  await writeFile(logFile, '[]')
  for (const tool of ['createdb', 'dropdb']) {
    const toolPath = join(binDir, tool)
    await writeFile(toolPath, stubScript)
    await chmod(toolPath, 0o755)
  }
  const clientEnv = { ...localFixture.env, PATH: `${binDir}:${localFixture.env.PATH}` }
  const sibling = await provisionSiblingDatabase(
    'postgres://admin:super-secret@[::1]:6432/maint_db?sslmode=verify-full',
    clientEnv,
  )
  const dbName = new URL(sibling.postgresURL).pathname.slice(1)
  assert.equal(
    sibling.postgresURL,
    `postgres://admin:super-secret@[::1]:6432/${dbName}?sslmode=verify-full`,
  )
  await sibling.close()
  await sibling.close()
  const calls = JSON.parse(await readFile(logFile, 'utf8'))
  assert.deepEqual(calls, [
    {
      tool: 'createdb',
      args: ['--maintenance-db', 'postgres://admin@[::1]:6432/maint_db?sslmode=verify-full', dbName],
      pw: 'super-secret',
    },
    {
      tool: 'dropdb',
      args: [
        '--if-exists',
        '--force',
        '--maintenance-db',
        'postgres://admin@[::1]:6432/maint_db?sslmode=verify-full',
        dbName,
      ],
      pw: 'super-secret',
    },
  ])

  await assert.rejects(
    provisionSiblingDatabase('postgres://admin:super-secret@127.0.0.1:6432/maint_db', {
      ...clientEnv,
      FAIL_PG: '1',
    }),
    (error) => {
      assert.match(error.message, /Postgres setup and cleanup failed; remove disposable database coral_test_/)
      assert.doesNotMatch(error.message, /super-secret|private-canary|postgres:\/\//)
      return true
    },
  )
})

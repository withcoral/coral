import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import { createServer } from 'node:http'
import { createServer as createTcpServer } from 'node:net'
import { mkdtemp, readFile, rename, rm, stat, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { basename, join, sep } from 'node:path'
import { test } from 'node:test'
import { promisify } from 'node:util'

import { collectResults, collectScenarios } from './artifacts.ts'
import { bootstrapConfig, desktopRoot, reefRoot, runsRoot } from './config.ts'
import { postgresFixture } from '../../../../scripts/postgres.fixture.ts'

const exec = promisify(execFile)

const discover = async (database: string, suite = 'main', attached = '') => {
  const { stdout } = await exec(
    process.execPath,
    [
      'node_modules/vitest/vitest.mjs',
      'list',
      '--config',
      'e2e/vitest.config.ts',
      '--filesOnly',
      '--json',
    ],
    {
      cwd: reefRoot,
      env: {
        PATH: process.env.PATH,
        HOME: process.env.HOME,
        E2E_SUITE: suite,
        E2E_DATABASE: database,
        E2E_BASE_URL: attached,
      },
      timeout: 30_000,
    },
  )
  return JSON.parse(stdout) as { file: string; projectName: string }[]
}

test('product discovery includes new and renamed scenarios on both databases without a registry', async () => {
  const directory = await mkdtemp(join(reefRoot, 'e2e/scenarios/main/shell/discovery-'))
  const original = join(directory, 'new-journey.test.ts')
  const renamed = join(directory, 'renamed-journey.test.ts')
  try {
    await writeFile(original, '')
    const sqlite = await discover('sqlite')
    assert.ok(
      sqlite.some(({ file }) => file === original),
      'new product files are discovered',
    )
    assert.ok(sqlite.every(({ projectName }) => projectName === 'main-sqlite'))
    assert.ok(sqlite.some(({ file }) => file.endsWith('/accounts/authority.test.ts')))
    assert.ok(sqlite.some(({ file }) => file.endsWith('/providers/catalog/tool-count.test.ts')))
    const postgres = await discover('postgres')
    assert.deepEqual(
      postgres.map(({ file }) => file).toSorted(),
      sqlite.map(({ file }) => file).toSorted(),
    )
    assert.ok(postgres.every(({ projectName }) => projectName === 'main-postgres'))
    await rename(original, renamed)
    const next = await discover('sqlite')
    assert.ok(next.some(({ file }) => file === renamed))
    assert.ok(!next.some(({ file }) => file === original))
    for (const [suite, database] of [
      ['local-mode', 'sqlite'],
      ['desktop', 'sqlite'],
      ['multi-instance', 'postgres'],
    ]) {
      const focused = await discover(database, suite)
      assert.ok(focused.length > 0)
      assert.ok(
        focused.every(
          ({ file, projectName }) =>
            file.includes(`/e2e/scenarios/${suite}/`) && projectName === suite,
        ),
      )
      assert.ok(!sqlite.some(({ file }) => focused.some((check) => check.file === file)))
    }
    const attached = await discover('sqlite', 'local-mode', 'http://127.0.0.1:3000')
    assert.deepEqual(
      attached.map(({ file }) => file),
      [join(reefRoot, 'e2e/scenarios/local-mode/entry.test.ts')],
    )
  } finally {
    await rm(directory, { recursive: true, force: true })
  }
})

test('one Vitest command shares its run identity and converter decision across projects', async () => {
  const fixture = await mkdtemp(join(tmpdir(), 'reel-command-'))
  const runs = new Set<string>()
  try {
    const setup = join(fixture, 'setup.mjs')
    // Lightweight target adapters exercise real Vitest bootstrap, injection,
    // reporter ordering and teardown without booting Coral or an identity server.
    await writeFile(
      setup,
      `
      import { writeFile } from 'node:fs/promises'
      import { join } from 'node:path'
      export default async function(project) {
        const shared = project.getProvidedContext().reelBootstrap
        if (!shared) throw new Error('Shared bootstrap missing')
        const target = { name: project.name, baseURL: 'http://127.0.0.1:0' }
        project.provide('reel', { runDir: shared.runDir, target, film: shared.film, ffmpegBinary: shared.ffmpegBinary })
        const save = state => writeFile(join(shared.runDir, target.name, 'target.json'), JSON.stringify({ name: target.name, state, pids: [] }))
        await save('ready')
        return () => save('closed')
      }
    `,
    )
    const names = ['local-mode', 'main-sqlite', 'main-postgres']
    for (const name of names) {
      await writeFile(
        join(fixture, `${name}.test.ts`),
        `
        import { inject, test } from ${JSON.stringify(import.meta.resolve('vitest'))}
        import { writeFile } from 'node:fs/promises'
        import { join } from 'node:path'
        test('The same scenario on another target', async () => {
          const config = inject('reel')
          await writeFile(join(config.runDir, config.target.name, 'observed.json'), JSON.stringify(config))
        })
      `,
      )
    }
    const configPath = join(fixture, 'vitest.config.mjs')
    await writeFile(
      configPath,
      `export default ${JSON.stringify({
        root: reefRoot,
        test: {
          fileParallelism: false,
          maxWorkers: 1,
          reporters: [join(reefRoot, 'e2e/support/scenario-reporter.ts')],
          projects: names.map((name) => ({
            extends: true,
            test: { name, include: [join(fixture, `${name}.test.ts`)], globalSetup: [setup] },
          })),
        },
      })}`,
    )
    for (let command = 0; command < 2; command++) {
      const selectedRun = command === 0 ? bootstrapConfig({}).runDir : undefined
      // Only a film records video, so only a film checks for the converter.
      const film = command === 0
      const { stdout, stderr } = await exec(
        process.execPath,
        ['node_modules/vitest/vitest.mjs', 'run', '--config', configPath],
        {
          cwd: reefRoot,
          env: {
            ...process.env,
            E2E_BASE_URL: '',
            E2E_HARNESS_PROBES: '1',
            E2E_FILM: film ? '1' : '0',
            E2E_FFMPEG_BINARY: join(fixture, 'missing-ffmpeg'),
            E2E_SOURCE_COMMIT: 'a'.repeat(40),
            E2E_SOURCE_DIRTY: '0',
            E2E_RUN_ID: selectedRun ? basename(selectedRun) : undefined,
          },
          timeout: 30_000,
          killSignal: 'SIGKILL',
        },
      )
      const output = stdout + stderr
      const reported = [...output.matchAll(/Reel artifacts: (.+)\/index.html/g)].map(
        (match) => match[1],
      )
      for (const dir of reported) {
        assert.ok(dir.startsWith(runsRoot + sep))
        runs.add(dir)
      }
      assert.equal(reported.length, 1, `Projects must not create separate viewer runs:\n${output}`)
      assert.equal(
        (output.match(/ffmpeg not found; keeping WebM recordings\./g) ?? []).length,
        film ? 1 : 0,
      )
      const dir = reported[0]
      if (selectedRun) assert.equal(dir, selectedRun, 'use the final container-mounted directory')
      const metadata = JSON.parse(await readFile(join(dir, 'run.json'), 'utf8'))
      assert.deepEqual(metadata.targets.toSorted(), names.toSorted())
      assert.equal(metadata.commit, 'a'.repeat(40), 'container source evidence needs no .git mount')
      assert.equal(metadata.dirty, false)
      const scenarios = await collectScenarios(dir)
      assert.equal(scenarios.length, names.length)
      assert.ok(scenarios.every(({ result }) => result.status === 'passed'))
      for (const name of names) {
        const observed = JSON.parse(await readFile(join(dir, name, 'observed.json'), 'utf8'))
        assert.equal(observed.runDir, dir)
        assert.equal(observed.ffmpegBinary, null)
        const target = JSON.parse(await readFile(join(dir, name, 'target.json'), 'utf8'))
        assert.equal(target.name, name)
        assert.equal(target.state, 'closed')
      }
    }
    assert.equal(runs.size, 2, 'Separate commands must retain separate run identities')
  } finally {
    await rm(fixture, { recursive: true, force: true })
    for (const dir of runs) await rm(dir, { recursive: true, force: true })
  }
})

test('failed product setup records a failed target, never a passing scenario', async () => {
  let runDir: string | undefined
  try {
    await assert.rejects(
      exec(
        process.execPath,
        [
          'node_modules/vitest/vitest.mjs',
          'run',
          '--config',
          'e2e/vitest.config.ts',
          'providers/catalog/tool-count',
        ],
        {
          cwd: reefRoot,
          env: {
            PATH: process.env.PATH,
            HOME: process.env.HOME,
            E2E_SUITE: 'main',
            E2E_DATABASE: 'sqlite',
            E2E_SOURCE_COMMIT: 'b'.repeat(40),
            E2E_SOURCE_DIRTY: '0',
            E2E_CORAL_BINARY: '/must-not-start',
            E2E_FIXTURE_BIND_HOST: '127.0.0.1',
            E2E_FIXTURE_PUBLIC_HOST: '10.254.254.254',
            E2E_FIXTURE_TLS_CERT: '/missing/cert',
            E2E_FIXTURE_TLS_KEY: '/missing/key',
            E2E_FIXTURE_CA: '/missing/ca',
          },
          timeout: 30_000,
        },
      ),
      (error: Error & { stdout?: string; stderr?: string }) => {
        const output = (error.stdout ?? '') + (error.stderr ?? '')
        runDir = output.match(/Reel artifacts: (.+)\/index.html/)?.[1]
        assert.match(output, /Fixture TLS requires readable/)
        return true
      },
    )
    assert.ok(runDir?.startsWith(runsRoot + sep))
    const metadata = JSON.parse(await readFile(join(runDir!, 'run.json'), 'utf8'))
    assert.deepEqual(metadata.targets, ['main-sqlite'])
    const target = JSON.parse(await readFile(join(runDir!, 'main-sqlite', 'target.json'), 'utf8'))
    assert.equal(target.state, 'failed')
    assert.match(target.error, /Target setup failed/)
    assert.deepEqual(target.pids, [])
    assert.ok((await collectScenarios(runDir!)).every(({ result }) => result.status !== 'passed'))
  } finally {
    if (runDir?.startsWith(runsRoot + sep)) await rm(runDir, { recursive: true, force: true })
  }
})

test('Postgres provisioning is released when Reel fixture validation fails before building', async (context) => {
  const fixture = await postgresFixture(context)
  await assert.rejects(
    exec(process.execPath, ['e2e/scripts/run.ts', '--database', 'postgres'], {
      cwd: reefRoot,
      env: {
        ...fixture.env,
        CORAL_TEST_POSTGRES_URL: 'postgres://private-canary@localhost/developer',
        E2E_FIXTURE_BIND_HOST: '127.0.0.1',
        E2E_FIXTURE_PUBLIC_HOST: '10.254.254.254',
        E2E_FIXTURE_TLS_CERT: '/missing/cert',
        E2E_FIXTURE_TLS_KEY: '/missing/key',
        E2E_FIXTURE_CA: '/missing/ca',
      },
      timeout: 30_000,
    }),
    (error: Error & { stdout?: string; stderr?: string }) => {
      assert.match(error.stderr ?? '', /Fixture TLS requires readable/)
      assert.doesNotMatch((error.stdout ?? '') + (error.stderr ?? ''), /private-canary/)
      return true
    },
  )
  const state = await fixture.state()
  assert.deepEqual(state.databases, [])
  assert.equal(state.dropped.length, 1)
  assert.match(state.dropped[0], /^coral_test_/)
})

test('runner spawns commands directly, cleans up process groups, and skips prebuilt Reef and protos when E2E_PREBUILT_REEF=1', async () => {
  const fixture = await mkdtemp(join(tmpdir(), 'reel-direct-spawn-'))
  try {
    const orphanScript = join(fixture, 'orphan.mjs')
    await writeFile(
      orphanScript,
      `
      import { connect } from 'node:net'
      const port = Number(process.argv[2])
      const socket = connect(port, '127.0.0.1', () => process.stdout.write('connected'))
      setTimeout(() => socket.end(), 15000)
      `,
    )
    const entry = join(fixture, 'entry.mjs')
    await writeFile(
      entry,
      `
      import childProcess from 'node:child_process'
      import { syncBuiltinESMExports } from 'node:module'
      import { appendFileSync } from 'node:fs'

      const realSpawn = childProcess.spawn
      childProcess.spawn = (command, args, options) => {
        appendFileSync(
          process.env.FAKE_SPAWN_LOG,
          JSON.stringify({ command, args, cwd: options?.cwd, stdio: options?.stdio }) + '\\n',
        )
        if (process.env.FAKE_ORPHAN_PORT && args.includes('node_modules/vitest/vitest.mjs')) {
          const orphanPort = process.env.FAKE_ORPHAN_PORT
          const orphanScript = ${JSON.stringify(orphanScript)}
          return realSpawn(
            process.execPath,
            [
              '-e',
              'const { spawn } = require("node:child_process");' +
                'const child = spawn(process.execPath, [' + JSON.stringify(orphanScript) + ', ' + JSON.stringify(orphanPort) + '], { stdio: ["ignore", "pipe", "ignore"] });' +
                'child.stdout.once("data", () => process.exit(7));',
            ],
            options,
          )
        }
        return realSpawn(process.execPath, ['-e', 'process.exit(0)'], options)
      }
      syncBuiltinESMExports()
      await import(${JSON.stringify(join(reefRoot, 'e2e/scripts/run.ts'))})
      `,
    )

    const runCase = async (
      cliArgs: string[],
      extraEnv: Record<string, string | undefined>,
    ): Promise<{ command: string; args: string[]; cwd: string; stdio: unknown }[]> => {
      const logFile = join(fixture, `log-${Math.random().toString(36).slice(2)}.jsonl`)
      await exec(process.execPath, [entry, ...cliArgs], {
        cwd: reefRoot,
        env: {
          ...process.env,
          E2E_BASE_URL: '',
          E2E_CORAL_BINARY: '/prebuilt/coral',
          E2E_PREBUILT_REEF: '',
          FAKE_SPAWN_LOG: logFile,
          ...extraEnv,
        },
        timeout: 15_000,
      })
      return (await readFile(logFile, 'utf8'))
        .trim()
        .split('\n')
        .map((line) => JSON.parse(line))
    }

    const native = await runCase([], { E2E_PREBUILT_REEF: undefined })
    assert.deepEqual(
      native.map((item) => [item.command, item.args[0], item.args[1], item.cwd, item.stdio]),
      [
        ['npm', 'run', 'build', reefRoot, 'inherit'],
        ['npm', 'run', 'e2e:proto:gen', reefRoot, 'inherit'],
        [process.execPath, 'node_modules/vitest/vitest.mjs', 'run', reefRoot, 'inherit'],
      ],
    )
    assert.ok(
      native.every((item) => !item.args.some((arg) => arg.includes('owned-command'))),
      'commands spawn directly without owned-command.mjs',
    )

    const prebuilt = await runCase([], { E2E_PREBUILT_REEF: '1' })
    assert.deepEqual(
      prebuilt.map((item) => [item.command, item.args[0], item.args[1]]),
      [[process.execPath, 'node_modules/vitest/vitest.mjs', 'run']],
    )

    if (process.platform === 'linux') {
      const desktopPrebuilt = await runCase(['--suite', 'desktop'], { E2E_PREBUILT_REEF: '1' })
      assert.deepEqual(
        desktopPrebuilt.map((item) => [item.command, item.args[0], item.args[1], item.cwd]),
        [
          ['npm', 'run', 'stage', desktopRoot],
          ['npm', 'run', 'package', desktopRoot],
          ['npm', 'exec', '--', desktopRoot],
          [process.execPath, 'node_modules/vitest/vitest.mjs', 'run', reefRoot],
        ],
      )
    }

    let resolveClosed!: () => void
    const orphanClosed = new Promise<void>((resolve) => {
      resolveClosed = resolve
    })
    let orphanConnected = false
    const witness = createTcpServer((socket) => {
      orphanConnected = true
      socket.once('close', () => resolveClosed())
    })
    await new Promise<void>((resolve, reject) => {
      witness.once('error', reject)
      witness.listen(0, '127.0.0.1', resolve)
    })
    const orphanPort = (witness.address() as { port: number }).port
    const failLog = join(fixture, 'fail.jsonl')
    try {
      await assert.rejects(
        exec(process.execPath, [entry], {
          cwd: reefRoot,
          env: {
            ...process.env,
            E2E_BASE_URL: '',
            E2E_CORAL_BINARY: '/prebuilt/coral',
            E2E_PREBUILT_REEF: '1',
            FAKE_SPAWN_LOG: failLog,
            FAKE_ORPHAN_PORT: String(orphanPort),
          },
          timeout: 15_000,
        }),
        (error: Error & { code?: number; stderr?: string }) => {
          assert.equal(error.code, 1)
          assert.match(error.stderr ?? '', /failed \(7\)/)
          return true
        },
      )
      assert.equal(orphanConnected, true, 'grandchild started inside the command process group')
      await Promise.race([
        orphanClosed,
        new Promise((_, reject) =>
          setTimeout(() => reject(new Error('Orphan process survived runner cleanup')), 2000),
        ),
      ])
    } finally {
      await new Promise<void>((resolve) => witness.close(() => resolve()))
    }
  } finally {
    await rm(fixture, { recursive: true, force: true })
  }
})

test('ScenarioReporter skips redundant onTestRunEnd scenario rewrites while reconciling skips, retries, and cleanup failures', async () => {
  const fixture = await mkdtemp(join(tmpdir(), 'reel-reporter-dedup-'))
  let runDir: string | undefined
  try {
    const setup = join(fixture, 'setup.mjs')
    const settledInodesFile = join(fixture, 'settled-inodes.json')
    await writeFile(
      setup,
      `
      import { writeFile } from 'node:fs/promises'
      import { join } from 'node:path'
      export default async function(project) {
        const shared = project.getProvidedContext().reelBootstrap
        const target = { name: project.name, baseURL: 'http://127.0.0.1:0' }
        project.provide('reel', { runDir: shared.runDir, target, film: false, ffmpegBinary: null })
        const save = (state) => writeFile(join(shared.runDir, target.name, 'target.json'), JSON.stringify({ name: target.name, state, pids: [] }))
        await save('ready')
        return () => save('closed')
      }
      `,
    )
    await writeFile(
      join(fixture, '01-cases.test.ts'),
      `
      import { test } from ${JSON.stringify(import.meta.resolve('vitest'))}

      test('already settled', () => {})

      test.skip('skipped without callback', () => {})

      test('retried to green', { retry: 1 }, ({ task }) => {
        if ((task.result?.retryCount ?? 0) < 1) throw new Error('FIRST_ATTEMPT_FAILURE')
      })

      test('late cleanup failure', (context) => {
        context.onTestFinished(() => {
          throw new Error('CLEANUP_HOOK_FAILURE')
        })
      })
      `,
    )
    await writeFile(
      join(fixture, '02-observe.test.ts'),
      `
      import { readdir, readFile, stat, writeFile } from 'node:fs/promises'
      import { join } from 'node:path'
      import { setTimeout as delay } from 'node:timers/promises'
      import { inject, test } from ${JSON.stringify(import.meta.resolve('vitest'))}

      test('observe settled inodes before onTestRunEnd', async () => {
        const { runDir, target } = inject('reel')
        const targetDir = join(runDir, target.name)
        const deadline = Date.now() + 5000
        while (Date.now() < deadline) {
          for (const entry of await readdir(targetDir, { withFileTypes: true })) {
            if (!entry.isDirectory()) continue
            const scenarioPath = join(targetDir, entry.name, 'scenario.json')
            const htmlPath = join(targetDir, entry.name, 'index.html')
            const parsed = await readFile(scenarioPath, 'utf8').then(JSON.parse, () => null)
            if (parsed?.scenario?.includes('already settled') && parsed.status === 'passed') {
              await writeFile(
                ${JSON.stringify(settledInodesFile)},
                JSON.stringify({
                  dir: join(targetDir, entry.name),
                  scenarioIno: (await stat(scenarioPath)).ino,
                  htmlIno: (await stat(htmlPath)).ino,
                }),
              )
              return
            }
          }
          await delay(25)
        }
        throw new Error('Settled scenario metadata did not flush during onTestCaseResult')
      })
      `,
    )
    const configPath = join(fixture, 'vitest.config.mjs')
    await writeFile(
      configPath,
      `
      import { BaseSequencer } from ${JSON.stringify(import.meta.resolve('vitest/node'))}
      class OrderedSequencer extends BaseSequencer {
        async sort(files) {
          return [...files].sort((a, b) => a.moduleId.localeCompare(b.moduleId))
        }
      }
      export default {
        root: ${JSON.stringify(reefRoot)},
        test: {
          fileParallelism: false,
          maxWorkers: 1,
          isolate: false,
          sequence: { sequencer: OrderedSequencer },
          reporters: ['default', ${JSON.stringify(join(reefRoot, 'e2e/support/scenario-reporter.ts'))}],
          projects: [
            {
              extends: true,
              test: {
                name: 'local-mode',
                include: [
                  ${JSON.stringify(join(fixture, '01-cases.test.ts'))},
                  ${JSON.stringify(join(fixture, '02-observe.test.ts'))},
                ],
                globalSetup: [${JSON.stringify(setup)}],
              },
            },
          ],
        },
      }
      `,
    )

    let vitestOutput = ''
    await assert.rejects(
      exec(process.execPath, ['node_modules/vitest/vitest.mjs', 'run', '--config', configPath], {
        cwd: reefRoot,
        env: {
          ...process.env,
          E2E_BASE_URL: '',
          E2E_HARNESS_PROBES: '1',
          E2E_FILM: '0',
          E2E_SOURCE_COMMIT: 'c'.repeat(40),
          E2E_SOURCE_DIRTY: '0',
        },
        timeout: 30_000,
      }),
      (error: Error & { stdout?: string; stderr?: string }) => {
        vitestOutput = (error.stdout ?? '') + (error.stderr ?? '')
        runDir = vitestOutput.match(/Reel artifacts: (.+)\/index.html/)?.[1]
        return Boolean(runDir)
      },
    )
    assert.ok(runDir?.startsWith(runsRoot + sep), vitestOutput)

    const observed = JSON.parse(
      await readFile(settledInodesFile, 'utf8').catch((err) => {
        throw new Error(`${String(err)}\n${vitestOutput}`)
      }),
    ) as {
      dir: string
      scenarioIno: number
      htmlIno: number
    }
    assert.equal(
      (await stat(join(observed.dir, 'scenario.json'))).ino,
      observed.scenarioIno,
      'onTestRunEnd skips rewriting scenario.json when final outcome already matches',
    )
    assert.equal(
      (await stat(join(observed.dir, 'index.html'))).ino,
      observed.htmlIno,
      'onTestRunEnd skips re-rendering scenario HTML when final outcome already matches',
    )

    const scenarios = await collectScenarios(runDir!)
    assert.equal(scenarios.length, 5)
    const byName = new Map(scenarios.map(({ result }) => [result.scenario, result]))
    assert.equal(byName.get('already settled')?.status, 'passed')
    assert.equal(byName.get('skipped without callback')?.status, 'skipped')
    assert.equal(byName.get('retried to green')?.status, 'passed')
    assert.equal(byName.get('retried to green')?.retries, 1)
    assert.equal(byName.get('late cleanup failure')?.status, 'failed')
    assert.match(byName.get('late cleanup failure')?.failure ?? '', /CLEANUP_HOOK_FAILURE/)

    const runHtml = await readFile(join(runDir!, 'index.html'), 'utf8')
    assert.match(runHtml, /1 failed/)
    assert.match(runHtml, /Skipped/)
  } finally {
    await rm(fixture, { recursive: true, force: true })
    if (runDir?.startsWith(runsRoot + sep)) await rm(runDir, { recursive: true, force: true })
  }
})

test('workers reuse one Chromium browser across files, recover from disconnects, and cache bootstrap Owner credentials safely', async () => {
  const fixture = await mkdtemp(join(tmpdir(), 'reel-worker-reuse-'))
  let runDir: string | undefined
  let logins = 0
  let tokens = 0
  let codes = 0
  let ttlSeconds = 3600
  let nowSecondsOverride: number | null = null

  const server = createServer((request, response) => {
    void (async () => {
      const origin = `http://${request.headers.host}`
      const url = new URL(request.url!, origin)
      const readForm = async () => {
        let body = ''
        for await (const chunk of request) body += chunk.toString()
        return body
      }
      if (url.pathname === '/stats' && request.method === 'GET') {
        response
          .writeHead(200, { 'content-type': 'application/json' })
          .end(JSON.stringify({ logins, tokens }))
        return
      }
      if (url.pathname === '/control' && request.method === 'POST') {
        const next = JSON.parse(await readForm()) as {
          ttlSeconds?: number
          nowSeconds?: number | null
        }
        if (next.ttlSeconds !== undefined) ttlSeconds = next.ttlSeconds
        if (next.nowSeconds !== undefined) nowSecondsOverride = next.nowSeconds
        response.writeHead(204).end()
        return
      }
      if (url.pathname === '/' && request.method === 'GET') {
        if (/reef_session=valid-\d+/.test(request.headers.cookie ?? '')) {
          response
            .writeHead(200, { 'content-type': 'text/html; charset=utf-8' })
            .end(
              '<!doctype html><html><body><button>Open account menu for Organization Owner</button>' +
                '<form method="post" action="/logout"><button type="submit">Sign out</button></form>' +
                "<button type=\"button\" onclick=\"fetch('/logout.data', { method: 'POST' }).then(() => location.assign('/login?signedOut=1'))\">Single Fetch sign out</button>" +
                '</body></html>',
            )
        } else {
          response.writeHead(302, { location: `${origin}/interaction/login` }).end()
        }
        return
      }
      if (url.pathname === '/logout' && request.method === 'POST') {
        response
          .writeHead(302, {
            'set-cookie': 'reef_session=; Path=/; Max-Age=0',
            location: `${origin}/login?signedOut=1`,
          })
          .end()
        return
      }
      if (url.pathname === '/logout.data' && request.method === 'POST') {
        response
          .writeHead(200, {
            'content-type': 'application/json; charset=utf-8',
            'set-cookie': 'reef_session=; Path=/; Max-Age=0',
          })
          .end(JSON.stringify({ redirect: '/login?signedOut=1' }))
        return
      }
      if (url.pathname === '/login' && request.method === 'GET') {
        response
          .writeHead(200, { 'content-type': 'text/html; charset=utf-8' })
          .end('<!doctype html><html><body><h1>You are signed out</h1></body></html>')
        return
      }
      if (url.pathname === '/interaction/login' && request.method === 'GET') {
        response
          .writeHead(200, {
            'content-type': 'text/html; charset=utf-8',
            // Match oidc-provider's 300 s /interaction/<uid> cookies alongside 3600 s session cookies.
            'set-cookie': [
              '_interaction=interaction-uid; Path=/interaction/login; Max-Age=300; HttpOnly',
              '_interaction.sig=interaction-sig; Path=/interaction/login; Max-Age=300; HttpOnly',
            ],
          })
          .end(
            '<!doctype html><html><body><h1>Synthetic identity provider</h1>' +
              '<form method="post" action="/interaction/login">' +
              '<button name="account" value="owner-subject">Organization Owner</button>' +
              '<button name="account" value="alice-subject">Alice</button>' +
              '</form></body></html>',
          )
        return
      }
      if (url.pathname === '/interaction/login' && request.method === 'POST') {
        await readForm()
        const loginId = ++logins
        response
          .writeHead(302, {
            'set-cookie': [
              `reef_session=valid-${loginId}; Path=/; Max-Age=${ttlSeconds}`,
              `_session=idp-session-${loginId}; Path=/; Max-Age=${ttlSeconds}; HttpOnly`,
              `_session.sig=idp-sig-${loginId}; Path=/; Max-Age=${ttlSeconds}; HttpOnly`,
            ],
            location: `${origin}/`,
          })
          .end()
        return
      }
      if (url.pathname === '/.well-known/oauth-client' && request.method === 'GET') {
        response.writeHead(200, { 'content-type': 'application/json' }).end(
          JSON.stringify({
            client_id: `${origin}/.well-known/oauth-client`,
            redirect_uris: [`${origin}/fixture/callback`],
          }),
        )
        return
      }
      if (url.pathname === '/fixture/callback' && request.method === 'GET') {
        response
          .writeHead(200, { 'content-type': 'text/html; charset=utf-8' })
          .end('<!doctype html><title>Fixture callback</title><h1>Received</h1>')
        return
      }
      if (url.pathname === '/oauth/authorize' && request.method === 'GET') {
        const redirectUri = url.searchParams.get('redirect_uri')!
        const state = url.searchParams.get('state')!
        response
          .writeHead(302, {
            location: `${redirectUri}?code=code-${++codes}&state=${encodeURIComponent(state)}`,
          })
          .end()
        return
      }
      if (url.pathname === '/oauth/token' && request.method === 'POST') {
        await readForm()
        tokens++
        const iat = nowSecondsOverride ?? Math.floor(Date.now() / 1000)
        const exp = iat + ttlSeconds
        const payload = Buffer.from(JSON.stringify({ sub: 'coral-owner-id', iat, exp })).toString(
          'base64url',
        )
        response
          .writeHead(200, { 'content-type': 'application/json' })
          .end(JSON.stringify({ token_type: 'Bearer', access_token: `e30.${payload}.sig` }))
        return
      }
      response.writeHead(404).end()
    })()
  })
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, '127.0.0.1', resolve)
  })
  const origin = `http://127.0.0.1:${(server.address() as { port: number }).port}`

  try {
    const setup = join(fixture, 'setup.mjs')
    const pidReport = join(fixture, 'pids.json')
    const target = {
      name: 'main-sqlite',
      baseURL: origin,
      mcpURL: origin,
      authentication: {
        issuerURL: origin,
        oidcURL: origin,
        owner: {
          subject: 'owner-subject',
          label: 'Organization Owner',
          email: 'owner@example.test',
        },
      },
    }
    await writeFile(
      setup,
      `
      import { writeFile } from 'node:fs/promises'
      import { join } from 'node:path'
      export default async function(project) {
        const shared = project.getProvidedContext().reelBootstrap
        const target = ${JSON.stringify(target)}
        project.provide('reel', { runDir: shared.runDir, target, film: false, ffmpegBinary: null })
        const save = (state) => writeFile(join(shared.runDir, target.name, 'target.json'), JSON.stringify({ name: target.name, state, pids: [] }))
        await save('ready')
        return () => save('closed')
      }
      `,
    )
    const actorsPath = join(reefRoot, 'e2e/support/actors.ts')
    const browserSessionPath = join(reefRoot, 'e2e/support/browser-session.ts')
    const osProcessesPath = join(reefRoot, 'e2e/support/os-processes.ts')

    await writeFile(
      join(fixture, '01-first-file.test.ts'),
      `
      import { writeFile } from 'node:fs/promises'
      import { expect, test } from ${JSON.stringify(import.meta.resolve('vitest'))}
      import { authenticatedTarget, loginActor } from ${JSON.stringify(actorsPath)}
      import { withBrowserSession } from ${JSON.stringify(browserSessionPath)}
      import { descendantProcesses } from ${JSON.stringify(osProcessesPath)}

      const chromiumPids = async () =>
        (await descendantProcesses(process.pid))
          .filter(
            (row) => row.args.includes('--remote-debugging-pipe') && !row.args.includes('--type='),
          )
          .map((row) => row.pid)

      test('caches bootstrap Owner with oidc-provider interaction cookies, isolates clones, and reuses Chromium across sessions', async (context) => {
        const target = authenticatedTarget()
        const first = await loginActor(context, target.authentication.owner)
        expect(first.storageState.cookies.length).toBeGreaterThan(0)
        expect(
          first.storageState.cookies.some(
            (cookie) => cookie.name === '_interaction' && cookie.path === '/interaction/login',
          ),
        ).toBe(true)
        // Mutate the returned storageState to prove the cache returns an isolated clone.
        first.storageState.cookies.length = 0

        const second = await loginActor(context, target.authentication.owner)
        expect(second.storageState.cookies.length).toBeGreaterThan(0)
        expect(second.accessToken).toBe(first.accessToken)

        const statsAfterOwner = await (await fetch('${origin}/stats')).json()
        expect(statsAfterOwner).toEqual({ logins: 1, tokens: 1 })

        let firstSessionBrowserPids: number[] = []
        await withBrowserSession(
          context,
          async ({ page }) => {
            await page.goto('/')
            firstSessionBrowserPids = await chromiumPids()
          },
          { actor: second.label, storageState: second.storageState },
        )
        expect(firstSessionBrowserPids).toHaveLength(1)

        // Non-owner users and helm-install targets bypass the bootstrap Owner cache,
        // and signing out another user's session leaves the cached Owner intact.
        const alice = await loginActor(context, {
          subject: 'alice-subject',
          label: 'Alice',
          email: 'alice@example.test',
        })
        await withBrowserSession(
          context,
          async ({ page }) => {
            await page.goto('/')
            await page.getByRole('button', { name: 'Single Fetch sign out', exact: true }).click()
            await page.getByRole('heading', { name: 'You are signed out', exact: true }).waitFor()
          },
          { actor: alice.label, storageState: alice.storageState },
        )
        await loginActor(
          context,
          target.authentication.owner,
          { ...target, name: 'helm-install' },
        )
        expect(await (await fetch('${origin}/stats')).json()).toEqual({ logins: 3, tokens: 3 })

        const secondSessionPids = await chromiumPids()
        expect(secondSessionPids).toEqual(firstSessionBrowserPids)
        await writeFile(${JSON.stringify(pidReport)}, JSON.stringify({ firstFilePid: firstSessionBrowserPids[0] }))
      })
      `,
    )

    await writeFile(
      join(fixture, '02-second-file.test.ts'),
      `
      import { readFile, writeFile } from 'node:fs/promises'
      import { expect, test, vi } from ${JSON.stringify(import.meta.resolve('vitest'))}
      import { authenticatedTarget, loginActor, withOwnerSession } from ${JSON.stringify(actorsPath)}
      import { withBrowserSession } from ${JSON.stringify(browserSessionPath)}
      import { descendantProcesses } from ${JSON.stringify(osProcessesPath)}

      const chromiumPids = async () =>
        (await descendantProcesses(process.pid))
          .filter(
            (row) => row.args.includes('--remote-debugging-pipe') && !row.args.includes('--type='),
          )
          .map((row) => row.pid)

      test('shares browser and Owner cache across files, refreshes on TTL or Single Fetch logout, and relaunches after disconnect', async (context) => {
        const { firstFilePid } = JSON.parse(await readFile(${JSON.stringify(pidReport)}, 'utf8'))
        const target = authenticatedTarget()

        // Cross-file cache hit: zero new logins (Alice's logout did not evict Owner).
        await loginActor(context, target.authentication.owner)
        expect(await (await fetch('${origin}/stats')).json()).toEqual({ logins: 3, tokens: 3 })
        expect(await chromiumPids()).toEqual([firstFilePid])

        // Advance Date past the 40-minute refresh threshold without affecting real timers.
        const futureMs = Date.now() + 41 * 60 * 1000
        vi.useFakeTimers({ toFake: ['Date'] })
        vi.setSystemTime(futureMs)
        await fetch('${origin}/control', {
          method: 'POST',
          body: JSON.stringify({ nowSeconds: Math.floor(futureMs / 1000) }),
        })
        try {
          await loginActor(context, target.authentication.owner)
          expect(await (await fetch('${origin}/stats')).json()).toEqual({ logins: 4, tokens: 4 })
        } finally {
          vi.useRealTimers()
          await fetch('${origin}/control', {
            method: 'POST',
            body: JSON.stringify({ nowSeconds: null }),
          })
        }

        // Verify short-TTL tokens (< 3600s) are not stored in the cache.
        await fetch('${origin}/control', {
          method: 'POST',
          body: JSON.stringify({ ttlSeconds: 30 }),
        })
        try {
          await loginActor(context, target.authentication.owner)
          await loginActor(context, target.authentication.owner)
          expect(await (await fetch('${origin}/stats')).json()).toEqual({ logins: 6, tokens: 6 })
        } finally {
          await fetch('${origin}/control', {
            method: 'POST',
            body: JSON.stringify({ ttlSeconds: 3600 }),
          })
        }

        // Populate cache with a standard 3600s login, then sign out via POST /logout.
        const freshOwner = await loginActor(context, target.authentication.owner)
        expect(await (await fetch('${origin}/stats')).json()).toEqual({ logins: 7, tokens: 7 })
        await withBrowserSession(
          context,
          async ({ page }) => {
            await page.goto('/')
            await page.getByRole('button', { name: 'Sign out', exact: true }).click()
            await page.getByRole('heading', { name: 'You are signed out', exact: true }).waitFor()
          },
          { actor: freshOwner.label, storageState: freshOwner.storageState },
        )
        // Classic form logout cleared the Reef session cookie, so loginActor signs in afresh.
        await loginActor(context, target.authentication.owner)
        expect(await (await fetch('${origin}/stats')).json()).toEqual({ logins: 8, tokens: 8 })

        // Single Fetch POST /logout.data inside withOwnerSession also clears the Reef session
        // cookie and invalidates the cached Owner without route sniffing.
        await withOwnerSession(context, async ({ page }) => {
          expect(await (await fetch('${origin}/stats')).json()).toEqual({ logins: 8, tokens: 8 })
          await page.goto('/')
          await page.getByRole('button', { name: 'Single Fetch sign out', exact: true }).click()
          await page.getByRole('heading', { name: 'You are signed out', exact: true }).waitFor()
        })
        await loginActor(context, target.authentication.owner)
        expect(await (await fetch('${origin}/stats')).json()).toEqual({ logins: 9, tokens: 9 })

        // Replacing the Reef session cookie value (as /auth/callback does) also invalidates the cache.
        await withOwnerSession(context, async ({ page }) => {
          await page.context().addCookies([
            { name: 'reef_session', value: 'valid-replaced', url: '${origin}' },
          ])
        })
        await loginActor(context, target.authentication.owner)
        expect(await (await fetch('${origin}/stats')).json()).toEqual({ logins: 10, tokens: 10 })

        // Simulate an unexpected browser crash; the next session must relaunch cleanly.
        expect(await chromiumPids()).toEqual([firstFilePid])
        process.kill(firstFilePid, 'SIGKILL')
        for (let attempt = 0; attempt < 50 && (await chromiumPids()).includes(firstFilePid); attempt++) {
          await new Promise((resolve) => setTimeout(resolve, 20))
        }
        let relaunchedPid = 0
        await withBrowserSession(context, async ({ page }) => {
          await page.goto('${origin}/login')
          await page.getByRole('heading', { name: 'You are signed out', exact: true }).waitFor()
          const pids = await chromiumPids()
          expect(pids).toHaveLength(1)
          relaunchedPid = pids[0]!
        })
        expect(relaunchedPid).not.toBe(firstFilePid)
        await writeFile(${JSON.stringify(pidReport)}, JSON.stringify({ firstFilePid, relaunchedPid }))
      })
      `,
    )

    const configPath = join(fixture, 'vitest.config.mjs')
    await writeFile(
      configPath,
      `
      import { BaseSequencer } from ${JSON.stringify(import.meta.resolve('vitest/node'))}
      class OrderedSequencer extends BaseSequencer {
        async sort(files) {
          return [...files].sort((a, b) => a.moduleId.localeCompare(b.moduleId))
        }
      }
      export default {
        root: ${JSON.stringify(reefRoot)},
        test: {
          fileParallelism: false,
          maxWorkers: 1,
          isolate: false,
          sequence: { sequencer: OrderedSequencer },
          reporters: ['default', ${JSON.stringify(join(reefRoot, 'e2e/support/scenario-reporter.ts'))}],
          projects: [
            {
              extends: true,
              test: {
                name: 'main-sqlite',
                include: [
                  ${JSON.stringify(join(fixture, '01-first-file.test.ts'))},
                  ${JSON.stringify(join(fixture, '02-second-file.test.ts'))},
                ],
                globalSetup: [${JSON.stringify(setup)}],
              },
            },
          ],
        },
      }
      `,
    )

    const { stdout, stderr } = await exec(
      process.execPath,
      ['node_modules/vitest/vitest.mjs', 'run', '--config', configPath],
      {
        cwd: reefRoot,
        env: {
          ...process.env,
          E2E_BASE_URL: '',
          E2E_FILM: '0',
          E2E_SOURCE_COMMIT: 'd'.repeat(40),
          E2E_SOURCE_DIRTY: '0',
        },
        timeout: 60_000,
      },
    )
    runDir = (stdout + stderr).match(/Reel artifacts: (.+)\/index.html/)?.[1]
    assert.ok(runDir?.startsWith(runsRoot + sep))

    const sessions = await collectResults(runDir!)
    assert.ok(sessions.length > 0)
    assert.ok(
      sessions.every(({ result }) => result.browserClosed === true),
      'every session closes its BrowserContext and records browserClosed: true',
    )

    const { relaunchedPid } = JSON.parse(await readFile(pidReport, 'utf8')) as {
      relaunchedPid: number
    }
    assert.ok(relaunchedPid > 0)
    // Worker teardown closes shared browsers so no Chromium process outlives Vitest.
    for (let check = 0; check < 25; check++) {
      try {
        process.kill(relaunchedPid, 0)
        await new Promise((resolve) => setTimeout(resolve, 40))
      } catch {
        break
      }
    }
    assert.throws(() => process.kill(relaunchedPid, 0), { code: 'ESRCH' })
  } finally {
    server.closeAllConnections()
    await new Promise<void>((resolve) => server.close(() => resolve()))
    await rm(fixture, { recursive: true, force: true })
    if (runDir?.startsWith(runsRoot + sep)) await rm(runDir, { recursive: true, force: true })
  }
})

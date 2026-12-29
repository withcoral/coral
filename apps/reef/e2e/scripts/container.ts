import { spawn, execFileSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { mkdir, mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { basename, join, resolve as absolute } from 'node:path'
import { startInstall, type Install } from '../install/cluster.ts'
import { K8S_INSTALL_TEST, pinnedImages, startEksInstall } from '../install/eks.ts'
import {
  bootstrapConfig,
  commandOptions,
  reelProvisionsDatabase,
  repoRoot,
} from '../support/config.ts'

const args = process.argv.slice(2)
const options = commandOptions(args)
if (args.includes('--help') || args.includes('-h')) await import('./run.ts')
let engine = process.env.REEL_CONTAINER_ENGINE
if (!engine) {
  for (const candidate of ['docker', 'podman']) {
    try {
      execFileSync(candidate, ['--version'], { stdio: 'ignore' })
      engine = candidate
      break
    } catch {
      /* Prefer Docker, otherwise use Podman. */
    }
  }
}
if (!engine) throw new Error('Docker or Podman is required for container Reel tests')
const name = `coral-reel-${randomUUID()}`
// Mount final run directories, not a staging root. The existing viewer can
// inspect live evidence, and the container can only change its own runs.
const artifacts = [bootstrapConfig({}).runDir]
if (process.env.REEL_SELF_CHECK === '1') artifacts.push(bootstrapConfig({}).runDir)
const scratch = await mkdtemp(join(tmpdir(), 'reel-container-'))
let child: ReturnType<typeof spawn> | undefined
let interrupted = false
let imageBuilt = false
let networkCreated = false
let install: Install | undefined
// Stops the helm-install suite's cluster setup, which runs outside `run`.
const cancel = new AbortController()
const stop = () => {
  interrupted = true
  cancel.abort()
  child?.kill('SIGTERM')
  try {
    execFileSync(engine!, ['stop', '--time', '10', name], { stdio: 'ignore', timeout: 15_000 })
  } catch {
    /* The build may not have created the container yet. */
  }
}
process.on('SIGINT', stop)
process.on('SIGTERM', stop)
async function run(commandArgs: string[]) {
  if (interrupted) throw new Error('Reel interrupted')
  await new Promise<void>((resolve, reject) => {
    child = spawn(engine!, commandArgs, { cwd: repoRoot, stdio: 'inherit' })
    child.once('error', reject)
    child.once('exit', (code) =>
      code === 0 ? resolve() : reject(new Error(`${engine} failed (${code ?? 'signal'})`)),
    )
  })
  child = undefined
}
try {
  const rootless =
    engine === 'podman' &&
    execFileSync(engine, ['info', '--format', '{{.Host.Security.Rootless}}'], {
      encoding: 'utf8',
    }).trim() === 'true'
  const sha =
    process.env.E2E_SOURCE_COMMIT ??
    execFileSync('git', ['rev-parse', 'HEAD'], { cwd: repoRoot, encoding: 'utf8' }).trim()
  const dirty = process.env.E2E_SOURCE_COMMIT
    ? process.env.E2E_SOURCE_DIRTY === '1'
    : Boolean(
        execFileSync('git', ['status', '--porcelain'], { cwd: repoRoot, encoding: 'utf8' }).trim(),
      )
  const dockerfile = 'apps/reef/e2e/container/Dockerfile'
  await run([
    // Plain `docker build` ignores the builder that `docker buildx use` selects,
    // which is how CI supplies a cached one. A selected builder keeps its
    // result out of the local store unless asked to load it.
    ...(engine === 'docker' ? ['buildx', 'build', '--load'] : ['build']),
    ...(engine === 'podman' ? ['--ignorefile', `${dockerfile}.dockerignore`] : []),
    '--file',
    dockerfile,
    '--build-arg',
    `CORAL_GIT_SHA=${sha}`,
    // Tag the image with the run's name so cleanup removes this run's image
    // only. Untagged images stay in the store, about 6 GB for each run.
    '--tag',
    name,
    '--iidfile',
    join(scratch, 'image'),
    '.',
  ])
  imageBuilt = true
  const image = (await readFile(join(scratch, 'image'), 'utf8')).trim()
  for (const directory of artifacts) {
    await mkdir(directory, { recursive: true })
    console.log(`Reel host evidence: ${directory}`)
  }
  // The helm-install suite's container joins the network that its cluster's
  // setup made, on kind or for the EKS tunnel, instead of its own.
  if (options.suite === 'helm-install') {
    if (engine !== 'docker') throw new Error('The helm-install suite needs Docker')
    install = process.env.REEL_INSTALL_PLATFORM === 'eks' ? await startEks() : await startKind()
  } else {
    await run(['network', 'create', name])
    networkCreated = true
  }
  await run([
    'run',
    '--rm',
    '--name',
    name,
    ...(install?.containerArgs ?? ['--network', name]),
    '--network-alias',
    'sidecar',
    '--shm-size',
    '1g',
    ...(engine === 'podman' ? ['--security-opt', 'label=disable'] : []),
    ...artifacts.flatMap((directory) => [
      '--mount',
      `type=bind,src=${directory},dst=/workspace/apps/reef/e2e/runs/${basename(directory)}`,
    ]),
    '-e',
    `E2E_RUN_ID=${basename(artifacts[0])}`,
    ...(artifacts[1] ? ['-e', `E2E_SELF_CHECK_RUN_ID=${basename(artifacts[1])}`] : []),
    '-e',
    `REEL_UID=${rootless ? 0 : (process.getuid?.() ?? 0)}`,
    '-e',
    `REEL_GID=${rootless ? 0 : (process.getgid?.() ?? 0)}`,
    '-e',
    `E2E_FILM=${process.env.E2E_FILM === '1' ? '1' : '0'}`,
    '-e',
    `REEL_SELF_CHECK=${process.env.REEL_SELF_CHECK === '1' ? '1' : '0'}`,
    '-e',
    // The helm-install suite's cluster brings its own Postgres.
    `REEL_DATABASE=${reelProvisionsDatabase(options.suite) ? options.database : 'none'}`,
    '-e',
    `E2E_SOURCE_COMMIT=${sha}`,
    '-e',
    `E2E_SOURCE_DIRTY=${dirty ? '1' : '0'}`,
    image,
    ...args,
  ])
} catch (error) {
  console.error(error instanceof Error ? error.message : 'Reel container failed')
  process.exitCode = 1
} finally {
  try {
    await install?.stop()
  } catch (error) {
    console.error(`Reel install cleanup failed: ${String(error)}`)
    process.exitCode = 1
  }
  for (const commandArgs of [
    ['rm', '-f', name],
    // The build cache keeps the layers, so the next build stays fast.
    ['image', 'rm', name],
    ['network', 'rm', name],
  ]) {
    try {
      execFileSync(engine, commandArgs, { stdio: 'ignore', timeout: 20_000 })
    } catch {
      // Report only what this run made. A failed build leaves no image to remove.
      const made = { image: imageBuilt, network: networkCreated }[commandArgs[0]]
      if (made) {
        console.error(`Reel ${commandArgs[0]} cleanup failed; inspect ${name}`)
        process.exitCode = 1
      }
    }
  }
  await rm(scratch, { recursive: true, force: true })
  process.off('SIGINT', stop)
  process.off('SIGTERM', stop)
}

/** The helm-install suite on kind. */
async function startKind() {
  const kubernetes = process.env.REEL_INSTALL_KUBERNETES || 'newest'
  if (kubernetes !== 'oldest' && kubernetes !== 'newest')
    throw new Error('REEL_INSTALL_KUBERNETES must be oldest or newest')
  const imagesTxt = process.env.REEL_INSTALL_IMAGES_TXT
  return startInstall({
    kubernetes,
    // A release's packaged chart, or this checkout's.
    chart: absolute(process.env.REEL_INSTALL_CHART || join(repoRoot, 'charts/coral')),
    images: imagesTxt
      ? { mirror: absolute(imagesTxt) }
      : {
          load: {
            // Built from this checkout: make docker-build reef-docker-build.
            coral: process.env.REEL_INSTALL_CORAL_IMAGE || 'coral:local',
            web: process.env.REEL_INSTALL_WEB_IMAGE || 'coral-web:local',
            executor: process.env.REEL_INSTALL_EXECUTOR_IMAGE || 'coral-run-executor:local',
          },
        },
    // An upgrade rehearsal starts from a published chart, or a folder.
    ...(process.env.REEL_INSTALL_UPGRADE_FROM
      ? {
          upgradeFrom: {
            chart: process.env.REEL_INSTALL_UPGRADE_FROM.startsWith('oci://')
              ? process.env.REEL_INSTALL_UPGRADE_FROM
              : absolute(process.env.REEL_INSTALL_UPGRADE_FROM),
            version: process.env.REEL_INSTALL_UPGRADE_FROM_VERSION || undefined,
          },
        }
      : {}),
    keep: process.env.REEL_KEEP_INSTALL === '1',
    evidence: join(artifacts[0], 'install', 'cluster'),
    signal: cancel.signal,
  })
}

/**
 * The helm-install suite on EKS with RDS: .github/workflows/chart-eks.yml,
 * which holds the account's role. install/eks.ts says what a run makes.
 */
async function startEks() {
  const imagesTxt = process.env.REEL_INSTALL_IMAGES_TXT
  const upgradeFrom = process.env.REEL_INSTALL_UPGRADE_FROM
  return startEksInstall({
    run: eksSetting('REEL_INSTALL_EKS_RUN'),
    account: K8S_INSTALL_TEST,
    chart: absolute(eksSetting('REEL_INSTALL_CHART')),
    // The release's images, by the digests images.txt pins.
    images: imagesTxt
      ? pinnedImages(await readFile(imagesTxt, 'utf8'), {
          allowLegacy: process.env.REEL_INSTALL_LEGACY_IMAGES === '1',
        })
      : undefined,
    // The release workflow pulls and verifies the chart to upgrade from, and
    // its images by digest, so EKS never installs a published tag.
    ...(upgradeFrom
      ? {
          upgradeFrom: {
            chart: eksLocalChart(upgradeFrom),
            images: pinnedImages(
              await readFile(eksSetting('REEL_INSTALL_UPGRADE_FROM_IMAGES_TXT'), 'utf8'),
              { allowLegacy: true },
            ),
          },
        }
      : {}),
    keep: process.env.REEL_KEEP_INSTALL === '1',
    evidence: join(artifacts[0], 'install', 'cluster'),
    signal: cancel.signal,
  })
}

function eksLocalChart(chart: string) {
  if (chart.startsWith('oci://'))
    throw new Error(
      'On EKS, REEL_INSTALL_UPGRADE_FROM is a verified chart on disk, not a reference',
    )
  return absolute(chart)
}

function eksSetting(key: string) {
  const value = process.env[key]
  if (!value) throw new Error(`The helm-install suite on EKS needs ${key}`)
  return value
}

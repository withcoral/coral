// What the helm-install suite's two host-side setups share: kind's
// (cluster.ts) and EKS's (eks.ts). Each makes a cluster ready, installs the
// chart, and hands the Reel container the settings it needs.
import { type ChildProcess, execFile, spawn } from 'node:child_process'
import { generateKeyPairSync, randomBytes, randomUUID } from 'node:crypto'
import { mkdir, open, readdir, readFile, rename, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { promisify } from 'node:util'

import { FIXTURE_CLIENT_ID } from '../support/oidc-fixture.ts'
import {
  type InstallHosts,
  INSTALL_TLS_FILES,
  type InstallChange,
  type InstallChangeResult,
  type InstallSecrets,
} from '../support/install.ts'

export const run = promisify(execFile)

// The image Reel's own Postgres uses (scripts/postgres.ts), with pgvector. Its
// psql also runs the EKS database's administration.
export const POSTGRES_IMAGE =
  'pgvector/pgvector:0.8.2-pg17-trixie@sha256:5c97c57367a485a8e99389548db67d441ab1a878f5492c3df04989f34ecf3c75'

// The Collector that the Install sends its telemetry to. The core
// distribution: an OTLP receiver and an OTLP/HTTP exporter are all it needs.
export const COLLECTOR_IMAGE =
  'otel/opentelemetry-collector:0.166.0@sha256:5dfb40297a8da893e4e9b6b98d3ddbdd9082f73611170d6381e355e08b235334'

/** A cluster with the chart installed, ready for the Reel container. */
export interface Install {
  /** The Reel container's extra `docker run` arguments: network, names, the CA mount. */
  containerArgs: string[]
  /** Collects the cluster's evidence, then deletes everything this run made. */
  stop(): Promise<void>
}

/**
 * The `config:` that signs users in through Reel's identity provider and
 * lets Coral reach the provider fixtures, which run at private addresses.
 */
export function installAuthConfig(hosts: InstallHosts, ownerSubject: string) {
  const web = `https://${hosts.web}`
  const idp = `https://${hosts.idp}`
  return {
    auth: {
      // The identity provider also hosts a second OAuth client, which
      // Reel's actors use for management and MCP tokens.
      allowed_audiences: [web, idp],
      trusted_clients: [`${web}/.well-known/oauth-client`, `${idp}/.well-known/oauth-client`],
      provider: {
        issuer: idp,
        client_id: FIXTURE_CLIENT_ID,
        bootstrap_owner_subject: ownerSubject,
      },
    },
    outbound: { private_networks: 'http-and-https' },
  }
}

/**
 * A throwaway CA, and a certificate it signs for each of `leaves`, named for
 * its file: `{gateway: [hosts]}` writes gateway.pem and gateway.key. The
 * identity provider's is always `idp`. Also makes the run's sign-in secrets.
 */
export async function certificates(
  directory: string,
  leaves: { idp: string } & Record<string, string | string[]>,
) {
  await mkdir(directory, { recursive: true, mode: 0o700 })
  const path = (name: string) => join(directory, name)
  await run('openssl', [
    'req',
    '-x509',
    '-newkey',
    'rsa:2048',
    '-nodes',
    '-days',
    '2',
    '-subj',
    '/CN=Reel install CA',
    '-keyout',
    path('ca.key'),
    '-out',
    path(INSTALL_TLS_FILES.ca),
  ])
  const leaf = async (name: string, hosts: string[]) => {
    await run('openssl', [
      'req',
      '-new',
      '-newkey',
      'rsa:2048',
      '-nodes',
      '-subj',
      `/CN=${hosts[0]}`,
      '-keyout',
      path(`${name}.key`),
      '-out',
      path(`${name}.csr`),
    ])
    await writeFile(
      path(`${name}.ext`),
      `subjectAltName=${hosts.map((host) => `DNS:${host}`).join(',')}\nextendedKeyUsage=serverAuth\n`,
    )
    await run('openssl', [
      'x509',
      '-req',
      '-days',
      '1',
      '-in',
      path(`${name}.csr`),
      '-CA',
      path(INSTALL_TLS_FILES.ca),
      '-CAkey',
      path('ca.key'),
      '-CAcreateserial',
      '-extfile',
      path(`${name}.ext`),
      '-out',
      path(`${name}.pem`),
    ])
  }
  for (const [name, hosts] of Object.entries(leaves))
    await leaf(name, Array.isArray(hosts) ? hosts : [hosts])
  // The container's root reads these, whoever owns them on the host.
  await run('chmod', ['0644', ...Object.values(INSTALL_TLS_FILES).map(path)])
  const secrets: InstallSecrets = {
    ownerSubject: `reel-${randomUUID()}`,
    clientSecret: randomBytes(32).toString('hex'),
  }
  return secrets
}

/**
 * A Collector in `namespace` that passes everything it receives to
 * `exportTo` as OTLP/JSON, which the test reads without protobuf.
 */
export function collectorManifest(namespace: string, exportTo: string, image: string) {
  const config = {
    receivers: { otlp: { protocols: { http: { endpoint: '0.0.0.0:4318' } } } },
    exporters: {
      otlphttp: { endpoint: exportTo, encoding: 'json', compression: 'none' },
    },
    service: {
      pipelines: Object.fromEntries(
        ['traces', 'metrics', 'logs'].map((signal) => [
          signal,
          { receivers: ['otlp'], exporters: ['otlphttp'] },
        ]),
      ),
    },
  }
  return `
apiVersion: v1
kind: ConfigMap
metadata:
  name: otel-collector
  namespace: ${namespace}
data:
  config.yaml: ${JSON.stringify(JSON.stringify(config))}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: otel-collector
  namespace: ${namespace}
spec:
  replicas: 1
  selector:
    matchLabels: {app: otel-collector}
  template:
    metadata:
      labels: {app: otel-collector}
    spec:
      containers:
        - name: otel-collector
          image: ${image}
          args: [--config=/etc/otelcol/config.yaml]
          ports:
            - containerPort: 4318
          volumeMounts:
            - name: config
              mountPath: /etc/otelcol
      volumes:
        - name: config
          configMap:
            name: otel-collector
---
apiVersion: v1
kind: Service
metadata:
  name: otel-collector
  namespace: ${namespace}
spec:
  selector: {app: otel-collector}
  ports:
    - port: 4318
`
}

/** The chart's Secret, as an env file. */
export function secretEnv(secrets: InstallSecrets, databaseURL: string) {
  const { privateKey } = generateKeyPairSync('ec', {
    namedCurve: 'prime256v1',
    privateKeyEncoding: { format: 'der', type: 'pkcs8' },
    publicKeyEncoding: { format: 'pem', type: 'spki' },
  })
  return Object.entries({
    CORAL_DATABASE_URL: databaseURL,
    CORAL_CREDENTIALS_KEY: randomBytes(32).toString('base64'),
    CORAL_SESSION_SIGNING_KEY: privateKey.toString('base64'),
    CORAL_OIDC_CLIENT_SECRET: secrets.clientSecret,
    CORAL_WEB_SESSION_SECRET: randomBytes(32).toString('hex'),
    CORAL_RUN_EXECUTOR_TOKEN: randomBytes(32).toString('hex'),
  })
    .map(([key, value]) => `${key}=${value}`)
    .join('\n')
}

/**
 * Makes each change that an upgrade rehearsal's scenario asks for in
 * `directory`, one at a time and in order, until `signal` aborts. Each
 * request and each answer is written under another name, then renamed.
 */
export async function serveInstallChanges(
  directory: string,
  make: (change: InstallChange['change']) => Promise<void>,
  signal: AbortSignal,
) {
  const answered = new Set<string>()
  while (!signal.aborted) {
    const requests = (await readdir(directory))
      .filter((file) => /^\d+\.json$/.test(file) && !answered.has(file))
      .toSorted((a, b) => parseInt(a) - parseInt(b))
    for (const file of requests) {
      answered.add(file)
      let result: InstallChangeResult
      try {
        const { change } = JSON.parse(
          await readFile(join(directory, file), 'utf8'),
        ) as InstallChange
        if (change !== 'upgrade' && change !== 'rollback' && change !== 'settle')
          throw new Error(`No change is named ${JSON.stringify(change)}`)
        await make(change)
        result = { ok: true }
      } catch (error) {
        result = { ok: false, error: String(error) }
        console.error(`Reel install: ${result.error}`)
      }
      const done = join(directory, file.replace(/\.json$/, '.done.json'))
      await writeFile(`${done}.tmp`, JSON.stringify(result))
      await rename(`${done}.tmp`, done)
    }
    await sleep(1000, undefined, { signal }).catch(() => {})
  }
}

/**
 * The changes an upgrade rehearsal makes, as a customer would: `helm upgrade
 * --wait` to `chart` with the values `upgradeValues` writes, a wait until no
 * pod of `namespace` is still stopping, and `helm rollback` of one step.
 * `exec` stops when the rehearsal does.
 */
export function installChanges({
  namespace,
  chart,
  upgradeValues,
  exec,
  signal,
}: {
  namespace: string
  chart: string
  upgradeValues: () => Promise<string>
  exec: (program: string, args: string[]) => Promise<string>
  signal: AbortSignal
}) {
  return async (change: InstallChange['change']) => {
    if (change === 'upgrade') {
      console.log(`Reel install: upgrading to ${chart}`)
      const values = await upgradeValues()
      await exec('helm', [
        'upgrade',
        'coral',
        chart,
        '--namespace',
        namespace,
        '--values',
        values,
        '--wait',
        '--timeout',
        '20m',
      ])
    } else if (change === 'settle') {
      console.log('Reel install: waiting for the old pods to stop')
      const until = Date.now() + 20 * 60_000
      for (;;) {
        const stopping = await exec('kubectl', [
          'get',
          'pods',
          '--namespace',
          namespace,
          '--output',
          'jsonpath={range .items[?(@.metadata.deletionTimestamp)]}{.metadata.name}{"\\n"}{end}',
        ])
        if (!stopping.trim()) break
        if (Date.now() > until)
          throw new Error(`Pods still stopping after 20 minutes: ${stopping.trim()}`)
        await sleep(2000, undefined, { signal })
      }
    } else {
      console.log('Reel install: rolling back one step')
      await exec('helm', [
        'rollback',
        'coral',
        '--namespace',
        namespace,
        '--wait',
        '--timeout',
        '20m',
      ])
    }
    console.log(`Reel install: the ${change} finished`)
  }
}

/**
 * Follows the log of each pod in `namespaces`, once it runs, to its own file
 * in `directory`, until `signal` aborts. A pod that stops during the run
 * keeps its log, which the evidence taken at the end can no longer read.
 */
export async function followLogs(
  env: NodeJS.ProcessEnv,
  directory: string,
  namespaces: string[],
  signal: AbortSignal,
) {
  await mkdir(directory, { recursive: true })
  const seen = new Set<string>()
  const children: ChildProcess[] = []
  try {
    while (!signal.aborted) {
      for (const namespace of namespaces) {
        const running = await run(
          'kubectl',
          [
            'get',
            'pods',
            '--namespace',
            namespace,
            '--output',
            'jsonpath={range .items[?(@.status.phase=="Running")]}{.metadata.name}{"\\n"}{end}',
          ],
          { env },
        ).then(
          ({ stdout }) => stdout,
          () => '',
        )
        for (const pod of running.split('\n').filter(Boolean)) {
          const name = `${namespace}.${pod}`
          if (seen.has(name)) continue
          seen.add(name)
          const file = await open(join(directory, `${name}.log`), 'a')
          const child = spawn(
            'kubectl',
            ['logs', '--follow', '--all-containers', '--prefix', '--timestamps'].concat([
              '--namespace',
              namespace,
              pod,
            ]),
            { env, stdio: ['ignore', file.fd, file.fd] },
          )
          // A kubectl that fails to start emits only `error`.
          child.once('error', (error) => {
            console.warn(`Reel install: could not follow the log of ${name}: ${String(error)}`)
            void file.close()
          })
          child.once('exit', () => void file.close())
          children.push(child)
        }
      }
      await sleep(2000, undefined, { signal }).catch(() => {})
    }
  } finally {
    for (const child of children) child.kill()
  }
}

interface RollableValues {
  coral: object
  web: object
  runExecutors: object
}

/** `values` with a fresh mark on each pod template, so that every pod rolls. */
export function rollEveryPod<Values extends RollableValues>(values: Values): Values {
  const mark = randomUUID()
  return {
    ...values,
    coral: { ...values.coral, podAnnotations: { 'reel.test/upgrade': mark } },
    web: { ...values.web, podAnnotations: { 'reel.test/upgrade': mark } },
    // Run Executors take no annotation; an unknown variable changes nothing.
    runExecutors: {
      ...values.runExecutors,
      extraEnv: [{ name: 'REEL_UPGRADE', value: mark }],
    },
  }
}

/**
 * What a failed run needs explained: the objects of `kinds`, every event and
 * every pod's log, in `namespaces`, or in every namespace when unset.
 */
export async function collectEvidence(
  kubectl: (args: string[]) => Promise<string>,
  directory: string,
  { kinds, namespaces }: { kinds: string; namespaces?: string[] },
) {
  await mkdir(directory, { recursive: true })
  const save = async (file: string, args: string[]) => {
    try {
      await writeFile(join(directory, file), await kubectl(args))
    } catch (error) {
      await writeFile(join(directory, file), `kubectl ${args.join(' ')} failed: ${String(error)}`)
    }
  }
  const scopes = namespaces
    ? namespaces.map((namespace) => ({ label: `${namespace}.`, args: ['--namespace', namespace] }))
    : [{ label: '', args: ['--all-namespaces'] }]
  for (const { label, args } of scopes) {
    await save(`${label}objects.txt`, ['get', kinds, ...args, '--output', 'wide'])
    await save(`${label}events.txt`, ['get', 'events', ...args, '--sort-by=.lastTimestamp'])
    // Every pod's: the controllers' and CoreDNS's explain a routing failure.
    const pods = await kubectl([
      'get',
      'pods',
      ...args,
      '--output',
      'jsonpath={range .items[*]}{.metadata.namespace}/{.metadata.name}{"\\n"}{end}',
    ]).catch(() => '')
    for (const pod of pods.split('\n').filter(Boolean)) {
      const [namespace, name] = pod.split('/')
      await save(`${namespace}.${name}.log`, [
        'logs',
        name,
        '--namespace',
        namespace,
        '--all-containers',
        '--timestamps',
      ])
    }
  }
}

/** Runs `command` with `input` on its stdin. */
export function pipe(
  command: string,
  args: string[],
  input: string,
  env: NodeJS.ProcessEnv,
  signal?: AbortSignal,
) {
  return new Promise<string>((resolve, reject) => {
    const child = spawn(command, args, { env, signal, stdio: ['pipe', 'pipe', 'pipe'] })
    let stdout = ''
    let stderr = ''
    child.stdout.on('data', (chunk) => (stdout += chunk))
    child.stderr.on('data', (chunk) => (stderr += chunk))
    child.once('error', reject)
    child.once('exit', (code) =>
      code === 0
        ? resolve(stdout)
        : reject(new Error(`${command} failed (${code}): ${stderr.trim()}`)),
    )
    // A child that exits before it reads its input closes the pipe. Its exit
    // code, not the broken write, says whether it failed.
    child.stdin.on('error', (error: NodeJS.ErrnoException) => {
      if (error.code !== 'EPIPE') reject(error)
    })
    child.stdin.end(input)
  })
}

// Sets up the helm-install suite's Install on EKS, before the Reel container
// starts, and takes it down after: the documented reference platform, with
// its database on RDS and routing through an Ingress on the AWS Load Balancer
// Controller. The cluster and the database server stay up between runs; a
// run makes its own namespace, database and DNS records, and removes them
// whatever the outcome. withcoral/coral-cloud's infra/k8s-install-test README
// is the contract: what the release role may do, and what a run must do.
//
// The Install's pods cannot reach the runner, which sits behind NAT, but they
// call Reel's identity provider, its provider fixtures and its telemetry sink,
// which run in the Reel container. A chisel server in the run's namespace
// carries those calls back: the runner reaches it with `kubectl
// port-forward`, and a chisel client beside the Reel container answers them.
import { type ChildProcess, spawn } from 'node:child_process'
import { randomBytes, randomUUID } from 'node:crypto'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'

import {
  INSTALL_CONTROL_DIRECTORY,
  INSTALL_TELEMETRY_SINK,
  INSTALL_TLS_DIRECTORY,
  INSTALL_TLS_FILES,
  installHostSettings,
  type InstallHosts,
  type InstallSecrets,
} from '../support/install.ts'
import {
  certificates,
  collectEvidence,
  collectorManifest,
  COLLECTOR_IMAGE,
  followLogs,
  type Install,
  installAuthConfig,
  installChanges,
  pipe,
  POSTGRES_IMAGE,
  rollEveryPod,
  run,
  secretEnv,
  serveInstallChanges,
} from './common.ts'

/**
 * What the release role reaches in `k8s-install-test`. coral-cloud's
 * `infra/k8s-install-test/terraform/modules/settings` names each.
 */
export interface EksAccount {
  region: string
  cluster: string
  nodeGroup: string
  /** The RDS instance, whose administrator makes each run's database. */
  databaseServer: string
  /**
   * The public zone that holds each run's hosts. A run finds the zone's ID,
   * and the ACM certificate for `*.<domain>`, by this name.
   */
  domain: string
}

/** The account's fixed names. */
export const K8S_INSTALL_TEST: EksAccount = {
  region: 'eu-west-1',
  cluster: 'coral-k8s-install-test',
  nodeGroup: 'coral-k8s-install-test-nodes',
  databaseServer: 'coral-k8s-install-test-postgres',
  domain: 'k8s-install.ci.withcoral.com',
}

// A run's records: an A and an AAAA alias to its ALB for each host. The
// release role may write no other type.
const RECORD_TYPES = ['A', 'AAAA'] as const

// The hosted zone of every ALB in a region, which an alias record names.
const ALB_ZONES: Record<string, string> = { 'eu-west-1': 'Z32O12XQLNTSW2' }

// Amazon RDS's CA bundle, from the docs' "Postgres with a private CA".
const RDS_CA_BUNDLE = 'https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem'

// The tunnel's server and client.
const CHISEL_IMAGE =
  'jpillora/chisel:1.12.0@sha256:e5538d0a8432f53788bf63089d918a4b9979e6df408a2f1aa36575917eacd314'
const TUNNEL_PORT = 8080
// The identity provider's port in the server's pod; its Service serves 443.
const TUNNEL_IDP_PORT = 8443
/** The ports the provider fixtures bind, which the tunnel carries. */
export const FIXTURE_PORTS = { first: 40001, last: 40008 } as const
const fixturePorts = Array.from(
  { length: FIXTURE_PORTS.last - FIXTURE_PORTS.first + 1 },
  (_, index) => FIXTURE_PORTS.first + index,
)
// The Reel container's name on its network, which the tunnel's client dials.
const REEL_ALIAS = 'reel'

/** Coral's two images, as images.txt pins them by tag and digest. */
export function pinnedImages(imagesTxt: string) {
  const pinned = (name: string) => {
    const lines = imagesTxt
      .split('\n')
      .filter((line) =>
        new RegExp(`^ghcr\\.io/withcoral/${name}:[^@]+@sha256:[0-9a-f]{64}$`).test(line),
      )
    if (lines.length !== 1)
      throw new Error(`images.txt must pin ghcr.io/withcoral/${name} once, by tag and digest`)
    return lines[0]
  }
  return { coral: pinned('coral'), web: pinned('coral-web') }
}

/** A run's namespace, database and hosts, as coral-cloud's contract names them. */
export function eksRunNames(runName: string, domain: string) {
  if (!/^[a-z0-9]([a-z0-9-]{0,38}[a-z0-9])?$/.test(runName))
    throw new Error(
      `An EKS run's name is up to 40 lowercase letters, digits and hyphens: ${JSON.stringify(runName)}`,
    )
  const namespace = `chart-test-${runName}`
  const hosts: InstallHosts = {
    web: `${namespace}.${domain}`,
    auth: `${namespace}-auth.${domain}`,
    mcp: `${namespace}-mcp.${domain}`,
    // Reel's, through the tunnel; the Reel container maps it to itself.
    idp: `reel-idp.${namespace}.svc.cluster.local`,
  }
  return {
    namespace,
    database: `chart_test_${runName.replaceAll('-', '_')}`,
    hosts,
    fixtures: `reel-fixtures.${namespace}.svc.cluster.local`,
    telemetry: `http://reel-telemetry.${namespace}.svc:${INSTALL_TELEMETRY_SINK.port}`,
  }
}

export interface EksInstallOptions {
  /** Names the run's namespace, database and hosts: lowercase letters, digits and hyphens. */
  run: string
  account: EksAccount
  /** The chart to install: a folder, or a packaged `.tgz`. */
  chart: string
  /**
   * The release's images, pinned by digest, as images.txt lists them. Unset
   * means the chart's own.
   */
  images?: { coral: string; web: string }
  /**
   * Rehearse an upgrade: install this published chart first, then upgrade to
   * `chart`, and roll back, when the scenario asks. The chart is a verified
   * packaged `.tgz`, and its images are pinned by digest, as the release's
   * images.txt lists them: a tag could change under the run.
   */
  upgradeFrom?: { chart: string; images: { coral: string; web: string } }
  /** Leave the namespace, database and records after the run, for a person to look at. */
  keep: boolean
  /** Where the namespace's objects, events and pod logs go when the run ends. */
  evidence: string
  /** Stops setup when the run is cancelled. Cleanup runs whatever happens. */
  signal: AbortSignal
}

/** The settings kubectl, Helm, the AWS CLI and Docker need, and no developer's others. */
function toolEnv(kubeconfig: string) {
  return {
    ...Object.fromEntries(
      [
        'PATH',
        'HOME',
        'TMPDIR',
        'DOCKER_HOST',
        'DOCKER_CONTEXT',
        'DOCKER_CONFIG',
        'AWS_ACCESS_KEY_ID',
        'AWS_SECRET_ACCESS_KEY',
        'AWS_SESSION_TOKEN',
        'AWS_PROFILE',
        'AWS_CONFIG_FILE',
        'AWS_SHARED_CREDENTIALS_FILE',
      ].flatMap((key) => (process.env[key] ? [[key, process.env[key]]] : [])),
    ),
    KUBECONFIG: kubeconfig,
  }
}

/** Runs the tools of one run, with `signal` stopping each. */
function tools(env: NodeJS.ProcessEnv, account: Pick<EksAccount, 'region'>) {
  const exec = async (
    program: string,
    args: string[],
    { input, signal }: { input?: string; signal?: AbortSignal } = {},
  ) => {
    if (input !== undefined) return pipe(program, args, input, env, signal)
    return (await run(program, args, { env, maxBuffer: 1 << 26, signal })).stdout
  }
  const aws = (args: string[], signal?: AbortSignal) =>
    exec('aws', [...args, '--region', account.region], { signal })
  const kubectl = (args: string[], signal?: AbortSignal) => exec('kubectl', args, { signal })
  const apply = (manifest: string, signal?: AbortSignal) =>
    exec('kubectl', ['apply', '-f', '-'], { input: manifest, signal })
  return { exec, aws, kubectl, apply }
}

/** Points `kubeconfig` at the cluster, as the release role. */
async function connect(
  account: Pick<EksAccount, 'region' | 'cluster'>,
  kubeconfig: string,
  signal?: AbortSignal,
) {
  const { aws } = tools(toolEnv(kubeconfig), account)
  await aws(
    ['eks', 'update-kubeconfig', '--name', account.cluster, '--kubeconfig', kubeconfig],
    signal,
  )
}

/** Creates the namespace and installs Coral into it. */
export async function startEksInstall(options: EksInstallOptions): Promise<Install> {
  const { account, signal } = options
  const names = eksRunNames(options.run, account.domain)
  const { namespace, hosts } = names
  const albZone = ALB_ZONES[account.region]
  if (!albZone) throw new Error(`No ALB hosted zone is known for ${account.region}`)
  const name = `reel-${randomUUID().slice(0, 8)}`
  const work = await mkdtemp(join(tmpdir(), 'reel-install-'))
  const tls = join(work, 'tls')
  const kubeconfig = join(work, 'kubeconfig')
  const env = toolEnv(kubeconfig)
  const { exec, aws, kubectl, apply } = tools(env, account)
  const made = { cluster: false, network: false, tunnelClient: false }

  // Answers an upgrade rehearsal's requests until the run stops.
  const changes = new AbortController()
  let serving: Promise<void> = Promise.resolve()
  // Follows every pod's log, and keeps the tunnel open, until the run stops.
  const following = new AbortController()
  let followed: Promise<void> = Promise.resolve()
  let forwarding: Promise<void> = Promise.resolve()

  const stop = async () => {
    const failures: unknown[] = []
    changes.abort()
    // A failure here must not stop the cleanup below.
    await serving.catch((error: unknown) => failures.push(error))
    following.abort()
    await Promise.all([followed, forwarding])
    try {
      if (made.cluster)
        await collectEvidence((args) => kubectl(args), options.evidence, {
          kinds: 'all,ingress',
          namespaces: [namespace],
        })
    } catch (error) {
      failures.push(error)
    }
    if (made.tunnelClient)
      await run('docker', ['rm', '-f', `${name}-tunnel`], { env }).catch(() => {})
    if (made.network) await run('docker', ['network', 'rm', name], { env }).catch(() => {})
    if (options.keep) {
      console.log(
        `Reel kept the namespace ${namespace}, its database and records; its kubeconfig is ${kubeconfig}`,
      )
    } else {
      try {
        if (made.cluster) await cleanUpEksRun({ run: options.run, account, kubeconfig })
      } catch (error) {
        failures.push(error)
      }
      await rm(work, { recursive: true, force: true })
    }
    if (failures.length) throw new AggregateError(failures, 'Reel could not end the EKS run')
  }

  try {
    // Before the run makes anything, so a missing zone or certificate leaves nothing to remove.
    const zoneId = await findZone(aws, account.domain, signal)
    const certificateArn = await findCertificate(aws, account.domain, signal)
    await connect(account, kubeconfig, signal)
    made.cluster = true

    const nodes = Number(
      await aws(
        [
          'eks',
          'describe-nodegroup',
          '--cluster-name',
          account.cluster,
          '--nodegroup-name',
          account.nodeGroup,
          '--query',
          'nodegroup.scalingConfig.maxSize',
          '--output',
          'text',
        ],
        signal,
      ),
    )
    console.log(`Reel install: scaling ${account.nodeGroup} to ${nodes} nodes`)
    await scaleNodes(aws, account, nodes, signal)
    await waitForNodes(kubectl, account.nodeGroup, nodes, signal)

    console.log(`Reel install: making the namespace ${namespace}`)
    await kubectl(['create', 'namespace', namespace], signal)
    followed = followLogs(
      env,
      join(options.evidence, 'followed'),
      [namespace],
      following.signal,
    ).catch((error) =>
      console.warn(`Reel install: following the pods' logs failed: ${String(error)}`),
    )

    const secrets = await certificates(tls, { idp: hosts.idp })
    // Coral trusts the CA that signs the identity provider's certificate.
    await kubectl(
      [
        'create',
        'configmap',
        'reel-ca',
        '--namespace',
        namespace,
        `--from-file=ca.crt=${join(tls, INSTALL_TLS_FILES.ca)}`,
      ],
      signal,
    )

    console.log(`Reel install: making the database ${names.database}`)
    const database = await databaseServer(exec, aws, account, work, signal)
    const password = randomBytes(24).toString('hex')
    await podCommand(
      apply,
      kubectl,
      namespace,
      'reel-database-create',
      {
        server: database,
        sql: [
          // RDS's master user cannot SET ROLE to a role it makes, so it
          // cannot name that role as the owner. It keeps the database, and
          // so can drop it at cleanup; Coral needs only to create tables.
          `CREATE ROLE "${names.database}" LOGIN PASSWORD '${password}';`,
          `CREATE DATABASE "${names.database}";`,
          `GRANT CONNECT, TEMPORARY ON DATABASE "${names.database}" TO "${names.database}";`,
          // The docs' prerequisite: both extensions, in Coral's database.
          `\\connect "${names.database}"`,
          'CREATE EXTENSION IF NOT EXISTS vector;',
          'CREATE EXTENSION IF NOT EXISTS pg_trgm;',
          `GRANT USAGE, CREATE ON SCHEMA public TO "${names.database}";`,
        ].join('\n'),
      },
      signal,
    )

    // The ALB answers only the runner, and the cluster's own pods, which
    // reach the Install's public hosts through the VPC's NAT.
    const runner = await publicAddress(
      exec('curl', ['-fsS', '--max-time', '20', 'https://checkip.amazonaws.com'], { signal }),
      'the runner',
    )
    const cluster = await publicAddress(
      podCommand(
        apply,
        kubectl,
        namespace,
        'reel-egress-address',
        {
          // Plain HTTP, from a shell with no curl: the address alone matters.
          script:
            'exec 3<>/dev/tcp/checkip.amazonaws.com/80 && printf "GET / HTTP/1.0\\r\\nHost: checkip.amazonaws.com\\r\\n\\r\\n" >&3 && tail -n 1 <&3',
        },
        signal,
      ),
      'the cluster',
    )

    console.log('Reel install: opening the tunnel')
    const tunnelAuth = `reel:${randomBytes(24).toString('hex')}`
    await apply(tunnelManifest(namespace, tunnelAuth), signal)
    await kubectl(
      [
        'rollout',
        'status',
        'deployment/reel-tunnel',
        '--namespace',
        namespace,
        '--timeout',
        '300s',
      ],
      signal,
    )
    await exec('docker', ['network', 'create', name], { signal })
    made.network = true
    // The port-forward listens on the network's gateway, where the client reaches the runner.
    const gateway = (
      await exec(
        'docker',
        ['network', 'inspect', name, '--format', '{{(index .IPAM.Config 0).Gateway}}'],
        { signal },
      )
    ).trim()
    const forward = await portForward(env, namespace, gateway, following.signal)
    forwarding = forward.closed
    const tunnelEnv = join(work, 'tunnel.env')
    await writeFile(tunnelEnv, `AUTH=${tunnelAuth}\n`, { mode: 0o600 })
    made.tunnelClient = true
    await exec(
      'docker',
      [
        'run',
        '--detach',
        '--name',
        `${name}-tunnel`,
        '--network',
        name,
        '--env-file',
        tunnelEnv,
        CHISEL_IMAGE,
        'client',
        `http://${gateway}:${forward.port}`,
        `R:0.0.0.0:${TUNNEL_IDP_PORT}:${REEL_ALIAS}:443`,
        `R:0.0.0.0:${INSTALL_TELEMETRY_SINK.port}:${REEL_ALIAS}:${INSTALL_TELEMETRY_SINK.port}`,
        ...fixturePorts.map((port) => `R:0.0.0.0:${port}:${REEL_ALIAS}:${port}`),
      ],
      { signal },
    )

    await apply(collectorManifest(namespace, names.telemetry, COLLECTOR_IMAGE), signal)
    const secretFile = join(work, 'coral.env')
    const databaseURL = `postgres://${names.database}:${password}@${database.host}:${database.port}/${names.database}?sslmode=verify-full`
    await writeFile(secretFile, secretEnv(secrets, databaseURL), { mode: 0o600 })
    await kubectl(
      [
        'create',
        'secret',
        'generic',
        'coral',
        '--namespace',
        namespace,
        `--from-env-file=${secretFile}`,
      ],
      signal,
    )

    const values = (images: EksInstallOptions['images'], published = false) =>
      eksValues({
        names,
        secrets,
        images,
        certificateArn,
        inbound: [runner, cluster],
        published,
      })
    const from = options.upgradeFrom
    const control = join(work, 'control')
    const valuesFile = join(work, 'values.json')
    if (from) {
      console.log(`Reel install: installing the chart to upgrade from, ${from.chart}`)
      await writeFile(valuesFile, JSON.stringify(values(from.images, true)))
      await helmInstall(exec, namespace, from.chart, valuesFile, signal)
      await mkdir(control)
      let upgrades = 0
      serving = serveInstallChanges(
        control,
        installChanges({
          namespace,
          chart: options.chart,
          // Every pod rolls, even when the two charts and images match.
          upgradeValues: async () => {
            const rolled = join(work, `values-upgrade-${++upgrades}.json`)
            await writeFile(rolled, JSON.stringify(rollEveryPod(values(options.images))))
            return rolled
          },
          exec: (program, args) =>
            exec(program, args, { signal: AbortSignal.any([signal, changes.signal]) }),
          signal: AbortSignal.any([signal, changes.signal]),
        }),
        changes.signal,
      )
    } else {
      console.log('Reel install: installing the chart')
      await writeFile(valuesFile, JSON.stringify(values(options.images)))
      await helmInstall(exec, namespace, options.chart, valuesFile, signal)
    }

    const balancer = await loadBalancerName(kubectl, namespace, signal)
    console.log(`Reel install: pointing the hosts at ${balancer}`)
    await changeRecords(
      aws,
      work,
      zoneId,
      [hosts.web, hosts.auth, hosts.mcp].flatMap((host) =>
        RECORD_TYPES.map((type) => ({
          Action: 'UPSERT',
          ResourceRecordSet: {
            Name: `${host}.`,
            Type: type,
            AliasTarget: {
              HostedZoneId: albZone,
              DNSName: `${balancer}.`,
              EvaluateTargetHealth: false,
            },
          },
        })),
      ),
      signal,
    )
    console.log(`Reel install: waiting for the zone's server to answer the hosts`)
    await recordsAnswer(exec, aws, zoneId, [hosts.web, hosts.auth, hosts.mcp], signal)
    console.log(`Reel install: waiting for https://${hosts.web}/readyz through the ALB`)
    await albReady(exec, `https://${hosts.web}`, runner, signal)
    console.log(`Reel install: ready at https://${hosts.web}`)

    // In a file, not on the command line, where `ps` would show the secret.
    const containerEnv = join(work, 'container.env')
    await writeFile(
      containerEnv,
      `E2E_INSTALL_OWNER_SUBJECT=${secrets.ownerSubject}\nE2E_INSTALL_CLIENT_SECRET=${secrets.clientSecret}\n` +
        installHostSettings(hosts) +
        `E2E_FIXTURE_PUBLIC_HOST=${names.fixtures}\nE2E_FIXTURE_PORTS=${FIXTURE_PORTS.first}-${FIXTURE_PORTS.last}\n` +
        (from ? `E2E_INSTALL_UPGRADE_FROM=${from.chart}\n` : ''),
      { mode: 0o600 },
    )
    return {
      containerArgs: [
        '--network',
        name,
        '--network-alias',
        REEL_ALIAS,
        // The browser reaches the identity provider here, as the pods do through the tunnel.
        '--add-host',
        `${hosts.idp}:127.0.0.1`,
        '--mount',
        `type=bind,src=${tls},dst=${INSTALL_TLS_DIRECTORY},readonly`,
        ...(from ? ['--mount', `type=bind,src=${control},dst=${INSTALL_CONTROL_DIRECTORY}`] : []),
        '--env-file',
        containerEnv,
      ],
      stop,
    }
  } catch (error) {
    try {
      await stop()
    } catch (cleanup) {
      console.warn(cleanup)
    }
    throw error
  }
}

/**
 * Removes what a run made, whatever it got to: its database and role, its
 * DNS records, and its namespace, which takes the ALB with it. Then
 * scales the nodes to 0. Each step runs even when one before it fails.
 * `kubeconfig` is a file to write the cluster's, or one already written.
 */
export async function cleanUpEksRun({
  run: runName,
  account,
  kubeconfig,
}: {
  run: string
  account: EksAccount
  kubeconfig: string
}) {
  const names = eksRunNames(runName, account.domain)
  const work = await mkdtemp(join(tmpdir(), 'reel-install-cleanup-'))
  const { exec, aws, kubectl, apply } = tools(toolEnv(kubeconfig), account)
  const failures: unknown[] = []
  const step = async (what: string, action: () => Promise<unknown>) => {
    try {
      await action()
    } catch (error) {
      console.error(`Reel install: could not ${what}: ${String(error)}`)
      failures.push(error)
    }
  }
  try {
    await step('connect to the cluster', () => connect(account, kubeconfig))
    // Only NotFound means no namespace: a refusal or an expired token must not
    // pass for one, and leave the database behind unreported.
    let exists = false
    await step(`find the namespace ${names.namespace}`, async () => {
      exists = await kubectl(['get', 'namespace', names.namespace]).then(
        () => true,
        (error: unknown) => {
          if (/\(NotFound\)/.test(String(error))) return false
          throw error
        },
      )
    })
    // A database is made from a pod in its namespace, and dropped from one. A
    // drop that fails is reported; coral-cloud's daily sweep drops the
    // database once its namespace is gone.
    if (exists)
      await step(`drop the database ${names.database}`, async () => {
        const database = await databaseServer(exec, aws, account, work)
        await podCommand(apply, kubectl, names.namespace, 'reel-database-drop', {
          server: database,
          sql: [
            `DROP DATABASE IF EXISTS "${names.database}" WITH (FORCE);`,
            `DROP ROLE IF EXISTS "${names.database}";`,
          ].join('\n'),
        })
      })
    await step("delete the run's DNS records", async () => {
      const zoneId = await findZone(aws, account.domain)
      const wanted = new Set(
        [names.hosts.web, names.hosts.auth, names.hosts.mcp].map((h) => `${h}.`),
      )
      const { ResourceRecordSets: records } = JSON.parse(
        await aws([
          'route53',
          'list-resource-record-sets',
          '--hosted-zone-id',
          zoneId,
          '--output',
          'json',
        ]),
      ) as { ResourceRecordSets: { Name: string; Type: string }[] }
      const owned = records.filter(
        (record) =>
          wanted.has(record.Name) && (RECORD_TYPES as readonly string[]).includes(record.Type),
      )
      if (owned.length)
        await changeRecords(
          aws,
          work,
          zoneId,
          owned.map((record) => ({ Action: 'DELETE', ResourceRecordSet: record })),
        )
    })
    // Kubernetes deletes it once the controller has removed the ALB.
    if (exists)
      await step(`delete the namespace ${names.namespace}`, () =>
        kubectl(['delete', 'namespace', names.namespace, '--wait=true', '--timeout=15m']),
      )
    await step('scale the nodes to 0', () => scaleNodes(aws, account, 0))
  } finally {
    await rm(work, { recursive: true, force: true })
  }
  if (failures.length)
    throw new AggregateError(failures, `Reel could not clean up ${names.namespace}`)
}

type Exec = ReturnType<typeof tools>['exec']
type Aws = ReturnType<typeof tools>['aws']
type Kubectl = ReturnType<typeof tools>['kubectl']
type Apply = ReturnType<typeof tools>['apply']

async function scaleNodes(
  aws: Aws,
  account: Pick<EksAccount, 'cluster' | 'nodeGroup'>,
  size: number,
  signal?: AbortSignal,
) {
  await aws(
    [
      'eks',
      'update-nodegroup-config',
      '--cluster-name',
      account.cluster,
      '--nodegroup-name',
      account.nodeGroup,
      '--scaling-config',
      `desiredSize=${size}`,
    ],
    signal,
  )
}

/**
 * Waits until `count` nodes of the node group are ready. Only the group's
 * count: EKS lists each Fargate pod, such as CoreDNS, as a node too.
 */
async function waitForNodes(
  kubectl: Kubectl,
  nodeGroup: string,
  count: number,
  signal: AbortSignal,
) {
  const until = Date.now() + 15 * 60_000
  for (;;) {
    const ready = (
      await kubectl(
        [
          'get',
          'nodes',
          '--selector',
          `eks.amazonaws.com/nodegroup=${nodeGroup}`,
          '--output',
          'jsonpath={range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{"\\n"}{end}',
        ],
        signal,
      )
    )
      .split('\n')
      .filter((status) => status === 'True').length
    if (ready >= count) return
    if (Date.now() > until)
      throw new Error(`Only ${ready} of ${count} nodes ready after 15 minutes`)
    await sleep(10_000, undefined, { signal })
  }
}

interface DatabaseServer {
  host: string
  port: number
  user: string
  password: string
  /** Amazon RDS's CA bundle, which signs the server's certificate. */
  ca: string
}

/** The RDS server's address, its administrator's credentials, and its CA. */
async function databaseServer(
  exec: Exec,
  aws: Aws,
  account: Pick<EksAccount, 'databaseServer'>,
  work: string,
  signal?: AbortSignal,
): Promise<DatabaseServer> {
  const { host, port, secret } = JSON.parse(
    await aws(
      [
        'rds',
        'describe-db-instances',
        '--db-instance-identifier',
        account.databaseServer,
        '--query',
        'DBInstances[0].{host: Endpoint.Address, port: Endpoint.Port, secret: MasterUserSecret.SecretArn}',
        '--output',
        'json',
      ],
      signal,
    ),
  ) as { host: string; port: number; secret: string }
  // RDS keeps the administrator's password here, and changes it every 7 days.
  const { username, password } = JSON.parse(
    await aws(
      [
        'secretsmanager',
        'get-secret-value',
        '--secret-id',
        secret,
        '--query',
        'SecretString',
        '--output',
        'text',
      ],
      signal,
    ),
  ) as { username: string; password: string }
  const bundle = join(work, `rds-ca-${randomUUID()}.pem`)
  await exec('curl', ['-fsSL', '--max-time', '60', '-o', bundle, RDS_CA_BUNDLE], { signal })
  return { host, port, user: username, password, ca: await readFile(bundle, 'utf8') }
}

/**
 * Runs a command from a pod in `namespace`, and returns its output: `sql`
 * with psql, as the database server's administrator, or `script` with bash,
 * with no credentials. The pod, and the Secret that holds the command and
 * any credentials, go afterwards.
 */
async function podCommand(
  apply: Apply,
  kubectl: Kubectl,
  namespace: string,
  name: string,
  command: { sql: string; server: DatabaseServer } | { script: string },
  signal?: AbortSignal,
) {
  const server = 'server' in command ? command.server : undefined
  const credentials = server
    ? {
        PGHOST: server.host,
        PGPORT: String(server.port),
        PGUSER: server.user,
        PGPASSWORD: server.password,
        PGDATABASE: 'postgres',
        PGSSLMODE: 'verify-full',
        PGSSLROOTCERT: '/rds-ca/global-bundle.pem',
      }
    : {}
  const program =
    'sql' in command
      ? ['psql', '--no-psqlrc', '--set', 'ON_ERROR_STOP=1', '--file', '/command/run']
      : ['bash', '/command/run']
  const secret = { run: 'sql' in command ? command.sql : command.script, ...credentials }
  await apply(
    `${
      server
        ? `
apiVersion: v1
kind: ConfigMap
metadata:
  name: rds-ca
  namespace: ${namespace}
data:
  global-bundle.pem: ${JSON.stringify(server.ca)}
---`
        : ''
    }
apiVersion: v1
kind: Secret
metadata:
  name: ${name}
  namespace: ${namespace}
stringData:
${Object.entries(secret)
  .map(([key, value]) => `  ${key}: ${JSON.stringify(value)}`)
  .join('\n')}
---
apiVersion: v1
kind: Pod
metadata:
  name: ${name}
  namespace: ${namespace}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  containers:
    - name: run
      image: ${POSTGRES_IMAGE}
      command: ${JSON.stringify(program)}
      env: ${JSON.stringify(
        Object.keys(credentials).map((key) => ({
          name: key,
          valueFrom: { secretKeyRef: { name, key } },
        })),
      )}
      volumeMounts:
        - {name: command, mountPath: /command, readOnly: true}
${server ? '        - {name: rds-ca, mountPath: /rds-ca, readOnly: true}\n' : ''}  volumes:
    - name: command
      secret: {secretName: ${name}, items: [{key: run, path: run}]}
${server ? '    - name: rds-ca\n      configMap: {name: rds-ca}\n' : ''}`,
    signal,
  )
  try {
    const until = Date.now() + 5 * 60_000
    for (;;) {
      const phase = (
        await kubectl(
          ['get', 'pod', name, '--namespace', namespace, '--output', 'jsonpath={.status.phase}'],
          signal,
        )
      ).trim()
      if (phase === 'Succeeded') break
      if (phase === 'Failed') {
        const logs = await kubectl(['logs', name, '--namespace', namespace]).catch(() => '')
        throw new Error(`${name} failed: ${logs.trim()}`)
      }
      if (Date.now() > until) throw new Error(`${name} did not finish within 5 minutes`)
      await sleep(2000, undefined, { signal })
    }
    return await kubectl(['logs', name, '--namespace', namespace], signal)
  } finally {
    await kubectl([
      'delete',
      'pod,secret',
      name,
      '--namespace',
      namespace,
      '--ignore-not-found',
      '--wait=false',
    ]).catch(() => {})
  }
}

/** The IPv4 address `output` ends with, as a /32. */
async function publicAddress(output: Promise<string>, whose: string) {
  const address = (await output).trim().split('\n').at(-1)?.trim() ?? ''
  if (!/^\d{1,3}(\.\d{1,3}){3}$/.test(address))
    throw new Error(`No public IPv4 address for ${whose}: ${JSON.stringify(address)}`)
  return `${address}/32`
}

/**
 * The tunnel's server, and the Services that the Install calls: the identity
 * provider, the telemetry sink and the provider fixtures. Nothing reaches the
 * server's own port but the runner's port-forward, and it takes the password.
 */
function tunnelManifest(namespace: string, auth: string) {
  const ports = [TUNNEL_IDP_PORT, INSTALL_TELEMETRY_SINK.port, ...fixturePorts]
  const service = (name: string, entries: { port: number; targetPort: number }[]) => `
apiVersion: v1
kind: Service
metadata:
  name: ${name}
  namespace: ${namespace}
spec:
  selector: {app: reel-tunnel}
  ports:
${entries.map(({ port, targetPort }) => `    - {name: p${port}, port: ${port}, targetPort: ${targetPort}}`).join('\n')}
`
  return [
    `
apiVersion: v1
kind: Secret
metadata:
  name: reel-tunnel
  namespace: ${namespace}
stringData:
  AUTH: ${JSON.stringify(auth)}
`,
    `
apiVersion: apps/v1
kind: Deployment
metadata:
  name: reel-tunnel
  namespace: ${namespace}
spec:
  replicas: 1
  selector:
    matchLabels: {app: reel-tunnel}
  template:
    metadata:
      labels: {app: reel-tunnel}
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        seccompProfile: {type: RuntimeDefault}
      containers:
        - name: chisel
          image: ${CHISEL_IMAGE}
          args: [server, --reverse, --port, "${TUNNEL_PORT}"]
          envFrom:
            - secretRef: {name: reel-tunnel}
          ports:
${[TUNNEL_PORT, ...ports].map((port) => `            - containerPort: ${port}`).join('\n')}
          readinessProbe:
            tcpSocket: {port: ${TUNNEL_PORT}}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: [ALL]}
`,
    service('reel-idp', [{ port: 443, targetPort: TUNNEL_IDP_PORT }]),
    service('reel-telemetry', [
      { port: INSTALL_TELEMETRY_SINK.port, targetPort: INSTALL_TELEMETRY_SINK.port },
    ]),
    service(
      'reel-fixtures',
      fixturePorts.map((port) => ({ port, targetPort: port })),
    ),
  ].join('---')
}

/**
 * Forwards a port on `address` to the tunnel's server until `signal` aborts,
 * and starts it again on the same port whenever it stops: a port-forward ends
 * when its connection to the API server drops.
 */
async function portForward(
  env: NodeJS.ProcessEnv,
  namespace: string,
  address: string,
  signal: AbortSignal,
) {
  const start = (local: string) =>
    new Promise<{ child: ChildProcess; port: number }>((resolve, reject) => {
      const child = spawn(
        'kubectl',
        [
          'port-forward',
          'deployment/reel-tunnel',
          '--namespace',
          namespace,
          '--address',
          address,
          `${local}:${TUNNEL_PORT}`,
        ],
        { env, stdio: ['ignore', 'pipe', 'inherit'] },
      )
      let output = ''
      child.stdout!.on('data', (chunk: Buffer) => {
        output += chunk.toString()
        const match = /Forwarding from [^\s]+:(\d+) ->/.exec(output)
        if (match) resolve({ child, port: Number(match[1]) })
      })
      child.once('error', reject)
      child.once('exit', (code) => reject(new Error(`kubectl port-forward exited (${code})`)))
    })
  const first = await start('')
  const { port } = first
  const aborted = new Promise((resolve) =>
    signal.addEventListener('abort', resolve, { once: true }),
  )
  const closed = (async () => {
    // Unset while no port-forward runs: the last start failed.
    let child: ChildProcess | undefined = first.child
    while (!signal.aborted) {
      if (child) {
        const running = child
        const exited = new Promise((resolve) => {
          if (running.exitCode !== null || running.signalCode !== null) resolve(undefined)
          else running.once('exit', resolve)
        })
        await Promise.race([exited, aborted])
        if (signal.aborted) break
        console.warn('Reel install: the port-forward stopped; starting it again')
      }
      await sleep(1000, undefined, { signal }).catch(() => {})
      if (signal.aborted) break
      // Keep trying until it starts or the run stops.
      child = await start(String(port)).then(
        (started) => started.child,
        (error: unknown) => {
          console.warn(`Reel install: ${String(error)}`)
          return undefined
        },
      )
    }
    child?.kill()
  })()
  return { port, closed }
}

async function helmInstall(
  exec: Exec,
  namespace: string,
  chart: string,
  values: string,
  signal: AbortSignal,
) {
  // The docs' upgrade timeout: Coral migrates before it listens.
  await exec(
    'helm',
    [
      'install',
      'coral',
      chart,
      '--namespace',
      namespace,
      '--values',
      values,
      '--wait',
      '--timeout',
      '20m',
    ],
    { signal },
  )
}

/**
 * Waits until Coral answers `/readyz` through the ALB. The Ingress names its
 * ALB as soon as the controller makes it, minutes before the ALB is active
 * and its targets pass their health checks: longer than Reel's own readiness
 * wait allows. `runner` is the runner's address that the ALB admits.
 */
export async function albReady(
  exec: Exec,
  origin: string,
  runner: string,
  signal: AbortSignal,
  { within = 10 * 60_000, pause = 5000 } = {},
) {
  const started = Date.now()
  const until = started + within
  let logged = -Infinity
  let last = ''
  let dns: string | undefined
  for (;;) {
    try {
      await exec('curl', ['-fsS', '--max-time', '10', '-o', '/dev/null', `${origin}/readyz`], {
        signal,
      })
      return
    } catch (error) {
      signal.throwIfAborted()
      last = curlError(error)
      // curl's exit code says why: 6 is DNS, 7 or 28 the connection, 22 HTTP.
      const unresolved = last.startsWith('curl: (6)')
      if (unresolved && dns === undefined) {
        dns = await dnsView(exec, new URL(origin).hostname, signal)
        console.log(`Reel install: the runner cannot resolve ${origin}. Its DNS:\n${dns}`)
      }
      if (Date.now() - logged >= 60_000) {
        logged = Date.now()
        const waited = Math.round((logged - started) / 1000)
        console.log(`Reel install: ${origin}/readyz, after ${waited}s: ${last}`)
      }
      if (Date.now() > until) {
        // The ALB admits the address the runner had at setup: say whether it still has it.
        const now = await publicAddress(
          exec('curl', ['-fsS', '--max-time', '20', 'https://checkip.amazonaws.com'], { signal }),
          'the runner',
        ).catch((failure: unknown) => {
          signal.throwIfAborted()
          return `unknown (${curlError(failure)})`
        })
        const view = unresolved
          ? `\nThe runner's DNS now:\n${await dnsView(exec, new URL(origin).hostname, signal)}`
          : ''
        throw new Error(
          `${origin}/readyz did not answer through the ALB in ${within / 60_000} minutes: ${last}. ` +
            `The ALB admits the runner at ${runner}; the runner is now at ${now}.${view}`,
          { cause: error },
        )
      }
    }
    await sleep(pause, undefined, { signal })
  }
}

/**
 * Waits until the zone's own name server answers each of `hosts` with an
 * address. A run's records are aliases of its ALB, and Route 53 answers an
 * alias with no address until the ALB is active. A resolver keeps that empty
 * answer for the zone's negative TTL, 15 minutes, so nothing on the runner
 * may look a host up before then. The zone's server keeps no cache, so
 * asking it early costs nothing.
 */
export async function recordsAnswer(
  exec: Exec,
  aws: Aws,
  zoneId: string,
  hosts: string[],
  signal: AbortSignal,
  { within = 15 * 60_000, pause = 5000 } = {},
) {
  const server = (
    await aws(
      [
        'route53',
        'get-hosted-zone',
        '--id',
        zoneId,
        '--query',
        'DelegationSet.NameServers[0]',
        '--output',
        'text',
      ],
      signal,
    )
  ).trim()
  const started = Date.now()
  let logged = Date.now()
  for (;;) {
    const waiting: string[] = []
    let last = ''
    for (const host of hosts) {
      // -4: the runner has no IPv6 route, and dig may try the server's IPv6
      // address first.
      const answer = await exec(
        'dig',
        ['-4', '+short', '+norecurse', '+tries=1', '+time=5', `@${server}`, 'A', host],
        { signal },
      ).catch((failure: unknown) => {
        signal.throwIfAborted()
        return `failed: ${curlError(failure)}`
      })
      if (!answer.split('\n').some((line) => /^\d{1,3}(\.\d{1,3}){3}$/.test(line.trim()))) {
        waiting.push(host)
        last = answer.trim().split('\n').at(-1) || 'no answer'
      }
    }
    if (!waiting.length) return
    const waited = Math.round((Date.now() - started) / 1000)
    if (Date.now() - started > within)
      throw new Error(
        `${server} gave no address for ${waiting.join(', ')} in ${within / 60_000} minutes. ` +
          `Its last answer: ${last}`,
      )
    if (Date.now() - logged >= 60_000) {
      logged = Date.now()
      console.log(
        `Reel install: after ${waited}s, ${server} gives no address for ${waiting.join(', ')}: ${last}`,
      )
    }
    await sleep(pause, undefined, { signal })
  }
}

/**
 * What the runner's resolver, a public resolver, and the zone's own name
 * server each answer for `host`. curl's exit 6 covers both a name that a
 * resolver holds as missing and a resolver that cannot answer: the status
 * tells them apart, and a cached NXDOMAIN's SOA shows its TTL left.
 */
async function dnsView(exec: Exec, host: string, signal: AbortSignal) {
  const zone = host.split('.').slice(1).join('.')
  const ask = async (program: string, args: string[]) => {
    try {
      return (await exec(program, args, { signal })).trim()
    } catch (failure) {
      signal.throwIfAborted()
      return `failed: ${curlError(failure)}`
    }
  }
  // The status line, and the answer and authority records.
  const dig = async (args: string[]) =>
    (
      await ask('dig', [
        '-4',
        '+noall',
        '+comments',
        '+answer',
        '+authority',
        '+tries=1',
        '+time=5',
        ...args,
      ])
    )
      .split('\n')
      .filter(digLine)
      .join('\n    ')
  const server = (
    await ask('dig', ['-4', '+short', '+tries=1', '+time=5', '@1.1.1.1', 'NS', zone])
  ).split('\n')[0]
  const resolvConf = (await ask('cat', ['/etc/resolv.conf']))
    .split('\n')
    .filter((line) => /^(nameserver|search|options|failed:)/.test(line))
    .join('; ')
  return [
    `  /etc/resolv.conf: ${resolvConf}`,
    `  getent ahosts: ${(await ask('getent', ['ahosts', host])).split('\n')[0] || 'no answer'}`,
    `  resolvectl: ${(await ask('resolvectl', ['query', host])).split('\n').join(' ')}`,
    `  the runner's resolver:\n    ${await dig([host])}`,
    `  1.1.1.1:\n    ${await dig(['@1.1.1.1', host])}`,
    `  the zone's server ${server}:\n    ${server && !server.startsWith('failed:') ? await dig(['+norecurse', `@${server}`, host]) : 'none found'}`,
  ].join('\n')
}

/** A line of dig's output worth keeping: the status, a record, or a failure. */
function digLine(line: string) {
  return (
    line.includes('status:') || line.startsWith('failed:') || (line !== '' && !line.startsWith(';'))
  )
}

/** The last line of a failed command's output, where curl puts its error. */
function curlError(error: unknown) {
  const output =
    error && typeof error === 'object' && 'stderr' in error && error.stderr
      ? String(error.stderr)
      : String(error)
  return (
    output
      .split('\n')
      .map((line) => line.trim())
      .filter(Boolean)
      .at(-1) ?? 'no output'
  )
}

/** The ALB's DNS name, once the controller has made it for the chart's Ingress. */
async function loadBalancerName(kubectl: Kubectl, namespace: string, signal: AbortSignal) {
  const until = Date.now() + 10 * 60_000
  for (;;) {
    const hostname = (
      await kubectl(
        [
          'get',
          'ingress',
          '--namespace',
          namespace,
          '--output',
          'jsonpath={.items[0].status.loadBalancer.ingress[0].hostname}',
        ],
        signal,
      )
    ).trim()
    if (hostname) return hostname
    if (Date.now() > until) throw new Error('The Ingress has no load balancer after 10 minutes')
    await sleep(5000, undefined, { signal })
  }
}

/** The Route 53 ID of the public zone `domain`. */
async function findZone(aws: Aws, domain: string, signal?: AbortSignal) {
  // The list starts at `domain`, so the zone, when it exists, comes first.
  const { HostedZones: zones } = JSON.parse(
    await aws(
      [
        'route53',
        'list-hosted-zones-by-name',
        '--dns-name',
        `${domain}.`,
        '--max-items',
        '1',
        '--output',
        'json',
      ],
      signal,
    ),
  ) as { HostedZones: { Id: string; Name: string; Config?: { PrivateZone?: boolean } }[] }
  const found = zones.find((zone) => zone.Name === `${domain}.` && !zone.Config?.PrivateZone)
  if (!found) throw new Error(`No public Route 53 zone ${domain} in the account`)
  return found.Id.replace(/^\/hostedzone\//, '')
}

/** The ARN of the issued ACM certificate for `*.<domain>`, which the ALB serves. */
async function findCertificate(aws: Aws, domain: string, signal?: AbortSignal) {
  const { CertificateSummaryList: issued } = JSON.parse(
    await aws(
      ['acm', 'list-certificates', '--certificate-statuses', 'ISSUED', '--output', 'json'],
      signal,
    ),
  ) as { CertificateSummaryList: { CertificateArn: string; DomainName: string }[] }
  const found = issued.filter((certificate) => certificate.DomainName === `*.${domain}`)
  if (found.length !== 1)
    throw new Error(`Found ${found.length} issued ACM certificates for *.${domain}; expected 1`)
  return found[0].CertificateArn
}

/**
 * Makes `changes` in the zone, and waits until Route 53 serves them, so that
 * no resolver asks before the records exist and remembers that they do not.
 */
async function changeRecords(
  aws: Aws,
  work: string,
  zoneId: string,
  changes: object[],
  signal?: AbortSignal,
) {
  const batch = join(work, `records-${randomUUID()}.json`)
  await writeFile(batch, JSON.stringify({ Changes: changes }))
  const id = (
    await aws(
      [
        'route53',
        'change-resource-record-sets',
        '--hosted-zone-id',
        zoneId,
        '--change-batch',
        `file://${batch}`,
        '--query',
        'ChangeInfo.Id',
        '--output',
        'text',
      ],
      signal,
    )
  ).trim()
  await aws(['route53', 'wait', 'resource-record-sets-changed', '--id', id], signal)
}

/**
 * The chart's values on EKS: the run's hosts, the release's images, the docs'
 * ALB Ingress, the RDS CA, and the default sizes. A published chart to
 * upgrade from may predate the otel values. Its images are pinned by digest
 * too, since its own tags could change under the run.
 */
function eksValues({
  names,
  secrets,
  images,
  certificateArn,
  inbound,
  published,
}: {
  names: ReturnType<typeof eksRunNames>
  secrets: InstallSecrets
  images: EksInstallOptions['images']
  certificateArn: string
  inbound: string[]
  published: boolean
}) {
  return {
    host: names.hosts.web,
    hosts: { auth: names.hosts.auth, mcp: names.hosts.mcp },
    coral: images ? pinnedImage(images.coral) : {},
    web: images ? pinnedImage(images.web) : {},
    runExecutors: {},
    ingress: {
      enabled: true,
      className: 'alb',
      // The docs' AWS Load Balancer Controller example, then the runner's and
      // the cluster's addresses alone.
      annotations: {
        'alb.ingress.kubernetes.io/scheme': 'internet-facing',
        'alb.ingress.kubernetes.io/target-type': 'ip',
        'alb.ingress.kubernetes.io/listen-ports': '[{"HTTPS": 443}]',
        'alb.ingress.kubernetes.io/certificate-arn': certificateArn,
        'alb.ingress.kubernetes.io/load-balancer-attributes': 'idle_timeout.timeout_seconds=3600',
        'alb.ingress.kubernetes.io/healthcheck-path': '/readyz',
        'alb.ingress.kubernetes.io/inbound-cidrs': inbound.join(','),
      },
    },
    tls: { extraCABundle: { configMapName: 'reel-ca', key: 'ca.crt' } },
    database: { tls: { caBundle: { configMapName: 'rds-ca', key: 'global-bundle.pem' } } },
    usageReports: { enabled: false },
    // Every component sends to the Collector, which passes it on through the tunnel.
    ...(published
      ? {}
      : { otel: { endpoint: `http://otel-collector.${names.namespace}.svc:4318` } }),
    // Semantic search stays on: RDS has pgvector, and the image holds the model.
    config: installAuthConfig(names.hosts, secrets.ownerSubject),
  }
}

/** The chart's image values that pull `reference` by its digest. */
function pinnedImage(reference: string) {
  const match = /@(sha256:[0-9a-f]{64})$/.exec(reference)
  if (!match) throw new Error(`Pin ${reference} by digest`)
  return { image: { digest: match[1] } }
}

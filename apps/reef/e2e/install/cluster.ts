// Sets up the helm-install suite's cluster on the host, before the Reel container
// starts, and takes it down after: a kind cluster with Envoy Gateway, a
// test-only Postgres, an OpenTelemetry Collector and an Install from
// charts/coral. The Reel container then joins kind's Docker network and drives
// the Install from outside, as a user and an MCP client would.
import { type ChildProcess, execFile, spawn } from 'node:child_process'
import { generateKeyPairSync, randomBytes, randomUUID } from 'node:crypto'
import { mkdir, mkdtemp, open, readdir, readFile, rename, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { promisify } from 'node:util'

import { repoRoot } from '../support/config.ts'
import { FIXTURE_CLIENT_ID } from '../support/oidc-fixture.ts'
import {
  INSTALL_CONTROL_DIRECTORY,
  INSTALL_HOSTS,
  INSTALL_TELEMETRY_SINK,
  INSTALL_TLS_DIRECTORY,
  INSTALL_TLS_FILES,
  type InstallChange,
  type InstallChangeResult,
  type InstallSecrets,
} from '../support/install.ts'

// The oldest and newest Kubernetes minors the chart supports, and the
// components that serve them. Each is pinned; bump them together with the
// chart's support window: kube_versions in scripts/check-chart.sh and
// KUBECTL_VERSION in reel.yml. release.yml runs both.
const KIND_NODE_IMAGES = {
  oldest:
    'kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0',
  newest:
    'kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5',
} as const
const CLOUD_PROVIDER_KIND_IMAGE =
  'registry.k8s.io/cloud-provider-kind/cloud-controller-manager:v0.12.0@sha256:1b97632e5dfec8f83c7e970cf18cedb9e6b707e272011d712cabf6ab59d323c9'
const ENVOY_GATEWAY_CHART = 'oci://docker.io/envoyproxy/gateway-helm'
const ENVOY_GATEWAY_VERSION = 'v1.10.0'
// The image Reel's own Postgres uses (scripts/postgres.ts), with pgvector.
const POSTGRES_IMAGE =
  'pgvector/pgvector:0.8.2-pg17-trixie@sha256:5c97c57367a485a8e99389548db67d441ab1a878f5492c3df04989f34ecf3c75'

// The Collector that the Install sends its telemetry to. The core
// distribution: an OTLP receiver and an OTLP/HTTP exporter are all it needs.
const COLLECTOR_IMAGE =
  'otel/opentelemetry-collector:0.166.0@sha256:5dfb40297a8da893e4e9b6b98d3ddbdd9082f73611170d6381e355e08b235334'

// The air-gap rehearsal's registry, on kind's network.
const REGISTRY_IMAGE =
  'registry:3.1.2@sha256:82f6ff4a7f982960c8aa51617fea3aabc485df6e55cce80d22deb1de36f1bc3c'
// The docs page whose mirroring loop the rehearsal runs, and the example
// values it installs with.
const KUBERNETES_DOCS = join(repoRoot, 'apps/docs/getting-started/self-host/kubernetes.mdx')
const AIR_GAPPED_VALUES = join(repoRoot, 'charts/coral/examples/values-airgapped.yaml')
// kind's defaults, set in its config so that the egress block can name them.
const POD_SUBNET = '10.244.0.0/16'
const SERVICE_SUBNET = '10.96.0.0/16'

const NAMESPACE = 'coral'
const POSTGRES_HOST = `postgres.${NAMESPACE}.svc.cluster.local`
const COLLECTOR_ENDPOINT = `http://otel-collector.${NAMESPACE}.svc:4318`

const run = promisify(execFile)

export interface Install {
  /** The Reel container's extra `docker run` arguments: network, names, the CA mount. */
  containerArgs: string[]
  /** Collects the cluster's evidence, then deletes everything this run made. */
  stop(): Promise<void>
}

export interface InstallOptions {
  /** The oldest or the newest Kubernetes minor the chart supports. */
  kubernetes: keyof typeof KIND_NODE_IMAGES
  /** The chart to install: a folder, or a packaged `.tgz`. */
  chart: string
  /**
   * Where the images come from. `load` puts images already built into the
   * cluster: `make docker-build reef-docker-build`. `mirror` rehearses an
   * air-gapped install: it copies a release's `images.txt` into a registry on
   * kind's network with the docs' own loop, blocks the cluster's egress, and
   * installs with `values-airgapped.yaml`.
   */
  images: { load: { coral: string; web: string } } | { mirror: string }
  /**
   * Rehearse an upgrade: install this chart first, then upgrade to `chart`,
   * and roll back, when the scenario asks. A published chart, an `oci://`
   * reference, brings its own images; a folder or a `.tgz` uses `images`.
   * Not with `mirror`.
   */
  upgradeFrom?: { chart: string; version?: string }
  /** Leave the cluster running after the run, for a person to look at. */
  keep: boolean
  /** Where the cluster's objects, events and pod logs go when the run ends. */
  evidence: string
  /** Stops setup when the run is cancelled. Cleanup runs whatever happens. */
  signal: AbortSignal
}

/** Creates the cluster and installs Coral into it. */
export async function startInstall(options: InstallOptions): Promise<Install> {
  await checkPrerequisites(options)
  if (options.upgradeFrom && 'mirror' in options.images)
    throw new Error(
      'An upgrade rehearsal is never air-gapped: its first chart may pull its own images',
    )
  const name = `reel-${randomUUID().slice(0, 8)}`
  const work = await mkdtemp(join(tmpdir(), 'reel-install-'))
  const tls = join(work, 'tls')
  const kubeconfig = join(work, 'kubeconfig')
  // Only what kind, kubectl, Helm and Docker need: no developer settings.
  const env = {
    ...Object.fromEntries(
      ['PATH', 'HOME', 'TMPDIR', 'DOCKER_HOST', 'DOCKER_CONTEXT', 'DOCKER_CONFIG'].flatMap((key) =>
        process.env[key] ? [[key, process.env[key]]] : [],
      ),
    ),
    KUBECONFIG: kubeconfig,
  }
  const registry = `${name}-registry`
  const node = `${name}-control-plane`
  const made = { cluster: false, cloudProvider: false, registry: false }
  // Setup stops when the run is cancelled; evidence and cleanup do not.
  const command = async (
    signal: AbortSignal | undefined,
    program: string,
    args: string[],
    input?: string,
  ) => {
    if (input === undefined)
      return (await run(program, args, { env, maxBuffer: 1 << 26, signal })).stdout
    return pipe(program, args, input, env, signal)
  }
  const exec = (program: string, args: string[], input?: string) =>
    command(options.signal, program, args, input)
  const kubectl = (args: string[], input?: string) => exec('kubectl', args, input)
  const apply = (manifest: string) => kubectl(['apply', '-f', '-'], manifest)

  // Answers an upgrade rehearsal's requests until the run stops.
  const changes = new AbortController()
  let serving: Promise<void> = Promise.resolve()
  // Follows every pod's log until the run stops.
  const following = new AbortController()
  let followed: Promise<void> = Promise.resolve()

  const stop = async () => {
    changes.abort()
    await serving
    if (made.cluster) {
      // Envoy writes its access log every 10 seconds.
      await sleep(11_000)
      following.abort()
      await followed
    }
    try {
      if (made.cluster)
        await collectEvidence((args) => command(undefined, 'kubectl', args), options.evidence)
    } finally {
      if (options.keep) {
        console.log(`Reel kept the install cluster ${name}; its kubeconfig is ${kubeconfig}`)
      } else {
        if (made.registry) await run('docker', ['rm', '-f', registry]).catch(() => {})
        if (made.cloudProvider) {
          await run('docker', ['rm', '-f', `${name}-ccm`]).catch(() => {})
          // cloud-provider-kind's load balancers outlive it; they carry the cluster's name.
          const balancers = (
            await run('docker', [
              'ps',
              '--all',
              '--quiet',
              '--filter',
              `label=io.x-k8s.cloud-provider-kind.cluster=${name}`,
            ]).catch(() => ({ stdout: '' }))
          ).stdout
            .split('\n')
            .filter(Boolean)
          if (balancers.length) await run('docker', ['rm', '-f', ...balancers]).catch(() => {})
        }
        if (made.cluster)
          await run('kind', ['delete', 'cluster', '--name', name]).catch((error) => {
            console.error(`Reel could not delete the kind cluster ${name}: ${String(error)}`)
          })
        await rm(work, { recursive: true, force: true })
      }
    }
  }

  try {
    const secrets = await certificates(tls)
    console.log(`Reel install: creating the kind cluster ${name}`)
    const kindConfig = join(work, 'kind.yaml')
    await writeFile(kindConfig, kindClusterConfig())
    made.cluster = true
    await exec('kind', [
      'create',
      'cluster',
      '--name',
      name,
      '--image',
      KIND_NODE_IMAGES[options.kubernetes],
      '--config',
      kindConfig,
      '--kubeconfig',
      kubeconfig,
      '--wait',
      '180s',
    ])
    // The workloads run on the one node, so load balancers must reach it.
    await kubectl([
      'label',
      'node',
      node,
      'node.kubernetes.io/exclude-from-external-load-balancers-',
    ])
    // Envoy Gateway serves the Gateway; cloud-provider-kind only gives its
    // Service an address on kind's Docker network.
    made.cloudProvider = true
    await exec('docker', [
      'run',
      '--detach',
      '--name',
      `${name}-ccm`,
      '--network',
      'kind',
      '--volume',
      '/var/run/docker.sock:/var/run/docker.sock',
      CLOUD_PROVIDER_KIND_IMAGE,
      '--gateway-channel',
      'disabled',
    ])
    let mirror: string | undefined
    if ('load' in options.images) {
      console.log('Reel install: loading the images')
      await exec('kind', [
        'load',
        'docker-image',
        '--name',
        name,
        options.images.load.coral,
        options.images.load.web,
      ])
    } else {
      console.log("Reel install: mirroring images.txt with the docs' loop")
      made.registry = true
      await exec('docker', [
        'run',
        '--detach',
        '--name',
        registry,
        '--network',
        'kind',
        '--publish',
        '127.0.0.1::5000',
        REGISTRY_IMAGE,
      ])
      mirror = `${registry}:5000`
      // containerd on the node pulls from the registry over plain HTTP.
      await exec('docker', [
        'exec',
        node,
        'sh',
        '-c',
        `mkdir -p /etc/containerd/certs.d/${mirror} && printf '%s\\n' '[host."http://${mirror}"]' '  capabilities = ["pull", "resolve"]' > /etc/containerd/certs.d/${mirror}/hosts.toml`,
      ])
      // The host pushes through the published port. crane falls back to plain
      // HTTP for a registry on 127.0.0.1.
      const published = (await exec('docker', ['port', registry, '5000/tcp'])).trim().split('\n')[0]
      const copies = join(work, 'mirror')
      await mkdir(copies)
      await writeFile(join(copies, 'images.txt'), await readFile(options.images.mirror))
      await run('bash', ['-euo', 'pipefail', '-c', await docsMirrorLoop(published)], {
        cwd: copies,
        env,
        maxBuffer: 1 << 26,
        signal: options.signal,
      })
    }
    console.log('Reel install: installing Envoy Gateway')
    await exec('helm', [
      'install',
      'eg',
      ENVOY_GATEWAY_CHART,
      '--version',
      ENVOY_GATEWAY_VERSION,
      '--namespace',
      'envoy-gateway-system',
      '--create-namespace',
      '--wait',
      '--timeout',
      '5m',
    ])
    followed = followLogs(
      env,
      join(options.evidence, 'followed'),
      [NAMESPACE, 'envoy-gateway-system'],
      following.signal,
    ).catch((error) =>
      console.warn(`Reel install: following the pods' logs failed: ${String(error)}`),
    )
    await kubectl(['create', 'namespace', NAMESPACE])
    await kubectl([
      'create',
      'secret',
      'tls',
      'gateway-tls',
      '--namespace',
      NAMESPACE,
      `--cert=${join(tls, 'gateway.pem')}`,
      `--key=${join(tls, 'gateway.key')}`,
    ])
    await apply(gatewayManifest())
    const address = await gatewayAddress(kubectl)
    // Pods reach the Install's hosts through the Gateway, as the browser does.
    await pointHostsAt(kubectl, address)
    console.log('Reel install: starting Postgres')
    await kubectl([
      'create',
      'secret',
      'tls',
      'postgres-tls',
      '--namespace',
      NAMESPACE,
      `--cert=${join(tls, 'postgres.pem')}`,
      `--key=${join(tls, 'postgres.key')}`,
    ])
    const postgresPassword = randomBytes(24).toString('hex')
    await apply(postgresManifest(postgresPassword))
    await apply(collectorManifest())
    await kubectl([
      'create',
      'configmap',
      'reel-ca',
      '--namespace',
      NAMESPACE,
      `--from-file=ca.crt=${join(tls, INSTALL_TLS_FILES.ca)}`,
    ])
    // The work folder is private to this run and goes when it ends.
    const secretFile = join(work, 'coral.env')
    await writeFile(secretFile, secretEnv(secrets, postgresPassword), { mode: 0o600 })
    await kubectl([
      'create',
      'secret',
      'generic',
      'coral',
      '--namespace',
      NAMESPACE,
      `--from-env-file=${secretFile}`,
    ])
    // Both pull their images before egress is blocked.
    for (const deployment of ['postgres', 'otel-collector'])
      await kubectl([
        'rollout',
        'status',
        `deployment/${deployment}`,
        '--namespace',
        NAMESPACE,
        '--timeout',
        '180s',
      ])
    if (mirror) {
      // Everything that is not the Install's comes before this. From here the
      // cluster reaches only kind's network: the registry, the Gateway and
      // the Reel container.
      console.log('Reel install: blocking egress')
      await blockEgress(exec, node, kubectl)
    }
    const images = 'load' in options.images ? options.images.load : { registry: mirror! }
    const values = join(work, 'values.json')
    await writeFile(values, JSON.stringify(chartValues(secrets, images)))
    const from = options.upgradeFrom
    const control = join(work, 'control')
    if (from) {
      console.log(`Reel install: installing the chart to upgrade from, ${from.chart}`)
      const published = from.chart.startsWith('oci://')
      const fromValues = join(work, 'values-from.json')
      const startingValues = chartValues(secrets, published ? undefined : images)
      // A published chart may predate the sidecar's access log and the otel values.
      if (published) {
        delete (startingValues.web as { envoy?: unknown }).envoy
        delete (startingValues as { otel?: unknown }).otel
      }
      await writeFile(fromValues, JSON.stringify(startingValues))
      await exec('helm', [
        'install',
        'coral',
        from.chart,
        ...(from.version ? ['--version', from.version] : []),
        '--namespace',
        NAMESPACE,
        '--values',
        fromValues,
        '--wait',
        '--timeout',
        '15m',
      ])
      await mkdir(control)
      // A change stops when the run is cancelled or ends.
      const during = (program: string, args: string[]) =>
        command(AbortSignal.any([options.signal, changes.signal]), program, args)
      let upgrades = 0
      serving = serveInstallChanges(
        control,
        async (change) => {
          if (change === 'upgrade') {
            console.log(`Reel install: upgrading to ${options.chart}`)
            // Every pod rolls, even when the two charts and images match.
            const rolled = join(work, `values-upgrade-${++upgrades}.json`)
            await writeFile(rolled, JSON.stringify(rollEveryPod(chartValues(secrets, images))))
            await during('helm', [
              'upgrade',
              'coral',
              options.chart,
              '--namespace',
              NAMESPACE,
              '--values',
              rolled,
              '--wait',
              '--timeout',
              '20m',
            ])
          } else if (change === 'settle') {
            console.log('Reel install: waiting for the old pods to stop')
            const until = Date.now() + 20 * 60_000
            for (;;) {
              const stopping = await during('kubectl', [
                'get',
                'pods',
                '--namespace',
                NAMESPACE,
                '--output',
                'jsonpath={range .items[?(@.metadata.deletionTimestamp)]}{.metadata.name}{"\\n"}{end}',
              ])
              if (!stopping.trim()) break
              if (Date.now() > until)
                throw new Error(`Pods still stopping after 20 minutes: ${stopping.trim()}`)
              await sleep(2000, undefined, {
                signal: AbortSignal.any([options.signal, changes.signal]),
              })
            }
          } else {
            console.log('Reel install: rolling back one step')
            await during('helm', [
              'rollback',
              'coral',
              '--namespace',
              NAMESPACE,
              '--wait',
              '--timeout',
              '20m',
            ])
          }
          console.log(`Reel install: the ${change} finished`)
        },
        changes.signal,
      )
    } else {
      console.log('Reel install: installing the chart')
      await exec('helm', [
        'install',
        'coral',
        options.chart,
        '--namespace',
        NAMESPACE,
        ...(mirror ? ['--values', AIR_GAPPED_VALUES] : []),
        '--values',
        values,
        '--wait',
        '--timeout',
        '15m',
      ])
    }
    console.log(`Reel install: ready at https://${INSTALL_HOSTS.web}, through ${address}`)
    // In a file, not on the command line, where `ps` would show the secret.
    const containerEnv = join(work, 'container.env')
    await writeFile(
      containerEnv,
      `E2E_INSTALL_OWNER_SUBJECT=${secrets.ownerSubject}\nE2E_INSTALL_CLIENT_SECRET=${secrets.clientSecret}\n` +
        (from
          ? `E2E_INSTALL_UPGRADE_FROM=${from.chart}${from.version ? `:${from.version}` : ''}\n`
          : ''),
      { mode: 0o600 },
    )
    return {
      containerArgs: [
        '--network',
        'kind',
        // The identity provider and the provider fixtures run in the container.
        '--network-alias',
        INSTALL_HOSTS.idp,
        // The Collector sends what it receives to the container.
        '--network-alias',
        INSTALL_TELEMETRY_SINK.host,
        ...[INSTALL_HOSTS.web, INSTALL_HOSTS.auth, INSTALL_HOSTS.mcp].flatMap((host) => [
          '--add-host',
          `${host}:${address}`,
        ]),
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

/** A throwaway CA, and the Gateway's, the identity provider's and Postgres's certificates. */
async function certificates(directory: string) {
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
  await leaf('gateway', [INSTALL_HOSTS.web, INSTALL_HOSTS.auth, INSTALL_HOSTS.mcp])
  await leaf('idp', [INSTALL_HOSTS.idp])
  await leaf('postgres', [POSTGRES_HOST])
  // The container's root reads these, whoever owns them on the host.
  await run('chmod', ['0644', ...Object.values(INSTALL_TLS_FILES).map(path)])
  const secrets: InstallSecrets = {
    ownerSubject: `reel-${randomUUID()}`,
    clientSecret: randomBytes(32).toString('hex'),
  }
  return secrets
}

function kindClusterConfig() {
  return `
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
networking:
  podSubnet: ${POD_SUBNET}
  serviceSubnet: ${SERVICE_SUBNET}
# Lets the air-gap rehearsal name its registry's address on the node.
containerdConfigPatches:
  - |-
    [plugins."io.containerd.grpc.v1.cri".registry]
      config_path = "/etc/containerd/certs.d"
`
}

/**
 * The mirroring loop from the Kubernetes docs, with the registry filled in. The
 * rehearsal runs the commands a customer copies, so the two cannot drift.
 */
async function docsMirrorLoop(registry: string) {
  const docs = await readFile(KUBERNETES_DOCS, 'utf8')
  const blocks = [...docs.matchAll(/^ *```shell\n([\s\S]*?)^ *```$/gm)]
    .map((match) => match[1])
    .filter((block) => block.includes('crane copy'))
  if (blocks.length !== 1)
    throw new Error(
      `Expected one shell block with crane copy in ${KUBERNETES_DOCS}, found ${blocks.length}`,
    )
  const placeholder = /^ *registry=<registry>$/m
  if (!placeholder.test(blocks[0]))
    throw new Error(`The docs' crane loop no longer sets registry=<registry>`)
  return blocks[0].replace(placeholder, `registry=${registry}`)
}

/** iptables or ip6tables commands that reject what goes anywhere but `allowed`. */
function egressRules(tool: string, allowed: string[]) {
  return [
    `${tool} -N REEL-EGRESS`,
    ...allowed.map((subnet) => `${tool} -A REEL-EGRESS -d ${subnet} -j RETURN`),
    `${tool} -A REEL-EGRESS -j REJECT`,
    `${tool} -I OUTPUT 1 -j REEL-EGRESS`,
    `${tool} -I FORWARD 1 -j REEL-EGRESS`,
  ].join(' && ')
}

/**
 * Lets the node and its pods reach only kind's network, the cluster's own
 * subnets and loopback, then checks that neither reaches the internet.
 */
async function blockEgress(
  exec: (program: string, args: string[]) => Promise<string>,
  node: string,
  kubectl: (args: string[]) => Promise<string>,
) {
  const subnets = (
    await exec('docker', [
      'network',
      'inspect',
      'kind',
      '--format',
      '{{range .IPAM.Config}}{{.Subnet}} {{end}}',
    ])
  )
    .split(/\s+/)
    .filter(Boolean)
  const v4 = ['127.0.0.0/8', POD_SUBNET, SERVICE_SUBNET, ...subnets.filter((s) => !s.includes(':'))]
  const v6 = ['::1/128', 'fe80::/10', ...subnets.filter((s) => s.includes(':'))]
  await exec('docker', [
    'exec',
    node,
    'sh',
    '-c',
    `${egressRules('iptables', v4)} && ${egressRules('ip6tables', v6)}`,
  ])
  // The node pulls images; the pods run Coral. Neither may reach the
  // internet. The pod dials an address, so that a lookup failure cannot pass
  // for a block.
  const reached = await Promise.all([
    exec('docker', [
      'exec',
      node,
      'curl',
      '--silent',
      '--max-time',
      '10',
      '--output',
      '/dev/null',
      'https://ghcr.io/v2/',
    ]).then(
      () => 'the node',
      () => undefined,
    ),
    kubectl([
      'exec',
      'deployment/postgres',
      '--namespace',
      NAMESPACE,
      '--',
      'timeout',
      '10',
      'bash',
      '-c',
      'echo > /dev/tcp/1.1.1.1/443',
    ]).then(
      () => 'a pod',
      () => undefined,
    ),
  ])
  const leaks = reached.filter(Boolean)
  if (leaks.length)
    throw new Error(`Blocking egress failed: ${leaks.join(' and ')} still reached the internet`)
}

function gatewayManifest() {
  return `
apiVersion: gateway.networking.k8s.io/v1
kind: GatewayClass
metadata:
  name: eg
spec:
  controllerName: gateway.envoyproxy.io/gatewayclass-controller
---
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: eg
  namespace: ${NAMESPACE}
spec:
  gatewayClassName: eg
  listeners:
    - name: https
      protocol: HTTPS
      port: 443
      tls:
        mode: Terminate
        certificateRefs:
          - name: gateway-tls
      allowedRoutes:
        namespaces:
          from: Same
`
}

async function gatewayAddress(kubectl: (args: string[]) => Promise<string>) {
  await kubectl([
    'wait',
    'gateway/eg',
    '--namespace',
    NAMESPACE,
    '--for=condition=Programmed',
    '--timeout=180s',
  ])
  const address = (
    await kubectl([
      'get',
      'gateway/eg',
      '--namespace',
      NAMESPACE,
      '--output',
      'jsonpath={.status.addresses[0].value}',
    ])
  ).trim()
  if (!/^\d+\.\d+\.\d+\.\d+$/.test(address))
    throw new Error(`The Gateway has no IPv4 address on kind's network: ${address || 'none'}`)
  return address
}

/** Adds the Install's hosts to CoreDNS, pointing at the Gateway. */
async function pointHostsAt(
  kubectl: (args: string[], input?: string) => Promise<string>,
  address: string,
) {
  const corefile = await kubectl([
    'get',
    'configmap',
    'coredns',
    '--namespace',
    'kube-system',
    '--output',
    'jsonpath={.data.Corefile}',
  ])
  const hosts = `    hosts {\n        ${address} ${INSTALL_HOSTS.web} ${INSTALL_HOSTS.auth} ${INSTALL_HOSTS.mcp}\n        fallthrough\n    }\n`
  const at = corefile.indexOf('    forward ')
  if (at < 0) throw new Error('CoreDNS has no forward block to put the hosts before')
  await kubectl([
    'patch',
    'configmap',
    'coredns',
    '--namespace',
    'kube-system',
    '--type',
    'merge',
    '--patch',
    JSON.stringify({ data: { Corefile: corefile.slice(0, at) + hosts + corefile.slice(at) } }),
  ])
  await kubectl(['rollout', 'restart', 'deployment/coredns', '--namespace', 'kube-system'])
  await kubectl([
    'rollout',
    'status',
    'deployment/coredns',
    '--namespace',
    'kube-system',
    '--timeout',
    '120s',
  ])
}

/** A test-only Postgres with pgvector, serving TLS that `sslmode=verify-full` checks. */
function postgresManifest(password: string) {
  return `
apiVersion: apps/v1
kind: Deployment
metadata:
  name: postgres
  namespace: ${NAMESPACE}
spec:
  replicas: 1
  selector:
    matchLabels: {app: postgres}
  template:
    metadata:
      labels: {app: postgres}
    spec:
      securityContext:
        # Postgres reads a key that root owns only when its group, and no one
        # else, can read it.
        fsGroup: 999
      containers:
        - name: postgres
          image: ${POSTGRES_IMAGE}
          args:
            - -c
            - ssl=on
            - -c
            - ssl_cert_file=/tls/tls.crt
            - -c
            - ssl_key_file=/tls/tls.key
          env:
            - name: POSTGRES_PASSWORD
              value: ${JSON.stringify(password)}
          ports:
            - containerPort: 5432
          readinessProbe:
            exec:
              command: [pg_isready, -U, postgres]
            periodSeconds: 2
          volumeMounts:
            - name: tls
              mountPath: /tls
      volumes:
        - name: tls
          secret:
            secretName: postgres-tls
            defaultMode: 0640
---
apiVersion: v1
kind: Service
metadata:
  name: postgres
  namespace: ${NAMESPACE}
spec:
  selector: {app: postgres}
  ports:
    - port: 5432
`
}

/**
 * A Collector that passes everything it receives to the Reel container as
 * OTLP/JSON, which the test reads without protobuf.
 */
function collectorManifest() {
  const config = {
    receivers: { otlp: { protocols: { http: { endpoint: '0.0.0.0:4318' } } } },
    exporters: {
      otlphttp: {
        endpoint: `http://${INSTALL_TELEMETRY_SINK.host}:${INSTALL_TELEMETRY_SINK.port}`,
        encoding: 'json',
        compression: 'none',
      },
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
  namespace: ${NAMESPACE}
data:
  config.yaml: ${JSON.stringify(JSON.stringify(config))}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: otel-collector
  namespace: ${NAMESPACE}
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
          image: ${COLLECTOR_IMAGE}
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
  namespace: ${NAMESPACE}
spec:
  selector: {app: otel-collector}
  ports:
    - port: 4318
`
}

/** The chart's Secret, as an env file. */
function secretEnv(secrets: InstallSecrets, postgresPassword: string) {
  const { privateKey } = generateKeyPairSync('ec', {
    namedCurve: 'prime256v1',
    privateKeyEncoding: { format: 'der', type: 'pkcs8' },
    publicKeyEncoding: { format: 'pem', type: 'spki' },
  })
  return Object.entries({
    CORAL_DATABASE_URL: `postgres://postgres:${postgresPassword}@${POSTGRES_HOST}:5432/postgres?sslmode=verify-full`,
    CORAL_CREDENTIALS_KEY: randomBytes(32).toString('base64'),
    CORAL_SESSION_SIGNING_KEY: privateKey.toString('base64'),
    CORAL_OIDC_CLIENT_SECRET: secrets.clientSecret,
    CORAL_WEB_SESSION_SECRET: randomBytes(32).toString('hex'),
    CORAL_RUN_EXECUTOR_TOKEN: randomBytes(32).toString('hex'),
  })
    .map(([key, value]) => `${key}=${value}`)
    .join('\n')
}

/** An image the cluster already holds, never pulled. */
function localImage(reference: string) {
  // The tag follows the last colon after the last slash: a registry may have a port.
  const colon = reference.lastIndexOf(':')
  if (colon <= reference.lastIndexOf('/')) throw new Error(`Name a tag for ${reference}`)
  return {
    registry: '',
    repository: reference.slice(0, colon),
    tag: reference.slice(colon + 1),
    pullPolicy: 'Never',
  }
}

/**
 * Makes each change that an upgrade rehearsal's scenario asks for in
 * `directory`, one at a time and in order, until `signal` aborts. Each
 * request and each answer is written under another name, then renamed.
 */
async function serveInstallChanges(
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
 * Follows the log of each pod in `namespaces`, once it runs, to its own file
 * in `directory`, until `signal` aborts. A pod that stops during the run
 * keeps its log, which the evidence taken at the end can no longer read.
 */
async function followLogs(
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

/** `values` with a fresh mark on each pod template, so that every pod rolls. */
function rollEveryPod(values: ReturnType<typeof chartValues>) {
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

/** Small, so the suite fits a laptop's cluster. */
function memory(size: string) {
  return { requests: { cpu: '100m', memory: size }, limits: { memory: size } }
}

/**
 * Small, and with the images given: loaded into the cluster, or from the
 * mirror's registry, on top of `values-airgapped.yaml`. Without images, the
 * chart's own.
 */
function chartValues(
  secrets: InstallSecrets,
  images: { coral: string; web: string } | { registry: string } | undefined,
) {
  const web = `https://${INSTALL_HOSTS.web}`
  const idp = `https://${INSTALL_HOSTS.idp}`
  return {
    host: INSTALL_HOSTS.web,
    // The registry needs no credentials.
    ...(images && 'registry' in images
      ? { global: { imageRegistry: images.registry }, imagePullSecrets: [] }
      : {}),
    coral: {
      ...(images && 'coral' in images ? { image: localImage(images.coral) } : {}),
      replicas: 1,
      resources: memory('1Gi'),
    },
    web: {
      ...(images && 'coral' in images ? { image: localImage(images.web) } : {}),
      // Each call from coral-web to coral, in the evidence.
      envoy: { accessLog: true },
      replicas: 1,
      resources: memory('512Mi'),
    },
    runExecutors: { replicas: 1, resources: memory('1Gi') },
    httpRoute: { enabled: true, parentRefs: [{ name: 'eg' }] },
    // One CA signs the Gateway's, the identity provider's and Postgres's
    // certificates, so this run proves both CA values.
    tls: { extraCABundle: { configMapName: 'reel-ca', key: 'ca.crt' } },
    database: { tls: { caBundle: { configMapName: 'reel-ca', key: 'ca.crt' } } },
    usageReports: { enabled: false },
    // Every component sends to the Collector, which passes it on to the container.
    otel: { endpoint: COLLECTOR_ENDPOINT },
    config: {
      auth: {
        // The identity provider also hosts a second OAuth client, which
        // Reel's actors use for management and MCP tokens.
        allowed_audiences: [web, idp],
        trusted_clients: [`${web}/.well-known/oauth-client`, `${idp}/.well-known/oauth-client`],
        provider: {
          issuer: idp,
          client_id: FIXTURE_CLIENT_ID,
          bootstrap_owner_subject: secrets.ownerSubject,
        },
      },
      // The identity provider and the provider fixtures run in the Reel
      // container, at a private address on kind's network.
      outbound: { private_networks: 'http-and-https' },
      search: { semantic_search_enabled: false },
    },
  }
}

/** What a failed run needs explained: every object, every event and every pod's log. */
async function collectEvidence(kubectl: (args: string[]) => Promise<string>, directory: string) {
  await mkdir(directory, { recursive: true })
  const save = async (file: string, args: string[]) => {
    try {
      await writeFile(join(directory, file), await kubectl(args))
    } catch (error) {
      await writeFile(join(directory, file), `kubectl ${args.join(' ')} failed: ${String(error)}`)
    }
  }
  await save('objects.txt', [
    'get',
    'all,gateway,httproute',
    '--all-namespaces',
    '--output',
    'wide',
  ])
  await save('events.txt', ['get', 'events', '--all-namespaces', '--sort-by=.lastTimestamp'])
  // Every pod's: Envoy Gateway's and CoreDNS's explain a routing failure.
  const pods = await kubectl([
    'get',
    'pods',
    '--all-namespaces',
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

/** Fails before anything starts, naming what to install or build. */
async function checkPrerequisites(options: InstallOptions) {
  const loaded = 'load' in options.images ? options.images.load : undefined
  for (const [tool, args] of [
    ['kind', ['version']],
    ['kubectl', ['version', '--client']],
    ['helm', ['version']],
    ['openssl', ['version']],
    ...(loaded ? [] : ([['crane', ['version']]] as const)),
  ] as const) {
    try {
      await run(tool, [...args])
    } catch {
      throw new Error(
        `The helm-install suite needs ${tool} on PATH; see "The Helm chart on kind" in apps/reef/e2e/README.md`,
      )
    }
  }
  if (!loaded) return
  for (const image of [loaded.coral, loaded.web]) {
    try {
      await run('docker', ['image', 'inspect', image])
    } catch {
      throw new Error(`No image ${image}; build it with make docker-build reef-docker-build`)
    }
  }
}

/** Runs `command` with `input` on its stdin. */
function pipe(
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

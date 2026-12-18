// Sets up the helm-install suite's cluster on the host, before the Reel container
// starts, and takes it down after: a kind cluster with Envoy Gateway, a
// test-only Postgres, an OpenTelemetry Collector and an Install from
// charts/coral. The Reel container then joins kind's Docker network and drives
// the Install from outside, as a user and an MCP client would.
import { randomBytes, randomUUID } from 'node:crypto'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'

import { repoRoot } from '../support/config.ts'
import {
  INSTALL_CONTROL_DIRECTORY,
  KIND_INSTALL_HOSTS as INSTALL_HOSTS,
  installHostSettings,
  INSTALL_TELEMETRY_SINK,
  INSTALL_TLS_DIRECTORY,
  INSTALL_TLS_FILES,
  type InstallSecrets,
} from '../support/install.ts'
import {
  certificates,
  COLLECTOR_IMAGE,
  type Install,
  installAuthConfig,
  POSTGRES_IMAGE,
  collectEvidence,
  collectorManifest,
  followLogs,
  installChanges,
  pipe,
  rollEveryPod,
  run,
  secretEnv,
  serveInstallChanges,
} from './common.ts'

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

export type { Install }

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
  images: { load: { coral: string; web: string; executor: string } } | { mirror: string }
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
    // A failure here must not stop the cleanup below; it is thrown at the end.
    let served: { error: unknown } | undefined
    await serving.catch((error: unknown) => {
      served = { error }
    })
    if (made.cluster) {
      // Envoy writes its access log every 10 seconds.
      await sleep(11_000)
      following.abort()
      await followed
    }
    try {
      if (made.cluster)
        await collectEvidence((args) => command(undefined, 'kubectl', args), options.evidence, {
          kinds: 'all,gateway,httproute',
        })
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
    if (served) throw served.error
  }

  try {
    const secrets = await certificates(tls, {
      gateway: [INSTALL_HOSTS.web, INSTALL_HOSTS.auth, INSTALL_HOSTS.mcp],
      idp: INSTALL_HOSTS.idp,
      postgres: POSTGRES_HOST,
    })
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
        options.images.load.executor,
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
    await apply(
      collectorManifest(
        NAMESPACE,
        `http://${INSTALL_TELEMETRY_SINK.host}:${INSTALL_TELEMETRY_SINK.port}`,
        COLLECTOR_IMAGE,
      ),
    )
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
    const databaseURL = `postgres://postgres:${postgresPassword}@${POSTGRES_HOST}:5432/postgres?sslmode=verify-full`
    await writeFile(secretFile, secretEnv(secrets, databaseURL), { mode: 0o600 })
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
      // A published chart may predate the sidecar's access log, the otel
      // values and the amd64 default. Without that default, its schema
      // refuses the null that drops it.
      if (published) {
        delete (startingValues.web as { envoy?: unknown }).envoy
        delete (startingValues as { otel?: unknown }).otel
        for (const component of [
          startingValues.coral,
          startingValues.web,
          startingValues.runExecutors,
        ])
          delete (component as { nodeSelector?: unknown }).nodeSelector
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
        installChanges({
          namespace: NAMESPACE,
          chart: options.chart,
          // Every pod rolls, even when the two charts and images match.
          upgradeValues: async () => {
            const rolled = join(work, `values-upgrade-${++upgrades}.json`)
            await writeFile(rolled, JSON.stringify(rollEveryPod(chartValues(secrets, images))))
            return rolled
          },
          exec: during,
          signal: AbortSignal.any([options.signal, changes.signal]),
        }),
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
        installHostSettings(INSTALL_HOSTS) +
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
  images: { coral: string; web: string; executor: string } | { registry: string } | undefined,
) {
  // kind's node has the host's architecture, as images built here do. The
  // chart's amd64 default would leave every pod Pending on an arm64 host.
  const anyArch = { nodeSelector: { 'kubernetes.io/arch': null } }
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
      ...anyArch,
    },
    web: {
      ...(images && 'coral' in images ? { image: localImage(images.web) } : {}),
      // Each call from coral-web to coral, in the evidence.
      envoy: { accessLog: true },
      replicas: 1,
      resources: memory('512Mi'),
      ...anyArch,
    },
    runExecutors: {
      ...(images && 'coral' in images ? { image: localImage(images.executor) } : {}),
      replicas: 1,
      resources: memory('1Gi'),
      ...anyArch,
    },
    httpRoute: { enabled: true, parentRefs: [{ name: 'eg' }] },
    // One CA signs the Gateway's, the identity provider's and Postgres's
    // certificates, so this run proves both CA values.
    tls: { extraCABundle: { configMapName: 'reel-ca', key: 'ca.crt' } },
    database: { tls: { caBundle: { configMapName: 'reel-ca', key: 'ca.crt' } } },
    usageReports: { enabled: false },
    // Every component sends to the Collector, which passes it on to the container.
    otel: { endpoint: COLLECTOR_ENDPOINT },
    config: {
      ...installAuthConfig(INSTALL_HOSTS, secrets.ownerSubject),
      search: { semantic_search_enabled: false },
    },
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
  for (const image of [loaded.coral, loaded.web, loaded.executor]) {
    try {
      await run('docker', ['image', 'inspect', image])
    } catch {
      throw new Error(`No image ${image}; build it with make docker-build reef-docker-build`)
    }
  }
}

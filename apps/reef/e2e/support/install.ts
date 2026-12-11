// What the helm-install suite's host-side setup (install/cluster.ts) and its test
// process agree on: the Install's hosts, the identity provider's, and how the
// container learns the rest. Both sides import this file and nothing else from
// each other.

/** The test-only domain. `.test` never resolves on a real network. */
export const INSTALL_DOMAIN = 'reel.test'

/** The Install's three public hosts, and the identity provider's. */
export interface InstallHosts {
  web: string
  auth: string
  mcp: string
  idp: string
}

/**
 * The hosts on kind: the Install's three, which the chart's HTTPRoutes serve,
 * and the identity provider's, which the Reel container serves.
 */
export const KIND_INSTALL_HOSTS: InstallHosts = {
  web: `coral.${INSTALL_DOMAIN}`,
  auth: `auth.coral.${INSTALL_DOMAIN}`,
  mcp: `mcp.coral.${INSTALL_DOMAIN}`,
  idp: `idp.${INSTALL_DOMAIN}`,
}

/** Where the host passes each host to the container. */
const HOST_SETTINGS = {
  web: 'E2E_INSTALL_WEB_HOST',
  auth: 'E2E_INSTALL_AUTH_HOST',
  mcp: 'E2E_INSTALL_MCP_HOST',
  idp: 'E2E_INSTALL_IDP_HOST',
} as const satisfies Record<keyof InstallHosts, string>

/** The hosts as the container's settings, for its env file. */
export function installHostSettings(hosts: InstallHosts) {
  return Object.entries(HOST_SETTINGS)
    .map(([key, name]) => `${name}=${hosts[key as keyof InstallHosts]}\n`)
    .join('')
}

/**
 * Where the cluster's OpenTelemetry Collector sends what it receives, as
 * OTLP/JSON over plain HTTP: a listener in the Reel container, on kind's
 * network.
 */
export const INSTALL_TELEMETRY_SINK = { host: `telemetry.${INSTALL_DOMAIN}`, port: 4318 } as const

/**
 * Where the container finds the install's CA and the identity provider's
 * certificate and key, mounted read-only from the host.
 */
export const INSTALL_TLS_DIRECTORY = '/run/reel-install'

/** The files in that folder: the CA, and the identity provider's certificate and key. */
export const INSTALL_TLS_FILES = { ca: 'ca.pem', cert: 'idp.pem', key: 'idp.key' } as const

/**
 * Where an upgrade rehearsal's scenario asks the host to change the Install,
 * mounted read-write from the host. The scenario writes `<n>.json`, holding
 * an {@link InstallChange}; the host makes the change and writes
 * `<n>.done.json`, holding an {@link InstallChangeResult}.
 */
export const INSTALL_CONTROL_DIRECTORY = '/run/reel-install-control'

/**
 * What a scenario may ask of the host: the upgrade to this chart, a rollback
 * of one step, or to wait until no pod of the Install is still stopping.
 * `helm --wait` returns once the new pods are ready, while the old ones may
 * still drain.
 */
export interface InstallChange {
  change: 'upgrade' | 'rollback' | 'settle'
}

/** The host's answer: the change finished, or why it failed. */
export type InstallChangeResult = { ok: true } | { ok: false; error: string }

/** The per-run secrets the host makes, before the chart is installed. */
export interface InstallSecrets {
  /** The owner's OIDC subject, which the chart names as `bootstrap_owner_subject`. */
  ownerSubject: string
  /** The client secret, which the chart reads from its Secret. */
  clientSecret: string
}

/** The secrets, the hosts, and where the container finds the TLS files. */
export interface InstallSettings extends InstallSecrets {
  hosts: InstallHosts
  /** The CA that signs the Gateway's, the identity provider's and Postgres's certificates. */
  caFile: string
  certFile: string
  keyFile: string
  /**
   * The chart the Install started from, in an upgrade rehearsal: the host
   * upgrades it to this run's chart when the scenario asks. Unset otherwise.
   */
  upgradeFrom?: string
}

/** Reads the settings the host passed, or fails naming what is missing. */
export function installSettings(env: NodeJS.ProcessEnv): InstallSettings {
  const ownerSubject = env.E2E_INSTALL_OWNER_SUBJECT
  const clientSecret = env.E2E_INSTALL_CLIENT_SECRET
  if (!ownerSubject || !/^reel-[0-9a-f-]{36}$/.test(ownerSubject) || !clientSecret)
    throw new Error(
      'E2E_INSTALL_OWNER_SUBJECT must be reel-<uuid> and E2E_INSTALL_CLIENT_SECRET must be set: the helm-install suite runs in the Reel container, against a cluster that install/cluster.ts or install/eks.ts sets up',
    )
  const hosts = Object.fromEntries(
    Object.entries(HOST_SETTINGS).map(([key, name]) => {
      const host = env[name] ?? ''
      if (!/^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$/.test(host))
        throw new Error(`${name} must be a host name, such as coral.example.com`)
      return [key, host]
    }),
  ) as unknown as InstallHosts
  return {
    ownerSubject,
    clientSecret,
    hosts,
    caFile: `${INSTALL_TLS_DIRECTORY}/${INSTALL_TLS_FILES.ca}`,
    certFile: `${INSTALL_TLS_DIRECTORY}/${INSTALL_TLS_FILES.cert}`,
    keyFile: `${INSTALL_TLS_DIRECTORY}/${INSTALL_TLS_FILES.key}`,
    ...(env.E2E_INSTALL_UPGRADE_FROM ? { upgradeFrom: env.E2E_INSTALL_UPGRADE_FROM } : {}),
  }
}

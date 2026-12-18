import { generateKeyPairSync, randomBytes } from 'node:crypto'
import { writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import { join } from 'node:path'

import type { FixtureAddress } from './config.ts'
import {
  startFixtureOAuthClient,
  startIdentityProvider,
  type AuthenticationTarget,
} from './oidc-fixture.ts'
import { startSamlIdentityProvider, type SamlIdentityProvider } from './saml-fixture.ts'

export type PortReservation = Awaited<ReturnType<typeof reservePort>>

// OAuth origins must be fixed before Coral starts. Reserve ephemeral ports and
// release each just before the owning child binds it. Another process can take
// the port in between: `startStack` then starts a SQLite stack again on fresh
// ports.
// Never attach to a server that happens to occupy a port.
export async function reservePort() {
  const server = createServer()
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, '127.0.0.1', resolve)
  })
  const port = (server.address() as { port: number }).port
  let closing: Promise<void> | undefined
  return {
    port,
    url: `http://127.0.0.1:${port}`,
    release() {
      closing ??= new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      )
      return closing
    },
  }
}

/** Shortened credential lifetimes, for scenarios that wait for them to pass. */
export interface SessionLifetimes {
  /** Coral's `auth.session.access_token_ttl_seconds`; this fixture uses 3600 unless told otherwise. */
  accessTokenTtlSeconds?: number
  /** Reef's `CORAL_WEB_SESSION_MAX_AGE_SECONDS`; Reef's own default otherwise. */
  webSessionMaxAgeSeconds?: number
}

export type SignInModeOption =
  | { kind: 'oidc' }
  | { kind: 'saml'; tlsFixtures?: FixtureAddress }
  | { kind: 'built-in' }

export async function prepareAuthenticatedTarget(
  stateDirs: string[],
  front?: { authURL: string; mcpURL: string },
  session: SessionLifetimes = {},
  mode: SignInModeOption = { kind: 'oidc' },
  webPushOrigin?: string,
) {
  const reservations: PortReservation[] = []
  let provider: { close: () => Promise<void> } | undefined
  const close = async () => {
    const outcomes = await Promise.allSettled([
      ...reservations.map((reservation) => reservation.release()),
      ...(provider ? [provider.close()] : []),
    ])
    const failures = outcomes.filter((outcome) => outcome.status === 'rejected')
    if (failures.length)
      throw new AggregateError(
        failures.map((failure) => failure.reason),
        'Authenticated fixture cleanup failed',
      )
  }
  const reserve = async () => {
    const reservation = await reservePort()
    reservations.push(reservation)
    return reservation
  }
  try {
    const auth: PortReservation[] = []
    while (auth.length < stateDirs.length) auth.push(await reserve())
    const web = await reserve()
    const webURL = webPushOrigin ?? web.url
    const lifecycle = webPushOrigin ? await reserve() : undefined
    const mcp = front ? undefined : await reserve()
    const authURL = front?.authURL ?? auth[0].url
    const mcpURL = front?.mcpURL ?? mcp!.url
    const q = JSON.stringify
    let samlProvider: SamlIdentityProvider | undefined
    let clientOrigin: string
    let owner: AuthenticationTarget['owner']
    let providerConfig: string
    let coralEnv: Record<string, string>
    if (mode.kind === 'saml') {
      samlProvider = await startSamlIdentityProvider({
        coralOrigin: authURL,
        tlsFixtures: mode.tlsFixtures,
      })
      provider = samlProvider
      clientOrigin = samlProvider.clientOrigin
      owner = {
        subject: samlProvider.owner.nameId,
        label: samlProvider.owner.name,
        email: samlProvider.owner.email,
      }
      providerConfig = `[auth.provider]
mode = 'saml'
idp_entity_id = ${q(samlProvider.idpEntityId)}
sign_in_url = ${q(samlProvider.signInURL)}
certificates = [${q(samlProvider.certificatePem)}]
bootstrap_owner_name_id = ${q(samlProvider.owner.nameId)}
`
      coralEnv = {}
    } else if (mode.kind === 'built-in') {
      const client = await startFixtureOAuthClient()
      provider = client
      clientOrigin = client.origin
      // Built-in Sign-in has no bootstrap owner; the first Owner claims via Coral's stdout claim URL.
      owner = { subject: '', label: '', email: '' }
      providerConfig = `[auth.provider]
mode = 'built-in'
`
      coralEnv = {}
    } else {
      const idp = await startIdentityProvider(`${authURL}/auth/oidc/callback`, webURL)
      provider = idp
      clientOrigin = idp.origin
      owner = idp.owner
      providerConfig = `[auth.provider]
issuer = ${q(idp.origin)}
client_id = ${q(idp.clientId)}
client_secret_env = 'E2E_OIDC_CLIENT_SECRET'
bootstrap_owner_subject = ${q(idp.owner.subject)}
`
      coralEnv = { E2E_OIDC_CLIENT_SECRET: idp.clientSecret }
    }
    if (lifecycle) coralEnv.E2E_LIFECYCLE_TOKEN = randomBytes(32).toString('hex')
    const { privateKey } = generateKeyPairSync('ec', {
      namedCurve: 'prime256v1',
      privateKeyEncoding: { format: 'der', type: 'pkcs8' },
      publicKeyEncoding: { format: 'pem', type: 'spki' },
    })
    for (const stateDir of stateDirs)
      await writeFile(join(stateDir, 'session.pk8'), privateKey, { mode: 0o600 })
    // One reserved port, so only the first instance serves the lifecycle API.
    const lifecycleOf = (index: number) => (index === 0 && lifecycle ? [lifecycle] : [])
    const config = (index: number) => `
[listeners.grpc]
bind = '127.0.0.1:0'
[listeners.auth]
bind = '127.0.0.1:${auth[index].port}'
public_url = ${q(authURL)}
[listeners.mcp]
bind = '127.0.0.1:${mcp?.port ?? 0}'
public_url = ${q(mcpURL)}
[listeners.web]
public_url = ${q(webURL)}
${lifecycleOf(index)
  .map(
    ({ port }) => `[listeners.lifecycle]
bind = '127.0.0.1:${port}'
token_env = 'E2E_LIFECYCLE_TOKEN'`,
  )
  .join('')}
[auth]
# Loopback web navigation does not confer HTTPS metadata client trust.
# OAuth resources and trusted clients remain explicit.
allowed_audiences = [${q(webURL)}, ${q(clientOrigin)}]
trusted_clients = [${q(`${webURL}/.well-known/oauth-client`)}, ${q(`${clientOrigin}/.well-known/oauth-client`)}]
[auth.session]
signing_key_file = 'session.pk8'
access_token_ttl_seconds = ${session.accessTokenTtlSeconds ?? 3600}
${providerConfig}`
    const authentication: AuthenticationTarget = {
      issuerURL: authURL,
      oidcURL: clientOrigin,
      owner,
    }
    return {
      config,
      authentication,
      saml: samlProvider,
      coralEnv,
      webEnv: {
        PORT: String(web.port),
        CORAL_WEB_AUTH_MODE: 'required',
        CORAL_WEB_PUBLIC_URL: webURL,
        CORAL_WEB_AUTH_ISSUER: authURL,
        CORAL_WEB_SESSION_SECRET: randomBytes(32).toString('hex'),
        ...(session.webSessionMaxAgeSeconds !== undefined
          ? { CORAL_WEB_SESSION_MAX_AGE_SECONDS: String(session.webSessionMaxAgeSeconds) }
          : {}),
      },
      /** Each instance's own auth listener origin, which the proxy forwards to. */
      authOrigins: auth.map((reservation) => reservation.url),
      /** The ports instance `index` binds, for `startProcess` to release. */
      coralPorts: (index: number) => [auth[index], ...(mcp ? [mcp] : []), ...lifecycleOf(index)],
      lifecycle: lifecycle && { url: lifecycle.url, token: coralEnv.E2E_LIFECYCLE_TOKEN },
      /** Reef's port, for `startProcess` to release. */
      webPort: web,
      close,
    }
  } catch (error) {
    try {
      await close()
    } catch (cleanup) {
      console.warn(cleanup)
    }
    throw error
  }
}

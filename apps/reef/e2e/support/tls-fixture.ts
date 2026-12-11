// Resolves TLS key/certificate material for Reel HTTPS fixtures: either the
// container's trusted TLS fixture files or an ephemeral loopback self-signed
// certificate with an SPKI pin for native runs.
import { execFile } from 'node:child_process'
import { createHash, createPublicKey } from 'node:crypto'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { Agent as HttpsAgent, request as httpsRequest } from 'node:https'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { promisify } from 'node:util'

import type { FixtureAddress } from './config.ts'
import { validateFixtureTLS } from './provider-fixtures.ts'

const execFileAsync = promisify(execFile)

export interface ResolvedFixtureTls {
  bindHost: string
  advertisedHost: string
  certPem: string
  keyPem: string
  /** CA certificate PEM that verifies `certPem`. */
  caPem: string
  /** Path to the CA file on disk when using container TLS fixtures. */
  caFile?: string
  /** Base64 SHA-256 SPKI pin when an ephemeral self-signed certificate was generated. */
  spkiPinBase64?: string
}

async function generateEphemeralLoopbackCert(): Promise<{ keyPem: string; certPem: string }> {
  const dir = await mkdtemp(join(tmpdir(), 'reel-tls-cert-'))
  try {
    const keyFile = join(dir, 'key.pem')
    const certFile = join(dir, 'cert.pem')
    await execFileAsync(
      'openssl',
      [
        'req',
        '-x509',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-days',
        '2',
        '-subj',
        '/CN=127.0.0.1',
        '-addext',
        'subjectAltName=IP:127.0.0.1,DNS:localhost',
        '-addext',
        'extendedKeyUsage=serverAuth',
        '-keyout',
        keyFile,
        '-out',
        certFile,
      ],
      { timeout: 15_000 },
    )
    const [keyPem, certPem] = await Promise.all([
      readFile(keyFile, 'utf8'),
      readFile(certFile, 'utf8'),
    ])
    return { keyPem: keyPem.trim(), certPem: certPem.trim() }
  } finally {
    await rm(dir, { recursive: true, force: true })
  }
}

/**
 * Builds the `FixtureAddress` pointing at the container's trusted TLS fixture
 * files when both `tlsDirectory` and `fixtures` are present, or returns
 * `fixtures` unchanged when it already carries explicit TLS files.
 */
export function trustedTlsFixtures(
  tlsDirectory?: string,
  fixtures?: FixtureAddress,
): FixtureAddress | undefined {
  if (fixtures?.tls) return fixtures
  if (!tlsDirectory || !fixtures) return undefined
  return {
    ...fixtures,
    tls: {
      certFile: join(tlsDirectory, 'trusted.pem'),
      keyFile: join(tlsDirectory, 'trusted.key'),
      caFile: join(tlsDirectory, 'trusted-ca.pem'),
    },
  }
}

/**
 * Sends one HTTPS request verified strictly against `caPem`, tearing down the
 * disposable `Agent` when the response completes or fails.
 */
export function httpsRequestWithCa(
  url: string,
  caPem: string,
  options: {
    method?: string
    headers?: Record<string, string>
    body?: Buffer | string
    timeoutMs?: number
  } = {},
): Promise<{
  status: number
  headers: Record<string, string | string[] | undefined>
  body: string
}> {
  const agent = new HttpsAgent({ ca: caPem })
  const payload =
    options.body === undefined
      ? undefined
      : typeof options.body === 'string'
        ? Buffer.from(options.body, 'utf8')
        : options.body
  return new Promise((resolve, reject) => {
    let settled = false
    const succeed = (result: {
      status: number
      headers: Record<string, string | string[] | undefined>
      body: string
    }) => {
      if (settled) return
      settled = true
      agent.destroy()
      resolve(result)
    }
    const fail = (error: unknown) => {
      if (settled) return
      settled = true
      agent.destroy()
      reject(error)
    }
    const req = httpsRequest(
      url,
      {
        method: options.method ?? 'GET',
        agent,
        timeout: options.timeoutMs,
        headers: {
          ...options.headers,
          ...(payload !== undefined ? { 'content-length': String(payload.length) } : {}),
        },
      },
      (res) => {
        let text = ''
        res.setEncoding('utf8')
        res.on('data', (chunk) => (text += chunk))
        res.on('end', () => {
          succeed({ status: res.statusCode ?? 0, headers: res.headers, body: text })
        })
        res.on('error', fail)
        res.on('close', () => {
          if (!res.complete) {
            fail(new Error(`HTTPS response from ${url} closed before completing`))
          }
        })
      },
    )
    req.on('timeout', () => {
      req.destroy(new Error(`HTTPS request to ${url} timed out`))
    })
    req.on('error', fail)
    req.end(payload)
  })
}

export async function resolveFixtureTls(tlsFixtures?: FixtureAddress): Promise<ResolvedFixtureTls> {
  if (tlsFixtures?.tls) {
    await validateFixtureTLS(tlsFixtures)
    const [certPem, keyPem, caPem] = await Promise.all([
      readFile(tlsFixtures.tls.certFile, 'utf8'),
      readFile(tlsFixtures.tls.keyFile, 'utf8'),
      readFile(tlsFixtures.tls.caFile, 'utf8'),
    ])
    return {
      bindHost: tlsFixtures.bindHost,
      advertisedHost: tlsFixtures.advertisedHost,
      certPem,
      keyPem,
      caPem,
      caFile: tlsFixtures.tls.caFile,
    }
  }
  const { keyPem, certPem } = await generateEphemeralLoopbackCert()
  const spkiDer = createPublicKey(certPem).export({ type: 'spki', format: 'der' })
  return {
    bindHost: '127.0.0.1',
    advertisedHost: '127.0.0.1',
    certPem,
    keyPem,
    caPem: certPem,
    spkiPinBase64: createHash('sha256').update(spkiDer).digest('base64'),
  }
}

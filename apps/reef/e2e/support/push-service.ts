// A fake Web Push service for Reel. Implements RFC 8291 / RFC 8188 (aes128gcm)
// encryption and decryption with Node's built-in crypto so scenarios can verify
// real encrypted pushes without reaching a vendor push service.
import {
  createCipheriv,
  createDecipheriv,
  createECDH,
  hkdfSync,
  randomBytes,
  randomUUID,
} from 'node:crypto'
import type { IncomingMessage } from 'node:http'
import { createServer as createSecureServer } from 'node:https'

import type { FixtureAddress } from './config.ts'
import { resolveFixtureTls } from './tls-fixture.ts'

const WEB_PUSH_INFO_PREFIX = Buffer.from('WebPush: info\0', 'ascii')
const CEK_INFO = Buffer.from('Content-Encoding: aes128gcm\0', 'ascii')
const NONCE_INFO = Buffer.from('Content-Encoding: nonce\0', 'ascii')
const SALT_LEN = 16
const AUTH_LEN = 16
const UNCOMPRESSED_P256_LEN = 65
const GCM_TAG_LEN = 16
const DEFAULT_RECORD_SIZE = 4096
const MIN_RECORD_SIZE = 18

export interface SubscriptionKeyPair {
  uaPrivateKey: Buffer
  uaPublicKey: Buffer
  authSecret: Buffer
}

export interface EncryptWebPushOptions {
  salt?: Buffer
  senderPrivateKey?: Buffer
  recordSize?: number
}

function recordNonce(baseNonce: Buffer, sequence: number): Buffer {
  const nonce = Buffer.from(baseNonce)
  let seq = BigInt(sequence)
  for (let i = nonce.length - 1; i >= 0 && seq > 0n; i--) {
    nonce[i] ^= Number(seq & 0xffn)
    seq >>= 8n
  }
  return nonce
}

function deriveContentKeyAndNonce(
  ecdhSecret: Buffer,
  authSecret: Buffer,
  uaPublicKey: Buffer,
  asPublicKey: Buffer,
  salt: Buffer,
) {
  const keyInfo = Buffer.concat([WEB_PUSH_INFO_PREFIX, uaPublicKey, asPublicKey])
  const ikm = Buffer.from(hkdfSync('sha256', ecdhSecret, authSecret, keyInfo, 32))
  const cek = Buffer.from(hkdfSync('sha256', ikm, salt, CEK_INFO, 16))
  const nonce = Buffer.from(hkdfSync('sha256', ikm, salt, NONCE_INFO, 12))
  return { cek, nonce }
}

/**
 * Encrypts `plaintext` with RFC 8291 / RFC 8188 (`aes128gcm`) to the supplied
 * subscription's `p256dh` public key and `auth` secret.
 */
export function encryptWebPushPayload(
  plaintext: Buffer | Uint8Array | string,
  keys: { p256dh: string; auth: string },
  options: EncryptWebPushOptions = {},
): Buffer {
  const data =
    typeof plaintext === 'string' ? Buffer.from(plaintext, 'utf8') : Buffer.from(plaintext)
  const uaPublicKey = Buffer.from(keys.p256dh, 'base64url')
  const authSecret = Buffer.from(keys.auth, 'base64url')
  if (uaPublicKey.length !== UNCOMPRESSED_P256_LEN || uaPublicKey[0] !== 0x04) {
    throw new Error('Subscription p256dh must be a 65-byte uncompressed P-256 public key')
  }
  if (authSecret.length !== AUTH_LEN) {
    throw new Error('Subscription auth secret must be 16 bytes')
  }
  const recordSize = options.recordSize ?? DEFAULT_RECORD_SIZE
  if (!Number.isInteger(recordSize) || recordSize < MIN_RECORD_SIZE || recordSize > 0xffffffff) {
    throw new Error(`Invalid aes128gcm record size: ${recordSize}`)
  }

  const salt = options.salt ?? randomBytes(SALT_LEN)
  if (salt.length !== SALT_LEN) throw new Error('aes128gcm salt must be 16 bytes')

  const ecdh = createECDH('prime256v1')
  if (options.senderPrivateKey) ecdh.setPrivateKey(options.senderPrivateKey)
  else ecdh.generateKeys()
  const asPublicKey = ecdh.getPublicKey()
  const ecdhSecret = ecdh.computeSecret(uaPublicKey)

  const { cek, nonce } = deriveContentKeyAndNonce(
    ecdhSecret,
    authSecret,
    uaPublicKey,
    asPublicKey,
    salt,
  )

  const header = Buffer.alloc(SALT_LEN + 4 + 1 + asPublicKey.length)
  salt.copy(header, 0)
  header.writeUInt32BE(recordSize, SALT_LEN)
  header.writeUInt8(asPublicKey.length, SALT_LEN + 4)
  asPublicKey.copy(header, SALT_LEN + 5)

  const maxPlaintextPerRecord = recordSize - GCM_TAG_LEN - 1
  const chunks: Buffer[] = [header]
  let offset = 0
  let seq = 0
  while (true) {
    const end = Math.min(offset + maxPlaintextPerRecord, data.length)
    const isLast = end === data.length
    const delimiter = isLast ? 0x02 : 0x01
    const recordPlaintext = Buffer.concat([data.subarray(offset, end), Buffer.from([delimiter])])
    const cipher = createCipheriv('aes-128-gcm', cek, recordNonce(nonce, seq))
    const encrypted = Buffer.concat([cipher.update(recordPlaintext), cipher.final()])
    chunks.push(encrypted, cipher.getAuthTag())
    offset = end
    seq++
    if (isLast) break
  }
  return Buffer.concat(chunks)
}

/**
 * Decrypts an RFC 8291 / RFC 8188 (`aes128gcm`) Web Push body using the
 * subscription's P-256 private/public keys and authentication secret.
 */
export function decryptWebPushPayload(body: Buffer, keys: SubscriptionKeyPair): Buffer {
  if (body.length < SALT_LEN + 4 + 1) {
    throw new Error('aes128gcm payload is shorter than the coding header')
  }
  const salt = body.subarray(0, SALT_LEN)
  const recordSize = body.readUInt32BE(SALT_LEN)
  if (recordSize < MIN_RECORD_SIZE) {
    throw new Error(`Invalid aes128gcm record size: ${recordSize}`)
  }
  const idLen = body.readUInt8(SALT_LEN + 4)
  const headerEnd = SALT_LEN + 5 + idLen
  if (idLen !== UNCOMPRESSED_P256_LEN || body.length < headerEnd) {
    throw new Error('aes128gcm keyid must be a 65-byte uncompressed P-256 public key')
  }
  const asPublicKey = body.subarray(SALT_LEN + 5, headerEnd)
  if (asPublicKey[0] !== 0x04) {
    throw new Error('aes128gcm keyid must be an uncompressed P-256 public key')
  }

  const ciphertext = body.subarray(headerEnd)
  if (ciphertext.length === 0) {
    throw new Error('aes128gcm payload contains no ciphertext records')
  }

  const ecdh = createECDH('prime256v1')
  ecdh.setPrivateKey(keys.uaPrivateKey)
  const ecdhSecret = ecdh.computeSecret(asPublicKey)
  const { cek, nonce } = deriveContentKeyAndNonce(
    ecdhSecret,
    keys.authSecret,
    keys.uaPublicKey,
    asPublicKey,
    salt,
  )

  const plaintextChunks: Buffer[] = []
  let offset = 0
  let seq = 0
  while (offset < ciphertext.length) {
    const end = Math.min(offset + recordSize, ciphertext.length)
    const record = ciphertext.subarray(offset, end)
    const isLast = end === ciphertext.length
    if (record.length < GCM_TAG_LEN + 1) {
      throw new Error('aes128gcm record is truncated')
    }
    const encrypted = record.subarray(0, record.length - GCM_TAG_LEN)
    const tag = record.subarray(record.length - GCM_TAG_LEN)
    const decipher = createDecipheriv('aes-128-gcm', cek, recordNonce(nonce, seq))
    decipher.setAuthTag(tag)
    const decrypted = Buffer.concat([decipher.update(encrypted), decipher.final()])

    // RFC 8188 §2: strip trailing zero padding, then verify the delimiter byte.
    let delimiterIndex = decrypted.length - 1
    while (delimiterIndex >= 0 && decrypted[delimiterIndex] === 0x00) {
      delimiterIndex--
    }
    const expectedDelimiter = isLast ? 0x02 : 0x01
    if (delimiterIndex < 0 || decrypted[delimiterIndex] !== expectedDelimiter) {
      throw new Error('aes128gcm record has an invalid padding delimiter')
    }
    plaintextChunks.push(decrypted.subarray(0, delimiterIndex))
    offset = end
    seq++
  }

  return Buffer.concat(plaintextChunks)
}

export interface SuppliedPushSubscription {
  id: string
  endpoint: string
  /** Base64url-encoded (unpadded) 65-byte uncompressed P-256 public key. */
  p256dh: string
  /** Base64url-encoded (unpadded) 16-byte authentication secret. */
  auth: string
}

export interface PushResponse {
  status: number
  headers?: Record<string, string>
  body?: string
}

export interface RecordedPush {
  subscriptionId: string
  endpoint: string
  ttl?: string
  urgency?: string
  authorization?: string
  contentEncoding?: string
  topic?: string
  headers: Record<string, string | undefined>
  /** Decrypted payload bytes (or raw body when unencrypted). */
  payload: Buffer
  /** Decrypted UTF-8 text. */
  text: string
  rawBody: Buffer
  /** HTTP status the fake push service answered for this push. */
  status: number
  decryptionError?: string
}

function normalizeResponse(response: PushResponse | number): PushResponse {
  return typeof response === 'number' ? { status: response } : response
}

function headerString(value: string | string[] | undefined): string | undefined {
  if (Array.isArray(value)) return value.join(', ')
  return value
}

async function readRawBody(request: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = []
  for await (const chunk of request) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk)
  }
  return Buffer.concat(chunks)
}

/**
 * Starts a fake HTTPS Web Push service. Listens on loopback (`127.0.0.1`) with
 * an ephemeral certificate by default, or uses `tlsFixtures` when provided.
 */
export async function startPushService(options: { tlsFixtures?: FixtureAddress } = {}) {
  const tls = await resolveFixtureTls(options.tlsFixtures)
  const subscriptions = new Map<
    string,
    { info: SuppliedPushSubscription; keys: SubscriptionKeyPair }
  >()
  const recorded: RecordedPush[] = []
  const globalQueue: PushResponse[] = []
  const subscriptionQueues = new Map<string, PushResponse[]>()
  let globalDefault: PushResponse = { status: 201 }
  const subscriptionDefaults = new Map<string, PushResponse>()

  let origin = ''
  const server = createSecureServer({ cert: tls.certPem, key: tls.keyPem }, (request, response) => {
    void (async () => {
      const url = new URL(request.url ?? '/', origin)
      if (request.method !== 'POST' || !url.pathname.startsWith('/push/')) {
        response.writeHead(404).end()
        return
      }
      const id = decodeURIComponent(url.pathname.slice('/push/'.length))
      const entry = subscriptions.get(id)
      if (!entry) {
        response.writeHead(404).end()
        return
      }

      const rawBody = await readRawBody(request)
      const contentEncoding = headerString(request.headers['content-encoding'])
        ?.trim()
        .toLowerCase()
      let payload: Buffer = Buffer.alloc(0)
      let decryptionError: string | undefined
      if (rawBody.length > 0) {
        if (contentEncoding === 'aes128gcm') {
          try {
            payload = decryptWebPushPayload(rawBody, entry.keys)
          } catch (error) {
            decryptionError = error instanceof Error ? error.message : String(error)
          }
        } else {
          payload = rawBody
        }
      }

      const subQueue = subscriptionQueues.get(id)
      const answer =
        (subQueue?.length ? subQueue.shift()! : undefined) ??
        (globalQueue.length ? globalQueue.shift()! : undefined) ??
        subscriptionDefaults.get(id) ??
        globalDefault

      const headers: Record<string, string | undefined> = {}
      for (const [name, value] of Object.entries(request.headers)) {
        headers[name] = headerString(value)
      }

      recorded.push({
        subscriptionId: id,
        endpoint: entry.info.endpoint,
        ttl: headers.ttl,
        urgency: headers.urgency,
        authorization: headers.authorization,
        contentEncoding,
        topic: headers.topic,
        headers,
        payload,
        text: payload.toString('utf8'),
        rawBody,
        status: answer.status,
        decryptionError,
      })

      response.writeHead(answer.status, {
        'cache-control': 'no-store',
        ...answer.headers,
      })
      response.end(answer.body ?? '')
    })().catch((error: unknown) => {
      if (!response.headersSent)
        response.writeHead(500).end(`Fake push service failed: ${String(error)}`)
      else response.destroy()
    })
  })
  // Coral reuses connections; keep them open until teardown.
  server.keepAliveTimeout = 0

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, tls.bindHost, () => {
      server.off('error', reject)
      resolve()
    })
  })
  const port = (server.address() as { port: number }).port
  origin = `https://${tls.advertisedHost}:${port}`

  let closing: Promise<void> | undefined
  const close = () => {
    closing ??= new Promise<void>((resolve, reject) => {
      server.closeAllConnections()
      server.close((error) => (error ? reject(error) : resolve()))
    })
    return closing
  }

  return {
    origin,
    host: tls.advertisedHost,
    caPem: tls.caPem,
    caFile: tls.caFile,
    spkiPinBase64: tls.spkiPinBase64,
    /** Creates a subscription whose endpoint points here and whose keys this service holds. */
    createSubscription(): SuppliedPushSubscription {
      const id = randomUUID()
      const ecdh = createECDH('prime256v1')
      ecdh.generateKeys()
      const uaPrivateKey = ecdh.getPrivateKey()
      const uaPublicKey = ecdh.getPublicKey()
      const authSecret = randomBytes(AUTH_LEN)
      const info: SuppliedPushSubscription = {
        id,
        endpoint: `${origin}/push/${id}`,
        p256dh: uaPublicKey.toString('base64url'),
        auth: authSecret.toString('base64url'),
      }
      subscriptions.set(id, { info, keys: { uaPrivateKey, uaPublicKey, authSecret } })
      return info
    },
    /** Queues a one-shot response for the next push (globally or for one subscription). */
    queueResponse(response: PushResponse | number, subscriptionId?: string) {
      const normalized = normalizeResponse(response)
      if (subscriptionId !== undefined) {
        const queue = subscriptionQueues.get(subscriptionId) ?? []
        queue.push(normalized)
        subscriptionQueues.set(subscriptionId, queue)
      } else {
        globalQueue.push(normalized)
      }
    },
    /** Sets the default response when no queued one-shot response applies. */
    setDefaultResponse(response: PushResponse | number, subscriptionId?: string) {
      const normalized = normalizeResponse(response)
      if (subscriptionId !== undefined) subscriptionDefaults.set(subscriptionId, normalized)
      else globalDefault = normalized
    },
    /** Every push received so far, oldest first. */
    pushes: (): RecordedPush[] =>
      recorded.map((push) => ({ ...push, headers: { ...push.headers } })),
    /** Every push received for one subscription, oldest first. */
    pushesFor: (subscriptionId: string): RecordedPush[] =>
      recorded
        .filter((push) => push.subscriptionId === subscriptionId)
        .map((push) => ({ ...push, headers: { ...push.headers } })),
    close,
  }
}

export type PushService = Awaited<ReturnType<typeof startPushService>>

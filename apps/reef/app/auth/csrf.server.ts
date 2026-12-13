import { createHash, randomBytes, timingSafeEqual } from 'node:crypto'

import { createCookie } from 'react-router'

import { authCookieSecure } from './config.server'
import { randomToken } from './session.server'
import type { AuthSession, RequiredAuthConfig } from './types'

/** The part of a session CSRF evidence binds to. */
type SessionBinding = Pick<AuthSession, 'handle'>

const CLOCK_SKEW_SECONDS = 30

interface CsrfCookieValue {
  createdAt: number
  sessionBinding: string
  token: string
}

interface CsrfTokenResult {
  setCookie: string | null
  token: string
}

export async function csrfTokenForRequest(
  request: Request,
  config: RequiredAuthConfig,
  session: SessionBinding,
): Promise<CsrfTokenResult> {
  const existing = await readCsrfCookie(request, config)
  const binding = sessionBinding(session)
  if (existing && isFresh(existing, config) && safeEqual(existing.sessionBinding, binding)) {
    return { setCookie: null, token: maskCsrfToken(existing.token) }
  }

  const value = {
    createdAt: unixTimestamp(),
    sessionBinding: binding,
    token: randomToken(32),
  } satisfies CsrfCookieValue
  return {
    setCookie: await csrfCookie(config).serialize(value),
    token: maskCsrfToken(value.token),
  }
}

/**
 * The token as one response carries it: a fresh pad, and the token XORed with
 * it. Reef compresses its pages, so a token that repeated in each one could be
 * read a byte at a time from the sizes of pages that also reflect an attacker's
 * input (BREACH). Different bytes in every response leave nothing to match.
 */
function maskCsrfToken(token: string): string {
  const secret = Buffer.from(token)
  const pad = randomBytes(secret.length)
  return `${pad.toString('base64url')}.${xor(secret, pad).toString('base64url')}`
}

function unmaskCsrfToken(masked: string): string | null {
  const [pad, secret, ...rest] = masked.split('.')
  if (!pad || !secret || rest.length > 0) return null
  const padBytes = Buffer.from(pad, 'base64url')
  const secretBytes = Buffer.from(secret, 'base64url')
  if (padBytes.length !== secretBytes.length) return null
  return xor(secretBytes, padBytes).toString()
}

function xor(value: Buffer, pad: Buffer): Buffer {
  return Buffer.from(value.map((byte, index) => byte ^ pad[index]!))
}

export async function readCsrfValidatedForm(
  request: Request,
  config: RequiredAuthConfig,
  session: SessionBinding,
): Promise<FormData | null> {
  const cookie = await readCsrfCookie(request, config)
  if (
    !cookie ||
    !isFresh(cookie, config) ||
    !safeEqual(cookie.sessionBinding, sessionBinding(session))
  ) {
    return null
  }

  let formData: FormData
  try {
    formData = await request.formData()
  } catch {
    return null
  }

  const submitted = formData.get('csrf')
  if (typeof submitted !== 'string') return null
  const token = unmaskCsrfToken(submitted)
  return token !== null && safeEqual(token, cookie.token) ? formData : null
}

export async function clearCsrfToken(config: RequiredAuthConfig): Promise<string> {
  return csrfCookie(config).serialize('', { maxAge: 0 })
}

function csrfCookie(config: RequiredAuthConfig) {
  return createCookie(`${config.cookieName}_csrf`, {
    httpOnly: true,
    maxAge: config.sessionMaxAgeSeconds,
    path: '/',
    sameSite: 'lax',
    secrets: [config.sessionSecret],
    secure: authCookieSecure(config),
  })
}

async function readCsrfCookie(
  request: Request,
  config: RequiredAuthConfig,
): Promise<CsrfCookieValue | null> {
  const value = await csrfCookie(config).parse(request.headers.get('cookie'))
  return isCsrfCookieValue(value) ? value : null
}

function isCsrfCookieValue(value: unknown): value is CsrfCookieValue {
  if (!value || typeof value !== 'object') return false
  const candidate = value as Partial<CsrfCookieValue>
  return (
    typeof candidate.createdAt === 'number' &&
    Number.isFinite(candidate.createdAt) &&
    typeof candidate.sessionBinding === 'string' &&
    candidate.sessionBinding.length > 0 &&
    typeof candidate.token === 'string' &&
    candidate.token.length > 0
  )
}

function isFresh(value: CsrfCookieValue, config: RequiredAuthConfig): boolean {
  const now = unixTimestamp()
  return (
    value.createdAt <= now + CLOCK_SKEW_SECONDS &&
    now - value.createdAt <= config.sessionMaxAgeSeconds
  )
}

/**
 * CSRF evidence binds to the session's handle, which stays the same while
 * Coral mints new access tokens, so a form opened before a renewal still
 * submits. Another session, or a new sign-in, has another handle.
 */
function sessionBinding(session: SessionBinding): string {
  return createHash('sha256').update(session.handle).digest('hex')
}

function safeEqual(left: string, right: string): boolean {
  const leftBuffer = Buffer.from(left)
  const rightBuffer = Buffer.from(right)
  return leftBuffer.length === rightBuffer.length && timingSafeEqual(leftBuffer, rightBuffer)
}

function unixTimestamp(): number {
  return Math.floor(Date.now() / 1000)
}

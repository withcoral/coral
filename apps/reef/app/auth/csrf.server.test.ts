import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { clearCsrfToken, csrfTokenForRequest, readCsrfValidatedForm } from './csrf.server'
import type { AuthSession } from './types'
import { requiredAuthConfig } from './test-config'

const config = requiredAuthConfig
const session: AuthSession = {
  accessToken: 'first-coral-access-token',
  expiresAt: 4_102_444_800,
  handle: 'coral_ws_first-session',
  sessionExpiresAt: 4_102_444_800,
}
// Another sign-in: another session handle.
const otherSession: AuthSession = {
  ...session,
  handle: 'coral_ws_second-session',
}

describe('Coral web CSRF tokens', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date('2026-01-01T00:00:00Z'))
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('creates and reuses a signed, HTTP-only token bound to the active session', async () => {
    const created = await csrfTokenForRequest(
      new Request('https://coral-web.example.test/'),
      config,
      session,
    )

    // The CSRF cookie inherits the session cookie's `__Host-` binding by name.
    expect(created.setCookie).toContain('__Host-coral_web_session_csrf=')
    expect(created.setCookie).not.toContain(session.accessToken)
    expect(created.setCookie).not.toContain(session.handle)
    expect(created.setCookie).toContain('Secure')
    // The two attributes the name of this test promises and its body did not
    // check. `SameSite` comes along because it is the attribute a CSRF cookie
    // most depends on, and it was asserted nowhere in this file either.
    expect(created.setCookie).toContain('HttpOnly')
    expect(created.setCookie).toContain('SameSite=Lax')

    const reused = await csrfTokenForRequest(requestWithCookie(created.setCookie!), config, session)
    expect(reused.setCookie).toBeNull()
    await expect(
      readCsrfValidatedForm(postRequest(created.setCookie!, reused.token), config, session),
    ).resolves.toBeInstanceOf(FormData)
  })

  it('rotates a CSRF cookie inherited from a different authenticated session', async () => {
    const created = await csrfTokenForRequest(
      new Request('https://coral-web.example.test/'),
      config,
      session,
    )

    const rotated = await csrfTokenForRequest(
      requestWithCookie(created.setCookie!),
      config,
      otherSession,
    )

    expect(rotated.setCookie).toContain(`${config.cookieName}_csrf=`)
    await expect(
      readCsrfValidatedForm(postRequest(rotated.setCookie!, rotated.token), config, otherSession),
    ).resolves.toBeInstanceOf(FormData)
    await expect(
      readCsrfValidatedForm(postRequest(rotated.setCookie!, created.token), config, otherSession),
    ).resolves.toBeNull()
  })

  // Coral mints a new access token for every request; a form opened before
  // that still submits, because the evidence binds to the session's handle.
  it('keeps an open form valid while the session renews its access token', async () => {
    const created = await csrfTokenForRequest(
      new Request('https://coral-web.example.test/'),
      config,
      session,
    )
    const renewed = { ...session, accessToken: 'renewed-coral-access-token' }

    const reused = await csrfTokenForRequest(requestWithCookie(created.setCookie!), config, renewed)
    expect(reused.setCookie).toBeNull()
    await expect(
      readCsrfValidatedForm(postRequest(created.setCookie!, created.token), config, renewed),
    ).resolves.toBeInstanceOf(FormData)
  })

  it('accepts only a fresh form token bound to the current authenticated session', async () => {
    const created = await csrfTokenForRequest(
      new Request('https://coral-web.example.test/'),
      config,
      session,
    )

    const another = await csrfTokenForRequest(
      new Request('https://coral-web.example.test/'),
      config,
      session,
    )
    const masked = created.token
    await expect(
      readCsrfValidatedForm(postRequest(created.setCookie!, masked), config, session),
    ).resolves.toBeInstanceOf(FormData)
    await expect(
      readCsrfValidatedForm(postRequest(created.setCookie!, masked), config, otherSession),
    ).resolves.toBeNull()
    await expect(
      readCsrfValidatedForm(postRequest(created.setCookie!, another.token), config, session),
    ).resolves.toBeNull()
    await expect(
      readCsrfValidatedForm(
        postRequest(`${config.cookieName}_csrf=tampered`, masked),
        config,
        session,
      ),
    ).resolves.toBeNull()

    vi.advanceTimersByTime((config.sessionMaxAgeSeconds + 1) * 1000)
    await expect(
      readCsrfValidatedForm(postRequest(created.setCookie!, masked), config, session),
    ).resolves.toBeNull()
  })

  // Catches: a token that repeats in compressed pages, whose sizes can reveal
  // it beside reflected input (BREACH), or a mask that stops it validating.
  it('masks the token differently in each response', async () => {
    const created = await csrfTokenForRequest(
      new Request('https://coral-web.example.test/'),
      config,
      session,
    )
    const repeat = () => csrfTokenForRequest(requestWithCookie(created.setCookie!), config, session)
    const [first, second] = [(await repeat()).token, (await repeat()).token]
    expect(first).not.toBe(second)
    for (const masked of [first, second]) {
      await expect(
        readCsrfValidatedForm(postRequest(created.setCookie!, masked), config, session),
      ).resolves.toBeInstanceOf(FormData)
    }
    for (const invalid of ['unmasked-token', 'a.b.c', `${first}x`, '.', '']) {
      await expect(
        readCsrfValidatedForm(postRequest(created.setCookie!, invalid), config, session),
      ).resolves.toBeNull()
    }
  })

  // Catches: buffering and parsing multipart uploads when the CSRF cookie fails.
  it('rejects an invalid CSRF cookie without pulling the request body stream', async () => {
    const created = await csrfTokenForRequest(
      new Request('https://coral-web.example.test/'),
      config,
      session,
    )
    const body = new FormData()
    body.set('csrf', created.token)
    body.set('document', new File(['openapi: 3.1.0'], 'openapi.yaml', { type: 'text/yaml' }))

    const rejected = await streamingMultipartRequest(
      'https://coral-web.example.test/upload',
      { cookie: `${config.cookieName}_csrf=tampered` },
      body,
    )
    await expect(readCsrfValidatedForm(rejected.request, config, session)).resolves.toBeNull()
    expect(rejected.pulls()).toBe(0)
    expect(rejected.request.bodyUsed).toBe(false)

    const accepted = await streamingMultipartRequest(
      'https://coral-web.example.test/upload',
      { cookie: created.setCookie!.split(';', 1)[0] },
      body,
    )
    const parsed = await readCsrfValidatedForm(accepted.request, config, session)
    expect(accepted.pulls()).toBe(1)
    expect(accepted.request.bodyUsed).toBe(true)
    expect((parsed?.get('document') as File | null)?.name).toBe('openapi.yaml')
  })

  it('derives the cookie name and Secure attribute from the auth configuration', async () => {
    const loopbackConfig = {
      ...config,
      cookieName: 'custom_auth',
      issuer: 'http://127.0.0.1:3000',
      publicUrl: 'http://localhost:5173',
    }
    const created = await csrfTokenForRequest(
      new Request('http://localhost:5173/'),
      loopbackConfig,
      session,
    )
    const cleared = await clearCsrfToken(loopbackConfig)

    expect(created.setCookie).toContain('custom_auth_csrf=')
    expect(created.setCookie).not.toContain('Secure')
    expect(cleared).toContain('custom_auth_csrf=')
  })
})

function requestWithCookie(setCookie: string): Request {
  return new Request('https://coral-web.example.test/', {
    headers: { cookie: setCookie.split(';', 1)[0] },
  })
}

function postRequest(setCookie: string, csrf: string): Request {
  return new Request('https://coral-web.example.test/logout', {
    body: new URLSearchParams({ csrf }),
    headers: { cookie: setCookie.split(';', 1)[0] },
    method: 'POST',
  })
}

async function streamingMultipartRequest(
  url: string,
  headers: Record<string, string>,
  formData: FormData,
) {
  const encoded = new Response(formData)
  const contentType = encoded.headers.get('content-type')!
  const bytes = new Uint8Array(await encoded.arrayBuffer())
  let pulled = 0
  const stream = new ReadableStream<Uint8Array>(
    {
      pull(controller) {
        pulled += 1
        controller.enqueue(bytes)
        controller.close()
      },
    },
    { highWaterMark: 0 },
  )
  return {
    pulls: () => pulled,
    request: new Request(url, {
      body: stream,
      duplex: 'half',
      headers: { ...headers, 'content-type': contentType },
      method: 'POST',
    } as RequestInit),
  }
}

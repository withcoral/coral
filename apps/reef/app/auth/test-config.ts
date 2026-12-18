import { vi } from 'vitest'

import type { CoralWebRuntimeConfig } from '@/lib/runtime-config.server'

import type { RequiredAuthConfig } from './types'

/** The hosted configuration that `hostedEnv()` resolves to. */
export const requiredAuthConfig: RequiredAuthConfig = {
  cookieName: '__Host-coral_web_session',
  issuer: 'https://coral.example.test',
  mode: 'required',
  publicUrl: 'https://coral-web.example.test',
  sessionMaxAgeSeconds: 2_592_000,
  sessionSecret: '0123456789abcdef0123456789abcdef',
}

/**
 * The one topology that serves Coral web over HTTP: loopback throughout, so no
 * cookie can carry `Secure` or the `__Host-` prefix.
 */
export const loopbackAuthConfig: RequiredAuthConfig = {
  ...requiredAuthConfig,
  cookieName: 'coral_web_session',
  issuer: 'http://127.0.0.1:3000',
  publicUrl: 'http://localhost:5173',
}

/** A complete hosted deployment environment: required auth and an HTTPS Coral endpoint. */
export function hostedEnv(overrides: NodeJS.ProcessEnv = {}): NodeJS.ProcessEnv {
  return {
    NODE_ENV: 'production',
    CORAL_ENDPOINT: 'https://coral.example.test',
    CORAL_WEB_AUTH_ISSUER: requiredAuthConfig.issuer,
    CORAL_WEB_AUTH_MODE: 'required',
    CORAL_WEB_PUBLIC_URL: requiredAuthConfig.publicUrl,
    CORAL_WEB_SESSION_SECRET: requiredAuthConfig.sessionSecret,
    ...overrides,
  }
}

/** The runtime configuration that `hostedEnv()` resolves to. */
export const hostedRuntimeConfig: CoralWebRuntimeConfig = {
  auth: requiredAuthConfig,
  endpoint: { authenticatedCleartextOrigin: null, baseUrl: 'https://coral.example.test' },
  consoleUrl: null,
  upstreamOAuthCallbackUrl: '',
  clientsWithAvailablePlugins: [],
}

/** Stubs `hostedEnv(overrides)` into `process.env`. Pair it with `vi.unstubAllEnvs()`. */
export function stubHostedEnv(overrides: NodeJS.ProcessEnv = {}): void {
  for (const [name, value] of Object.entries(hostedEnv(overrides))) vi.stubEnv(name, value)
}

/**
 * Builds a POST `Request` whose body stream counts `pull` calls (`highWaterMark: 0`),
 * so tests can assert whether validation rejected before consuming any body bytes
 * or consumed the stream once.
 */
export async function pullingPostRequest(
  url: string,
  body: BodyInit,
  headers: Record<string, string> = {},
): Promise<{ pulls: () => number; request: Request }> {
  const encoded = new Response(body)
  const contentType = encoded.headers.get('content-type')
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
      headers: {
        ...(contentType ? { 'content-type': contentType } : {}),
        ...headers,
      },
      method: 'POST',
    } as RequestInit),
  }
}

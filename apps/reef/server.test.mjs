import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { access, readdir } from 'node:fs/promises'
import { EventEmitter, once } from 'node:events'
import { createServer, request as httpRequest } from 'node:http'
import { connect } from 'node:net'
import { test } from 'node:test'
import { createServer as createHttp2Server } from 'node:http2'
import { gunzipSync } from 'node:zlib'

import { BinaryReader, BinaryWriter, WireType } from '@bufbuild/protobuf/wire'
import { SpanStatusCode } from '@opentelemetry/api'
import { chromium } from 'playwright'
import { createCookie } from 'react-router'

import { createRequestListener, createWebRequest, startServer } from './server.js'
import { createRequestTracing } from './server-tracing.js'

try {
  await Promise.all([
    access(new URL('./server.mjs', import.meta.url)),
    access(new URL('./build/client/assets/', import.meta.url)),
  ])
} catch {
  throw new Error(
    'Coral web production build artifacts are missing; run `npm run build` before `npm run test:server`.',
  )
}

const REQUIRED_ENV = {
  CORAL_ENDPOINT: 'http://127.0.0.1:9',
  HOST: '127.0.0.1',
  NODE_ENV: 'production',
  PORT: '0',
  CORAL_WEB_AUTH_ISSUER: 'http://127.0.0.1:9',
  CORAL_WEB_AUTH_MODE: 'required',
  CORAL_WEB_PUBLIC_URL: 'http://127.0.0.1:3000',
  CORAL_WEB_SESSION_SECRET: '0123456789abcdef0123456789abcdef',
}
const CHILD_ENV = { ...process.env, ...REQUIRED_ENV }
delete CHILD_ENV.FORCE_COLOR
for (const name of Object.keys(CHILD_ENV)) {
  if (name.startsWith('OTEL_')) delete CHILD_ENV[name]
}

test('probes valid runtime config immediately before listen with a fresh context', async () => {
  const events = []
  const contexts = []
  const warnings = []
  const handler = async (_request, context) => {
    events.push('probe')
    contexts.push(context)
    return new Response(null, { status: 204 })
  }
  const listen = async (_server, port, host) => events.push(`listen:${host}:${port}`)
  const installShutdown = () => events.push('shutdown')

  const originalWarn = console.warn
  console.warn = (message) => warnings.push(message)
  try {
    await startServer({
      env: { CORAL_WEB_AUTH_MODE: 'disabled' },
      handler,
      installShutdown,
      listen,
      server: {},
    })
  } finally {
    console.warn = originalWarn
  }

  assert.deepEqual(events, ['probe', 'listen:127.0.0.1:3000', 'shutdown'])
  assert.equal(contexts.length, 1)
  assert.match(warnings[0], /authentication is disabled/)
})

test('production local Reef rejects non-loopback binds before listening', async () => {
  for (const host of ['0.0.0.0', '::', '192.0.2.1', 'localhost.example']) {
    const child = spawn(process.execPath, ['server.mjs'], {
      cwd: import.meta.dirname,
      env: { ...CHILD_ENV, CORAL_WEB_AUTH_MODE: 'disabled', HOST: host },
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    const stdout = streamText(child.stdout)
    const stderr = streamText(child.stderr)
    const [code] = await once(child, 'exit')
    assert.notEqual(code, 0)
    assert.doesNotMatch(await stdout, /Coral web listening/)
    assert.match(await stderr, /local Reef.*loopback/)
  }
})

test('production local Reef defaults to a usable loopback listener', async () => {
  const child = spawn(process.execPath, ['server.mjs'], {
    cwd: import.meta.dirname,
    env: { ...CHILD_ENV, CORAL_WEB_AUTH_MODE: 'disabled', HOST: '' },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  const stderr = streamText(child.stderr)
  try {
    const port = await listeningPort(child)
    assert.equal((await fetch(`http://127.0.0.1:${port}/healthz`)).status, 200)
    assert.equal((await rawRequest(port, '/healthz', `rebind.attacker.test:${port}`)).status, 421)
  } finally {
    const [code] = await stopChild(child)
    assert.equal(code, 0)
  }
  assert.match(await stderr, /authentication is disabled/)
})

test('local Reef answers only Host headers that name its own loopback listener', async () => {
  const reached = []
  const handler = async (request) => {
    reached.push(request.url)
    return new Response(null, { status: 204 })
  }
  // A target that starts with // or /\ is a path on this listener, never another
  // host: React Router checks a mutation's Origin against the request URL.
  for (const [requireListenerHost, host, target, expected, path = target] of [
    [true, (port) => `127.0.0.1:${port}`, '/', 204],
    [true, (port) => `localhost:${port}`, '/', 204],
    [true, (port) => `LocalHost:${port}`, '/', 204],
    [true, (port) => `rebind.attacker.test:${port}`, '/', 421],
    [true, (port) => `rebind.attacker.test:${port}`, '/favicon.svg', 421],
    [true, () => '127.0.0.1:1', '/', 421],
    [true, () => '127.0.0.1', '/', 421],
    [true, () => undefined, '/', 421],
    [true, (port) => `127.0.0.1:${port}`, 'http://rebind.attacker.test/', 421],
    [false, (port) => `rebind.attacker.test:${port}`, '/', 204],
    [true, (port) => `127.0.0.1:${port}`, '//attacker.test/workspaces', 204],
    [
      true,
      (port) => `127.0.0.1:${port}`,
      '/\\attacker.test/workspaces',
      204,
      '//attacker.test/workspaces',
    ],
    [false, (port) => `127.0.0.1:${port}`, '//attacker.test/workspaces', 204],
  ]) {
    const server = createServer(createRequestListener({ handler, requireListenerHost }))
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    const { port } = server.address()
    const label = `${requireListenerHost ? 'guarded' : 'unguarded'} ${host(port) ?? 'no Host'} ${target}`
    reached.length = 0
    try {
      const response = await rawRequest(port, target, host(port))
      assert.equal(response.status, expected, label)
      if (expected === 421) {
        assert.equal(response.body, '', label)
        assert.deepEqual(reached, [], label)
      } else {
        assert.deepEqual(reached, [`http://${host(port).toLowerCase()}${path}`], label)
      }
    } finally {
      await new Promise((resolve) => server.close(resolve))
    }
  }
})

// Catches: a large page sent whole to a remote reader, an event stream held
// in a compressor's buffer, or a mutation's body compressed beside its secrets.
test('compresses pages and data for a client that accepts it', async () => {
  const page = 'x'.repeat(4096)
  const respond = (type) => () =>
    new Response(page, { headers: { 'Content-Type': type, 'Content-Length': '4096' } })
  for (const [label, options, expected] of [
    ['a page', { type: 'text/html; charset=utf-8' }, 'gzip'],
    ['route data', { type: 'text/x-script' }, 'gzip'],
    ['JSON', { type: 'application/json' }, 'gzip'],
    ['an event stream', { type: 'text/event-stream' }, null],
    ['an upload', { type: 'application/octet-stream' }, null],
    ['a mutation', { type: 'text/html', method: 'POST' }, null],
    ['a client without gzip', { type: 'text/html', accept: 'br' }, null],
    ['a client that refuses gzip', { type: 'text/html', accept: 'gzip;q=0, br' }, null],
    ['a weighted gzip', { type: 'text/html', accept: 'br;q=1, gzip;q=0.5' }, 'gzip'],
    ['a local listener', { type: 'text/html', requireListenerHost: true }, null],
  ]) {
    const server = createServer(
      createRequestListener({
        handler: respond(options.type),
        requireListenerHost: options.requireListenerHost,
      }),
    )
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    const { port } = server.address()
    try {
      const response = await new Promise((resolve, reject) => {
        const request = httpRequest(
          {
            port,
            host: '127.0.0.1',
            method: options.method ?? 'GET',
            headers: {
              'Accept-Encoding': options.accept ?? 'gzip',
              Host: `127.0.0.1:${port}`,
            },
          },
          resolve,
        )
        request.once('error', reject)
        request.end()
      })
      const chunks = []
      for await (const chunk of response) chunks.push(chunk)
      const body = Buffer.concat(chunks)
      assert.equal(response.headers['content-encoding'] ?? null, expected, label)
      if (expected) {
        assert.equal(gunzipSync(body).toString(), page, label)
        assert.ok(body.length < page.length, label)
        assert.equal(response.headers['content-length'], undefined, label)
        assert.match(response.headers.vary, /Accept-Encoding/, label)
      } else {
        assert.equal(body.toString(), page, label)
      }
    } finally {
      await new Promise((resolve) => server.close(resolve))
    }
  }
})

test('treats a blank PORT as unset', async () => {
  let configuredPort

  await startServer({
    env: { PORT: '   ', CORAL_WEB_AUTH_MODE: 'required' },
    handler: async () => new Response(null, { status: 204 }),
    installShutdown: () => undefined,
    listen: async (_server, port) => {
      configuredPort = port
    },
    server: {},
  })

  assert.equal(configuredPort, 3000)
})

test('aborts Fetch requests only for actual Node client disconnects', () => {
  const nodeRequest = Object.assign(new EventEmitter(), {
    complete: false,
    headers: { host: 'coral-web.test' },
    method: 'GET',
    url: '/',
  })
  const nodeResponse = Object.assign(new EventEmitter(), { writableEnded: false })
  const aborted = createWebRequest(nodeRequest, nodeResponse)
  nodeRequest.emit('aborted')
  assert.equal(aborted.request.signal.aborted, true)
  aborted.release()

  const disconnected = createWebRequest(nodeRequest, nodeResponse)
  nodeResponse.emit('close')
  assert.equal(disconnected.request.signal.aborted, true)
  disconnected.release()

  nodeRequest.complete = true
  nodeResponse.writableEnded = true
  const completed = createWebRequest(nodeRequest, nodeResponse)
  nodeRequest.emit('close')
  nodeResponse.emit('close')
  assert.equal(completed.request.signal.aborted, false)
  completed.release()
})

// Catches: client disconnects logging ERR_STREAM_UNABLE_TO_PIPE or
// ERR_STREAM_PREMATURE_CLOSE, or a server-side body failure being hidden as a
// client disconnect.
test('stays quiet when a client disconnects, and still reports response body failures', async () => {
  const errors = []
  const originalError = console.error
  console.error = (...args) => errors.push(args)
  try {
    const runCase = async (handler, drive) => {
      errors.length = 0
      const spans = []
      const tracing = createRequestTracing({
        env: {},
        spanExporter: {
          export(batch, done) {
            spans.push(...batch)
            done({ code: 0 })
          },
          shutdown: async () => undefined,
        },
      })
      let settled
      const done = new Promise((resolve) => (settled = resolve))
      const server = createServer((request, response) => {
        const listener = createRequestListener({
          handler,
          requireListenerHost: false,
          traceRequest: async (webRequest, respond) => {
            try {
              return await tracing.traceRequest(webRequest, respond)
            } finally {
              // Let handleNodeRequest's catch/finally run before asserting.
              setImmediate(settled)
            }
          },
        })
        listener(request, response)
      })
      server.listen(0, '127.0.0.1')
      await once(server, 'listening')
      try {
        await drive(server.address().port)
        await done
      } finally {
        await new Promise((resolve) => server.close(resolve))
        await tracing.shutdown()
      }
      return { errors: [...errors], spans }
    }

    // 1. Client disconnects before sendWebResponse (ERR_STREAM_UNABLE_TO_PIPE).
    let cancelledBeforePipe = false
    let handlerReached
    const reachedBeforePipe = new Promise((resolve) => (handlerReached = resolve))
    const beforePipe = await runCase(
      async (request) => {
        handlerReached()
        await new Promise((resolve) => request.signal.addEventListener('abort', resolve))
        return new Response(
          new ReadableStream({
            cancel() {
              cancelledBeforePipe = true
            },
            pull() {
              return new Promise(() => undefined)
            },
          }),
          { status: 500, headers: { 'Content-Type': 'text/x-script' } },
        )
      },
      async (port) => {
        const client = httpRequest({ host: '127.0.0.1', port, path: '/workspaces/1.data' })
        client.on('error', () => undefined)
        client.end()
        await reachedBeforePipe
        client.destroy()
      },
    )
    assert.equal(cancelledBeforePipe, true, 'response body should be cancelled on early disconnect')
    assert.deepEqual(beforePipe.errors, [])
    assert.equal(beforePipe.spans.length, 1)
    assert.equal(beforePipe.spans[0].status.code, SpanStatusCode.UNSET)
    assert.equal(beforePipe.spans[0].attributes['error.type'], undefined)

    // 2. Client disconnects mid-stream (ERR_STREAM_PREMATURE_CLOSE).
    const midStream = await runCase(
      async () =>
        new Response(
          new ReadableStream({
            start(controller) {
              controller.enqueue(new TextEncoder().encode('data: ping\n\n'))
            },
            pull() {
              return new Promise(() => undefined)
            },
          }),
          { status: 200, headers: { 'Content-Type': 'text/event-stream' } },
        ),
      async (port) => {
        await new Promise((resolve) => {
          const client = httpRequest(
            { host: '127.0.0.1', port, method: 'POST', path: '/activity/count' },
            (response) => {
              response.once('data', () => {
                client.destroy()
                resolve()
              })
            },
          )
          client.on('error', () => undefined)
          client.end()
        })
      },
    )
    assert.deepEqual(midStream.errors, [])
    assert.equal(midStream.spans.length, 1)
    assert.equal(midStream.spans[0].status.code, SpanStatusCode.UNSET)
    assert.equal(midStream.spans[0].attributes['error.type'], undefined)

    // 3. Server-side response body error while the client is still connected.
    const bodyError = await runCase(
      async () =>
        new Response(
          new ReadableStream({
            start(controller) {
              controller.enqueue(new TextEncoder().encode('partial'))
            },
            pull() {
              throw new Error('stream broke')
            },
          }),
          { status: 200, headers: { 'Content-Type': 'text/plain' } },
        ),
      async (port) => {
        await assert.rejects(async () => {
          const response = await fetch(`http://127.0.0.1:${port}/stream`)
          await response.text()
        })
      },
    )
    assert.equal(bodyError.errors.length, 1)
    assert.equal(bodyError.errors[0][0], 'Coral web request failed:')
    assert.equal(bodyError.spans.length, 1)
    assert.equal(bodyError.spans[0].status.code, SpanStatusCode.ERROR)
    assert.equal(bodyError.spans[0].attributes['error.type'], '_OTHER')

    // 4. Unrelated handler failure thrown after client disconnect still logs.
    let unrelatedReached
    const reachedUnrelated = new Promise((resolve) => (unrelatedReached = resolve))
    const unrelatedError = await runCase(
      async (request) => {
        unrelatedReached()
        await new Promise((resolve) => request.signal.addEventListener('abort', resolve))
        throw new TypeError('unexpected handler bug')
      },
      async (port) => {
        const client = httpRequest({ host: '127.0.0.1', port, path: '/workspaces/1' })
        client.on('error', () => undefined)
        client.end()
        await reachedUnrelated
        client.destroy()
      },
    )
    assert.equal(unrelatedError.errors.length, 1)
    assert.equal(unrelatedError.errors[0][0], 'Coral web request failed:')
    assert.ok(unrelatedError.errors[0][1] instanceof TypeError)
  } finally {
    console.error = originalError
  }
})

test('does not listen when the runtime probe throws or returns non-2xx', async () => {
  for (const handler of [
    async () => {
      throw new Error('missing setting')
    },
    async () => new Response(null, { status: 503 }),
  ]) {
    let listened = false
    await assert.rejects(
      startServer({
        handler,
        listen: async () => {
          listened = true
        },
        server: {},
      }),
      /runtime configuration: (missing setting|health probe returned HTTP 503)/,
    )
    assert.equal(listened, false)
  }
})

test('production entry serves static files, delegates SSR, and shuts down cleanly', async () => {
  const child = spawn(process.execPath, ['server.mjs'], {
    cwd: import.meta.dirname,
    env: CHILD_ENV,
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let stderr = ''
  child.stderr.setEncoding('utf8').on('data', (chunk) => (stderr += chunk))

  try {
    const port = await listeningPort(child)
    const origin = `http://127.0.0.1:${port}`
    const health = await fetch(`${origin}/healthz`)
    assert.equal(health.status, 200)
    assert.deepEqual(await health.json(), { status: 'ok' })
    const readiness = await fetch(`${origin}/readyz`)
    assert.equal(readiness.status, 503)
    assert.deepEqual(await readiness.json(), { status: 'unavailable' })
    assert.equal((await fetch(`${origin}/healthz`)).status, 200)

    const root = await fetch(origin, { redirect: 'manual' })
    assert.equal(root.status, 302)
    assert.match(root.headers.get('location') ?? '', /^\/login/)

    const favicon = await fetch(`${origin}/favicon.svg`)
    assert.equal(favicon.status, 200)
    assert.equal(favicon.headers.get('cache-control'), 'no-cache')
    // A browser downloads a file of an unknown type, and shows an image.
    const icon = await fetch(`${origin}/notification-icon.png`)
    assert.equal(icon.status, 200)
    assert.equal(icon.headers.get('content-type'), 'image/png')
    // A browser installs Reef as Coral from this manifest, and reads it before
    // sign-in. Each icon must be a PNG of the size the manifest declares.
    const manifestResponse = await fetch(`${origin}/manifest.webmanifest`)
    assert.equal(manifestResponse.status, 200)
    assert.equal(manifestResponse.headers.get('content-type'), 'application/manifest+json')
    const { icons, ...manifest } = await manifestResponse.json()
    for (const [key, value] of Object.entries({
      name: 'Coral',
      id: '/',
      scope: '/',
      start_url: '/',
      display: 'standalone',
    }))
      assert.equal(manifest[key], value, key)
    for (const [sizes, purpose] of [
      ['192x192', undefined],
      ['512x512', undefined],
      ['512x512', 'maskable'],
    ])
      assert.ok(
        icons.some((entry) => entry.sizes === sizes && entry.purpose === purpose),
        `${sizes} ${purpose ?? 'any'}`,
      )
    for (const { src, sizes } of [...icons, { src: '/apple-touch-icon.png', sizes: '180x180' }]) {
      const png = await fetch(origin + src)
      assert.equal(png.status, 200, src)
      assert.equal(png.headers.get('content-type'), 'image/png', src)
      // A PNG states its width and height at bytes 16 and 20.
      const header = Buffer.from(await png.arrayBuffer())
      assert.equal(`${header.readUInt32BE(16)}x${header.readUInt32BE(20)}`, sizes, src)
    }

    const traversal = await fetch(`${origin}/assets%2f..%2ffavicon.svg`)
    assert.equal(traversal.status, 200)
    assert.equal(traversal.headers.get('cache-control'), 'no-cache')

    const [asset] = await readdir(new URL('./build/client/assets/', import.meta.url))
    const immutable = await fetch(`${origin}/assets/${asset}`)
    assert.equal(immutable.status, 200)
    assert.equal(immutable.headers.get('cache-control'), 'public, max-age=31536000, immutable')
  } finally {
    const [code, signal] = await stopChild(child)
    assert.equal(stderr, '')
    assert.equal(signal, null)
    assert.equal(code, 0)
  }
})

test('expired-session data requests return from login to document URLs', async () => {
  // Use the real middleware boundary: React Router passes the raw .data request
  // separately from its normalized application URL. A direct loader test misses it.
  const child = spawn(process.execPath, ['server.mjs'], {
    cwd: import.meta.dirname,
    env: CHILD_ENV,
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  const stderr = streamText(child.stderr)
  try {
    const origin = `http://127.0.0.1:${await listeningPort(child)}`
    for (const cookie of ['', 'coral_web_session=expired-session']) {
      for (const [pathname, returnTo] of [
        ['/.data', '/'],
        ['/workspaces/repro.data', '/workspaces/repro'],
        [
          '/workspaces/repro.data?tab=members&_routes=routes%2Fworkspace',
          '/workspaces/repro?tab=members',
        ],
        ['/workspaces/repro.data?index&tab=members', '/workspaces/repro?tab=members'],
        ['/workspaces/repro/_.data?tab=members', '/workspaces/repro/?tab=members'],
      ]) {
        const response = await fetch(`${origin}${pathname}`, {
          headers: { Cookie: cookie },
          redirect: 'manual',
        })
        assert.equal(response.status, 202, pathname)
        // Single-fetch redirects encode their destination in the turbo-stream
        // string table instead of an HTTP Location header.
        const values = JSON.parse(await response.text())
        const location = values.find(
          (value) => typeof value === 'string' && value.startsWith('/login?'),
        )
        assert.ok(location, `missing login redirect for ${pathname}`)
        assert.equal(new URL(location, origin).searchParams.get('returnTo'), returnTo, pathname)
        assert.equal(response.headers.get('cache-control'), 'private, no-store')
      }
    }
  } finally {
    await stopChild(child)
    await stderr
  }
})

test('rejected Coral sessions clear the cookie and offer sign in instead of a generic error', async () => {
  let grpcStatus = '16'
  const calls = []
  const sessions = new Set()
  const peer = createHttp2Server()
  peer.on('session', (session) => {
    sessions.add(session)
    session.on('close', () => sessions.delete(session))
  })
  peer.on('stream', (stream, headers) => {
    calls.push(headers[':path'])
    stream.on('error', () => undefined)
    stream.resume()
    stream.respond({
      ':status': 200,
      'content-type': 'application/grpc',
      'grpc-status': grpcStatus,
      'grpc-message': 'Rejected by test peer',
    })
    stream.end()
  })
  peer.listen(0, '127.0.0.1')
  await once(peer, 'listening')
  const authorization = await startSessionPeer()
  const child = spawn(process.execPath, ['server.mjs'], {
    cwd: import.meta.dirname,
    env: {
      ...CHILD_ENV,
      CORAL_ENDPOINT: `http://127.0.0.1:${peer.address().port}`,
      CORAL_WEB_AUTH_ISSUER: authorization.url,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  const stderr = streamText(child.stderr)
  try {
    const origin = `http://127.0.0.1:${await listeningPort(child)}`
    const cookie = await validSessionCookie(authorization.url)
    let csrfCookie
    const workspace = '/workspaces/00000000-0000-4000-8000-000000000001'
    // Authorization denials and outages are not session expiry. Keep the session.
    for (const [code, status] of [
      ['7', 403],
      ['14', 503],
    ]) {
      grpcStatus = code
      const response = await fetch(`${origin}${workspace}`, {
        headers: { Cookie: cookie },
        redirect: 'manual',
      })
      assert.equal(response.status, status)
      assert.equal(response.headers.get('location'), null)
      assert.doesNotMatch(response.headers.get('set-cookie') ?? '', /Max-Age=0/)
      csrfCookie = response.headers
        .getSetCookie()
        .find((value) => value.startsWith('coral_web_session_csrf='))
        ?.split(';')[0]
      await response.text()
    }
    assert.ok(csrfCookie)
    const csrf = await createCookie('coral_web_session_csrf', {
      secrets: [REQUIRED_ENV.CORAL_WEB_SESSION_SECRET],
    }).parse(csrfCookie)
    grpcStatus = '16'
    for (const [pathname, returnTo, method] of [
      [`${workspace}/activity`, `${workspace}/activity`, 'GET'],
      [`${workspace}/activity.data`, `${workspace}/activity`, 'GET'],
      [`${workspace}?tab=members`, `${workspace}?tab=members`, 'GET'],
      [
        `${workspace}.data?tab=members&_routes=routes%2Fworkspace`,
        `${workspace}?tab=members`,
        'GET',
      ],
      ['/workspaces', '/workspaces', 'POST'],
      ['/workspaces.data', '/workspaces', 'POST'],
    ]) {
      const dataRequest = new URL(pathname, origin).pathname.endsWith('.data')
      calls.length = 0
      const response = await fetch(`${origin}${pathname}`, {
        method,
        headers: { Cookie: `${cookie}; ${csrfCookie}`, Origin: REQUIRED_ENV.CORAL_WEB_PUBLIC_URL },
        body:
          method === 'POST'
            ? new URLSearchParams({
                // Pages carry the token masked; a zero pad leaves it as it is.
                csrf: `${Buffer.alloc(csrf.token.length).toString('base64url')}.${Buffer.from(csrf.token).toString('base64url')}`,
                intent: 'createWorkspace',
                displayName: 'Do not replay',
                requestId: '00000000-0000-4000-8000-000000000002',
              })
            : undefined,
        redirect: 'manual',
      })
      assert.equal(response.status, dataRequest ? 202 : method === 'POST' ? 303 : 302, pathname)
      assert.match(response.headers.get('set-cookie') ?? '', /coral_web_session=; Max-Age=0/)
      assert.match(response.headers.get('set-cookie') ?? '', /coral_web_session_csrf=; Max-Age=0/)
      assert.equal(response.headers.get('cache-control'), 'private, no-store')
      assert.match(response.headers.get('vary') ?? '', /Cookie/i)
      if (method === 'POST') {
        assert.equal(calls.filter((path) => path.endsWith('/CreateWorkspace')).length, 1)
      }
      const location = dataRequest
        ? JSON.parse(await response.text()).find(
            (value) => typeof value === 'string' && value.startsWith('/login?'),
          )
        : response.headers.get('location')
      assert.ok(location)
      const loginUrl = new URL(location, origin)
      assert.equal(loginUrl.searchParams.get('returnTo'), returnTo)
      assert.equal(loginUrl.searchParams.get('sessionExpired'), '1')
      const login = await fetch(loginUrl, { redirect: 'manual' })
      assert.equal(login.status, 200)
      const html = await login.text()
      assert.match(html, /Your session expired/)
      assert.doesNotMatch(html, /An unexpected error occurred/)
      if (returnTo !== '/') assert.ok(html.includes(`value="${returnTo}"`))
    }
  } finally {
    await stopChild(child)
    await stderr
    for (const session of sessions) session.destroy()
    await new Promise((resolve) => peer.close(resolve))
    await authorization.close()
  }
})

// A browser-valid, unexpired session cookie naming a session at `issuer`.
async function validSessionCookie(issuer) {
  const secret = REQUIRED_ENV.CORAL_WEB_SESSION_SECRET
  return (
    await createCookie('coral_web_session', { secrets: [secret] }).serialize({
      endpoint: `${issuer}/oauth/session`,
      endsAt: Math.floor(Date.now() / 1000) + 3600,
      handle: 'coral_ws_test-session',
    })
  ).split(';')[0]
}

/** Coral's authorization server, minting a Reef access token for every session resolve. */
async function startSessionPeer() {
  const peer = createServer((request, response) => {
    request.resume()
    if (request.method !== 'POST' || request.url !== '/oauth/session/token') {
      response.writeHead(404).end()
      return
    }
    response.writeHead(200, { 'content-type': 'application/json' })
    response.end(
      JSON.stringify({
        access_token: 'deleted-database-token',
        expires_in: 300,
        session_expires_in: 3600,
        token_type: 'Bearer',
      }),
    )
  })
  peer.listen(0, '127.0.0.1')
  await once(peer, 'listening')
  return {
    url: `http://127.0.0.1:${peer.address().port}`,
    close: () => new Promise((resolve) => peer.close(resolve)),
  }
}

test('proxied logout accepts the runtime public host without trusting forwarded origins', async () => {
  // Exercise the real React Router handler: calling the action directly bypasses
  // the framework origin check that used to return 400 before logout could run.
  for (const publicUrl of ['https://reef.example.test', 'https://reef.example.test:8443']) {
    const child = spawn(process.execPath, ['server.mjs'], {
      cwd: import.meta.dirname,
      env: { ...CHILD_ENV, CORAL_WEB_PUBLIC_URL: publicUrl },
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    const stderr = streamText(child.stderr)
    try {
      const origin = `http://127.0.0.1:${await listeningPort(child)}`
      for (const pathname of ['/logout.data', '/logout']) {
        for (const [submittedOrigin, expectedStatus, expectedReason] of [
          [publicUrl, 403, /Invalid CSRF token/],
          [origin, 403, /Invalid request origin/],
          ['https://attacker.example.test', 400],
          ['https://sub.reef.example.test', 400],
          ['https://reef.example.test.attacker.test', 400],
        ]) {
          const response = await fetch(`${origin}${pathname}`, {
            method: 'POST',
            headers: {
              Origin: submittedOrigin,
              'X-Forwarded-Host': new URL(submittedOrigin).host,
              'X-Forwarded-Proto': 'https',
            },
            body: new URLSearchParams({ csrf: 'invalid-token' }),
            redirect: 'manual',
          })
          // The public origin reaches logout's own CSRF check, the internal listener
          // origin is rejected by logout's public-origin check, and other origins
          // remain blocked at the framework boundary.
          assert.equal(response.status, expectedStatus, `${pathname} from ${submittedOrigin}`)
          if (expectedReason) assert.match(await response.text(), expectedReason)
        }
      }
    } finally {
      await stopChild(child)
      await stderr
    }
  }
})

test('Reef readiness follows private gRPC health and bounds a stalled call', async () => {
  // This is a separate native gRPC peer, not a mock of Reef's client module.
  // HealthCheckResponse.status is protobuf field 1 (varint); gRPC adds a 5-byte frame.
  let status = 1
  const sessions = new Set()
  const peer = createHttp2Server()
  peer.on('session', (session) => {
    sessions.add(session)
    session.on('close', () => sessions.delete(session))
  })
  peer.on('stream', (stream, headers) => {
    assert.equal(headers[':path'], '/grpc.health.v1.Health/Check')
    stream.on('error', () => undefined)
    stream.resume()
    stream.respond(
      { ':status': 200, 'content-type': 'application/grpc' },
      { waitForTrailers: true },
    )
    stream.on('wantTrailers', () => stream.sendTrailers({ 'grpc-status': '0' }))
    if (status !== null) stream.end(Buffer.from([0, 0, 0, 0, 2, 8, status]))
  })
  peer.listen(0, '127.0.0.1')
  await once(peer, 'listening')
  const child = spawn(process.execPath, ['server.mjs'], {
    cwd: import.meta.dirname,
    env: { ...CHILD_ENV, CORAL_ENDPOINT: `http://127.0.0.1:${peer.address().port}` },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let stderr = ''
  child.stderr.setEncoding('utf8').on('data', (chunk) => (stderr += chunk))
  try {
    const origin = `http://127.0.0.1:${await listeningPort(child)}`
    assert.equal((await fetch(`${origin}/readyz`)).status, 200)
    status = 2 // NOT_SERVING
    const notReady = await fetch(`${origin}/readyz`)
    assert.equal(notReady.status, 503)
    assert.deepEqual(await notReady.json(), { status: 'unavailable' })
    status = null // A dependency that accepts HTTP/2 but never completes its RPC.
    const started = performance.now()
    const stalled = await fetch(`${origin}/readyz`, { signal: AbortSignal.timeout(5000) })
    assert.equal(stalled.status, 503)
    assert.ok(performance.now() - started < 5000)
    assert.equal((await fetch(`${origin}/healthz`)).status, 200)
    status = 1 // Recovery requires no process restart or authenticated browser.
    assert.equal((await fetch(`${origin}/readyz`)).status, 200)
  } finally {
    await stopChild(child)
    for (const session of sessions) session.destroy()
    await new Promise((resolve) => peer.close(resolve))
  }
  assert.equal(stderr, '')
})

test('production entry names fatal runtime config and exits without listening', async () => {
  const child = spawn(process.execPath, ['server.mjs'], {
    cwd: import.meta.dirname,
    env: { ...CHILD_ENV, CORAL_WEB_PUBLIC_URL: '' },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  const stdout = streamText(child.stdout)
  const stderr = streamText(child.stderr)
  const [code] = await once(child, 'exit')

  assert.notEqual(code, 0)
  assert.doesNotMatch(await stdout, /Coral web listening/)
  const error = await stderr
  assert.match(error, /CORAL_WEB_PUBLIC_URL must be set when auth is required/)
  assert.match(error, /Coral web startup failed: CORAL_WEB_PUBLIC_URL/)
})

test('one Reef request is one trace, rooted at Reef, that Coral calls join', async () => {
  const collector = await startCollector()
  const coral = await startGrpcPeer()
  const authorization = await startSessionPeer()
  const child = startReef({
    CORAL_ENDPOINT: coral.url,
    CORAL_WEB_AUTH_ISSUER: authorization.url,
    OTEL_EXPORTER_OTLP_ENDPOINT: collector.url,
    OTEL_SERVICE_NAME: 'reef-under-test',
  })
  const stderr = streamText(child.stderr)
  const workspace = '/workspaces/00000000-0000-4000-8000-000000000001'
  try {
    const origin = `http://127.0.0.1:${await listeningPort(child)}`
    const cookie = await validSessionCookie(authorization.url)
    const callsDuring = async (...fetchArgs) => {
      coral.calls.length = 0
      await (await fetch(...fetchArgs)).text()
      return [...coral.calls]
    }

    const page = await callsDuring(`${origin}${workspace}?marker=query-secret`, {
      headers: { Cookie: cookie, baggage: 'user=baggage-secret' },
    })
    const stream = await callsDuring(`${origin}/activity/count`, {
      headers: { Cookie: cookie, Origin: REQUIRED_ENV.CORAL_WEB_PUBLIC_URL },
      method: 'POST',
    })
    await stopChild(child)

    const spans = exportedSpans(collector.bodies)
    const requests = spans.filter((span) => span.kind === SERVER_SPAN)
    assert.deepEqual(
      requests.map((span) => span.name),
      ['GET /workspaces/:workspace', 'POST /activity/count'],
    )
    const [pageSpan, streamSpan] = requests
    for (const [span, calls] of [
      [pageSpan, page],
      [streamSpan, stream],
    ]) {
      assert.ok(calls.length > 0, span.name)
      for (const call of calls) {
        const client = spans.find((candidate) => candidate.name === call.path.slice(1))
        assert.equal(client.kind, CLIENT_SPAN, call.path)
        assert.equal(call.traceparent, `00-${span.traceId}-${client.spanId}-01`, call.path)
      }
      assert.equal(span.resource['service.name'], 'reef-under-test')
    }
    assert.ok(
      spans.some(
        (span) => span.parentSpanId === pageSpan.spanId && span.name.startsWith('loader '),
      ),
    )
    assert.deepEqual(
      spans
        .flatMap((span) => Object.keys(span.attributes))
        .filter((key) => !SAFE_SPAN_KEYS.includes(key)),
      [],
    )
    assert.ok(stream.some((call) => call.path.endsWith('/WatchActivity')))
    assert.equal(pageSpan.parentSpanId, '')
    assert.doesNotMatch(
      Buffer.concat(collector.bodies).toString('latin1'),
      /query-secret|baggage-secret|coral_web_session|00000000-0000-4000/,
    )
    assert.equal(await stderr, '')
  } finally {
    await stopChild(child)
    await coral.close()
    await authorization.close()
    await collector.close()
  }
})

// Catches: a client disconnecting mid-request in the bundled production server
// producing a false 500 span or logging ERR_STREAM_UNABLE_TO_PIPE /
// ERR_STREAM_PREMATURE_CLOSE.
test('production entry does not record a 500 span or error log when a client disconnects', async () => {
  const collector = await startCollector()
  const authorization = await startSessionPeer()
  const sessions = new Set()
  let providerReady
  let summaryReady
  let summaryDone
  let watchDone
  const providerHeld = new Promise((resolve) => (providerReady = resolve))
  const summaryHeld = new Promise((resolve) => (summaryReady = resolve))
  const summaryClosed = new Promise((resolve) => (summaryDone = resolve))
  const watchClosed = new Promise((resolve) => (watchDone = resolve))
  let heldProvider
  const peer = createHttp2Server()
  peer.on('session', (session) => {
    sessions.add(session)
    session.on('close', () => sessions.delete(session))
  })
  peer.on('stream', (stream, headers) => {
    stream.on('error', () => undefined)
    stream.resume()
    const path = headers[':path']
    if (path.endsWith('/GetWorkspace')) {
      grpcReply(
        stream,
        new BinaryWriter()
          .tag(1, WireType.LengthDelimited)
          .string('workspaces/00000000-0000-4000-8000-000000000001')
          .tag(2, WireType.LengthDelimited)
          .string('Disconnected workspace')
          .tag(3, WireType.Varint)
          .int32(1)
          .tag(4, WireType.LengthDelimited)
          .string('etag')
          .tag(7, WireType.Varint)
          .int32(1)
          .finish(),
      )
      return
    }
    if (path.endsWith('/ListProviders')) {
      heldProvider = stream
      providerReady()
      return
    }
    if (path.endsWith('/SummarizeActivity')) {
      stream.once('close', summaryDone)
      summaryReady()
      return
    }
    if (path.endsWith('/WatchActivity')) {
      stream.once('close', watchDone)
      stream.respond({ ':status': 200, 'content-type': 'application/grpc' })
      // Send one empty gRPC message frame so the SSE route flushes its first event
      // while keeping the stream open until the client disconnects.
      stream.write(Buffer.from([0, 0, 0, 0, 0]))
      return
    }
    grpcReply(stream, new Uint8Array())
  })
  peer.listen(0, '127.0.0.1')
  await once(peer, 'listening')
  const child = startReef({
    CORAL_ENDPOINT: `http://127.0.0.1:${peer.address().port}`,
    CORAL_WEB_AUTH_ISSUER: authorization.url,
    OTEL_EXPORTER_OTLP_ENDPOINT: collector.url,
    OTEL_SERVICE_NAME: 'reef-under-test',
  })
  const stderr = streamText(child.stderr)
  const workspace = '/workspaces/00000000-0000-4000-8000-000000000001'
  try {
    const port = await listeningPort(child)
    const cookie = await validSessionCookie(authorization.url)

    // Disconnect while a React Router single-fetch loader is in flight. Waiting
    // for SummarizeActivity (which takes request.signal) to close on the gRPC
    // peer proves the server observed the disconnect before ListProviders ends.
    const dataRequest = httpRequest({
      host: '127.0.0.1',
      port,
      path: `${workspace}.data`,
      headers: { Cookie: cookie },
    })
    dataRequest.on('error', () => undefined)
    dataRequest.end()
    await Promise.all([providerHeld, summaryHeld])
    dataRequest.destroy()
    await summaryClosed
    if (!heldProvider.destroyed) grpcReply(heldProvider, new Uint8Array())

    // Disconnect while an event stream response is open, and wait until the
    // server cancels the backing WatchActivity stream.
    await new Promise((resolve) => {
      const streamRequest = httpRequest(
        {
          host: '127.0.0.1',
          port,
          method: 'POST',
          path: '/activity/count',
          headers: { Cookie: cookie, Origin: REQUIRED_ENV.CORAL_WEB_PUBLIC_URL },
        },
        (response) => {
          response.once('data', () => {
            streamRequest.destroy()
            resolve()
          })
        },
      )
      streamRequest.on('error', () => undefined)
      streamRequest.end()
    })
    await watchClosed

    await stopChild(child)

    assert.equal(await stderr, '')
    const requests = exportedSpans(collector.bodies).filter((span) => span.kind === SERVER_SPAN)
    const dataSpan = requests.find((span) => span.name === 'GET /workspaces/:workspace')
    const streamSpan = requests.find((span) => span.name === 'POST /activity/count')
    assert.ok(dataSpan, 'expected GET /workspaces/:workspace span')
    assert.ok(streamSpan, 'expected POST /activity/count span')
    assert.equal(dataSpan.attributes['error.type'], undefined)
    assert.equal(dataSpan.attributes['http.response.status_code'], undefined)
    assert.notEqual(dataSpan.statusCode, 2)
    assert.equal(streamSpan.attributes['error.type'], undefined)
    assert.notEqual(streamSpan.statusCode, 2)
  } finally {
    for (const session of sessions) session.destroy()
    await stopChild(child)
    await stderr
    await new Promise((resolve) => peer.close(resolve))
    await authorization.close()
    await collector.close()
  }
})

test('production entry names an invalid sampler and exits without listening', async () => {
  const child = startReef({
    OTEL_EXPORTER_OTLP_ENDPOINT: 'http://127.0.0.1:9',
    OTEL_TRACES_SAMPLER: 'unknown',
  })
  const stdout = streamText(child.stdout)
  const stderr = streamText(child.stderr)
  const [code] = await once(child, 'exit')
  assert.notEqual(code, 0)
  assert.match(await stderr, /trace export: OTEL_TRACES_SAMPLER must be one of/)
  assert.doesNotMatch(await stdout, /Coral web listening/)
})

test('stops waiting for a listening port when the child exits', async () => {
  const child = spawn(process.execPath, ['-e', 'process.exit(2)'], {
    stdio: ['ignore', 'pipe', 'pipe'],
  })

  await assert.rejects(listeningPort(child), /server exited before listening \(2\)/)
})

// The Overview through the production server and a real browser, over a Coral that holds
// each activity summary until the test answers it.
// Catches: an Overview whose page, hydration or navigation waits for a slow summary, or a
// summary that fails and takes the page with it.
// A person's browser. Reef renders a bot's page, headless Chrome's too, once everything
// it streams has settled, so a bot's Overview waits for the summary by design.
const BROWSER =
  'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36'
// How long a step that must not wait for the summary may take. It stays well below Reef's
// 10-second Coral deadline, so a page that waits for the summary to time out fails here
// instead of arriving late and passing.
const ARRIVES_MS = 3_000

test('the Overview streams its activity summary after the page and keeps the page when it fails', async (t) => {
  const coral = await startOverviewPeer()
  const authorization = await startSessionPeer()
  const child = startReef({ CORAL_ENDPOINT: coral.url, CORAL_WEB_AUTH_ISSUER: authorization.url })
  const stderr = streamText(child.stderr)
  t.after(async () => {
    coral.releaseAll()
    await stopChild(child)
    await stderr
    await coral.close()
    await authorization.close()
  })
  const origin = `http://127.0.0.1:${await listeningPort(child)}`
  const cookie = await validSessionCookie(authorization.url)
  const workspace = '/workspaces/00000000-0000-4000-8000-000000000001'
  const headers = { Cookie: cookie, 'User-Agent': BROWSER }

  await t.test('the page arrives first, and a failed summary still ends it', async () => {
    const response = await within(fetch(`${origin}${workspace}`, { headers }), 'The page')
    assert.equal(response.status, 200)
    const body = response.body.getReader()
    const page = await readUntil(body, /Loading activity…/, ARRIVES_MS)
    assert.match(page, /Streamed workspace/)
    // Throws unless Reef still waits for this read.
    await (await coral.held(7)).fail(13)
    // The response ends once the failure streams; the browser test shows what the page does.
    await readUntil(body, null, ARRIVES_MS)
  })

  await t.test(
    'navigation data arrives first, and the summary follows in the same response',
    async () => {
      const response = await within(
        fetch(`${origin}${workspace}.data?days=30`, { headers }),
        'The navigation data',
      )
      assert.equal(response.status, 200)
      const body = response.body.getReader()
      const first = await readUntil(body, /Streamed workspace/, ARRIVES_MS)
      assert.doesNotMatch(first, /987654/)
      await (await coral.held(30)).answer(987654)
      assert.match(await readUntil(body, null, ARRIVES_MS), /987654/)
    },
  )

  await t.test(
    'the hydrated page shows the document’s failed summary, then navigates to an answered one',
    async (browserTest) => {
      const browser = await chromium.launch()
      browserTest.after(() => browser.close())
      const context = await browser.newContext({ userAgent: BROWSER })
      const [name, value] = cookie.split(/=(.*)/s)
      await context.addCookies([{ name, value, url: origin }])
      const page = await context.newPage()
      // The document stays open until its summary settles, so wait for its first bytes only.
      await page.goto(`${origin}${workspace}`, { waitUntil: 'commit', timeout: ARRIVES_MS })
      const region = page.getByRole('region', { name: 'Activity summary', exact: true })
      await region
        .getByRole('status')
        .filter({ hasText: 'Loading activity…' })
        .waitFor({ timeout: ARRIVES_MS })

      // The server rendered the loading state, so only the hydrated page can show the
      // document's failed summary.
      await (await coral.held(7)).fail(13)
      await region
        .getByText('The summary is not available. Try again later.')
        .waitFor({ timeout: ARRIVES_MS })
      await page
        .getByRole('heading', { name: 'Streamed workspace', level: 1 })
        .waitFor({ timeout: ARRIVES_MS })

      await region.getByRole('radio', { name: '30 days' }).click({ timeout: ARRIVES_MS })
      await page.waitForURL(`${origin}${workspace}?days=30`, {
        waitUntil: 'commit',
        timeout: ARRIVES_MS,
      })
      await (await coral.held(30)).answer(987654)
      await region.getByRole('tab', { name: /^Calls\s*987,654\b/ }).waitFor({ timeout: ARRIVES_MS })
    },
  )
})

/** `promise`, or a failure named for `what` once `ARRIVES_MS` passes. */
async function within(promise, what) {
  let timer
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`${what} did not arrive within ${ARRIVES_MS} ms`)),
          ARRIVES_MS,
        )
      }),
    ])
  } finally {
    clearTimeout(timer)
  }
}

function startReef(env) {
  return spawn(process.execPath, ['server.mjs'], {
    cwd: import.meta.dirname,
    env: { ...CHILD_ENV, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
}

/** A native gRPC peer that denies every call and records its trace headers. */
async function startGrpcPeer() {
  const calls = []
  const sessions = new Set()
  const peer = createHttp2Server()
  peer.on('session', (session) => {
    sessions.add(session)
    session.on('close', () => sessions.delete(session))
  })
  peer.on('stream', (stream, headers) => {
    calls.push({ path: headers[':path'], traceparent: headers.traceparent })
    stream.on('error', () => undefined)
    stream.resume()
    stream.respond({ ':status': 200, 'content-type': 'application/grpc', 'grpc-status': '7' })
    stream.end()
  })
  peer.listen(0, '127.0.0.1')
  await once(peer, 'listening')
  return {
    calls,
    url: `http://127.0.0.1:${peer.address().port}`,
    async close() {
      for (const session of sessions) session.destroy()
      await new Promise((resolve) => peer.close(resolve))
    },
  }
}

/** An OTLP/HTTP endpoint that keeps each request body. */
async function startCollector() {
  const bodies = []
  const collector = createServer(async (request, response) => {
    const chunks = []
    for await (const chunk of request) chunks.push(chunk)
    bodies.push(Buffer.concat(chunks))
    response.writeHead(200).end()
  })
  collector.listen(0, '127.0.0.1')
  await once(collector, 'listening')
  return {
    bodies,
    url: `http://127.0.0.1:${collector.address().port}`,
    close: () => new Promise((resolve) => collector.close(resolve)),
  }
}

const SERVER_SPAN = 2
const CLIENT_SPAN = 3
const SAFE_SPAN_KEYS = [
  'error.type',
  'http.request.method',
  'http.response.status_code',
  'http.route',
  'rpc.method',
  'rpc.response.status_code',
  'rpc.system.name',
]

/** Decodes the spans of OTLP `ExportTraceServiceRequest` bodies. */
function exportedSpans(bodies) {
  const spans = []
  for (const body of bodies) {
    for (const resourceSpans of protoFields(body, 1)) {
      const [resource] = protoFields(resourceSpans, 1)
      for (const scopeSpans of protoFields(resourceSpans, 2)) {
        for (const span of protoFields(scopeSpans, 2)) {
          const text = (field) => (protoFields(span, field)[0] ?? Buffer.alloc(0)).toString()
          const hex = (field) => (protoFields(span, field)[0] ?? Buffer.alloc(0)).toString('hex')
          const [status] = protoFields(span, 15)
          const statusCode = status ? Number(protoFields(status, 3)[0] ?? 0) : 0
          spans.push({
            attributes: protoAttributes(span, 9),
            kind: Number(protoFields(span, 6)[0]),
            name: text(5),
            parentSpanId: hex(4),
            resource: protoAttributes(resource, 1),
            spanId: hex(2),
            statusCode,
            traceId: hex(1),
          })
        }
      }
    }
  }
  return spans
}

function protoAttributes(message, field) {
  return Object.fromEntries(
    protoFields(message, field).map((attribute) => {
      const [value] = protoFields(attribute, 2)
      const [text] = protoFields(value, 1)
      return [
        protoFields(attribute, 1)[0].toString(),
        text === undefined ? protoFields(value, 3)[0] : text.toString(),
      ]
    }),
  )
}

/** The values of one field in a protobuf message: bytes, or a BigInt varint. */
function protoFields(message, wanted) {
  const values = []
  let offset = 0
  const varint = () => {
    let value = 0n
    let shift = 0n
    let byte
    do {
      byte = message[offset++]
      value |= BigInt(byte & 0x7f) << shift
      shift += 7n
    } while (byte & 0x80)
    return value
  }
  const bytes = (length) => message.subarray(offset, (offset += length))
  while (offset < message.length) {
    const tag = Number(varint())
    const readers = {
      0: varint,
      1: () => bytes(8),
      2: () => bytes(Number(varint())),
      5: () => bytes(4),
    }
    const value = readers[tag & 7]()
    if (tag >> 3 === wanted) values.push(value)
  }
  return values
}

// fetch() always sends its own Host, and HTTP/1.1 requires one, so write the
// request directly. HTTP/1.0 is the only way to omit Host.
async function rawRequest(port, target, host) {
  const socket = connect(port, '127.0.0.1')
  await once(socket, 'connect')
  // Keep the socket open for writing: Node closes a half-closed connection
  // before an asynchronous handler answers. The server closes it afterwards.
  socket.write(
    host === undefined
      ? `GET ${target} HTTP/1.0\r\n\r\n`
      : `GET ${target} HTTP/1.1\r\nHost: ${host}\r\nConnection: close\r\n\r\n`,
  )
  const text = await streamText(socket)
  const [head, body] = text.split('\r\n\r\n')
  return { status: Number(head.split(' ')[1]), body }
}

function listeningPort(child) {
  return new Promise((resolve, reject) => {
    let output = ''
    const cleanup = () => {
      clearTimeout(timeout)
      child.stdout.off('data', onData)
      child.off('exit', onExit)
    }
    const onData = (chunk) => {
      output += chunk
      const match = output.match(/Coral web listening on http:\/\/127\.0\.0\.1:(\d+)/)
      if (match) {
        cleanup()
        resolve(Number(match[1]))
      }
    }
    const onExit = (code) => {
      cleanup()
      reject(new Error(`server exited before listening (${code})`))
    }
    const timeout = setTimeout(() => {
      cleanup()
      reject(new Error('server did not listen within 10 seconds'))
    }, 10_000)
    child.stdout.setEncoding('utf8').on('data', onData)
    child.once('exit', onExit)
  })
}

async function streamText(stream) {
  stream.setEncoding('utf8')
  let output = ''
  for await (const chunk of stream) output += chunk
  return output
}

async function stopChild(child) {
  if (child.exitCode !== null || child.signalCode !== null) {
    return [child.exitCode, child.signalCode]
  }
  child.kill('SIGTERM')
  return once(child, 'exit')
}

/** Coral for the Overview: a workspace, empty lists, and each activity summary held until
 * the test answers or fails it. */
async function startOverviewPeer() {
  const summaries = []
  const sessions = new Set()
  const peer = createHttp2Server()
  peer.on('session', (session) => {
    sessions.add(session)
    session.on('close', () => sessions.delete(session))
  })
  peer.on('stream', async (stream, headers) => {
    stream.on('error', () => undefined)
    const chunks = []
    for await (const chunk of stream) chunks.push(chunk)
    const request = Buffer.concat(chunks).subarray(5)
    const path = headers[':path']
    if (path.endsWith('/GetWorkspace')) {
      const name = protoField(request, 1)
      grpcReply(
        stream,
        new BinaryWriter()
          .tag(1, WireType.LengthDelimited)
          .string(name)
          .tag(2, WireType.LengthDelimited)
          .string('Streamed workspace')
          .tag(3, WireType.Varint)
          .int32(1) // WORKSPACE_STATE_ACTIVE
          .tag(4, WireType.LengthDelimited)
          .string('etag')
          .tag(7, WireType.Varint)
          .int32(1) // WORKSPACE_ROLE_OWNER
          .finish(),
      )
    } else if (path.endsWith('/SummarizeActivity')) {
      const days = protoField(request, 2)
      const summary = { days, settled: false, abandoned: false }
      // Reef gives up on a read at its own deadline. A read it abandoned can no longer be
      // answered, so settling it fails the test instead of passing unseen.
      stream.once('close', () => {
        if (!summary.settled) summary.abandoned = true
      })
      const settle = (send) => {
        if (summary.settled) throw new Error(`The ${days}-day summary is already settled`)
        if (summary.abandoned || stream.destroyed)
          throw new Error(`Reef stopped waiting for the ${days}-day summary`)
        summary.settled = true
        send()
      }
      summary.answer = async (answered) =>
        settle(() =>
          grpcReply(
            stream,
            new BinaryWriter()
              .tag(1, WireType.LengthDelimited)
              .bytes(new BinaryWriter().tag(1, WireType.Varint).int64(answered).finish())
              .finish(),
          ),
        )
      summary.fail = async (code) => settle(() => grpcFailure(stream, code))
      summaries.push(summary)
    } else {
      // An empty list, or a default message, for everything else the page reads.
      grpcReply(stream, new Uint8Array())
    }
  })
  peer.listen(0, '127.0.0.1')
  await once(peer, 'listening')
  return {
    url: `http://127.0.0.1:${peer.address().port}`,
    /** The first summary read for `days` that Reef still waits for, once Reef asks. */
    async held(days) {
      for (let tries = 0; tries < 60; tries++) {
        const summary = summaries.find(
          (read) => read.days === days && !read.settled && !read.abandoned,
        )
        if (summary) return summary
        await new Promise((resolve) => setTimeout(resolve, 50))
      }
      throw new Error(`Reef is not waiting for a ${days}-day summary`)
    },
    /** Fails every read Reef still waits for, so the server can stop. */
    releaseAll() {
      for (const summary of summaries)
        // A read Reef abandoned in the meantime throws; nothing waits for it any more.
        if (!summary.settled && !summary.abandoned) summary.fail(14).catch(() => undefined)
    },
    async close() {
      for (const session of sessions) session.destroy()
      await new Promise((resolve) => peer.close(resolve))
    },
  }
}

/** The first value of field `number` in a protobuf message: a string or an unsigned number. */
function protoField(message, number) {
  const reader = new BinaryReader(message)
  while (reader.pos < reader.len) {
    const [field, type] = reader.tag()
    if (field === number) return type === WireType.Varint ? reader.uint32() : reader.string()
    reader.skip(type)
  }
  return undefined
}

function grpcReply(stream, message) {
  const frame = Buffer.alloc(5 + message.length)
  frame.writeUInt32BE(message.length, 1)
  frame.set(message, 5)
  stream.respond({ ':status': 200, 'content-type': 'application/grpc' }, { waitForTrailers: true })
  stream.once('wantTrailers', () => stream.sendTrailers({ 'grpc-status': '0' }))
  stream.end(frame)
}

function grpcFailure(stream, code) {
  stream.respond({ ':status': 200, 'content-type': 'application/grpc', 'grpc-status': `${code}` })
  stream.end()
}

/** The text `body` sends until it matches `pattern`, or until it ends when `pattern` is null. */
async function readUntil(body, pattern, timeoutMs = 10_000) {
  const decoder = new TextDecoder()
  let text = ''
  let late = false
  const deadline = setTimeout(() => {
    late = true
    void body.cancel()
  }, timeoutMs)
  try {
    for (;;) {
      if (pattern && pattern.test(text)) return text
      const { done, value } = await body.read()
      if (done) break
      text += decoder.decode(value, { stream: true })
    }
  } finally {
    clearTimeout(deadline)
  }
  if (late) throw new Error(`The response did not ${pattern ? `send ${pattern}` : 'end'} in time`)
  if (pattern) throw new Error(`The response ended without ${pattern}: ${text.slice(-500)}`)
  return text
}

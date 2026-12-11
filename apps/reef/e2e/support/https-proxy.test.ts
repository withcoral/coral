import assert from 'node:assert/strict'
import { createServer as createHttpServer } from 'node:http'
import { test } from 'node:test'

import { startHttpsProxy } from './https-proxy.ts'
import { httpsRequestWithCa } from './tls-fixture.ts'

test('the HTTPS proxy answers 503 before serve, then terminates TLS and forwards Host, Origin, cookies, and bodies', async (scenario) => {
  const proxy = await startHttpsProxy()
  scenario.after(() => proxy.stop())

  assert.match(proxy.origin, /^https:\/\/127\.0\.0\.1:\d+$/)
  assert.ok(proxy.spkiPinBase64)

  const beforeServe = await httpsRequestWithCa(`${proxy.origin}/readyz`, proxy.caPem)
  assert.equal(beforeServe.status, 503)

  const backend = createHttpServer((request, response) => {
    let body = ''
    request.setEncoding('utf8')
    request.on('data', (chunk) => (body += chunk))
    request.on('end', () => {
      response.writeHead(200, {
        'content-type': 'application/json',
        'set-cookie': ['__Host-a=1; Secure; Path=/', '__Host-b=2; Secure; Path=/'],
      })
      response.end(
        JSON.stringify({
          method: request.method,
          url: request.url,
          host: request.headers.host,
          origin: request.headers.origin,
          cookie: request.headers.cookie,
          body,
        }),
      )
    })
  })
  await new Promise<void>((resolve) => backend.listen(0, '127.0.0.1', resolve))
  scenario.after(
    () =>
      new Promise<void>((resolve) => {
        backend.closeAllConnections()
        backend.close(() => resolve())
      }),
  )
  const backendPort = (backend.address() as { port: number }).port
  proxy.serve(`http://127.0.0.1:${backendPort}`)

  const res = await httpsRequestWithCa(`${proxy.origin}/settings?tab=notifications`, proxy.caPem, {
    method: 'POST',
    headers: {
      origin: proxy.origin,
      cookie: '__Host-coral_web_session=abc',
      'content-type': 'text/plain',
    },
    body: 'hello reef',
  })
  assert.equal(res.status, 200)
  assert.deepEqual(res.headers['set-cookie'], [
    '__Host-a=1; Secure; Path=/',
    '__Host-b=2; Secure; Path=/',
  ])
  assert.deepEqual(JSON.parse(res.body), {
    method: 'POST',
    url: '/settings?tab=notifications',
    host: new URL(proxy.origin).host,
    origin: proxy.origin,
    cookie: '__Host-coral_web_session=abc',
    body: 'hello reef',
  })
})

test('dropping a backend response mid-body closes the proxied response and rejects httpsRequestWithCa', async (scenario) => {
  const proxy = await startHttpsProxy()
  scenario.after(() => proxy.stop())

  let sawRequest = false
  const backend = createHttpServer((_request, response) => {
    sawRequest = true
    response.writeHead(200, { 'content-length': '100', 'content-type': 'text/plain' })
    response.write('partial')
    response.flushHeaders()
    setTimeout(() => response.socket?.destroy(), 10)
  })
  await new Promise<void>((resolve) => backend.listen(0, '127.0.0.1', resolve))
  scenario.after(
    () =>
      new Promise<void>((resolve) => {
        backend.closeAllConnections()
        backend.close(() => resolve())
      }),
  )
  const backendPort = (backend.address() as { port: number }).port
  proxy.serve(`http://127.0.0.1:${backendPort}`)

  await assert.rejects(
    httpsRequestWithCa(`${proxy.origin}/truncated`, proxy.caPem, { timeoutMs: 2_000 }),
    (error: unknown) => error instanceof Error && !error.message.includes('timed out'),
  )
  assert.equal(sawRequest, true)
})

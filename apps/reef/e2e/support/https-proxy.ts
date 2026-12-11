// Terminates TLS in front of Reef's shipped HTTP server (`server.mjs`), using
// Reel's TLS fixtures in the container or an ephemeral loopback certificate
// natively. Mirrors production reverse-proxy TLS termination without changing Reef.
import {
  Agent,
  request as httpRequest,
  type IncomingHttpHeaders,
  type OutgoingHttpHeaders,
} from 'node:http'
import { createServer as createSecureServer } from 'node:https'
import type { Socket } from 'node:net'

import type { FixtureAddress } from './config.ts'
import { resolveFixtureTls } from './tls-fixture.ts'

const HOP_BY_HOP = new Set([
  'connection',
  'keep-alive',
  'proxy-connection',
  'transfer-encoding',
  'upgrade',
  'http2-settings',
])

function forwardable(headers: IncomingHttpHeaders | OutgoingHttpHeaders) {
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !HOP_BY_HOP.has(name)))
}

export async function startHttpsProxy(options: { tlsFixtures?: FixtureAddress } = {}) {
  const tls = await resolveFixtureTls(options.tlsFixtures)
  let backend: URL | undefined
  const agent = new Agent({ keepAlive: true })
  const sockets = new Set<Socket>()

  const server = createSecureServer({ cert: tls.certPem, key: tls.keyPem }, (request, response) => {
    if (!backend) {
      response.writeHead(503).end()
      return
    }
    const forwarded = httpRequest(
      {
        host: backend.hostname,
        port: backend.port,
        method: request.method,
        path: request.url,
        headers: forwardable(request.headers),
        agent,
      },
      (answer) => {
        response.writeHead(answer.statusCode ?? 502, forwardable(answer.headers))
        answer.on('error', () => response.destroy())
        answer.on('close', () => {
          if (!answer.complete) response.destroy()
        })
        answer.pipe(response)
      },
    )
    forwarded.on('error', () => {
      if (!response.headersSent) response.writeHead(502).end()
      else response.destroy()
    })
    response.on('close', () => {
      if (!response.writableEnded) forwarded.destroy()
    })
    request.pipe(forwarded)
  })
  server.keepAliveTimeout = 0
  server.on('connection', (socket: Socket) => {
    sockets.add(socket)
    socket.once('close', () => sockets.delete(socket))
  })

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, tls.bindHost, () => {
      server.off('error', reject)
      resolve()
    })
  })
  const port = (server.address() as { port: number }).port
  const origin = `https://${tls.advertisedHost}:${port}`

  let stopping: Promise<void> | undefined
  const stop = () => {
    stopping ??= (async () => {
      for (const socket of sockets) socket.destroy()
      await new Promise<void>((resolve, reject) => {
        server.closeAllConnections()
        server.close((error) => (error ? reject(error) : resolve()))
      })
      agent.destroy()
    })()
    return stopping
  }

  return {
    origin,
    caPem: tls.caPem,
    caFile: tls.caFile,
    spkiPinBase64: tls.spkiPinBase64,
    /** Names the internal HTTP origin (`http://127.0.0.1:<port>`) to forward requests to. */
    serve(backendOrigin: string) {
      backend = new URL(backendOrigin)
    },
    stop,
  }
}

export type HttpsProxy = Awaited<ReturnType<typeof startHttpsProxy>>

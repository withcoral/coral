import { once } from 'node:events'
import { createServer } from 'node:http'
import type { TestContext } from 'vitest'
import { INSTALL_TELEMETRY_SINK } from '../../support/install.ts'

// The cluster's Collector passes on all it receives as OTLP/JSON. These are the
// few fields the suite reads.
type Attribute = { key: string; value: { stringValue?: string } }
type Resource = { attributes?: Attribute[] }
type Span = { traceId: string; spanId: string; parentSpanId?: string; name: string }
type Traces = { resourceSpans?: { resource?: Resource; scopeSpans?: { spans?: Span[] }[] }[] }
type Metrics = {
  resourceMetrics?: { resource?: Resource; scopeMetrics?: { metrics?: { name: string }[] }[] }[]
}

/** A span, with the service that sent it. */
export type ReceivedSpan = Span & { service: string }

/** What the Collector has passed on so far. */
export interface Received {
  spans: ReceivedSpan[]
  /** Each metric's name, with the service that sent it. */
  metrics: { service: string; name: string }[]
}

function serviceName(resource: Resource | undefined) {
  return resource?.attributes?.find(({ key }) => key === 'service.name')?.value.stringValue ?? ''
}

/**
 * Listens where the Collector sends, until the test ends, and keeps what
 * arrives. Start it before the requests whose telemetry the test reads.
 */
export async function telemetrySink(context: Pick<TestContext, 'onTestFinished'>) {
  const received: Received = { spans: [], metrics: [] }
  const server = createServer((request, response) => {
    const chunks: Buffer[] = []
    request.on('data', (chunk: Buffer) => chunks.push(chunk))
    request.on('end', () => {
      try {
        const body: unknown = JSON.parse(Buffer.concat(chunks).toString('utf8'))
        if (request.url === '/v1/traces')
          for (const { resource, scopeSpans } of (body as Traces).resourceSpans ?? [])
            for (const { spans } of scopeSpans ?? [])
              for (const span of spans ?? [])
                received.spans.push({ ...span, service: serviceName(resource) })
        if (request.url === '/v1/metrics')
          for (const { resource, scopeMetrics } of (body as Metrics).resourceMetrics ?? [])
            for (const { metrics } of scopeMetrics ?? [])
              for (const { name } of metrics ?? [])
                received.metrics.push({ service: serviceName(resource), name })
        response.writeHead(200, { 'content-type': 'application/json' }).end('{}')
      } catch {
        response.writeHead(400).end()
      }
    })
  })
  context.onTestFinished(
    () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections()
        server.close(() => resolve())
      }),
  )
  server.listen(INSTALL_TELEMETRY_SINK.port, '0.0.0.0')
  await once(server, 'listening')
  return received
}

/**
 * The first span from `child` whose parent is a span from `parent` in the
 * same trace, or undefined.
 */
export function linkedSpan(received: Received, parent: string, child: string) {
  const parents = new Map(
    received.spans
      .filter(({ service }) => service === parent)
      .map((span) => [`${span.traceId}/${span.spanId}`, span]),
  )
  for (const span of received.spans) {
    if (span.service !== child || !span.parentSpanId) continue
    const found = parents.get(`${span.traceId}/${span.parentSpanId}`)
    if (found) return { parent: found, child: span }
  }
  return undefined
}

import { createHash } from 'node:crypto'
import { Code, ConnectError } from '@connectrpc/connect'
import type { ActivityStreamEvent } from './activity-events'
import { LEASE_MS } from './activity-events'
import type { ActivityStreamValue } from './activity-live-types'
import { markAuthResponsePrivate } from '@/auth/response.server'
import type { RequestAuth } from '@/auth/types'

import type { ManagementApi } from './management.server'

/** Compare authorized evidence, not clock samples. Otherwise unrelated private
 * mutations could leak through changing duration fields in an unchanged view.
 */
function evidence(value: ActivityStreamValue) {
  return createHash('sha256')
    .update(
      JSON.stringify(value, (key, field: unknown) =>
        key === 'durationNanos' || key === 'waitingNanos' ? undefined : field,
      ),
    )
    .digest('hex')
}

/** A proxy that terminates the browser's HTTP/2 connection (an AWS ALB, for one) can keep
 * its own request to Reef open after the browser dropped the stream, and the heartbeats
 * defeat its idle timeout. Reef cannot tell such a stranded stream from a live one, so every
 * stream reconnects after this long. An in-flight local notification read may finish
 * first, so a large queue cannot restart at page one forever.
 */
export const STREAM_LIFETIME_MS = 2 * 60_000

const TICK = Symbol('heartbeat')

/** Keeps a stream's lease alive while a snapshot read awaits Coral, without publishing
 * any part of an unfinished result. */
export async function* withHeartbeats<Value>(
  snapshot: Promise<Value>,
  intervalMs = LEASE_MS / 3,
): AsyncGenerator<{ kind: 'heartbeat' }, Value> {
  for (;;) {
    let timer: ReturnType<typeof setTimeout> | undefined
    const heartbeat = new Promise<typeof TICK>((resolve) => {
      timer = setTimeout(() => resolve(TICK), intervalMs)
    })
    try {
      const result = await Promise.race([snapshot, heartbeat])
      if (result !== TICK) return result
    } finally {
      clearTimeout(timer)
    }
    yield { kind: 'heartbeat' }
  }
}

/** When a stream's credentials stop serving it, in Unix seconds. */
export interface StreamDeadlines {
  /** The access token expires: the browser reconnects and the session mints another. */
  renewAt: number
  /** The session ends: the reader must sign in again. */
  endsAt: number
}

const UNBOUNDED: StreamDeadlines = { endsAt: Infinity, renewAt: Infinity }

/** The deadlines a request's credentials set; none without sign-in. */
export function streamDeadlines(auth: RequestAuth): StreamDeadlines {
  return auth.mode === 'required'
    ? { endsAt: auth.session.sessionExpiresAt, renewAt: auth.session.expiresAt }
    : UNBOUNDED
}

/** Feature-specific SSE adapter. Coral subscribes before its first `changed` message, so
 * changes during reads stay queued. Coral heartbeats become browser heartbeats without an
 * activity read. No idle reload timer, raw invalidation hints or hidden payloads reach the
 * browser.
 */
export function activityStream<Value extends ActivityStreamValue>(
  request: Request,
  api: Pick<ManagementApi, 'activity'>,
  read: (signal: AbortSignal) => Promise<Value> | AsyncGenerator<{ kind: 'heartbeat' }, Value>,
  deadlines: StreamDeadlines = UNBOUNDED,
): Response {
  const closed = new AbortController()
  const expired = new AbortController()
  const ended = new AbortController()
  const signal = AbortSignal.any([request.signal, closed.signal, expired.signal, ended.signal])
  async function* events(): AsyncGenerator<ActivityStreamEvent<Value>> {
    // One reading of the clock sets both timers, so equal deadlines stay equal.
    const now = Date.now()
    const remaining = deadlines.endsAt * 1000 - now
    // An early timer only ends the stream sooner; the browser then reconnects.
    const expiry = Number.isFinite(remaining)
      ? setTimeout(() => expired.abort(), Math.min(Math.max(0, remaining), 2_147_483_647))
      : undefined
    // A stream also ends healthy when its access token does, so the browser's
    // reconnect resolves the session into a fresh one. A token that ends with
    // the session cannot be renewed, so only the session's expiry ends it.
    const renewIn = deadlines.renewAt < deadlines.endsAt ? deadlines.renewAt * 1000 - now : Infinity
    let readingSnapshot = false
    let reconnectAfterRead = false
    const lifetime = setTimeout(
      () => {
        // Only the routine reconnect can wait. Credentials and cancellation
        // always interrupt a read, including during a snapshot.
        if (readingSnapshot && renewIn === Infinity) reconnectAfterRead = true
        else ended.abort()
      },
      Math.min(STREAM_LIFETIME_MS, Math.max(0, renewIn)),
    )
    let previous: string | undefined
    let rejected = false
    try {
      if (remaining <= 0) throw new Error('Session expired')
      // The ordinary unary deadline must not reconnect a healthy stream.
      for await (const { changed } of api.activity.watchActivity({}, { signal, timeoutMs: 0 })) {
        signal.throwIfAborted()
        if (!changed) {
          yield { kind: 'heartbeat' }
          continue
        }
        // A snapshot read can keep the connection alive without exposing a partial list.
        const reading = read(signal)
        const streaming = 'next' in reading
        readingSnapshot = streaming
        const value = streaming ? yield* reading : await reading
        readingSnapshot = false
        signal.throwIfAborted()
        // End the watch even if the completed list is unchanged.
        if (reconnectAfterRead) ended.abort()
        const key = evidence(value)
        if (key === previous) continue
        previous = key
        yield value
      }
    } catch (error) {
      rejected = error instanceof ConnectError && error.code === Code.Unauthenticated
    } finally {
      clearTimeout(expiry)
      clearTimeout(lifetime)
    }
    if (request.signal.aborted || closed.signal.aborted) return
    // Every failure ends the stream closed. An outage lets the browser reconnect to a new
    // snapshot; an expired or rejected session cannot recover, so the reader must sign in.
    // A stream at its lifetime bound was healthy, so the browser replaces it at once.
    yield expired.signal.aborted || remaining <= 0 || rejected
      ? { kind: 'sessionExpired' }
      : ended.signal.aborted
        ? { kind: 'reconnect' }
        : { kind: 'unavailable' }
  }
  const iterator = events()
  const encoder = new TextEncoder()
  const body = new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        const event = await iterator.next()
        if (event.done) controller.close()
        else
          controller.enqueue(
            encoder.encode(`event: ${event.value.kind}\ndata: ${JSON.stringify(event.value)}\n\n`),
          )
      },
      // ReadableStream.from would only call return(), which waits for the pending upstream
      // message. Abort first so cancellation releases the upstream watch immediately.
      async cancel() {
        closed.abort()
        await iterator.return(undefined)
      },
    },
    { highWaterMark: 0 },
  )
  return markAuthResponsePrivate(
    new Response(body, {
      headers: {
        'Content-Type': 'text/event-stream',
        'X-Accel-Buffering': 'no',
      },
    }),
  )
}

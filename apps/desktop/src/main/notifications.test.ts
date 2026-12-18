import { EventEmitter } from 'node:events'
import { afterEach, expect, it, onTestFinished, vi } from 'vitest'
import { createNotifications } from './notifications'
import { followNotifications } from './notification-stream'

const reef = 'http://127.0.0.1:1234'
const approval = {
  id: 'work/approval/a',
  title: 'Approve a tool call',
  body: 'Mail: send · Work',
  actionPath: '/workspaces/work/approvals/a',
  delaySeconds: 10,
}

class NativeNotification extends EventEmitter {
  show = vi.fn()
  close = vi.fn()
}

function setup() {
  vi.useFakeTimers()
  const native = new NativeNotification()
  const create = vi.fn(() => native)
  const open = vi.fn()
  const failed = vi.fn()
  const waiting = vi.fn()
  const origin = vi.fn((): string | null => reef)
  const notifications = createNotifications({ create, open, failed, waiting, reef: origin })
  return { notifications, native, create, open, failed, waiting, origin }
}

afterEach(() => {
  vi.unstubAllGlobals()
  vi.useRealTimers()
})

const frame = (items: (typeof approval)[]) =>
  'data: ' + JSON.stringify({ kind: 'notifications', notifications: items }) + '\n\n'
const heartbeat = 'data: {"kind":"heartbeat"}\n\n'

function follow() {
  const state = setup()
  let stream: ReadableStreamDefaultController<Uint8Array>
  const fetch = vi.fn((_url: URL, { signal }: { signal: AbortSignal }) => {
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        stream = controller
        signal.addEventListener('abort', () => controller.error(signal.reason), { once: true })
      },
    })
    return Promise.resolve(new Response(body, { headers: { 'Content-Type': 'text/event-stream' } }))
  })
  vi.stubGlobal('fetch', fetch)
  const stop = followNotifications(reef, state.notifications)
  onTestFinished(stop)
  return {
    ...state,
    fetch,
    stop,
    send: async (data: string) => {
      stream.enqueue(Buffer.from(data))
      await vi.advanceTimersByTimeAsync(0)
    },
    end: () => stream.close(),
  }
}

it('counts a request once its notification is due, and until it leaves the list', () => {
  const { notifications, waiting } = setup()
  const agent = { ...approval, id: 'work/approval/b', delaySeconds: 0 }
  const connectedAt = Date.now()

  // The person's own request is still held.
  notifications.replace([approval, agent], connectedAt)
  expect(waiting).toHaveBeenLastCalledWith(1)

  vi.advanceTimersByTime(11000)
  notifications.replace([approval, agent], Date.now())
  expect(waiting).toHaveBeenLastCalledWith(2)

  notifications.replace([approval], Date.now())
  expect(waiting).toHaveBeenLastCalledWith(1)
  notifications.replace([], Date.now())
  expect(waiting).toHaveBeenLastCalledWith(0)
})

it('rechecks due requests together and skips an approval answered during a slow refresh', async () => {
  const { send, fetch, create, native } = follow()
  const other = { ...approval, id: 'work/approval/b' }
  await send(frame([approval, other]))
  await vi.advanceTimersByTimeAsync(5000)
  await send(frame([approval, { ...other, body: 'Renamed' }]))
  await vi.advanceTimersByTimeAsync(4000)
  await send(heartbeat)
  expect(fetch).toHaveBeenCalledOnce()
  await vi.advanceTimersByTimeAsync(2000)
  expect(create).not.toHaveBeenCalled()
  expect(fetch).toHaveBeenCalledTimes(2)
  await send(heartbeat)
  await vi.advanceTimersByTimeAsync(6000)
  expect(create).not.toHaveBeenCalled()
  await send(frame([{ ...other, body: 'Updated' }]))
  expect(create).toHaveBeenCalledExactlyOnceWith({ title: other.title, body: 'Updated' })
  native.emit('close')
  await send(frame([other]))
  await vi.advanceTimersByTimeAsync(10000)
  expect(native.show).toHaveBeenCalledOnce()
  expect(fetch).toHaveBeenCalledTimes(2)
})

it('finishes a slow recheck before verifying a request that became due during it', async () => {
  const { send, fetch, create } = follow()
  const later = { ...approval, id: 'work/approval/b', title: 'Later' }
  await send(frame([approval]))
  await vi.advanceTimersByTimeAsync(5000)
  await send(frame([approval, later]))
  await vi.advanceTimersByTimeAsync(11000)
  expect(fetch).toHaveBeenCalledTimes(2)
  expect(create).not.toHaveBeenCalled()
  await send(frame([approval, later]))
  expect(create).toHaveBeenCalledExactlyOnceWith({ title: approval.title, body: approval.body })
  await vi.advanceTimersByTimeAsync(1000)
  expect(fetch).toHaveBeenCalledTimes(3)
  await send(frame([approval, later]))
  expect(create).toHaveBeenCalledTimes(2)
  expect(create).toHaveBeenLastCalledWith({ title: later.title, body: later.body })
})

it('waits for a successful retry when the fresh list is unavailable', async () => {
  const { send, fetch, native } = follow()
  await send(frame([approval]))
  await vi.advanceTimersByTimeAsync(11000)
  await send('data: {"kind":"unavailable"}\n\n')
  await vi.advanceTimersByTimeAsync(3000)
  expect(fetch).toHaveBeenCalledTimes(3)
  expect(native.show).not.toHaveBeenCalled()
  await send(frame([]))
  expect(native.show).not.toHaveBeenCalled()
})

it('keeps shown requests and elapsed time across a truncated list and reconnect', async () => {
  const { send, end, fetch, native, create } = follow()
  const agent = { ...approval, id: 'work/approval/b', delaySeconds: 0 }
  await send(frame([agent, approval]))
  expect(native.show).toHaveBeenCalledOnce()
  await vi.advanceTimersByTimeAsync(9000)
  await send(frame([]).trimEnd())
  end()
  await vi.advanceTimersByTimeAsync(3000)
  expect(fetch).toHaveBeenCalledTimes(2)
  await send(heartbeat)
  expect(native.show).toHaveBeenCalledOnce()
  expect(native.close).not.toHaveBeenCalled()
  const second = new NativeNotification()
  create.mockReturnValueOnce(second)
  await send(frame([agent, approval]))
  expect(second.show).toHaveBeenCalledOnce()
  expect(native.show).toHaveBeenCalledOnce()
  expect(native.close).not.toHaveBeenCalled()
})

it('cancels a quick answer, closes a removed notification and starts fresh on return', async () => {
  const { send, fetch, native } = follow()
  await send(frame([approval]))
  await vi.advanceTimersByTimeAsync(5000)
  await send(frame([]))
  await vi.advanceTimersByTimeAsync(6000)
  expect(fetch).toHaveBeenCalledOnce()
  expect(native.show).not.toHaveBeenCalled()
  await send(frame([approval]))
  await vi.advanceTimersByTimeAsync(11000)
  await send(frame([approval]))
  await send(frame([]))
  expect(native.close).toHaveBeenCalledOnce()
  await send(frame([approval]))
  expect(native.show).toHaveBeenCalledOnce()
  await vi.advanceTimersByTimeAsync(11000)
  await send(frame([approval]))
  expect(native.show).toHaveBeenCalledTimes(2)
})

it.each([
  [approval.actionPath, [reef + approval.actionPath]],
  ['//foreign.test/foo', []],
  ['/\\foreign.test/foo', []],
  ['http://127.0.0.1:9999/foo', []],
  ['http://user@127.0.0.1:1234/foo', []],
  ['blob:http://127.0.0.1:1234/foo', []],
  ['http://[', []],
] as const)('opens only a Reef path on click (%s)', (actionPath, expected) => {
  const { notifications, native, open } = setup()
  notifications.replace([{ ...approval, actionPath, delaySeconds: 0 }], Date.now())
  native.emit('click')
  expect(open.mock.calls.flat()).toEqual(expected)
})

it.each(['event', 'exception'])('reports a display failure (%s) without repeating it', (kind) => {
  const { notifications, native, failed, create } = setup()
  if (kind === 'exception')
    create.mockImplementationOnce(() => {
      throw new Error('Unavailable')
    })
  const list = [{ ...approval, delaySeconds: 0 }]
  notifications.replace(list, Date.now())
  if (kind === 'event') native.emit('failed')
  notifications.replace(list, Date.now())
  expect(failed).toHaveBeenCalledOnce()
  expect(create).toHaveBeenCalledOnce()
  notifications.replace([], Date.now())
  expect(native.close).not.toHaveBeenCalled()
})

it('opens a click during recovery on the new Reef origin once it is ready', () => {
  const { notifications, native, open, origin } = setup()
  notifications.replace([{ ...approval, delaySeconds: 0 }], Date.now())
  origin.mockReturnValue(null)
  native.emit('click')
  expect(open).not.toHaveBeenCalled()
  origin.mockReturnValue('http://127.0.0.1:5678')
  notifications.openPending()
  notifications.openPending()
  expect(open.mock.calls).toEqual([['http://127.0.0.1:5678' + approval.actionPath]])
})

it('cancels pending alerts and closes shown alerts on switch-off without repeating them', async () => {
  const { notifications, send, native, fetch, stop } = follow()
  const list = [{ ...approval, id: 'work/approval/b', delaySeconds: 0 }]
  await send(frame([...list, approval]))
  stop()
  notifications.stop()
  expect(fetch.mock.calls[0][1].signal.aborted).toBe(true)
  expect(native.close).toHaveBeenCalledOnce()
  await vi.advanceTimersByTimeAsync(30000)
  expect(fetch).toHaveBeenCalledOnce()
  expect(native.show).toHaveBeenCalledOnce()
  notifications.replace(list, Date.now())
  expect(native.show).toHaveBeenCalledOnce()
  notifications.replace([], Date.now())
  notifications.replace(list, Date.now())
  expect(native.show).toHaveBeenCalledTimes(2)
})

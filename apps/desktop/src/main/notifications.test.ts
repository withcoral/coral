import { EventEmitter } from 'node:events'
import { afterEach, expect, it, vi } from 'vitest'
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
  const origin = vi.fn((): string | null => reef)
  const notifications = createNotifications({ create, open, failed, reef: origin })
  return { notifications, native, create, open, failed, origin }
}

afterEach(() => {
  vi.useRealTimers()
})

it('uses the first observation and the latest summary, and shows only once while current', () => {
  const { notifications, create, native } = setup()
  notifications.replace([approval])
  vi.advanceTimersByTime(9000)
  const renamed = { ...approval, body: 'Mail: send · New name' }
  notifications.replace([renamed])
  expect(native.show).not.toHaveBeenCalled()
  vi.advanceTimersByTime(1000)
  expect(create).toHaveBeenCalledWith({ title: approval.title, body: renamed.body })
  native.emit('close')
  notifications.replace([approval])
  vi.advanceTimersByTime(10000)
  expect(native.show).toHaveBeenCalledTimes(1)
})

it('pauses until the next complete list, retaining both elapsed time and shown requests', () => {
  const { notifications, create, native } = setup()
  const agent = { ...approval, id: 'work/approval/b', delaySeconds: 0 }
  notifications.replace([agent, approval])
  expect(native.show).toHaveBeenCalledTimes(1)
  vi.advanceTimersByTime(5000)
  notifications.pause()
  vi.advanceTimersByTime(6000)
  expect(native.show).toHaveBeenCalledTimes(1)
  expect(native.close).not.toHaveBeenCalled()
  const second = new NativeNotification()
  create.mockReturnValueOnce(second)
  notifications.replace([agent, approval])
  expect(second.show).toHaveBeenCalledOnce()
  expect(native.show).toHaveBeenCalledTimes(1)
  expect(native.close).not.toHaveBeenCalled()
})

it('cancels a quick answer, closes a removed notification and starts fresh on return', () => {
  const { notifications, native } = setup()
  notifications.replace([approval])
  vi.advanceTimersByTime(5000)
  notifications.replace([])
  vi.advanceTimersByTime(10000)
  expect(native.show).not.toHaveBeenCalled()
  notifications.replace([approval])
  vi.advanceTimersByTime(10000)
  notifications.replace([])
  expect(native.close).toHaveBeenCalledOnce()
  notifications.replace([approval])
  expect(native.show).toHaveBeenCalledTimes(1)
  vi.advanceTimersByTime(10000)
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
  notifications.replace([{ ...approval, actionPath, delaySeconds: 0 }])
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
  notifications.replace(list)
  if (kind === 'event') native.emit('failed')
  notifications.replace(list)
  expect(failed).toHaveBeenCalledOnce()
  expect(create).toHaveBeenCalledOnce()
  notifications.replace([])
  expect(native.close).not.toHaveBeenCalled()
})

it('ignores a truncated list and waits through heartbeats for a complete replacement', async () => {
  const { notifications, native } = setup()
  const list = (items: (typeof approval)[]) =>
    'event: notifications\ndata: ' +
    JSON.stringify({ kind: 'notifications', notifications: items }) +
    '\n\n'
  const response = (body: string | ReadableStream<Uint8Array>) =>
    new Response(body, { headers: { 'Content-Type': 'text/event-stream' } })
  let send!: (data: string) => void
  const next = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(Buffer.from('event: heartbeat\ndata: {"kind":"heartbeat"}\n\n'))
      send = (data) => controller.enqueue(Buffer.from(data))
    },
  })
  const fetch = vi
    .fn()
    .mockResolvedValueOnce(response(list([approval]) + list([]).trimEnd()))
    .mockResolvedValueOnce(response(next))
  vi.stubGlobal('fetch', fetch)
  const stop = followNotifications(reef, notifications)
  try {
    await vi.advanceTimersByTimeAsync(11000)
    expect(native.show).not.toHaveBeenCalled()
    send(list([approval]))
    await vi.advanceTimersByTimeAsync(0)
    expect(native.show).toHaveBeenCalledOnce()
    stop()
    expect(fetch.mock.calls.at(-1)![1].signal.aborted).toBe(true)
    await vi.advanceTimersByTimeAsync(30000)
    expect(fetch).toHaveBeenCalledTimes(2)
  } finally {
    stop()
    vi.unstubAllGlobals()
  }
})

it('opens a click during recovery on the new Reef origin once it is ready', () => {
  const { notifications, native, open, origin } = setup()
  notifications.replace([{ ...approval, delaySeconds: 0 }])
  origin.mockReturnValue(null)
  notifications.pause()
  native.emit('click')
  expect(open).not.toHaveBeenCalled()
  origin.mockReturnValue('http://127.0.0.1:5678')
  notifications.openPending()
  notifications.openPending()
  expect(open.mock.calls).toEqual([['http://127.0.0.1:5678' + approval.actionPath]])
})

it('cancels pending alerts and closes shown alerts on switch-off without repeating them', () => {
  const { notifications, native } = setup()
  const list = [{ ...approval, id: 'work/approval/b', delaySeconds: 0 }]
  notifications.replace([...list, approval])
  notifications.stop()
  expect(native.close).toHaveBeenCalledOnce()
  vi.advanceTimersByTime(10000)
  expect(native.show).toHaveBeenCalledOnce()
  notifications.replace(list)
  expect(native.show).toHaveBeenCalledOnce()
  notifications.replace([])
  notifications.replace(list)
  expect(native.show).toHaveBeenCalledTimes(2)
})

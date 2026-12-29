import { EventEmitter } from 'node:events'
import { expect, it, vi } from 'vitest'
import { desktopNotifications } from './desktop-notifications'
import { followNotifications } from './notification-stream'

vi.mock('electron', () => ({
  Notification: class extends EventEmitter {
    static isSupported = () => true
    show() {}
    close() {}
  },
}))
vi.mock('./desktop-file', () => ({
  readDesktopFile: async () => ({}),
  updateDesktopFile: async () => {},
}))
vi.mock('./notification-stream', () => ({ followNotifications: vi.fn(() => () => {}) }))

it('forwards the waiting count to the Dock and keeps it at zero after switch-off', async () => {
  const onWaiting = vi.fn()
  const desktop = await desktopNotifications({
    desktopFile: 'desktop.json',
    open: vi.fn(),
    onChange: vi.fn(),
    onWaiting,
    log: vi.fn(),
  })
  desktop.setReef('http://127.0.0.1:1234')
  const [, notifications] = vi.mocked(followNotifications).mock.calls[0]
  const requests = ['a', 'b'].map((id) => ({
    id,
    title: 'Approve a tool call',
    body: 'Mail',
    actionPath: '/workspaces/work/approvals/' + id,
    delaySeconds: 0,
  }))
  const connectedAt = Date.now()
  notifications.replace(requests, connectedAt)
  expect(onWaiting).toHaveBeenLastCalledWith(2)

  desktop.setting().click()
  expect(onWaiting).toHaveBeenLastCalledWith(0)

  // A late list from the old stream must not put the count back.
  onWaiting.mockClear()
  notifications.replace(requests, connectedAt)
  expect(onWaiting).toHaveBeenCalledExactlyOnceWith(0)
  await desktop.stop(true)
})

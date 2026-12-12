import type { ElectronApplication } from 'playwright'
import { expect, test } from 'vitest'

import {
  answerDialogs,
  appWindows,
  closeWindows,
  copyMcpEndpoint,
  desktopProcesses,
  desktopProfile,
  withDesktopApp,
} from '../../support/desktop-app.ts'
import { openApiDocument } from '../../support/provider-fixtures.ts'
import {
  addProviderFromFile,
  createWorkspaceViaUi,
  pausedForApproval,
  programRunner,
} from '../../support/providers.ts'

// Keep the Electron objects and their click handlers. Replace only the OS calls.
async function recordNotifications(app: ElectronApplication) {
  const recorder = await app.evaluateHandle(({ Notification }) => {
    const shown: { title: string; body: string; emit(event: string): void }[] = []
    const closed: number[] = []
    // The Reef restart below opens a new stream. Observe its cancellation
    // without replacing the response or waiting out the notification delay.
    let stream: AbortSignal | null | undefined
    const fetch = globalThis.fetch
    globalThis.fetch = (input, init) => {
      if (String(input).endsWith('/activity/notifications')) stream = init?.signal
      return fetch(input, init)
    }
    Notification.isSupported = () => true
    Notification.prototype.show = function () {
      shown.push(this)
    }
    Notification.prototype.close = function () {
      closed.push(shown.indexOf(this))
    }
    return {
      read: () => ({ shown: shown.map(({ title, body }) => ({ title, body })), closed }),
      streamAborted: () => stream?.aborted,
      click: (index: number) => void shown[index].emit('click'),
    }
  })
  return {
    read: () => recorder.evaluate((record) => record.read()),
    streamAborted: () => recorder.evaluate((record) => record.streamAborted()),
    click: (index: number) => recorder.evaluate((record, i) => record.click(i), index),
  }
}

// The tray and the application menu share the switch. Xvfb has no system tray.
function switchNotifications(app: ElectronApplication, toggle = false) {
  return app.evaluate(({ Menu }, click) => {
    const item = () => {
      for (const menu of Menu.getApplicationMenu()!.items) {
        const found = menu.submenu?.items.find(
          (entry: { label: string }) => entry.label === 'Show notifications',
        )
        if (found) return found
      }
      throw new Error('No Show notifications switch')
    }
    if (click) item().click()
    return item().checked
  }, toggle)
}

test('Desktop notifies with no windows, reconnects, opens the request and stops when switched off', async (context) => {
  const profile = await desktopProfile(context)
  await withDesktopApp(context, profile, async ({ page, app, reef, target, step }) => {
    const native = await recordNotifications(app)
    const name = 'Desktop notifications'
    const workspace = await createWorkspaceViaUi(page, name)
    await step('Add a tool that needs approval', async () => {
      await addProviderFromFile(
        page,
        workspace,
        openApiDocument('Mail', { send: { summary: 'Send mail', method: 'post' } }, {}),
        'mail',
      )
      expect(await switchNotifications(app)).toBe(true)
      expect(await page.evaluate(() => Notification.requestPermission())).toBe('denied')
    })
    const endpoint = await copyMcpEndpoint(page, app, name)
    const request = async () => {
      const runner = programRunner(
        page,
        { ...target, mcpURL: new URL(endpoint).origin },
        workspace,
        { waitMs: 1000 },
      )
      const paused = await pausedForApproval(runner, 'return await coral.providers.mail.send({});')
      return paused.required_actions[0].url
    }

    await answerDialogs(app, 0)
    await closeWindows(app)
    await expect.poll(async () => (await appWindows(app)).total).toBe(0)
    const first = await request()
    const notice = { title: 'Approve a tool call', body: expect.stringContaining(name) }
    await expect.poll(native.read, { timeout: 30000 }).toEqual({ shown: [notice], closed: [] })
    expect((await appWindows(app)).total).toBe(0)

    // Only Reef restarts. The first approval stays current in the running runtime.
    const before = await desktopProcesses(app)
    process.kill(before.reef[0], 'SIGKILL')
    await expect
      .poll(async () => (await desktopProcesses(app)).reef.some((pid) => pid !== before.reef[0]), {
        timeout: 30000,
      })
      .toBe(true)
    const second = await request()
    await expect
      .poll(native.read, { timeout: 30000 })
      .toEqual({ shown: [notice, notice], closed: [] })

    const opened = app.waitForEvent('window')
    await native.click(0)
    const window = await opened
    const review = window.getByRole('region', { name: /Review .*mail\.send$/ })
    const decline = review.getByRole('button', { name: 'Decline', exact: true })
    const expectReview = async (url: string) => {
      // Reef redirects the request link to the Approvals Page with this review open.
      await window.waitForURL(
        (destination) =>
          destination.origin === reef &&
          destination.searchParams.get('request') === new URL(url).pathname.slice(1),
      )
      await decline.waitFor()
    }
    await expectReview(first)
    await decline.click()
    await review.getByText('Declined', { exact: true }).waitFor()
    await expect.poll(native.read).toEqual({ shown: [notice, notice], closed: [0] })

    await native.click(1)
    await expectReview(second)
    expect((await appWindows(app)).total).toBe(1)
    expect(await native.streamAborted()).toBe(false)
    expect(await switchNotifications(app, true)).toBe(false)
    await expect.poll(native.streamAborted).toBe(true)
    await request()
    expect(await native.streamAborted()).toBe(true)
    expect(await native.read()).toEqual({ shown: [notice, notice], closed: [0, 1] })
  })
})

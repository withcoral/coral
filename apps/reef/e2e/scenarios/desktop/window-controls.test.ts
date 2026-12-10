import { readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { expect, test } from 'vitest'

import { createWindowControls, overlap, type Box } from '../../support/appkit.ts'
import { DESKTOP_DATA } from '../../support/config.ts'
import { desktopProfile, withDesktopApp } from '../../support/desktop-app.ts'
import { createWorkspaceViaUi, observeRun, programRunner } from '../../support/providers.ts'

const goal = 'Total the weekly orders'

test.runIf(process.platform === 'darwin')(
  'The task drawer clears the macOS window controls, docked, full screen and narrow',
  async (context) => {
    const profile = await desktopProfile(context)
    const windowControls = await createWindowControls(profile.appData)
    await withDesktopApp(context, profile, async ({ page, app, target, step }) => {
      let workspace = ''
      await step('Open Reef in the window', async () => {
        await page
          .getByRole('button', { name: 'Open account menu for Local user', exact: true })
          .waitFor()
        const controls = await windowControls(app)
        expect(Object.values(controls.buttons).filter((b) => b.visible)).toHaveLength(3)
      })
      await step('Run a program, so the workspace has a task', async () => {
        workspace = await createWorkspaceViaUi(page, 'Window controls')
        const { ports } = JSON.parse(
          await readFile(join(profile.appData, DESKTOP_DATA, 'desktop.json'), 'utf8'),
        ) as { ports: { mcp: number } }
        const runner = programRunner(
          page,
          { ...target, mcpURL: `http://127.0.0.1:${ports.mcp}` },
          workspace,
          { taskIntent: goal },
        )
        await observeRun(runner, await runner.exec('return [12, 18, 24].length;'))
      })

      const dialog = page.getByRole('dialog', { name: 'Task activity', exact: true })
      const heading = dialog.getByRole('heading', { name: goal, exact: true })
      /** What the window controls cover of the drawer's task icon and heading. */
      const covered = async (fullWidth: boolean) => {
        await page.waitForFunction((full) => {
          const rect = document.querySelector('[role="dialog"]')?.getBoundingClientRect()
          return (
            !!rect &&
            Math.abs(rect.right - innerWidth) < 1 &&
            (full ? Math.abs(rect.left) < 1 : rect.left > 100)
          )
        }, fullWidth)
        const controls = await windowControls(app)
        const web = await heading.evaluate((element) => {
          // Playwright serializes this callback without its outer scope.
          // oxlint-disable-next-line unicorn/consistent-function-scoping
          const box = (e: Element) => {
            const { x, y, width, height } = e.getBoundingClientRect()
            return { x, y, width, height }
          }
          const header = element.closest('header')!
          return {
            viewport: { width: innerWidth, height: innerHeight },
            icon: box(header.firstElementChild!),
            heading: box(element),
            padding: getComputedStyle(element.closest('[role="dialog"]')!).paddingTop,
          }
        })
        expect(Object.values(controls.buttons).filter((button) => button.visible)).toHaveLength(3)
        if (!fullWidth) expect(web.padding).toBe('0px')
        expect(controls.fullScreen).toBe(false)
        expect(controls.contentWidth).toBe(web.viewport.width)
        expect(controls.contentHeight).toBe(web.viewport.height)
        const hits: string[] = []
        for (const [name, button] of Object.entries(controls.buttons))
          for (const [part, box] of Object.entries({ icon: web.icon, heading: web.heading })) {
            const shared: Box = overlap(button, box)
            if (button.visible && shared.width > 0 && shared.height > 0)
              hits.push(`${name} covers the ${part} by ${shared.width}×${shared.height}`)
          }
        console.log(JSON.stringify({ fullWidth, controls, web, hits }))
        return hits
      }

      await step('Open the task in the docked drawer', async () => {
        await page.goto(`/workspaces/${workspace}/activity`)
        await page.getByRole('link', { name: goal, exact: true }).click()
        await heading.waitFor()
        expect.soft(await covered(false), 'docked').toEqual([])
      })
      await step('Show the task full screen', async () => {
        await dialog.getByRole('button', { name: 'Full screen', exact: true }).click()
        expect.soft(await covered(true), 'full screen').toEqual([])
      })
      await step('Leave full screen', async () => {
        await dialog.getByRole('button', { name: 'Exit full screen', exact: true }).click()
        expect.soft(await covered(false), 'after full screen').toEqual([])
      })
      await step('Narrow the window, so the drawer fills it', async () => {
        // A window manager on the host can resize the window back; measure
        // only a width that AppKit and the page both report.
        await expect
          .poll(
            async () => {
              await app.evaluate(({ BrowserWindow }) => {
                const window = BrowserWindow.getAllWindows().find((w: { isVisible(): boolean }) =>
                  w.isVisible(),
                )!
                if (window.isMaximized()) window.unmaximize()
                const [width, height] = window.getContentSize()
                if (width !== 800) window.setContentSize(800, height)
              })
              await page.waitForFunction(() => innerWidth === 800, null, { timeout: 2000 })
              return (await windowControls(app)).contentWidth
            },
            { timeout: 20_000 },
          )
          .toBe(800)
        const hits = await covered(true)
        expect((await windowControls(app)).contentWidth, 'still narrow').toBe(800)
        expect.soft(hits, 'narrow window').toEqual([])
      })
    })
  },
)

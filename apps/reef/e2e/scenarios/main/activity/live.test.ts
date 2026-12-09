import { createServer } from 'node:http'
import { expect, test } from 'vitest'
import { withOwnerSession, createActors, mcpToken } from '../../../support/actors.ts'
import { withBrowserSession } from '../../../support/browser-session.ts'
import { shownArguments } from '../../../support/arguments.ts'
import { joinAsOwner, managementClients } from '../../../support/management.ts'
import {
  addProviderFromFile,
  breadcrumb,
  observeRun,
  programRunner,
} from '../../../support/providers.ts'
import { listen, openApiDocument } from '../../../support/provider-fixtures.ts'
import { shownPayload } from '../../../support/payloads.ts'
import { ToolAccessState } from '../../../generated/coral/management/v1/policy_pb.ts'
import { WorkspaceRole } from '../../../generated/coral/management/v1/workspace_pb.ts'

/** How many filler submissions start at once. */
const FILL_BATCH = 10

test('Activity automatically streams new rows and reads a long Task in full without losing detail', async (context) => {
  await withOwnerSession(context, async ({ page, target, actor, step }) => {
    const api = managementClients(actor.accessToken)
    const workspace = await api.workspaces.createWorkspace({
      displayName: 'Continuous activity',
      requestId: crypto.randomUUID(),
    })
    const id = workspace.name.split('/')[1]
    const token = await mcpToken(page, id)
    let sequence = 0
    const tasks = new Map<string, ReturnType<typeof programRunner>>()
    async function arrival() {
      const runner = programRunner(page, target, id, {
        accessToken: token,
        taskIntent: `Live goal ${++sequence}`,
      })
      if (sequence === 1)
        expect(
          (
            await runner.addCustomTool(
              'live.fixture',
              'Describe fixture',
              'const fixture = () => 42;',
              'fixture',
            )
          ).isError,
        ).not.toBe(true)
      expect((await runner.describe('coral.private.live.fixture')).isError).not.toBe(true)
      tasks.set(`${workspace.name}/tasks/${runner.taskId()}`, runner)
      return runner
    }
    let latest!: ReturnType<typeof programRunner>
    for (let index = 0; index < 30; index++) latest = await arrival()
    const activityUrl = `/workspaces/${id}/activity`
    // The list of Tasks and standalone Runs, and the open one's waterfall beside it.
    const table = page.getByRole('table', { name: 'Tasks and runs', includeHidden: true })
    const trace = page.getByRole('table', { name: 'Activity records', includeHidden: true })
    const records = () => table.locator('[data-record-key]')
    const names = () =>
      records().evaluateAll((elements) =>
        elements.map((element) => element.getAttribute('data-record-key')),
      )
    /** The first record on screen under the column heading, fully or, with `partly`, at all. */
    async function onScreen(partly = false) {
      const name = await table.evaluate((port, any) => {
        const top = port
          .querySelector('[role=rowgroup]:has([role=columnheader])')!
          .getBoundingClientRect().bottom
        const bottom = port.getBoundingClientRect().bottom
        return [...port.querySelectorAll('[data-record-key]')]
          .find((row) => {
            const box = row.getBoundingClientRect()
            return any
              ? box.bottom > top && box.top < bottom
              : box.top >= top && box.bottom <= bottom
          })
          ?.getAttribute('data-record-key')
      }, partly)
      return table.locator(`[data-record-key="${name}"]`)
    }
    // Away from the newest records, Coral keeps only the running records near the
    // viewport current, so the witness must be on screen.
    async function observedArrival(witness = records().first()) {
      const name = (await witness.getAttribute('data-record-key'))!
      // The row's context total speaks its value in its label; the row keeps no title.
      const impact = witness.getByLabel(
        /^(No net context change|.+ (added|saved))( so far)?$|^Context impact unavailable$/,
      )
      const before = await impact.getAttribute('aria-label')
      latest = await arrival()
      // A retained row's changed context proves a post-arrival emission reached the reader.
      // Do not synchronize on a total count or an arbitrary polling delay.
      expect((await tasks.get(name)!.describe('coral.private.live.fixture')).isError).not.toBe(true)
      await expect
        .poll(() => impact.getAttribute('aria-label'), { timeout: 10_000 })
        .not.toBe(before)
    }
    await step(
      'Show arrivals immediately at the global edge, with no Load new button',
      async () => {
        // Low enough that the end of the list's first page is far from view until you scroll
        // to it. Near the view, the list loads the older records by itself, and the step that
        // reaches the end would find nothing left to load.
        await page.setViewportSize({ width: 1440, height: 700 })
        await page.goto(activityUrl)
        await table.getByRole('link', { name: 'Live goal 30', exact: true }).waitFor()
        latest = await arrival()
        await table
          .getByRole('link', { name: 'Live goal 31', exact: true })
          .waitFor({ timeout: 10_000 })
        expect(await table.evaluate((element) => element.scrollTop)).toBe(0)
        expect(await page.getByRole('button', { name: 'Load new', exact: true }).count()).toBe(0)
      },
    )
    await step(
      'Keep the loaded records while reading away from the newest ones, and load older ones as you scroll',
      async () => {
        const stopped = page.waitForRequest(
          (request) =>
            request.url().endsWith('/activity/observe') &&
            request.postDataJSON()?.window?.followRoot === false,
        )
        await table.hover()
        await page.mouse.wheel(0, 100)
        await stopped
        await expect.poll(() => table.evaluate((element) => element.scrollTop)).toBeGreaterThan(0)
        const original = await names()
        const before = (await records().last().boundingBox())!.y
        await observedArrival(await onScreen())
        expect(await names()).toEqual(original)
        expect(Math.abs((await records().last().boundingBox())!.y - before)).toBeLessThan(2)
        for (const name of ['Previous page', 'Next page'])
          expect(await page.getByRole('link', { name, exact: true }).count()).toBe(0)
        // Reaching the end loads the older records below, and the view stays where it is.
        await page.getByRole('button', { name: 'Load older records', exact: true }).waitFor()
        const last = table.locator(
          `[data-record-key="${await records().last().getAttribute('data-record-key')}"]`,
        )
        const reached = await last.evaluate((row) => {
          const port = row.closest('[role=table]')!
          port.scrollTop = port.scrollHeight
          return row.getBoundingClientRect().top
        })
        await expect.poll(() => records().count()).toBeGreaterThan(original.length)
        expect(
          Math.abs((await last.evaluate((row) => row.getBoundingClientRect().top)) - reached),
        ).toBeLessThan(2)
        const loaded = await names()
        expect(loaded.slice(0, original.length)).toEqual(original)
        expect(
          await page.getByRole('button', { name: 'Load older records', exact: true }).count(),
        ).toBe(0)
      },
    )
    await step(
      'Reopen a selected record around its anchor, then load newer records without moving it',
      async () => {
        const chosen = records().nth(-3)
        const name = (await chosen.getAttribute('data-record-key'))!
        const title = await chosen.getByRole('link').first().innerText()
        await chosen.scrollIntoViewIfNeeded()
        // The URL anchors at the first record on screen, even one partly hidden.
        const anchor = (await (await onScreen(true)).getAttribute('data-record-key'))!
        // A Task of the list opens its waterfall and persistent header in the drawer.
        expect(name).toContain('/tasks/')
        await chosen.getByRole('link').first().click()
        await page.waitForURL((url) => url.searchParams.getAll('expand').includes(name))
        expect(new URL(page.url()).searchParams.get('record')).toBe(name)
        const taskHeader = page.getByRole('dialog', { name: 'Task activity', exact: true })
        const taskHeading = taskHeader.getByRole('heading', { name: title, exact: true })
        await taskHeading.waitFor()
        expect(await page.getByRole('region', { name: 'Activity details' }).count()).toBe(0)
        expect(new URL(page.url()).searchParams.get('anchor')).toBe(anchor)
        await trace.locator('[data-record-key]').first().waitFor()
        await page.reload()
        const anchored = table.locator(`[data-record-key="${anchor}"]`)
        await anchored.waitFor()
        await taskHeading.waitFor()
        await trace.locator('[data-record-key]').first().waitFor()
        expect(new URL(page.url()).searchParams.get('record')).toBe(name)
        const offset = async () =>
          (await anchored.boundingBox())!.y - (await table.boundingBox())!.y
        const opening = await offset()
        // The newer records load above the anchor; the anchor stays the first record on screen.
        await expect.poll(async () => (await names()).indexOf(anchor)).toBeGreaterThan(0)
        expect(Math.abs((await offset()) - opening)).toBeLessThan(2)
        expect(await table.evaluate((element) => element.scrollTop)).toBeGreaterThan(0)
        // A link to a page from before continuous loading opens at that page's first record.
        await page.goto(`${activityUrl}?after=${encodeURIComponent(anchor)}`)
        await page.waitForURL(
          (url) => url.searchParams.has('anchor') && !url.searchParams.has('after'),
        )
        const opened = new URL(page.url()).searchParams.get('anchor')!
        await table.locator(`[data-record-key="${opened}"]`).waitFor()
        await expect
          .poll(async () => (await names()).indexOf(opened) - (await names()).indexOf(anchor))
          .toBe(1)
      },
    )
    let task = ''
    let run = ''
    let loadedRecords = 0
    // The strip under the time axis counts the open Task's top-level records, and says
    // "so far" until every child window of the Task has loaded.
    // Exact review makes the underlying waterfall inert, but it continues to stream.
    const minimap = page.getByRole('slider', { name: 'Visible time range', includeHidden: true })
    /** The Task's top-level records the strip counts, or 0 while it says "so far". */
    async function counted() {
      const description = await minimap.evaluate(
        (slider) =>
          document.getElementById(slider.getAttribute('aria-describedby') ?? '')?.textContent ?? '',
      )
      const parts = /^([\d,]+) runs? and ([\d,]+) other top-level records?\./.exec(description)
      return parts
        ? Number(parts[1]!.replaceAll(',', '')) + Number(parts[2]!.replaceAll(',', ''))
        : 0
    }
    /** Waits for the strip to count every top-level record of the Task, and returns that count. */
    async function allRecords() {
      await expect.poll(counted, { timeout: 15_000 }).toBeGreaterThan(0)
      return counted()
    }
    /**
     * Clicks the strip on the `nth` succeeded top-level record, in time order, as a reader
     * clicks the activity they want to read: the rows scroll to the record at the window's
     * start. The window first zooms in until it is narrower than half the record's line, so
     * wherever the window lies, the click leaves its start inside that record.
     */
    async function clickSucceeded(nth: number) {
      const strip = minimap.locator('xpath=..')
      const line = async () => {
        const boxes = await strip
          .locator('[data-timeline-span="green"]:not([data-timeline-span-flagged])')
          .evaluateAll((spans) =>
            spans
              .map((span) => span.getBoundingClientRect())
              .map(({ left, width, top, height }) => ({ left, width, top, height }))
              .toSorted((a, b) => a.left - b.left),
          )
        expect(boxes.length).toBeGreaterThan(nth)
        return boxes[nth]!
      }
      for (let press = 0; ; press++) {
        const record = await line()
        // The handle has a 6 px hit target even when the actual range is narrower.
        const shown = await minimap.evaluate(
          (window) =>
            (Number.parseFloat(window.style.width) / 100) * window.parentElement!.clientWidth,
        )
        if (shown <= record.width / 2) break
        expect(press, 'the window never became narrower than the record').toBeLessThan(30)
        await page.getByRole('button', { name: 'Zoom in', exact: true }).click()
      }
      const record = await line()
      await page.mouse.click(record.left + record.width / 2, record.top + record.height / 2)
    }
    await step(
      'Open a Task of hundreds of records: its waterfall reads every window, and no payload',
      async () => {
        // Filler submissions are rejected, so each is a Task record without a Run window.
        // Their order among themselves does not matter, so start them in batches.
        async function fill(count: number) {
          for (let started = 0; started < count; started += FILL_BATCH)
            await Promise.all(
              Array.from({ length: Math.min(FILL_BATCH, count - started) }, async () =>
                expect((await latest.exec('return { invalid syntax;')).isError).toBe(true),
              ),
            )
        }
        await page.goto('about:blank')
        await fill(200)
        const observed = await observeRun(
          latest,
          await latest.exec('for (let i = 0; i < 300; i++) await coral.emit({i});'),
        )
        // The Run sits in the third of the Task's four child windows.
        await fill(150)
        task = `${workspace.name}/tasks/${latest.taskId()}`
        run = `${workspace.name}/runs/${observed.update.run_id}`
        const query = new URLSearchParams({ tree: '1' })
        query.append('expand', task)
        query.append('expand', run)
        await page.goto(`${activityUrl}?${query}`)
        // The waterfall reads every window of the Task in the background. The strip then
        // counts all its top-level records: its first record, 350 fillers and the Run.
        loadedRecords = await allRecords()
        expect(loadedRecords).toBeGreaterThan(350)
        await page.getByText(/^Loading records… \d/).waitFor({ state: 'detached', timeout: 15_000 })
        expect(
          await page.getByRole('link', { name: /^(Next|Previous|First) records$/ }).count(),
        ).toBe(0)
        // The time breakdown states a value only now, from the whole Task.
        await expect
          .poll(
            () =>
              page.getByRole('group', { name: 'Time breakdown chart' }).getAttribute('aria-busy'),
            { timeout: 5_000 },
          )
          .toBeNull()
        // Only the rows near the view mount. A click on the Run's line in the strip brings
        // its row into view; the Task's first record is the succeeded one before it.
        const holder = trace.locator(`[data-record-key="${run}"]`)
        await clickSucceeded(1)
        await holder.waitFor()
        // The Run holds four child windows of its own, read in the background too: each
        // emission is a mark on the Run.
        await expect
          .poll(() => holder.locator('[data-timeline-mark]').count(), { timeout: 15_000 })
          .toBe(300)
        // Rows and marks hold no payload: only an exact detail reads one.
        expect(await page.content()).not.toContain('"i":299')
      },
    )
    await step('Add a record that arrives while the waterfall is open', async () => {
      const newLabel = 'Save a reusable tool'
      let addedRun = ''
      expect(
        (
          await latest.addCustomTool(
            'live.added',
            'New child',
            'const added = () => 43;',
            'added',
            (update) => {
              addedRun = `${workspace.name}/runs/${update.run_id}`
            },
          )
        ).isError,
      ).not.toBe(true)
      expect(addedRun).not.toBe('')
      // The strip also counts the pending submission, so its count alone does not establish
      // that the accepted Run has arrived. Wait for the Run's own row before browsing it.
      await expect.poll(counted, { timeout: 10_000 }).toBe(loadedRecords + 1)
      // At the end of the waterfall, the new Run has its row, and the call that saved the
      // tool a row under it.
      async function scrollToTail() {
        await trace.hover({ position: { x: 40, y: 40 } })
        await page.mouse.wheel(0, await trace.evaluate((port) => port.scrollHeight))
      }
      const added = trace
        .locator(`[data-record-key="${addedRun}"]`)
        .getByRole('link', { name: newLabel, exact: true })
      await scrollToTail()
      await expect.poll(() => added.count(), { timeout: 10_000 }).toBe(1)
      expect(await trace.getByRole('link', { name: newLabel, exact: true }).count()).toBe(1)
      const entries = await api.activity.browseRunEntries({ name: addedRun, pageSize: 25 })
      const call = entries.entries.find((entry) => entry.record.case === 'invocation')!.record
      if (call.case !== 'invocation') throw new Error('Expected the tool-saving call')
      const child = trace.locator(`[data-record-key="${call.value.name}"]`)
      // The virtualizer need not mount the last child when its parent first appears.
      await scrollToTail()
      await expect.poll(() => child.count()).toBe(1)
      const parentLevel = Number(
        await added.evaluate((link) => link.closest('[role=row]')!.getAttribute('aria-level')),
      )
      expect(Number(await child.getAttribute('aria-level'))).toBe(parentLevel + 1)
      // The Run keeps its one row and every mark, from its first window to its last.
      await clickSucceeded(1)
      await trace.locator(`[data-record-key="${run}"]`).waitFor()
      expect(await trace.locator(`[data-record-key="${run}"]`).count()).toBe(1)
      for (const mark of ['emission #2', 'emission #301'])
        await trace.getByRole('link', { name: mark, exact: true }).waitFor()
    })
    await step(
      'Keep exact detail, mobile reading position and back/forward navigation during arrivals',
      async () => {
        await page.setViewportSize({ width: 390, height: 700 })
        const selected = `${run}/events/301`
        // A narrow screen shows the waterfall alone. Its mark opens the full-screen detail.
        const link = trace.getByRole('link', { name: 'emission #301', exact: true })
        // The mark comes into view at the table's edge, under its scroll bar. The pointer
        // rests on the table first, as a hand does, so the bar is there to take the press.
        await link.scrollIntoViewIfNeeded()
        await trace.hover({ position: { x: 40, y: 40 } })
        // Geometric visibility alone can leave a mark under the name cell, sticky
        // heading or scrollbar. Use the timeline's normal wheel pan to expose it.
        const place = await link.evaluate((mark) => {
          const port = mark.closest('[role=table]')!
          const box = port.getBoundingClientRect()
          const heading = port
            .querySelector('[role=rowgroup]:has([role=columnheader])')!
            .getBoundingClientRect()
          const row = mark.closest('[role=row]')!
          const name = row.querySelector('[role=cell]')!.getBoundingClientRect()
          const track = mark.closest('[data-timeline-track]')!.getBoundingClientRect()
          return {
            x: (Math.max(name.right, track.left, box.left) + Math.min(track.right, box.right)) / 2,
            y: (heading.bottom + box.bottom - 20) / 2,
          }
        })
        await page.mouse.move(place.x, place.y)
        const markCenter = async () => {
          const box = (await link.boundingBox())!
          return { x: box.x + box.width / 2, y: box.y + box.height / 2 }
        }
        await page.mouse.wheel(0, (await markCenter()).y - place.y)
        await expect.poll(async () => Math.abs((await markCenter()).y - place.y)).toBeLessThan(2)
        const pan = (await markCenter()).x - place.x
        // scrollIntoView can scroll the overflow-hidden track too. A forward pan
        // first consumes that native offset as the track's scroll range contracts.
        const innerOffset = await link.evaluate(
          (mark) => (mark.closest('[data-timeline-track]') as HTMLElement).scrollLeft,
        )
        const delta = pan + (pan > 0 ? innerOffset : 0)
        if (delta !== 0) {
          const waterfall = page.locator('[data-activity-waterfall]')
          const beforePan = await waterfall.getAttribute('style')
          await page.mouse.wheel(delta, 0)
          await expect.poll(() => waterfall.getAttribute('style')).not.toBe(beforePan)
        }
        // The inner track can retain a native offset when another mark or bar still
        // overflows it. The wheel need not centre this mark to the pixel: it must
        // finish with the whole mark clear of sticky cells, headings and scrollbars.
        await expect
          .poll(() =>
            link.evaluate((mark) => {
              const port = mark.closest('[role=table]')!
              const box = port.getBoundingClientRect()
              const heading = port
                .querySelector('[role=rowgroup]:has([role=columnheader])')!
                .getBoundingClientRect()
              const name = mark
                .closest('[role=row]')!
                .querySelector('[role=cell]')!
                .getBoundingClientRect()
              const track = mark.closest('[data-timeline-track]')!.getBoundingClientRect()
              const markBox = mark.getBoundingClientRect()
              return (
                markBox.left >= Math.max(name.right, track.left, box.left) + 8 &&
                markBox.right <= Math.min(track.right, box.right) - 8 &&
                markBox.top > heading.bottom &&
                markBox.bottom < box.bottom - 20
              )
            }),
          )
          .toBe(true)
        await expect
          .poll(() =>
            link.evaluate((mark) => {
              const box = mark.getBoundingClientRect()
              const hit = document.elementFromPoint(box.x + box.width / 2, box.y + box.height / 2)
              return hit === mark || Boolean(hit && mark.contains(hit))
            }),
          )
          .toBe(true)
        const relativePosition = async () =>
          (await link.boundingBox())!.y - (await trace.boundingBox())!.y
        const top = await relativePosition()
        expect(await trace.evaluate((element) => element.scrollTop)).toBeGreaterThan(0)
        await link.click()
        await page.getByRole('region', { name: 'Activity details', exact: true }).waitFor()
        await observedArrival()
        // The witness describes a tool in the still-open Task, adding a second Run
        // after the tool-saving Run. Reload must retain both live arrivals.
        await expect.poll(counted, { timeout: 10_000 }).toBe(loadedRecords + 2)
        expect(new URL(page.url()).searchParams.get('record')).toBe(selected)
        await shownPayload(page, '299').waitFor()
        // The details take height from the table, which scrolls only as far as keeps the
        // picked mark's row in view, clear of its scroll bar.
        await expect
          .poll(() =>
            link.evaluate((mark) => {
              const port = mark.closest('[role=table]')!
              const bottom = port.getBoundingClientRect().top + port.clientHeight
              return mark.closest('[role=row]')!.getBoundingClientRect().bottom - bottom
            }),
          )
          .toBeLessThan(2)
        const beside = await relativePosition()
        expect(beside).toBeLessThan(top + 2)
        await page.getByRole('button', { name: 'Close details', exact: true }).click()
        await page.waitForURL((url) => !url.searchParams.has('record'))
        // Back must reopen the detail, not find the one still exiting.
        await page
          .getByRole('region', { name: 'Activity details', exact: true })
          .waitFor({ state: 'detached' })
        // Closing the details does not move the mark, within the 2 px the list's reading
        // checks allow.
        await expect
          .poll(async () => Math.abs((await relativePosition()) - beside), { timeout: 10_000 })
          .toBeLessThan(2)
        await page.goBack()
        await page.waitForURL((url) => url.searchParams.get('record') === selected)
        await shownPayload(page, '299').waitFor()
        await page.goForward()
        await page.waitForURL((url) => !url.searchParams.has('record'))
        await page
          .getByRole('region', { name: 'Activity details', exact: true })
          .waitFor({ state: 'hidden' })
        const before = await relativePosition()
        await page.context().setOffline(true)
        await page
          .getByText('Activity is unavailable. Reconnecting…', { exact: true })
          .waitFor({ timeout: 10_000 })
        // Nothing a lost observation showed stays on screen: neither the list nor the waterfall.
        expect(await records().count()).toBe(0)
        expect(await trace.locator('[data-record-key]').count()).toBe(0)
        await page.context().setOffline(false)
        await trace
          .getByRole('link', { name: 'emission #301', exact: true })
          .waitFor({ timeout: 10_000 })
        await expect.poll(relativePosition, { timeout: 10_000 }).toBeCloseTo(before, 0)
        // A reload opens the same waterfall, from the address alone: every record of the
        // Task, and the new Run.
        await page.reload()
        expect(await allRecords()).toBe(loadedRecords + 2)
        // A reload with a record selected brings that record's row into view by itself,
        // though the Run sits in a middle child window of the Task.
        // Observe the initial reveal from before navigation. Earlier windows can insert
        // above it afterwards; sampling only after the dialog opens misses that reveal.
        const revealed = page.waitForFunction(
          ({ selected: recordName, run: runName }) => {
            if (new URL(location.href).searchParams.get('record') !== recordName) return false
            const port = document.querySelector('[role=table][aria-label="Activity records"]')
            const row = port?.querySelector(`[data-record-key="${runName}"]`)
            if (!port || !row) return false
            const [record, viewport] = [row.getBoundingClientRect(), port.getBoundingClientRect()]
            return (
              record.height > 0 && record.y >= viewport.y && record.bottom <= viewport.bottom + 1
            )
          },
          { selected, run },
          { timeout: 10_000 },
        )
        await page.goto(`${page.url()}&record=${encodeURIComponent(selected)}`)
        await page.getByRole('dialog').waitFor()
        // The detail covers a narrow screen; the waterfall under it still places the row.
        await (await revealed).dispose()
        // Earlier records may still load above it afterwards. The row need not keep its exact
        // place while they do: that is an accepted cost of the virtualized waterfall.
      },
    )
  })
})

test('Current Run and tool actions settle live while exact review stays selected for personal and Agent work', async (context) => {
  await withOwnerSession(context, async ({ page, target, actor, step }) => {
    const api = managementClients(actor.accessToken)
    const workspace = await api.workspaces.createWorkspace({
      displayName: 'Live actions',
      requestId: crypto.randomUUID(),
    })
    let calls = 0
    const upstream = await listen(
      context,
      createServer((_request, response) => {
        calls++
        response.writeHead(409, { 'content-type': 'application/json' }).end('{"native":"conflict"}')
      }),
    )
    const id = workspace.name.split('/')[1]
    const document = JSON.parse(
      openApiDocument(
        'Live gate',
        { lookup: { summary: 'Read an item' } },
        { server: upstream.origin },
      ).toString(),
    )
    document.paths['/lookup'].get.parameters = [
      { name: 'marker', in: 'query', required: true, schema: { type: 'string' } },
    ]
    const provider = (
      await addProviderFromFile(page, id, Buffer.from(JSON.stringify(document)), 'liveGate')
    ).slice(1)
    const activityUrl = `/workspaces/${id}/activity`
    /** This Workspace's Approvals destination, named with its pending-approval count. A modal
     * review hides the sidebar from the accessibility tree, so include hidden elements. */
    const approvalsLink = (count: bigint) =>
      page
        .getByRole('navigation', { name: 'Coral', exact: true, includeHidden: true })
        .getByRole('link', {
          name: count
            ? `Approvals. ${count} pending ${count === 1n ? 'approval' : 'approvals'}`
            : 'Approvals',
          exact: true,
          includeHidden: true,
        })
    const catalog = await api.providers.listTools({ parent: provider })
    const tool = catalog.tools[0].name
    const issued = await api.agents.createAgent({
      parent: workspace.name,
      displayName: 'Live worker',
      requestId: crypto.randomUUID(),
    })
    const userToken = await mcpToken(page, id)
    for (const scope of ['personal', 'agent'] as const) {
      await step(`Observe ${scope} action state without dismissing exact review`, async () => {
        await api.policies.updateToolPolicies({
          parent: provider,
          policies: [{ tool, accessState: ToolAccessState.APPROVAL_REQUIRED }],
        })
        const runner = programRunner(page, target, id, {
          accessToken: scope === 'personal' ? userToken : issued.credential,
          waitMs: 1,
          taskIntent: `Live ${scope} gate`,
        })
        const accepted = await runner.exec(
          'try { await coral.providers.liveGate.lookup({marker:"live-logical-arguments"}); } catch (error) { return error.code; }',
        )
        const run = `${workspace.name}/runs/${accepted.structuredContent.run_id}`
        await expect
          .poll(
            async () =>
              (await api.activity.inspectRun({ name: run, pageSize: 1 })).run?.requiresAction,
            { timeout: 10_000 },
          )
          .toBe(true)
        const entries = await api.activity.browseRunEntries({ name: run, pageSize: 25 })
        const invocation = entries.entries.find(
          (entry) => entry.record.case === 'invocation',
        )!.record
        if (invocation.case !== 'invocation') throw new Error('Expected a pending tool')
        const selected = invocation.value.name
        const query = new URLSearchParams({ tree: '1', record: selected })
        query.append('expand', `${workspace.name}/tasks/${runner.taskId()}`)
        query.append('expand', run)
        await page.goto(
          `${scope === 'personal' ? activityUrl : `/${issued.agent!.name.split('/').map(encodeURIComponent).join('/')}`}?${query}`,
        )
        const logical = { marker: 'live-logical-arguments' }
        expect(await shownArguments(page.getByRole('dialog'))).toEqual(logical)
        expect(await page.getByText('needs action', { exact: true }).count()).toBeGreaterThan(0)
        await page.locator('summary').filter({ hasText: 'Add a comment' }).click()
        await page.getByRole('textbox', { name: 'Comment (optional)' }).fill('Keep my review')
        await api.policies.updateToolPolicies({
          parent: provider,
          policies: [{ tool, accessState: ToolAccessState.DISABLED }],
        })
        // The tool stops waiting on you as soon as the policy commits.
        await expect
          .poll(() => page.getByText('needs action', { exact: true }).count(), { timeout: 10_000 })
          .toBe(0)
        // The policy alone ends the parked call at its Run Owner's next periodic
        // precheck, up to 15 s later. An approval from elsewhere wakes the call now,
        // and the Policy Enforcement Point still refuses the disabled Tool.
        const { requests } = await api.activity.inspectInvocation({ name: selected })
        const approval = requests.find(({ request }) => request.case === 'approval')?.request
        if (approval?.case !== 'approval') throw new Error('Expected an approval')
        await api.activity.decideApproval({ name: approval.value, decision: 'approve' })
        await page
          .getByText('Coral failure: tool_disabled', { exact: true })
          .waitFor({ timeout: 10_000 })
        expect(new URL(page.url()).searchParams.get('record')).toBe(selected)
        expect(await page.getByRole('dialog').count()).toBe(1)
        expect(await shownArguments(page.getByRole('dialog'))).toEqual(logical)
        expect(await page.getByRole('button', { name: 'Approve', exact: true }).count()).toBe(0)
      })
      await step(`Find and review concurrent ${scope} actions in Activity`, async () => {
        await api.policies.updateToolPolicies({
          parent: provider,
          policies: [{ tool, accessState: ToolAccessState.APPROVAL_REQUIRED }],
        })
        const runner = programRunner(page, target, id, {
          accessToken: scope === 'personal' ? userToken : issued.credential,
          waitMs: 1,
          taskIntent: `Concurrent ${scope} actions`,
        })
        const accepted = await runner.exec(
          // Long evidence exercises sticky review without relying on expanded diagnostics.
          `return await Promise.allSettled([coral.providers.liveGate.lookup({marker:"${'first '.repeat(240)}"}), coral.providers.liveGate.lookup({marker:"${'second '.repeat(240)}"})]);`,
        )
        const run = `${workspace.name}/runs/${accepted.structuredContent.run_id}`
        await expect
          .poll(
            async () =>
              (await api.activity.inspectRun({ name: run, pageSize: 1 })).run?.actionPage?.actions
                .length,
          )
          .toBe(2)
        // The badge counts this Workspace's approvals on its own Approvals destination.
        await page.goto(`/workspaces/${id}`)
        const workspaceCount = (
          await api.activity.countRequiredActions({ workspace: workspace.name })
        ).approvalCount
        await approvalsLink(workspaceCount).waitFor()
        await page
          .getByRole('navigation', { name: 'Coral', exact: true })
          .getByRole('link', { name: 'Activity', exact: true })
          .click()
        // The Overview embeds the activity reader, so wait for Activity's own breadcrumb.
        await breadcrumb(page, 'Activity').waitFor()
        expect(new URL(page.url()).pathname).toBe(activityUrl)
        if (scope === 'personal') {
          const query = new URLSearchParams({ tree: '1' })
          query.append('expand', `${workspace.name}/tasks/${runner.taskId()}`)
          query.append('expand', run)
          await page.goto(`${activityUrl}?${query}`)
          const table = page.getByRole('table', { name: 'Activity records', exact: true })
          await table.getByRole('link', { name: 'Live gate lookup', exact: true }).first().click()
          await page.getByRole('region', { name: 'Review action', exact: true }).waitFor()
          await page.waitForURL((url) => Boolean(url.searchParams.get('request')))
          await page.getByRole('button', { name: 'Close details', exact: true }).click()
          await page.waitForURL((url) => !url.searchParams.has('record'))
          await table.getByRole('link', { name: 'Call one Tool', exact: true }).click()
          await page.getByRole('region', { name: 'Activity details', exact: true }).waitFor()
          expect(new URL(page.url()).searchParams.get('record')).toBe(run)
          expect(await page.getByRole('button', { name: 'Approve', exact: true }).count()).toBe(0)
          // The Run's own action list opens the review of a call that waits on you.
          await page
            .getByRole('navigation', { name: 'Actions in this run', exact: true })
            .getByRole('link', { name: /^Review / })
            .first()
            .click()
          await page.getByRole('button', { name: 'Approve', exact: true }).waitFor()
          await page.waitForURL((url) =>
            Boolean(url.searchParams.get('record')?.includes('/invocations/')),
          )
        } else {
          // An Owner finds the Agent's request on the Approvals page, then opens it in activity.
          await page.goto(`/workspaces/${id}/approvals`)
          await page
            .getByRole('table', { name: 'Pending approvals', exact: true })
            .getByRole('link', { name: /^Review: / })
            .first()
            .click()
          await page.getByRole('link', { name: 'Open in activity', exact: true }).click()
        }
        await page.getByRole('region', { name: 'Review action', exact: true }).waitFor()
        const history = page.getByRole('table', {
          name: 'Activity records',
          exact: true,
          includeHidden: true,
        })
        // The waterfall of the action's Task holds its Run, and the Run's calls under it.
        await history
          .getByRole('link', { name: 'Call one Tool', exact: true, includeHidden: true })
          .waitFor()
        await history
          .getByRole('link', {
            name: 'Live gate lookup',
            exact: true,
            includeHidden: true,
          })
          .first()
          .waitFor()
        // The call sits one level under its Run; the Task heads the waterfall separately.
        const level = (name: string) =>
          history
            .getByRole('row', { includeHidden: true })
            .filter({ has: page.getByRole('link', { name, exact: true, includeHidden: true }) })
            .first()
            .getAttribute('aria-level')
            .then(Number)
        expect(await level('Live gate lookup')).toBe((await level('Call one Tool')) + 1)
        await page
          .getByRole('dialog', { name: 'Task activity', exact: true, includeHidden: true })
          .getByRole('heading', {
            name: `Concurrent ${scope} actions`,
            exact: true,
            includeHidden: true,
          })
          .waitFor()
        expect(await level('Call one Tool')).toBe(1)
        expect(
          await page.getByText('Outside this workspace or page:', { exact: true }).count(),
        ).toBe(0)
        await page.waitForURL((url) =>
          Boolean(url.searchParams.get('record')?.includes('/invocations/')),
        )
        const selectedTool = new URL(page.url()).searchParams.get('record')!
        const selectedRow = history.locator('[role="row"][aria-selected="true"]')
        expect(await selectedRow.getAttribute('data-record-key')).toBe(selectedTool)
        expect(await selectedRow.getByText('needs action', { exact: true }).count()).toBe(1)
        expect(
          await history
            .locator(`[data-record-key="${run}"]`)
            .getByText('needs action', { exact: true })
            .count(),
        ).toBe(0)
        await page.locator('summary').filter({ hasText: 'Add a comment' }).click()
        const comment = page.getByRole('textbox', { name: 'Comment (optional)' })
        const selectedRequest = new URL(page.url()).searchParams.get('request')
        await comment.fill('Reviewed once')
        // Observe a real subscription emission before deciding. It must not reset the form.
        const arrival = await runner.exec(
          'return await coral.providers.liveGate.lookup({marker:"arrival"});',
        )
        await approvalsLink(workspaceCount + 1n).waitFor()
        await api.activity.cancelActivityRun({
          name: `${workspace.name}/runs/${arrival.structuredContent.run_id}`,
        })
        await approvalsLink(workspaceCount).waitFor()
        expect(await comment.inputValue()).toBe('Reviewed once')
        // The two approvals the Run waits on, read from Coral before you decide.
        const waiting = (
          await api.activity.inspectRun({ name: run, pageSize: 1 })
        ).run!.actionPage!.actions.map(({ request }) => {
          if (request?.request.case !== 'approval') throw new Error('Expected an approval')
          return request.request.value
        })
        expect(waiting).toHaveLength(2)
        expect(waiting).toContain(selectedRequest)
        const [decided, remaining] = await Promise.all(
          [selectedRequest!, waiting.find((name) => name !== selectedRequest)!].map((name) =>
            api.activity.inspectApproval({ name }),
          ),
        )
        expect(decided.invocation).toBe(selectedTool)
        expect(remaining.invocation).not.toBe(selectedTool)
        const before = calls
        await page.getByRole('button', { name: 'Approve', exact: true }).click()
        // Your decision wins, so the review advances to the approval the Run waits on now.
        await page.waitForURL((url) => url.searchParams.get('request') === remaining.name)
        expect(new URL(page.url()).searchParams.get('record')).toBe(remaining.invocation)
        await expect
          .poll(() => selectedRow.getAttribute('data-record-key'))
          .toBe(remaining.invocation)
        await page.getByRole('region', { name: 'Review action', exact: true }).waitFor()
        await page.getByRole('button', { name: 'Approve', exact: true }).waitFor()
        // The decision keeps the exact comment as its Comment fact.
        const approved = await api.activity.inspectApproval({ name: decided.name })
        expect(approved.state).toBe('approved')
        expect(approved.comment).toBe('Reviewed once')
        await page.setViewportSize({ width: 1440, height: 900 })
        await page.getByRole('button', { name: 'Decline', exact: true }).click()
        await expect
          .poll(async () => (await api.activity.inspectApproval({ name: remaining.name })).state)
          .toBe('declined')
        await expect.poll(() => calls).toBe(before + 1)
        await expect
          .poll(
            async () =>
              (await api.activity.browseRequiredActions({ workspace: workspace.name })).actionCount,
          )
          .toBe(0n)
        // The live page settles: nothing waits on you, and no review offers a decision.
        await approvalsLink(0n).waitFor()
        await expect
          .poll(() => page.getByRole('button', { name: 'Approve', exact: true }).count())
          .toBe(0)
        // Each settled review, opened on its own, shows its decision. Without a decision of
        // yours there, the review stays where you opened it. Only the approval carries the
        // exact comment, once, as its Comment fact.
        for (const [approval, label, comments] of [
          [decided, 'Approved', 1],
          [remaining, 'Declined', 0],
        ] as const) {
          const review = new URLSearchParams({
            tree: '1',
            record: approval.invocation,
            request: approval.name,
          })
          review.append('expand', `${workspace.name}/tasks/${runner.taskId()}`)
          review.append('expand', run)
          await page.goto(`${activityUrl}?${review}`)
          const dialog = page.getByRole('dialog')
          await dialog.getByText(label, { exact: true }).waitFor()
          expect(new URL(page.url()).searchParams.get('request')).toBe(approval.name)
          expect(new URL(page.url()).searchParams.get('record')).toBe(approval.invocation)
          expect(await selectedRow.getAttribute('data-record-key')).toBe(approval.invocation)
          expect(await page.getByRole('button', { name: 'Approve', exact: true }).count()).toBe(0)
          const commentFact = dialog
            .locator('dl > div')
            .filter({ has: page.locator('dt', { hasText: /^Comment$/ }) })
            .locator('dd', { hasText: /^Reviewed once$/ })
          await expect.poll(() => commentFact.count()).toBe(comments)
          expect(await dialog.getByText('Reviewed once', { exact: true }).count()).toBe(comments)
        }
        expect(
          await page.getByRole('table', { name: 'Activity records', includeHidden: true }).count(),
        ).toBe(1)
        expect(await page.getByRole('button', { name: 'Approve', exact: true }).count()).toBe(0)
        const ended = await observeRun(runner, accepted)
        expect(ended.update.state).toBe('succeeded')
        await page.setViewportSize({ width: 390, height: 844 })
        expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(
          true,
        )
        await page.setViewportSize({ width: 1440, height: 900 })
      })
    }
  })
})

test('Navigation never restores revoked workspace summaries while observation is stalled', async (context) => {
  const { owner, alice } = await createActors(context)
  const ownerApi = managementClients(owner.accessToken)
  const api = managementClients(alice.accessToken)
  const privateWorkspace = await api.workspaces.createWorkspace({
    displayName: 'Revoked activity',
    requestId: crypto.randomUUID(),
  })
  const availableWorkspace = await api.workspaces.createWorkspace({
    displayName: 'Available activity',
    requestId: crypto.randomUUID(),
  })
  await joinAsOwner(ownerApi, privateWorkspace.name, owner.userId)
  await withBrowserSession(
    context,
    async ({ page, target, step }) => {
      const privateRunner = programRunner(page, target, privateWorkspace.name.split('/')[1], {
        taskIntent: 'Revoked private goal',
      })
      const availableRunner = programRunner(page, target, availableWorkspace.name.split('/')[1], {
        taskIntent: 'Available personal goal',
      })
      await observeRun(privateRunner, await privateRunner.exec('return "private";'))
      await observeRun(availableRunner, await availableRunner.exec('return "available";'))
      let resume!: () => void
      const stalled = new Promise<void>((resolve) => {
        resume = resolve
      })
      // Delay transport only. Both the initial and navigation loaders use real current authority.
      await page.route('**/activity/observe', async (route) => {
        await stalled
        await route.continue().catch(() => {
          /* Navigation can cancel a held observation. */
        })
      })
      try {
        await step('Read the workspace before the first observation response', async () => {
          await page.goto(`/${privateWorkspace.name}/activity`)
          await page
            .getByRole('table', { name: 'Tasks and runs', exact: true })
            .getByRole('link', { name: 'Revoked private goal', exact: true })
            .waitFor()
          expect(
            await page.getByRole('link', { name: 'Available personal goal', exact: true }).count(),
          ).toBe(0)
        })
        await step('Reauthorize navigation after losing the workspace', async () => {
          const membership = await ownerApi.memberships.getWorkspaceMembership({
            name: `${privateWorkspace.name}/memberships/${alice.userId}`,
          })
          await ownerApi.memberships.deleteWorkspaceMembership({
            name: membership.name,
            etag: membership.etag,
          })
          // The stalled observation still shows the old row; navigating must not restore it.
          await page
            .getByRole('table', { name: 'Tasks and runs', exact: true })
            .getByRole('link', { name: 'Revoked private goal', exact: true })
            .click()
          await page.waitForURL((url) => url.searchParams.has('record'))
          await expect
            .poll(() =>
              page
                .getByRole('link', {
                  name: 'Revoked private goal',
                  exact: true,
                  includeHidden: true,
                })
                .count(),
            )
            .toBe(0)
          expect(
            await page
              .getByRole('navigation', { name: 'Coral', exact: true })
              .getByRole('button', { name: 'Revoked activity', exact: true })
              .count(),
          ).toBe(0)
        })
        await step('Keep the other workspace available', async () => {
          await page.goto(`/${availableWorkspace.name}/activity`)
          await page
            .getByRole('link', { name: 'Available personal goal', exact: true })
            .first()
            .waitFor()
          expect(
            await page
              .getByRole('link', { name: 'Revoked private goal', exact: true, includeHidden: true })
              .count(),
          ).toBe(0)
          expect(
            await page
              .getByRole('table', { name: 'Tasks and runs', includeHidden: true })
              .locator('[data-record-key]')
              .count(),
          ).toBe(1)
        })
      } finally {
        resume()
        await page.unrouteAll({ behavior: 'wait' })
      }
    },
    { actor: alice.label, storageState: alice.storageState },
  )
})

test('Live authority loss conceals Agent history and exact snapshots without granting Agent browsing', async (context) => {
  const { owner, alice } = await createActors(context)
  const ownerApi = managementClients(owner.accessToken)
  const api = managementClients(alice.accessToken)
  const workspace = await api.workspaces.createWorkspace({
    displayName: 'Live authority',
    requestId: crypto.randomUUID(),
  })
  await joinAsOwner(ownerApi, workspace.name, owner.userId)
  const issued = await api.agents.createAgent({
    parent: workspace.name,
    displayName: 'Private worker',
    requestId: crypto.randomUUID(),
  })
  await withBrowserSession(
    context,
    async ({ page, target, step }) => {
      const runner = programRunner(page, target, workspace.name.split('/')[1], {
        accessToken: issued.credential,
        taskIntent: 'Agent-only goal',
      })
      const observed = await observeRun(runner, await runner.exec('return "live-private-source";'))
      const run = `${workspace.name}/runs/${observed.update.run_id}`
      await step('Observe Agent work as its effective Workspace Owner', async () => {
        await page.goto(
          `/${issued.agent!.name.split('/').map(encodeURIComponent).join('/')}?record=${encodeURIComponent(run)}`,
        )
        await page.locator('pre').filter({ hasText: 'live-private-source' }).first().waitFor()
        await expect(
          managementClients(issued.credential).activity.browseActivityRoots({
            scope: { workspace: workspace.name, agent: issued.agent!.name },
          }),
        ).rejects.toBeDefined()
        await page.context().setOffline(true)
        await page
          .getByText('Activity is unavailable. Reconnecting…', { exact: true })
          .waitFor({ timeout: 10_000 })
        expect(await page.locator('pre').filter({ hasText: 'live-private-source' }).count()).toBe(0)
        await page.context().setOffline(false)
        await page
          .locator('pre')
          .filter({ hasText: 'live-private-source' })
          .first()
          .waitFor({ timeout: 10_000 })
        expect(new URL(page.url()).searchParams.get('record')).toBe(run)
      })
      await step(
        'Demotion removes rows, exact source and surrounding Agent management without a reload',
        async () => {
          const membership = await ownerApi.memberships.getWorkspaceMembership({
            name: `${workspace.name}/memberships/${alice.userId}`,
          })
          await ownerApi.memberships.updateWorkspaceMembership({
            membership: {
              name: membership.name,
              etag: membership.etag,
              role: WorkspaceRole.MEMBER,
            },
            updateMask: { paths: ['role'] },
          })
          await page.getByText('You cannot inspect this agent', { exact: true }).waitFor()
          await expect
            .poll(() => page.locator('pre').filter({ hasText: 'live-private-source' }).count())
            .toBe(0)
          expect(await page.getByText('Agent-only goal', { exact: true }).count()).toBe(0)
          expect(
            await page.getByRole('heading', { name: 'Private worker', exact: true }).count(),
          ).toBe(0)
          expect(
            await page
              .getByRole('table', { name: 'Activity records', includeHidden: true })
              .locator('[data-record-key]')
              .count(),
          ).toBe(0)
          await page.getByText('This history is unavailable.', { exact: true }).waitFor()
        },
      )
    },
    { actor: alice.label, storageState: alice.storageState },
  )
})

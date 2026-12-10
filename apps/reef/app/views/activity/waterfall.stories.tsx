import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub, useLocation } from 'react-router'
import { useCallback, useEffect, useMemo, useState } from 'react'
import { expect, userEvent, waitFor, within } from 'storybook/test'
import {
  absorbPage,
  nextTraceRequest,
  openTrace,
  receiveTrace,
  traceQuery,
  type ActivityTraceStore,
} from '@/lib/activity-trace'
import type { ActivityTraceReader } from '@/lib/activity-trace-reader'
import { coral } from '@/lib/activity-trace.test-support'
import { PageLayout } from '@/wax/components/page-layout'
import { visuallyHidden } from '@/wax/components/visually-hidden.css'
import { trail } from '@/views/management/layout'
import { click, hover, press, resizeViewport } from '@/wax/storybook/browser'
import { Activity } from './activity'
import { ProviderMarksContext } from './call-tool'
import { ActionReviewSession } from '../actions/review'
import { workspace } from './fixtures'
import { freezeStoryClock, storyNow } from './story-clock'
import {
  T0,
  traceCall,
  traceEvent,
  tracePage,
  traceRun,
  traceStore,
  traceTask,
  traceTool,
} from './trace-fixtures'
import type { ActivityPage, ActivityRow } from './types'
import { settledDrawer } from './drawer.story-support'

const task = traceTask()
const linear = { provider: `${workspace}/providers/linear` }

/** A Task of one search and one Run that made two calls, logged once and emitted once. */
function shortChildren() {
  const run = traceRun('short', 2_000, 9_000, { contextImpactBytes: '-4180' })
  return {
    [task.name]: [traceTool('search', 'search', 200, 900), run],
    [run.name]: [
      traceEvent(run, 1, 2_000, 'run.started'),
      traceCall(run, 'list', [2_300, 2_300, 4_800], {
        ...linear,
        contextImpactBytes: '-3200',
      }),
      traceEvent(run, 2, 5_000, 'program.logged', '40'),
      traceCall(run, 'get', [5_200, 5_200, 7_900], {
        ...linear,
        callPath: 'coral.providers.linear.getIssue',
        contextImpactBytes: '-1500',
      }),
      traceEvent(run, 3, 8_400, 'program.emitted', '180'),
      traceEvent(run, 4, 9_000, 'run.ended', '300'),
    ],
  }
}

const meta = {
  title: 'Activity/Waterfall',
  component: Activity,
  parameters: { layout: 'fullscreen', chromatic: { viewports: [390, 1440] } },
  decorators: [
    (Story, context) => {
      const Stub = createRoutesStub([
        {
          path: '*',
          Component: () => (
            <ActionReviewSession>
              <Story />
            </ActionReviewSession>
          ),
        },
      ])
      return (
        <div style={{ height: '100vh', display: 'flex', flexDirection: 'column' }}>
          <PageLayout variant="split" breadcrumbs={trail([], 'Activity')}>
            <Stub
              initialEntries={[
                context.parameters.initialEntry ?? '/workspaces/finance/activity?tree=1',
              ]}
            />
          </PageLayout>
        </div>
      )
    },
  ],
} satisfies Meta<typeof Activity>
export default meta
type Story = StoryObj<typeof meta>

const records = (canvasElement: HTMLElement) =>
  within(canvasElement.ownerDocument.body).findByRole('table', { name: 'Activity records' })
/** The words that state the range of time the axis shows. */
const range = (canvasElement: HTMLElement) =>
  within(
    within(canvasElement.ownerDocument.body).getByRole('group', { name: 'Timeline controls' }),
  ).getByText(/UTC/)
const rowNames = (table: HTMLElement) =>
  within(table)
    .getAllByRole('row')
    .slice(1)
    .map((row) => row.querySelector('[data-record-link]')?.textContent)

/** The parts of the time breakdown, by name. */
const timeParts = (canvasElement: HTMLElement) =>
  within(within(canvasElement.ownerDocument.body).getByRole('list', { name: 'Time by part' }))
    .getAllByRole('listitem')
    .map((item) => item.children[1]?.firstElementChild?.textContent)
/** The most the header's own 16px, its rule and the waterfall's gap leave above the controls. */
const headerGap = 32
/**
 * How far below the chart the timeline controls start, without a blank band between them.
 */
const gapUnderBreakdown = (canvasElement: HTMLElement) => {
  const canvas = within(canvasElement.ownerDocument.body)
  const parts = canvas.getByRole('group', { name: 'Time breakdown chart' }).getBoundingClientRect()
  const controls = canvas.getByRole('group', { name: 'Timeline controls' }).getBoundingClientRect()
  return controls.top - parts.bottom
}

/**
 * Whether the breakdown says that work is in progress. A note that went keeps its place
 * unseen, so no screen reader reads it.
 */
const inProgress = (canvasElement: HTMLElement) => {
  const notes = within(canvasElement.ownerDocument.body).queryAllByText(
    'Work is in progress. These values change.',
  )
  for (const note of notes)
    if (note.getAttribute('role') !== 'status') {
      expect(note).not.toBeVisible()
      expect(note).toHaveAttribute('aria-hidden', 'true')
    }
  return notes.some((note) => note.getAttribute('role') === 'status')
}
/** Whether the breakdown waits for its values. */
const busy = (canvasElement: HTMLElement) =>
  within(canvasElement.ownerDocument.body)
    .getByRole('list', { name: 'Time by part' })
    .getAttribute('aria-busy') === 'true'
/** How far below the Task's facts, the last of its header where it stacks, the controls start. */
const gapUnderTaskFacts = (canvasElement: HTMLElement) => {
  const canvas = within(canvasElement.ownerDocument.body)
  const facts = canvas.getByRole('region', { name: 'Task' }).getBoundingClientRect()
  const controls = canvas.getByRole('group', { name: 'Timeline controls' }).getBoundingClientRect()
  return controls.top - facts.bottom
}

/** A short root: every record on its own row, and the Run's log and emission as marks. */
export const ShortTask: Story = {
  args: { page: tracePage(task, shortChildren()) },
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    const canvas = within(canvasElement.ownerDocument.body)
    const table = await records(canvasElement)
    // The marks always show: with nothing selected, the log and the emission are on the
    // track, and no control of the axis hides them.
    await expect(within(table).getByRole('link', { name: 'log #2' })).toBeVisible()
    await expect(within(table).getByRole('link', { name: 'emission #3' })).toBeVisible()
    await expect(
      within(canvas.getByRole('group', { name: 'Timeline controls' })).queryByRole('button', {
        name: 'Marks',
      }),
    ).toBeNull()
    // The range label states the range the axis shows.
    await expect(range(canvasElement)).toHaveTextContent('14:00:00.000 – 14:01:00.000 UTC')
    // The breakdown groups the whole root, including search outside a Run.
    await expect(timeParts(canvasElement)).toEqual(['Programs', 'Provider calls', 'Outside Coral'])
    // Each part reads as its value, with what it measures; no title replaces them.
    for (const item of within(canvas.getByRole('list', { name: 'Time by part' })).getAllByRole(
      'listitem',
    ))
      await expect(item).toHaveAccessibleName('')
    const model = canvas.getByText('Outside Coral').closest('li')!
    await expect(model).toHaveTextContent(/^Outside Coral\S+/)
    // Each part is one row: its icon, name and value side by side, its values in one column.
    const [icon, label, value] = [...model.children].map((cell) => cell.getBoundingClientRect())
    await expect(Math.abs(label!.top - value!.top)).toBeLessThan(4)
    await expect(value!.left).toBeGreaterThan(label!.right)
    await expect(label!.left).toBeGreaterThan(icon!.right)
    const ends = [...canvas.getByRole('list', { name: 'Time by part' }).children].map(
      (item) => item.children[2]!.getBoundingClientRect().right,
    )
    await expect(new Set(ends).size).toBe(1)
    await expect(gapUnderBreakdown(canvasElement)).toBeLessThan(headerGap)
    // The breakdown and the facts keep their room under the Task's name (#3717 feedback).
    const name = canvas.getByRole('heading', { name: task.intent, level: 2 }).closest('header')!
    const chart = canvas.getByRole('group', { name: 'Time breakdown chart' })
    await expect(
      chart.getBoundingClientRect().top - name.getBoundingClientRect().bottom,
    ).toBeCloseTo(16, 0)
    // The parts and the facts sit centred on the ring beside them (#3717 feedback).
    const middle = (first: Element, last: Element = first) =>
      (first.getBoundingClientRect().top + last.getBoundingClientRect().bottom) / 2
    const items = within(chart).getAllByRole('listitem')
    await expect(Math.abs(middle(items[0]!, items.at(-1)) - middle(chart))).toBeLessThan(2)
    await expect(
      Math.abs(middle(canvas.getByRole('region', { name: 'Task' })) - middle(chart)),
    ).toBeLessThan(2)
    // On a wide screen the facts stop at a width that still reads as a column.
    await resizeViewport(1920, 900)
    const facts = canvas.getByRole('region', { name: 'Task' })
    await waitFor(() => expect(facts.getBoundingClientRect().width).toBeLessThanOrEqual(640))
    await resizeViewport(1440, 900)
    // The overview says in words what its lines draw: the top-level Run and the search, not
    // the Run's nested calls. The whole trace has loaded, so the count is not qualified.
    await expect(
      canvas.getByRole('slider', { name: 'Visible time range' }),
      // Then, in Call time, what its shaded bands mean.
    ).toHaveAccessibleDescription(
      /^1 run and 1 other top-level record\. Call time compresses long gaps/,
    )
  },
}

/** Every part of a record's row opens one summary, including a pinned group heading. */
export const RowSummaries: Story = {
  args: { page: tracePage(task, shortChildren()) },
  render: function Render(args) {
    const { search } = useLocation()
    return (
      <>
        <Activity {...args} />
        <output className={visuallyHidden} aria-label="Selected record route">
          {new URLSearchParams(search).get('record')}
        </output>
      </>
    )
  },
  decorators: [
    (Story) => (
      <ProviderMarksContext value={[{ callRoot: 'coral.providers.linear', displayName: 'Linear' }]}>
        <Story />
      </ProviderMarksContext>
    ),
  ],
  play: async ({ canvasElement }) => {
    if (!(await resizeViewport(1440, 900))) return
    const table = await records(canvasElement)
    const row = table.querySelector<HTMLElement>('[data-record-key$="/invocations/list"]')!
    const body = within(canvasElement.ownerDocument.body)
    // The drawer's heading has no summary of its own. Moving the pointer to the middle of
    // the page would land on another row of the drawer.
    const leaveRows = () => hover(body.getByRole('heading', { name: task.intent }))
    const nameMidpoint = (record: HTMLElement) => {
      const name = within(record).getAllByRole('cell')[0]!.getBoundingClientRect()
      return name.left + name.width / 2
    }
    for (const cell of within(row).getAllByRole('cell')) {
      await hover(cell)
      const tooltip = await waitFor(() => {
        const open = body.getByRole('tooltip')
        expect(open).toBeVisible()
        expect(open).toHaveTextContent('listIssues')
        return open
      })
      // The open summary describes its row after the row's exact status.
      const status = row.getAttribute('aria-description')!.replace(/[.*+?^$()|[\]\\{}]/g, '\\$&')
      await waitFor(() =>
        expect(row).toHaveAccessibleDescription(new RegExp(`^${status} .*listIssues`)),
      )
      await expect(tooltip).toHaveTextContent('Run short')
      await expect(tooltip).not.toHaveTextContent(task.intent)
      await expect(tooltip).toHaveTextContent('completed')
      await expect(tooltip).toHaveTextContent('−3.2 kB')
      await expect(tooltip).toHaveTextContent('2.5s')
      await expect(tooltip).not.toHaveTextContent('Admitted')
      await expect(tooltip.querySelector('dl')).toHaveStyle({ display: 'grid' })
      await waitFor(() =>
        expect(Math.abs(tooltip.getBoundingClientRect().left - nameMidpoint(row))).toBeLessThan(16),
      )
      await expect(row.querySelector('[title]:not([title=""])')).toBeNull()
      await leaveRows()
      await waitFor(() => expect(body.queryByRole('tooltip')).not.toBeInTheDocument())
    }
    // A heading owns the same summary, not its entire group's descendant rows.
    const heading = table.querySelector<HTMLElement>('[data-record-key$="/runs/short"]')!
    await hover(within(heading).getAllByRole('cell')[2]!)
    await waitFor(() => expect(body.getByRole('tooltip')).toHaveTextContent('Run short'))
    await waitFor(() =>
      expect(
        Math.abs(body.getByRole('tooltip').getBoundingClientRect().left - nameMidpoint(heading)),
      ).toBeLessThan(16),
    )
    await leaveRows()
    await waitFor(() => expect(body.queryByRole('tooltip')).not.toBeInTheDocument())
    const roots = within(canvasElement.ownerDocument.body).getByRole('table', {
      name: 'Tasks and runs',
    })
    const taskRow = roots.querySelector<HTMLElement>('[data-record-key]')!
    await hover(within(taskRow).getAllByRole('cell')[0]!)
    await waitFor(() => expect(body.getByRole('tooltip')).toHaveTextContent(task.intent))
    await expect(body.getByRole('tooltip')).toHaveTextContent(
      '2026-09-18 · 14:00:00 – 14:01:00 UTC',
    )
    // Under the drawer only the start of a row of the list shows, so its summary hangs
    // there, clear of the drawer (#3717).
    await waitFor(() =>
      expect(
        Math.abs(
          body.getByRole('tooltip').getBoundingClientRect().left -
            within(taskRow).getAllByRole('cell')[0]!.getBoundingClientRect().left,
        ),
      ).toBeLessThan(16),
    )
    await leaveRows()
    await waitFor(() => expect(body.queryByRole('tooltip')).not.toBeInTheDocument())
    // Opening a summary does not add a Tab stop or intercept a row's existing action.
    expect(row.tabIndex).toBe(-1)
    await click(within(row).getAllByRole('cell')[2]!)
    // This static fixture does not reload selected evidence; observe its actual route instead.
    await waitFor(() =>
      expect(
        within(canvasElement.ownerDocument.body).getByRole('status', {
          name: 'Selected record route',
        }),
      ).toHaveTextContent(row.dataset.recordKey!),
    )
  },
}

/** All four arrows keep the waterfall's existing table-owned keyboard cursor. */
export const KeyboardRowNavigation: Story = {
  ...RowSummaries,
  parameters: { chromatic: { disableSnapshot: true } },
  play: async ({ canvasElement }) => {
    if (!(await resizeViewport(1440, 900))) return
    const table = await records(canvasElement)
    const first = table.querySelector<HTMLElement>('[data-record-key$="/interactions/search"]')!
    const run = table.querySelector<HTMLElement>('[data-record-key$="/runs/short"]')!
    const cursorOn = async (row: HTMLElement) => {
      await waitFor(() => expect(row).toHaveAttribute('data-active', 'true'))
      await expect(table).toHaveFocus()
    }
    table.focus()
    await press('{ArrowDown}')
    await cursorOn(first)
    // A row is programmatically focusable for its summary. A key still returns
    // ownership to the table, including after a hot update of the old focus code.
    first.focus({ preventScroll: true })
    await press('{ArrowRight}')
    await cursorOn(run)
    await press('{ArrowLeft}')
    await cursorOn(first)
    await press('{ArrowDown}')
    await cursorOn(run)
    await press('{ArrowUp}')
    await cursorOn(first)
  },
}

/**
 * Three Runs minutes apart. Call time folds the gaps; Wall time shows them to scale. No
 * marker or row stands for a gap: the axis only spends less width on it.
 */
export const LongWithGaps: Story = {
  args: {
    page: (() => {
      const long = traceTask({
        endedAt: new Date(T0 + 1_500_000).toISOString(),
      })
      const runs = [0, 600_000, 1_400_000].map((start, index) =>
        traceRun(`gap-${index}`, start + 1_000, start + 9_000),
      )
      return tracePage(long, {
        [long.name]: runs,
        ...Object.fromEntries(
          runs.map((run, index) => [
            run.name,
            [
              traceCall(
                run,
                `gap-call-${index}`,
                [index * 600_000 + 2_000, index * 600_000 + 2_000, index * 600_000 + 8_000],
                linear,
              ),
            ],
          ]),
        ),
      })
    })(),
  },
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    const canvas = within(canvasElement.ownerDocument.body)
    const grid = await records(canvasElement)
    await expect(canvas.getByRole('radio', { name: 'Call time' })).toBeChecked()
    const slider = canvas.getByRole('slider', { name: 'Visible time range' })
    const minimap = slider.parentElement!
    const header = canvas.getByRole('columnheader', { name: 'Timeline' })
    /** Where the last Run's bar starts, as a share of its track. */
    const lastStart = () => {
      const run = [...grid.querySelectorAll('[data-record-key*="/runs/"]')].at(-1)!
      const bar = run.querySelector('[data-timeline-bar]:not([data-timeline-bar="wait"])')!
      const track = bar.closest('[data-timeline-track]')!.getBoundingClientRect()
      return (bar.getBoundingClientRect().left - track.left) / track.width
    }
    // Call time folds the gaps: the last Run starts well before where the clock puts it.
    await waitFor(() => expect(lastStart()).toBeLessThan(0.8))
    const folded = lastStart()
    // No marker stands for a folded gap, on the axis or the strip, and no row under them.
    expect(canvasElement.ownerDocument.body.querySelectorAll('[data-timeline-fold]')).toHaveLength(
      0,
    )
    expect(within(minimap).queryAllByRole('img', { name: /compressed$/ })).toHaveLength(0)
    expect(within(header).queryAllByRole('img', { name: /compressed$/ })).toHaveLength(0)
    expect(within(grid).queryByText(/No recorded activity/)).not.toBeInTheDocument()
    for (const row of within(grid).getAllByRole('row').slice(1))
      expect(row).toHaveAttribute('data-record-key')
    // The strip says that the axis folds the gaps, and promises no marker for them.
    const description = document.getElementById(slider.getAttribute('aria-describedby')!)
    expect(description).toHaveTextContent('Call time compresses long gaps between records.')
    expect(description).not.toHaveTextContent(/marker/i)
    expect(
      canvas.queryByText('Call time compresses long gaps between records.', { exact: true }),
    ).not.toBeInTheDocument()
    await expect(range(canvasElement)).not.toHaveTextContent(/gaps? compressed/)
    // The compressed axis still states the true range.
    await expect(range(canvasElement)).toHaveTextContent('14:00:00.000 – 14:25:00.000 UTC')
    // The same three groups show even without search or describe evidence.
    await expect(timeParts(canvasElement)).toEqual(['Programs', 'Provider calls', 'Outside Coral'])
    await expect(gapUnderBreakdown(canvasElement)).toBeLessThan(headerGap)
    await userEvent.click(canvas.getByRole('radio', { name: 'Wall time' }))
    // Wall time draws the gaps to scale: the last Run starts at its share of the clock.
    await waitFor(() => expect(lastStart()).toBeGreaterThan(folded + 0.1))
    expect(Math.abs(lastStart() - 1_401 / 1_500)).toBeLessThan(0.02)
    await expect(range(canvasElement)).not.toHaveTextContent(/compressed/)
    // A closed Run keeps its toggle and its label where an open Run beside it has them.
    const table = await records(canvasElement)
    // Each Run is named by who asked for it.
    const run = (index: number) => {
      const link = within(table).getAllByRole('link', { name: 'you' })[index]!
      return { link, row: within(link.closest<HTMLElement>('[role=row]')!) }
    }
    await userEvent.click(run(1).row.getByRole('button', { name: 'Collapse record' }))
    const left = (element: Element) => element.getBoundingClientRect().left
    await expect(left(run(1).row.getByRole('button', { name: 'Expand record' }))).toBe(
      left(run(0).row.getByRole('button', { name: 'Collapse record' })),
    )
    await expect(left(run(1).link)).toBe(left(run(0).link))
  },
}

/** One Run with hundreds of calls, some at the same time. */
export const ManyCalls: Story = {
  args: {
    page: (() => {
      const run = traceRun('many', 500, 62_000)
      return tracePage(traceTask({ endedAt: new Date(T0 + 63_000).toISOString() }), {
        [task.name]: [run],
        [run.name]: Array.from({ length: 300 }, (_, index) =>
          traceCall(
            run,
            `many-${index}`,
            [
              1_000 + index * 200,
              1_000 + index * 200,
              1_000 + index * 200 + 150 + (index % 7) * 90,
            ],
            linear,
          ),
        ),
      })
    })(),
  },
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    const table = await records(canvasElement)
    // Only the rows near the viewport mount, not all 300 calls at once.
    const mounted = within(table).getAllByRole('row').length
    expect(mounted).toBeGreaterThan(5)
    expect(mounted).toBeLessThan(80)
    // Collapsing the Run hides its calls.
    await userEvent.click(within(table).getByRole('button', { name: 'Collapse record' }))
    await waitFor(() => expect(within(table).getAllByRole('row')).toHaveLength(2))
  },
}

/**
 * `runs` Runs under the Task, each with `calls` calls to a private tool that each made one
 * call of its own: groups three deep under the root.
 */
function nestedPage(runs: number, calls: number) {
  const children: Record<string, ActivityRow[]> = {}
  const tops = Array.from({ length: runs }, (_, r) => {
    const from = 1_000 + r * (calls * 400 + 1_000)
    const run = traceRun(`nested-${r}`, from, from + calls * 400 + 500, { intent: `Batch ${r}` })
    children[run.name] = Array.from({ length: calls }, (__, c) => {
      const at = from + 100 + c * 400
      const call = traceCall(run, `nested-${r}-collect-${c}`, [at, at, at + 300], {
        toolKind: 'private',
        provider: '',
        tool: 'collectIssues',
        callPath: `coral.private.collect${r}x${c}`,
      })
      children[call.name] = [
        traceCall(run, `nested-${r}-list-${c}`, [at + 50, at + 50, at + 250], {
          callPath: `coral.providers.linear.list${r}x${c}`,
          parent: { invocation: call.name, callPath: call.callPath, toolKind: 'private' },
        }),
      ]
      return call
    })
    return run
  })
  const end = 2_000 + runs * (calls * 400 + 1_000)
  const root = traceTask({ endedAt: new Date(T0 + end).toISOString() })
  return tracePage(root, {
    [root.name]: [traceTool('first', 'search', 0, 500), ...tops],
    ...children,
  })
}

/** Finds the waterfall and the two buttons that open or close every group in it. */
async function foldControls(canvasElement: HTMLElement) {
  const canvas = within(canvasElement.ownerDocument.body)
  const table = await records(canvasElement)
  const group = canvas.getByRole('group', { name: 'Records' })
  return {
    table,
    expandAll: within(group).getByRole('button', { name: 'Expand all records' }),
    collapseAll: within(group).getByRole('button', { name: 'Collapse all records' }),
    /** The row of a record, by its id, while it is mounted. */
    row: (id: string) =>
      table.querySelector<HTMLElement>(`[data-record-key$="/${id}"]`) ?? undefined,
  }
}

/**
 * Expand all and Collapse all, under the strip: they open or close every group the
 * waterfall holds at once, also the groups a collapsed record hides.
 */
export const ExpandAndCollapseAll: Story = {
  args: { page: nestedPage(2, 1) },
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    const { table, expandAll, collapseAll, row } = await foldControls(canvasElement)
    const toggle = (id: string, name: 'Collapse record' | 'Expand record') =>
      userEvent.click(within(row(id)!).getByRole('button', { name }))
    // They sit under the strip and above the table, one after the other.
    const strip = within(canvasElement.ownerDocument.body).getByRole('slider', {
      name: 'Visible time range',
    })
    const [plus, minus] = [expandAll, collapseAll].map((button) => button.getBoundingClientRect())
    expect(plus.top).toBeGreaterThanOrEqual(strip.getBoundingClientRect().bottom)
    expect(plus.bottom).toBeLessThanOrEqual(table.getBoundingClientRect().top + 1)
    expect(plus.right).toBeLessThanOrEqual(minus.left)
    // Every group is open: there is nothing to expand.
    await waitFor(() => expect(row('nested-1-list-0')).toBeDefined())
    expect(expandAll).toHaveAttribute('aria-disabled', 'true')
    expect(collapseAll).not.toHaveAttribute('aria-disabled')

    // A nested call collapsed first, then the Run around it: Expand all opens both.
    await toggle('nested-0-collect-0', 'Collapse record')
    await waitFor(() => expect(row('nested-0-list-0')).toBeUndefined())
    await toggle('nested-0', 'Collapse record')
    await waitFor(() => expect(row('nested-0-collect-0')).toBeUndefined())
    expect(expandAll).not.toHaveAttribute('aria-disabled')
    await userEvent.click(expandAll)
    await waitFor(() => expect(row('nested-0-list-0')).toBeDefined())
    expect(within(table).queryAllByRole('button', { name: 'Expand record' })).toHaveLength(0)
    expect(expandAll).toHaveAttribute('aria-disabled', 'true')
    // The button keeps focus when it has no more work, so the keys stay where they were.
    await expect(expandAll).toHaveFocus()

    // Collapse all closes every group, the nested ones too. The Task stays open: its
    // search and Runs keep their rows.
    await userEvent.click(collapseAll)
    await waitFor(() => expect(row('nested-0-collect-0')).toBeUndefined())
    expect(
      within(table)
        .getAllByRole('row')
        .slice(1)
        .map((each) => each.dataset.recordKey),
    ).toEqual([
      expect.stringMatching(/\/interactions\/first$/),
      expect.stringMatching(/\/runs\/nested-0$/),
      expect.stringMatching(/\/runs\/nested-1$/),
    ])
    expect(within(table).queryAllByRole('button', { name: 'Collapse record' })).toHaveLength(0)
    expect(collapseAll).toHaveAttribute('aria-disabled', 'true')
    await expect(collapseAll).toHaveFocus()
    // A Run you open again shows its calls collapsed, as Collapse all left them.
    await toggle('nested-1', 'Expand record')
    await waitFor(() => expect(row('nested-1-collect-0')).toBeDefined())
    expect(
      within(row('nested-1-collect-0')!).getByRole('button', { name: 'Expand record' }),
    ).toBeInTheDocument()
    expect(row('nested-1-list-0')).toBeUndefined()
    await userEvent.click(expandAll)
    await waitFor(() => expect(row('nested-1-list-0')).toBeDefined())
    expect(row('nested-0-list-0')).toBeDefined()
  },
}

/**
 * The same buttons on a long Run, whose rows mount only near the view: they act on every
 * group, mounted or not.
 */
export const ExpandAndCollapseAllLong: Story = {
  args: { page: nestedPage(1, 60) },
  parameters: { chromatic: { disableSnapshot: true } },
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    const { table, expandAll, collapseAll, row } = await foldControls(canvasElement)
    const last = 'nested-0-list-59'
    // Only the rows near the view mount.
    await waitFor(() => expect(row('nested-0-collect-0')).toBeDefined())
    expect(row(last)).toBeUndefined()
    // Collapse the last call, out at the end of the Run, then the Run itself.
    const toEnd = async (id: string) => {
      await waitFor(() => {
        table.scrollTop = table.scrollHeight
        expect(row(id)).toBeDefined()
      })
    }
    await toEnd('nested-0-collect-59')
    await userEvent.click(
      within(row('nested-0-collect-59')!).getByRole('button', { name: 'Collapse record' }),
    )
    await waitFor(() => expect(row(last)).toBeUndefined())
    table.scrollTop = 0
    await waitFor(() => expect(row('nested-0')).toBeDefined())
    await userEvent.click(within(row('nested-0')!).getByRole('button', { name: 'Collapse record' }))
    await waitFor(() => expect(within(table).getAllByRole('row')).toHaveLength(3))
    // Expand all opens the Run and the call it hid, though neither row was mounted.
    await userEvent.click(expandAll)
    await toEnd(last)
    expect(expandAll).toHaveAttribute('aria-disabled', 'true')
    // Collapse all closes all 61 groups at once, and the long Run shrinks to its row.
    await userEvent.click(collapseAll)
    await waitFor(() => expect(within(table).getAllByRole('row')).toHaveLength(3))
    expect(collapseAll).toHaveAttribute('aria-disabled', 'true')
    await userEvent.click(expandAll)
    await toEnd(last)
  },
}

/**
 * Work in progress beside every other end: a call that waits for an approval, a call
 * Coral failed, a search with no recorded completion, and a Run that runs.
 */
export const Running: Story = {
  beforeEach: freezeStoryClock,
  args: {
    page: (() => {
      const open = traceTask({ outcome: 'open', endedAt: null })
      const since = storyNow - T0 - 40_000
      const run = traceRun('live', since, null, {
        requiresAction: true,
        actionPage: {
          total: '1',
          next: '',
          actions: [
            {
              kind: 'approval',
              name: `${workspace}/approvals/one`,
              callPath: 'coral.providers.mail.send',
              providerLabel: 'Mail',
              deadline: '2030-09-22T09:15:00Z',
            },
          ],
        },
      })
      return tracePage(open, {
        [open.name]: [traceTool('lost', 'search', since - 20_000, null), run],
        [run.name]: [
          traceCall(run, 'read', [since + 500, since + 500, since + 1_500], {
            ...linear,
            contextImpactBytes: '-1200',
          }),
          traceCall(run, 'failed', [since + 2_000, since + 2_000, since + 6_000], {
            ...linear,
            outcome: 'coral_failure',
          }),
          traceCall(run, 'waits', [since + 8_000, null, null], {
            requiresAction: true,
            callPath: 'coral.providers.mail.send',
            tool: 'send',
          }),
          traceEvent(run, 3, since + 9_000, 'run.cancellation_requested'),
        ],
      })
    })(),
  },
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    const table = await records(canvasElement)
    // Each end has its own shape and text, not only a colour.
    await expect(within(table).getByText('Waiting for approval')).toBeVisible()
    // A bar is a shape with no role. Each row says in words what its bar's end shows.
    const rows = (words: RegExp) =>
      within(table)
        .getAllByRole('row')
        .filter((row) => words.test(row.textContent ?? ''))
    expect(rows(/In progress\./).length).toBeGreaterThan(0)
    expect(rows(/No recorded end\./)).toHaveLength(1)
    expect(rows(/It waits before dispatch\./)).toHaveLength(1)
    // A closed summary leaves each row its exact status as its description. The installed
    // description helper reads only aria-describedby and title, so read the attribute.
    const described = (label: string) =>
      [...table.querySelectorAll<HTMLElement>('[role="row"]')].filter(
        (row) => row.getAttribute('aria-description') === label,
      )
    await expect(described('result unknown')[0]).toBeVisible()
    await expect(described('failed')[0]).toBeVisible()
    for (const row of within(table).getAllByRole('row'))
      await expect(row).not.toHaveAttribute('aria-describedby')
    await expect(
      within(canvasElement.ownerDocument.body).getByText(
        'Work is in progress. These values change.',
      ),
    ).toBeVisible()
  },
}

/**
 * A Run recorded as succeeded with no recorded end, beside a Run that runs. The overview
 * keeps outcome and timing apart: the success is a green point, the work a dashed line.
 */
export const SucceededWithoutEnd: Story = {
  beforeEach: freezeStoryClock,
  args: {
    page: (() => {
      const open = traceTask({ outcome: 'open', endedAt: null })
      const since = storyNow - T0 - 40_000
      const done = traceRun('done', since - 20_000, null, { state: 'succeeded' })
      const live = traceRun('live', since, null)
      return tracePage(open, { [open.name]: [done, live], [done.name]: [], [live.name]: [] })
    })(),
  },
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    await records(canvasElement)
    const lines = [
      ...canvasElement.ownerDocument.body.querySelectorAll<HTMLElement>('[data-timeline-span]'),
    ]
    expect(lines).toHaveLength(2)
    const line = (color: string, end: string) =>
      lines.filter(
        (each) => each.dataset.timelineSpan === color && each.dataset.timelineSpanEnd === end,
      )
    // The recorded success stays green without its end, as a solid point at its start.
    expect(line('green', 'unknown')).toHaveLength(1)
    const point = line('green', 'unknown')[0]!
    // It claims no duration: its width is the strip's least, which its first dot fills.
    expect(getComputedStyle(point).minWidth).toBe('2px')
    expect(point.getBoundingClientRect().width).toBeLessThanOrEqual(2)
    // Work that goes on is a dashed grey line up to now.
    expect(line('neutral', 'ongoing')).toHaveLength(1)
    const ongoing = line('neutral', 'ongoing')[0]!
    expect(getComputedStyle(ongoing).backgroundImage).toContain('repeating-linear-gradient')
    const strip = ongoing.parentElement!.getBoundingClientRect()
    expect(Math.abs(ongoing.getBoundingClientRect().right - strip.right)).toBeLessThanOrEqual(2)
    // The point starts before the work that goes on, as the success did.
    expect(point.getBoundingClientRect().left).toBeLessThan(ongoing.getBoundingClientRect().left)
  },
}

/** A Run with no Task is a root itself. */
export const StandaloneRun: Story = {
  args: {
    page: (() => {
      const run = traceRun('alone', 0, 4_000, {
        task: '',
        intent: 'Count open issues',
      })
      return tracePage(run, {
        [run.name]: [
          traceCall(run, 'alone-call', [500, 1_500, 3_000], {
            ...linear,
            task: '',
          }),
          { ...traceEvent(run, 2, 3_500, 'program.emitted'), task: '' },
        ],
      })
    })(),
  },
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    const table = await records(canvasElement)
    // A Run with no Task names itself by who asked for it.
    expect(rowNames(table)).toEqual(['you', 'coral.providers.linear.listIssues'])
    // The call waited one second before Coral sent it.
    await expect(within(table).getByText(/Wait before dispatch: 1\.00s\./)).toBeInTheDocument()
  },
}

/** Children the page does not hold show as a gap, and the breakdown states no value. */
export const UnloadedAndUnavailable: Story = {
  args: {
    page: (() => {
      const children = shortChildren()
      const [, run] = children[task.name] as [ActivityRow, ActivityRow]
      const other = traceRun('withheld', 20_000, 30_000)
      const page = tracePage(task, {
        ...children,
        [task.name]: [...children[task.name]!, other],
      })
      const branch = page.branches[run.name]!
      page.branches[run.name] = { ...branch, total: '40' }
      page.branches[other.name] = { rows: [], next: '', unavailable: true }
      return page
    })(),
  },
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    const table = await records(canvasElement)
    await expect(within(table).getByText('Not loaded: 34 records.')).toBeVisible()
    await expect(within(table).getByText('This history is unavailable.')).toBeVisible()
    await expect(
      within(canvasElement.ownerDocument.body).getByText(
        'Time is unavailable. Some records are unavailable.',
      ),
    ).toBeVisible()
    // Nothing more loads, so no room waits for the parts.
    await expect(within(canvasElement.ownerDocument.body).queryByText('Outside Coral')).toBeNull()
    await expect(gapUnderTaskFacts(canvasElement)).toBeLessThan(headerGap)
  },
}

/** On a narrow screen the drawer fills the window, and closes back to the list (#3717). */
export const NarrowWaterfall: Story = {
  args: { page: tracePage(task, shortChildren()) },
  parameters: { chromatic: { viewports: [390] } },
  play: async ({ canvasElement }) => {
    await resizeViewport(390, 800)
    const canvas = within(canvasElement.ownerDocument.body)
    await expect(await records(canvasElement)).toBeVisible()
    const drawer = await settledDrawer(canvasElement.ownerDocument)
    await expect(drawer.getBoundingClientRect().left).toBeCloseTo(0, 0)
    await expect(drawer.getBoundingClientRect().width).toBeCloseTo(390, 0)
    await expect(canvas.getByRole('button', { name: 'Close' })).toBeVisible()
    await expect(canvas.queryByRole('button', { name: 'Full screen' })).not.toBeInTheDocument()
    await expect(canvas.queryByRole('table', { name: 'Tasks and runs' })).not.toBeInTheDocument()
    // The controls of the axis stay inside the page.
    const controls = canvas.getByRole('group', { name: 'Timeline controls' })
    await expect(controls).toBeVisible()
    await expect(controls.getBoundingClientRect().right).toBeLessThanOrEqual(390)
    await expect(canvas.getByText('Outside Coral')).toBeVisible()
    await expect(gapUnderTaskFacts(canvasElement)).toBeLessThan(headerGap)
  },
}

/** A Run of 1,000 calls, each with a name of its own. */
const longRun = traceRun('long', 500, 59_000)
const longCall = (index: number) =>
  traceCall(
    longRun,
    `long-${index}`,
    [1_000 + index * 50, 1_000 + index * 50, 1_040 + index * 50],
    {
      ...linear,
      callPath: `coral.providers.linear.issue${index}`,
    },
  )
const longSource = coral(
  {
    [task.name]: [longRun],
    [longRun.name]: Array.from({ length: 1000 }, (_, i) => longCall(i)),
  },
  task,
)
/** The page a link to the call at `ordinal` opens: the Run's window that starts at `offset`. */
function longPage(ordinal: number, offset: number): ActivityPage {
  const selected = { ...longCall(ordinal), position: ordinal }
  return {
    ...longSource.load(
      new URLSearchParams([
        ['expand', task.name],
        ['expand', longRun.name],
        [`offset.${longRun.name}`, String(offset)],
      ]),
    ),
    selected: selected.name,
    selectedRow: selected,
    detail: {
      kind: 'invocation',
      invocation: selected,
      arguments: '{}',
      result: { kind: 'unknown' },
      requests: [],
      request: null,
      requestUnavailable: false,
    },
  }
}
/** Asks the reader of a story for its next window. */
const READ_NEXT = 'story:read-next'
const readNext = () => window.dispatchEvent(new Event(READ_NEXT))

/**
 * The Activity page with a reader that reads `longSource` as the trace reader reads Coral,
 * one window at a time: the next window each time the story asks, and none otherwise.
 */
function Reading({
  page,
  source = longSource,
}: {
  page: ActivityPage
  source?: typeof longSource
}) {
  const [store, setStore] = useState(() => absorbPage(openTrace(task.name), page))
  const read = useCallback(
    () =>
      setStore((held) => {
        const request = nextTraceRequest(held)
        return request ? receiveTrace(held, request, source.load(traceQuery(held, request))) : held
      }),
    [source],
  )
  // In order, one window each time the story asks, so each step of the play is exact.
  useEffect(() => {
    window.addEventListener(READ_NEXT, read)
    return () => window.removeEventListener(READ_NEXT, read)
  }, [read])
  const trace = useMemo<ActivityTraceReader>(
    () => ({ store, retry: () => {}, prefer: () => {} }),
    [store],
  )
  return <Activity page={page} trace={trace} />
}

const longRow = (table: HTMLElement, ordinal: number) =>
  within(table)
    .queryByRole('link', { name: `coral.providers.linear.issue${ordinal}` })
    ?.closest<HTMLElement>('[role=row]')
/** Whether `row` shows in `table`, under its pinned heading. */
function inView(table: HTMLElement, row: HTMLElement | null | undefined) {
  if (!row) return false
  const head = within(table).getAllByRole('row')[0]!.getBoundingClientRect().bottom
  const box = row.getBoundingClientRect()
  return box.top >= head - 1 && box.bottom <= table.getBoundingClientRect().bottom + 1
}

/**
 * A link to a call the first window does not hold. The page shows what it holds, keeps
 * the rows you see in place while the rest loads, and brings the call into view when it loads.
 */
export const SelectedRecordArrives: Story = {
  args: { page: { ...longPage(650, 0) } },
  parameters: {
    initialEntry: '/workspaces/finance/activity?tree=1&record=x',
    chromatic: { disableSnapshot: true },
  },
  render: ({ page }) => <Reading page={page} />,
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    const table = await records(canvasElement)
    // The first calls show at once, and stay in place while later windows load under them.
    // Measured in the table, which the drawer moves on the page as it slides in.
    const first = () =>
      longRow(table, 0)!.getBoundingClientRect().top - table.getBoundingClientRect().top
    await within(document.body).findByRole('dialog')
    const before = first()
    readNext()
    readNext()
    await waitFor(() =>
      expect(
        within(canvasElement.ownerDocument.body).getByText(/Loading records… 30[01] of 1,00[01]/),
      ).toBeInTheDocument(),
    )
    expect(longRow(table, 650)).toBeFalsy()
    expect(Math.abs(first() - before)).toBeLessThanOrEqual(1)
    // Its window loads: the selected call comes into view by itself.
    for (let window = 300; window < 700; window += 100) readNext()
    await waitFor(() => expect(inView(table, longRow(table, 650))).toBe(true))
    expect(longRow(table, 650)).toHaveAttribute('aria-selected', 'true')
    // The rest loads under it, and it stays in view.
    for (let window = 700; window < 1000; window += 100) readNext()
    await waitFor(() =>
      expect(
        within(canvasElement.ownerDocument.body).queryByText(/Loading records…/),
      ).not.toBeInTheDocument(),
    )
    expect(inView(table, longRow(table, 650))).toBe(true)
  },
}

/** A Task with a search of its own, and a Run of 250 calls that loads window by window. */
const searchedRun = traceRun('searched', 1_000, 40_000)
const searchedSource = coral(
  {
    [task.name]: [traceTool('own-search', 'search', 0, 500), searchedRun],
    [searchedRun.name]: Array.from({ length: 250 }, (_, index) =>
      traceCall(searchedRun, `searched-${index}`, [
        2_000 + index * 100,
        2_000 + index * 100,
        2_050 + index * 100,
      ]),
    ),
  },
  task,
)

/**
 * The breakdown holds the room of the parts it will show while records load, so the table
 * under it stays put when the values replace the loading line.
 */
export const BreakdownKeepsItsRoom: Story = {
  args: {
    page: searchedSource.load(
      new URLSearchParams([
        ['expand', task.name],
        ['expand', searchedRun.name],
      ]),
    ),
  },
  parameters: { chromatic: { disableSnapshot: true } },
  render: ({ page }) => <Reading page={page} source={searchedSource} />,
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    const canvas = within(canvasElement.ownerDocument.body)
    const table = await records(canvasElement)
    // While records load, each part keeps its name, and a placeholder stands for its value:
    // no number a screen reader would read, and one status that says the records load.
    const parts = canvas.getByRole('list', { name: 'Time by part' })
    await expect(parts).toHaveAttribute('aria-busy', 'true')
    await expect(timeParts(canvasElement)).toEqual(['Programs', 'Provider calls', 'Outside Coral'])
    await expect(parts.textContent).not.toMatch(/\d/)
    await expect(
      canvas
        .getAllByRole('status')
        .filter((status) => status.textContent!.startsWith('Loading records…')),
    ).toHaveLength(1)
    const top = table.getBoundingClientRect().top
    const rows = () =>
      [...parts.children].map((item) => item.firstElementChild!.getBoundingClientRect().top)
    const loading = rows()
    for (let read = 0; read < 5 && busy(canvasElement); read++) {
      readNext()
      await new Promise(requestAnimationFrame)
    }
    await waitFor(() => expect(busy(canvasElement)).toBe(false))
    await expect(timeParts(canvasElement)).toContain('Programs')
    // Each part's name stays where it was.
    await expect(rows()).toEqual(loading)
    await expect(Math.abs(table.getBoundingClientRect().top - top)).toBeLessThanOrEqual(1)
  },
}

/** Moves `Stages` to its next trace, or with `reset`, back to its first. */
const STAGE = 'waterfall-stage'
const stage = (reset = false) => window.dispatchEvent(new CustomEvent(STAGE, { detail: { reset } }))

/** The Activity page over `stores`, one after the other, as Live reads them. */
function Stages({ page, stores }: { page: ActivityPage; stores: ActivityTraceStore[] }) {
  const [at, setAt] = useState(0)
  // A reset mounts the page afresh, so nothing it held for an earlier width stays.
  const [mount, setMount] = useState(0)
  useEffect(() => {
    const next = (event: Event) => {
      if ((event as CustomEvent<{ reset: boolean }>).detail.reset) {
        setMount((count) => count + 1)
        setAt(0)
      } else setAt((index) => Math.min(index + 1, stores.length - 1))
    }
    window.addEventListener(STAGE, next)
    return () => window.removeEventListener(STAGE, next)
  }, [stores])
  const trace = useMemo<ActivityTraceReader>(
    () => ({ store: stores[at]!, retry: () => {}, prefer: () => {} }),
    [stores, at],
  )
  return <Activity key={mount} page={page} trace={trace} />
}

/**
 * Steps through `states` at 1440px and at 390px, and checks that the table under the
 * breakdown starts where it started: `moves` says by how many of its own rows it may move
 * down at each state, once and for good.
 */
async function holdsTheTable(
  canvasElement: HTMLElement,
  states: { reached: () => unknown; moves?: number; arrived?: () => Element }[],
) {
  const canvas = within(canvasElement.ownerDocument.body)
  for (const width of [1440, 390]) {
    await resizeViewport(width, 800)
    stage(true)
    await new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve)))
    const table = await records(canvasElement)
    await waitFor(() => expect(busy(canvasElement)).toBe(false))
    const row = canvas.getByText('Outside Coral').getBoundingClientRect().height
    let top = table.getBoundingClientRect().top
    const scrolled = table.scrollTop
    for (const [index, { reached, moves = 0, arrived }] of states.entries()) {
      stage()
      await waitFor(reached)
      await new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve)))
      const now = table.getBoundingClientRect().top
      await expect({ width, state: index + 1, moved: Math.round(now - top) }).toEqual({
        width,
        state: index + 1,
        moved: moves ? expect.any(Number) : 0,
      })
      // A move is down only, by no more than the lines that arrived.
      if (moves) {
        await expect(now - top).toBeGreaterThanOrEqual(0)
        // A line that arrived wraps as it must at this width: it counts at its own height.
        const lines = arrived ? arrived().getBoundingClientRect().height + 8 : 0
        await expect(now - top).toBeLessThanOrEqual((moves - (arrived ? 1 : 0)) * (row + 8) + lines)
      }
      // The rows you read stay where they were in the table.
      await expect(table.scrollTop).toBe(scrolled)
      top = now
    }
  }
}

/** A story `beforeEach`: the page reads the time the live Run ends at, as Live would. */
const atLiveEnd = () => {
  const realNow = Date.now
  Date.now = () => T0 + 9_000
  return () => {
    Date.now = realNow
  }
}
const liveTask = traceTask({ outcome: 'open', endedAt: null })
const liveRun = traceRun('live', 0, null)
const liveFirst = traceCall(liveRun, 'live-1', [1_000, 1_000, 2_000], linear)
const liveEnded = traceRun('live', 0, 9_000)
const liveLast = traceCall(liveEnded, 'live-2', [3_000, 3_000, 4_000], linear)
/** A search of the Task's own that never recorded its end. */
const lostSearch = traceTool('lost', 'search', 500, null)

/**
 * A Run of a live Task ends. The breakdown said that work goes on and that a record has no
 * recorded end; it then waits for the Run's last records, and states the values without
 * work in progress. The table under it stays put throughout.
 */
export const LiveRunEnds: Story = {
  beforeEach: atLiveEnd,
  args: { page: tracePage(liveTask, { [liveTask.name]: [lostSearch, liveRun] }) },
  parameters: { chromatic: { disableSnapshot: true } },
  render: ({ page }) => {
    const going = traceStore(liveTask, {
      [liveTask.name]: [lostSearch, liveRun],
      [liveRun.name]: [liveFirst],
    })
    const waiting = absorbPage(
      going,
      tracePage(liveTask, { [liveTask.name]: [lostSearch, liveEnded] }),
    )
    const ended = absorbPage(
      waiting,
      tracePage(liveTask, { [liveEnded.name]: [liveFirst, liveLast] }),
    )
    return <Stages page={page} stores={[going, waiting, ended]} />
  },
  play: async ({ canvasElement }) => {
    await holdsTheTable(canvasElement, [
      { reached: () => expect(busy(canvasElement)).toBe(true) },
      { reached: () => expect(inProgress(canvasElement)).toBe(false) },
    ])
  },
}

/**
 * A live Task makes its first search, and later a Run ends. The Programs group keeps its place.
 */
export const LiveTaskSearches: Story = {
  beforeEach: atLiveEnd,
  args: { page: tracePage(liveTask, { [liveTask.name]: [liveRun] }) },
  parameters: { chromatic: { disableSnapshot: true } },
  render: ({ page }) => {
    const search = traceTool('first', 'search', 2_500, 2_700)
    const going = traceStore(liveTask, {
      [liveTask.name]: [liveRun],
      [liveRun.name]: [liveFirst],
    })
    const searched = absorbPage(going, tracePage(liveTask, { [liveTask.name]: [liveRun, search] }))
    const waiting = absorbPage(
      searched,
      tracePage(liveTask, { [liveTask.name]: [liveEnded, search] }),
    )
    const ended = absorbPage(
      waiting,
      tracePage(liveTask, { [liveEnded.name]: [liveFirst, liveLast] }),
    )
    return <Stages page={page} stores={[going, searched, waiting, ended]} />
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement.ownerDocument.body)
    await holdsTheTable(canvasElement, [
      {
        // The search's own row: the breakdown shows the same parts before the search.
        reached: () =>
          expect(
            canvas
              .getByRole('table', { name: 'Activity records' })
              .querySelector('[data-record-key$="/interactions/first"]'),
          ).toBeVisible(),
      },
      { reached: () => expect(busy(canvasElement)).toBe(true) },
      { reached: () => expect(inProgress(canvasElement)).toBe(false) },
    ])
  },
}

/**
 * The Outside Coral part explains its limits from an info control beside its name: a
 * button that Tab reaches and Enter, a click or a touch opens. Its values still read.
 */
export const OutsideCoralInfo: Story = {
  args: { page: tracePage(task, shortChildren()) },
  play: async ({ canvasElement }) => {
    await resizeViewport(1440, 900)
    const canvas = within(canvasElement.ownerDocument.body)
    await waitFor(() => expect(busy(canvasElement)).toBe(false))
    const model = canvas.getByText('Outside Coral').closest('li')!
    const info = within(model).getByRole('button', { name: 'About Outside Coral' })
    // The legend keeps its name and precise value beside the explanation control.
    await expect(model).toHaveTextContent(/^Outside Coral\S+/)
    const explanation = () =>
      within(document.body).queryByRole('dialog', { name: 'About Outside Coral' })

    // The keyboard reaches it, opens it and closes it, and focus comes back.
    info.focus()
    await expect(info).toHaveFocus()
    await press('{Enter}')
    await waitFor(() => expect(explanation()).toBeVisible())
    await expect(explanation()).toHaveTextContent(
      'Time waiting before calls start, or with no recorded Coral activity. This can include approvals, agent or client work, network delays, or idle time.',
    )
    await press('{Escape}')
    await waitFor(() => expect(explanation()).toBeNull())
    await expect(info).toHaveFocus()

    // A click opens it.
    await click(info)
    await waitFor(() => expect(explanation()).toBeVisible())
    await press('{Escape}')
    await waitFor(() => expect(explanation()).toBeNull())

    // A touch opens it too: a touch screen has no hover.
    await userEvent.pointer({ keys: '[TouchA]', target: info })
    await waitFor(() => expect(explanation()).toBeVisible())
  },
}

/**
 * A live Task's first search of its own arrives while it still runs: Coral records the
 * search before its end. The note that a record has no recorded end shows, so the table
 * moves down once by that note, which wraps on a
 * narrow screen, and then stays put while the search ends and a Run ends.
 */
export const LiveSearchInProgress: Story = {
  beforeEach: atLiveEnd,
  args: { page: tracePage(liveTask, { [liveTask.name]: [liveRun] }) },
  parameters: { chromatic: { disableSnapshot: true } },
  render: ({ page }) => {
    const going = traceStore(liveTask, {
      [liveTask.name]: [liveRun],
      [liveRun.name]: [liveFirst],
    })
    const started = absorbPage(
      going,
      tracePage(liveTask, {
        [liveTask.name]: [liveRun, traceTool('first', 'search', 2_500, null)],
      }),
    )
    const done = traceTool('first', 'search', 2_500, 2_700)
    const searched = absorbPage(started, tracePage(liveTask, { [liveTask.name]: [liveRun, done] }))
    const waiting = absorbPage(
      searched,
      tracePage(liveTask, { [liveTask.name]: [liveEnded, done] }),
    )
    const ended = absorbPage(
      waiting,
      tracePage(liveTask, { [liveEnded.name]: [liveFirst, liveLast] }),
    )
    return <Stages page={page} stores={[going, started, searched, waiting, ended]} />
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement.ownerDocument.body)
    await holdsTheTable(canvasElement, [
      {
        reached: () => expect(canvas.getByText(/^1 record has no recorded end\./)).toBeVisible(),
        moves: 1,
        arrived: () => canvas.getByText(/^1 record has no recorded end\./),
      },
      {
        reached: () =>
          expect(canvas.getByText(/^1 record has no recorded end\./)).not.toBeVisible(),
      },
      { reached: () => expect(busy(canvasElement)).toBe(true) },
      { reached: () => expect(inProgress(canvasElement)).toBe(false) },
    ])
  },
}

/**
 * Each row is one line: its record, track, duration, and context sit side by side.
 * Every track starts and ends where the timeline axis header does, however deep its record sits.
 */
export const OneLineTracks: Story = {
  args: { page: tracePage(task, shortChildren()) },
  play: async ({ canvasElement }) => {
    for (const width of [1440, 390]) {
      await resizeViewport(width, 900)
      const canvas = within(canvasElement.ownerDocument.body)
      const table = await records(canvasElement)
      await waitFor(() => expect(busy(canvasElement)).toBe(false))
      await userEvent.click(canvas.getByRole('button', { name: 'Fit the whole timeline' }))
      const axisTrack = table.querySelector<HTMLElement>(
        '[role=columnheader] [data-timeline-track]',
      )!
      const rowTracks = [
        ...table.querySelectorAll<HTMLElement>('[role=row][data-record-key] [data-timeline-track]'),
      ]
      await expect(rowTracks.length).toBeGreaterThan(2)
      const box = (element: Element) => element.getBoundingClientRect()
      const axis = box(axisTrack)
      for (const track of rowTracks) {
        // One width for every row track and the column header axis.
        await expect(Math.round(box(track).left)).toBe(Math.round(axis.left))
        await expect(Math.round(box(track).right)).toBe(Math.round(axis.right))
        // The track shares the row's single line with its record link.
        const row = track.closest('[role=row]')!
        const record = row.querySelector('[data-record-link]')!
        await expect(box(track).top).toBeLessThan(box(record).bottom)
        await expect(box(track).bottom).toBeGreaterThan(box(record).top)
      }
    }
  },
}

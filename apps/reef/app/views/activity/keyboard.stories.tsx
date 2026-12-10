import type { Meta, StoryObj } from '@storybook/react-vite'
import {
  createRoutesStub,
  useLoaderData,
  useLocation,
  useNavigate,
  useRevalidator,
} from 'react-router'
import { expect, waitFor, within } from 'storybook/test'
import { PageLayout } from '@/wax/components/page-layout'
import { trail } from '@/views/management/layout'
import { Activity } from './activity'
import { ActionReviewSession } from '../actions/review'
import { activityPage, invocationRow, runRow, taskRow, toolRow } from './fixtures'
import { ProviderMarksContext } from './call-tool'
import type { ActivityPage } from './types'
import { settledDrawer } from './drawer.story-support'
import { rowPaint } from './row-paint.story-support'
import {
  click,
  emulateReducedMotion,
  inTestBrowser,
  hover,
  unhover,
  press,
  resizeViewport,
  wheel,
} from '@/wax/storybook/browser'

// Real keypresses in Chromium: focus order, what the reader sees, and keys that
// race a record load. Key ownership and traversal rules are keyboard.test.tsx's
// and navigation.test.ts's.

// One open Task, whose waterfall lists the records the keys move through: with `calls=1`,
// thirty calls first, then three searches and a Run.
const collect = taskRow('collect', 'Collect invoices')
const calls = Array.from({ length: 140 }, (_, index) =>
  toolRow(collect.name, `c${index + 1}`, { intent: `Call ${index + 1}` }),
)
const tasks = [1, 2, 3].map((index) =>
  toolRow(collect.name, `t${index}`, { intent: `Task ${index}` }),
)
const long = runRow('long', collect.name, { actor: 'Long run', intent: 'Long run' })
// A standalone Run beside the Task in the list, with `standalone=1`.
const solo = runRow('solo', '', { actor: 'Solo run' })
const identityPath = 'coral.providers.accounting.invoices.archived.listForReconciliation'
const identityCall = invocationRow(long.name, 'identity', {
  task: collect.name,
  callPath: identityPath,
})

/** The page the loader returns for the URL: its selection, with the Task's waterfall open. */
function pageFor(url: URL): ActivityPage {
  const record = url.searchParams.get('record')
  const children = url.searchParams.has('identity')
    ? [long]
    : [
        ...(url.searchParams.has('calls')
          ? calls.slice(0, url.searchParams.has('virtual') ? calls.length : 30)
          : []),
        ...tasks,
        long,
      ].map((row, position) => ({ ...row, position }))
  const selectedRow =
    [collect, ...children, identityCall].find((row) => row.name === record) ?? null
  // The list alone, as closing the drawer goes back to it, expands nothing.
  const listed = url.searchParams.get('tree') === '1' && !url.searchParams.has('expand')
  return activityPage({
    rows: url.searchParams.has('standalone') ? [collect, solo] : [collect],
    expanded: listed
      ? []
      : url.searchParams.has('identity')
        ? [collect.name, long.name]
        : [collect.name],
    branches: listed
      ? {}
      : {
          [collect.name]: {
            rows: children,
            total: String(children.length),
            next: '',
            unavailable: false,
          },
          ...(url.searchParams.has('identity')
            ? {
                [long.name]: { rows: [identityCall], total: '1', next: '', unavailable: false },
              }
            : {}),
        },
    selected: selectedRow?.name ?? null,
    selectedRow,
    detail:
      selectedRow?.kind === 'invocation'
        ? {
            kind: 'invocation',
            invocation: selectedRow,
            arguments: '{}',
            result: { kind: 'upstream_outcome', value: '{}' },
            requests: [],
            request: null,
            requestUnavailable: false,
          }
        : selectedRow?.kind === 'task'
          ? { kind: 'task', task: selectedRow }
          : selectedRow?.kind === 'tool'
            ? {
                kind: 'tool',
                task: selectedRow.task,
                interaction: selectedRow,
                evidence: { kind: 'unknown' },
              }
            : selectedRow?.kind === 'run'
              ? {
                  kind: 'run',
                  run: selectedRow,
                  source: Array.from({ length: 120 }, (_, line) => `// line ${line}`).join('\n'),
                  linkedSharedTools: [],
                  linkedPrivateTools: [],
                  // A tall final value: the Run panel shows it open, unlike its source.
                  terminal: {
                    kind: 'succeeded',
                    finalValue: JSON.stringify(
                      Array.from({ length: 60 }, (_, line) => `line ${line}`),
                      null,
                      2,
                    ),
                  },
                }
              : null,
  })
}

/** Holds record loads until released, so a play can press keys while one is pending. */
const loads = {
  finished: 0,
  held: null as Promise<void> | null,
  release: () => {},
  hold() {
    this.held = new Promise((resolve) => (this.release = resolve))
  },
  open() {
    this.release()
    this.held = null
  },
}

function KeyboardRoute() {
  const page = useLoaderData<ActivityPage>()
  const { search } = useLocation()
  const navigate = useNavigate()
  const revalidator = useRevalidator()
  return (
    <ActionReviewSession request={null}>
      <code aria-label="Address">{search}</code>
      <button type="button" onClick={() => navigate(-1)}>
        History back
      </button>
      <button type="button" onClick={() => revalidator.revalidate()}>
        Refresh fixture
      </button>
      <button type="button">Before the table</button>
      {/* The live route always names its reading window. */}
      <ProviderMarksContext
        value={[{ callRoot: 'coral.providers.accounting', displayName: 'Accounting' }]}
      >
        <Activity page={page} windowKey="keyboard" />
      </ProviderMarksContext>
    </ActionReviewSession>
  )
}

const meta = {
  title: 'Activity/Keyboard',
  parameters: { layout: 'fullscreen', initialEntry: '/workspaces/finance/activity' },
  decorators: [
    (_, context) => {
      const Stub = createRoutesStub([
        {
          path: '*',
          Component: KeyboardRoute,
          HydrateFallback: () => null,
          loader: async ({ request }) => {
            if (loads.held) await loads.held
            loads.finished++
            return pageFor(new URL(request.url))
          },
        },
      ])
      return (
        <div style={{ height: '100vh', display: 'flex', flexDirection: 'column' }}>
          <PageLayout variant="split" breadcrumbs={trail([], 'Activity')}>
            <Stub initialEntries={[context.parameters.initialEntry]} />
          </PageLayout>
        </div>
      )
    },
  ],
  render: () => <></>,
} satisfies Meta
export default meta
type Story = StoryObj<typeof meta>

/** A record's track: a click, or a tap, anywhere on it or its bar opens the record. */
const barOf = (row: HTMLElement) => row.querySelector<HTMLElement>('[data-timeline-track]')!
/** The cursor row shows on screen: a green fill, and a line at the table's visible end. */
const showsCursor = async (table: HTMLElement, row: HTMLElement) =>
  expect(await rowPaint(table, row)).toEqual({ fill: 'green', endLine: true, ring: false })
/** Neither the table nor the scroll area around it rings the table, beside a cursor row. */
const showsNoTableRing = async (table: HTMLElement) => {
  await expect(getComputedStyle(table).outlineStyle).toBe('none')
  await expect(getComputedStyle(table.parentElement!).outlineStyle).toBe('none')
}

async function surface(canvasElement: HTMLElement) {
  const canvas = within(canvasElement.ownerDocument.body)
  const screen = within(canvasElement.ownerDocument.body)
  const table = await canvas.findByRole('table', { name: 'Activity records', hidden: true })
  const row = (label: string) =>
    within(table)
      .getByRole('link', { name: label, hidden: true })
      .closest<HTMLElement>('[role="row"]')!
  return {
    canvas,
    screen,
    table,
    row,
    address: () => canvas.getByLabelText('Address').textContent ?? '',
    rail: () => screen.queryByRole('region', { name: 'Activity details' }),
    /** The label of the row the cursor shows on. */
    cursor: () => table.querySelector('[data-active] a[href]')?.textContent ?? null,
    heading: (rail: HTMLElement, name: string) =>
      waitFor(() => expect(within(rail).getByRole('heading', { name, level: 2 })).toBeVisible()),
  }
}

/** Waits until every load started so far has landed, and the page has painted it. */
async function landed(count: number) {
  await waitFor(() => expect(loads.finished).toBeGreaterThanOrEqual(count))
  await new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve)))
}

/** Real Tab and Shift+Tab, the focus indicators, and keys that keep focus where they act. */
export const FocusOrder: Story = {
  play: async ({ canvasElement, userEvent }) => {
    loads.open()
    if (!(await inTestBrowser())) return
    const { canvas, table, row, rail, cursor, address, heading } = await surface(canvasElement)
    const before = canvas.getByRole('button', { name: 'Before the table' })
    await userEvent.click(before)
    // A focused control keeps its keys.
    await press('{ArrowDown}')
    await expect(before).toHaveFocus()
    await expect(cursor()).toBeNull()
    // Tab reaches the live toggle beside the list heading first. Past the list and the
    // controls of the waterfall, it reaches the table itself, which shows its focus until a
    // cursor row does.
    await press('{Tab}')
    await expect(canvas.getByRole('button', { name: 'Live' })).toHaveFocus()
    // Each stop on the way, in order: the list's filter and record, the Task's live toggle, the
    // drawer's controls, the time breakdown's controls, the controls of the axis, the overview, the buttons
    // that expand or collapse every record, Find, then the table.
    const stops = [
      canvas.getByRole('searchbox', { name: 'Filter tasks' }),
      canvas.getByRole('table', { name: 'Tasks and runs' }).querySelector('a[href]'),
      canvas.getByRole('button', { name: 'Follow this task' }),
      canvas.getByRole('button', { name: 'Full screen' }),
      canvas.getByRole('button', { name: 'Close' }),
      ...within(await canvas.findByRole('group', { name: 'Time breakdown chart' })).getAllByRole(
        'button',
      ),
      canvas.getByRole('radio', { name: 'Call time' }),
      canvas.getByRole('button', { name: 'Marks' }),
      canvas.getByRole('button', { name: 'Zoom out' }),
      canvas.getByRole('button', { name: 'Zoom in' }),
      canvas.getByRole('button', { name: 'Fit the whole timeline' }),
      canvas.getByRole('button', { name: 'Zoom to the selected record' }),
      canvas.getByRole('slider', { name: 'Visible time range' }),
      canvas.getByRole('button', { name: 'Expand all records' }),
      canvas.getByRole('button', { name: 'Collapse all records' }),
      canvas.getByRole('searchbox', { name: 'Find in task' }),
      table,
    ]
    for (const stop of stops) {
      await press('{Tab}')
      await expect(stop).toHaveFocus()
    }
    await expect(table).toHaveFocus()
    await expect(getComputedStyle(table).outlineStyle).not.toBe('none')
    await press('{ArrowDown}')
    await expect(cursor()).toBe('Task 1')
    await showsCursor(table, row('Task 1'))
    await showsNoTableRing(table)
    // The table is one Tab stop: Tab leaves it, past its records and their controls.
    await press('{Tab}')
    await expect(table.contains(document.activeElement)).toBe(false)
    // It is the drawer's last stop, so come back to it and leave it backwards too.
    table.focus()
    await press('{Shift>}{Tab}{/Shift}')
    await expect(canvas.getByRole('searchbox', { name: 'Find in task' })).toHaveFocus()
    await press('{Tab}')
    await expect(table).toHaveFocus()
    await expect(cursor()).toBe('Task 1')

    // Enter opens the cursor record beside the table, and focus stays in the table.
    await press('{Enter}')
    const opened = await within(document.body).findByRole('region', { name: 'Activity details' })
    await heading(opened, 'Task 1')
    await expect(table).toHaveFocus()
    await expect(row('Task 1')).toHaveAttribute('aria-selected', 'true')
    await expect(cursor()).toBe('Task 1')
    await press('{ArrowDown}')
    await heading(opened, 'Task 2')
    await expect(table).toHaveFocus()
    // Tab goes from the table to the line above the details, and Shift+Tab comes back.
    await press('{Tab}')
    await expect(
      within(document.body).getByRole('separator', { name: 'Resize timeline and details' }),
    ).toHaveFocus()
    await press('{Shift>}{Tab}{/Shift}')
    await expect(table).toHaveFocus()

    // ↓ on the details themselves steps the record in the same panel, and focus stays.
    await userEvent.click(within(opened).getByRole('heading', { name: 'Task 2', level: 2 }))
    await waitFor(() => expect(opened).toHaveFocus())
    await press('{ArrowDown}')
    await heading(opened, 'Task 3')
    await expect(rail()).toBe(opened)
    await expect(opened).toHaveFocus()
    await expect(address()).toContain('t3')
    // Escape closes the details and returns focus to the table, on the record it showed.
    await press('{Escape}')
    await waitFor(() => expect(rail()).toBeNull())
    await waitFor(() => expect(table).toHaveFocus())
    await expect(cursor()).toBe('Task 3')
    await press('{ArrowUp}')
    await expect(cursor()).toBe('Task 2')
    // The details close before the address does.
    await waitFor(() => expect(address()).not.toContain('record='))
  },
}

/**
 * A Task picked in the list shows in the Task header above its waterfall without opening details.
 * A child picked after it opens its details, and picking the Task again closes them.
 */
export const TaskFromListOrTimeline: Story = {
  play: async ({ canvasElement }) => {
    loads.open()
    if (!(await inTestBrowser())) return
    const { canvas, row, rail, address, heading } = await surface(canvasElement)
    const roots = canvas.getByRole('table', { name: 'Tasks and runs' })
    const listed = within(roots).getByRole('link', { name: 'Collect invoices' })
    const record = () => new URLSearchParams(address()).get('record')
    await expect(rail()).toBeNull()

    // A click on the Task in the list selects it in its header, not in details below.
    await click(listed.closest('[role="row"]')!.querySelector('[role="cell"]')!)
    await waitFor(() => expect(record()).toBe(collect.name))
    await expect(rail()).toBeNull()
    const taskHeader = canvas.getByRole('dialog', { name: 'Task activity' })
    await expect(
      within(taskHeader).getByRole('heading', { name: 'Collect invoices' }),
    ).toBeVisible()

    // A child picked in the waterfall opens its details, and the Task stays expanded.
    await click(row('Task 2'))
    const fromChild = await within(document.body).findByRole('region', { name: 'Activity details' })
    await heading(fromChild, 'Task 2')
    await expect(record()).toBe(tasks[1].name)
    await expect(address()).toContain(`expand=${encodeURIComponent(collect.name)}`)

    // Enter on the Task in the list closes the child details and keeps focus on the list (#3717).
    // Let the details' initial focus land before moving it to the list.
    await waitFor(() =>
      expect(within(document.body).getByRole('button', { name: 'Close details' })).toHaveFocus(),
    )
    listed.focus()
    await press('{Enter}')
    await waitFor(() => expect(rail()).toBeNull())
    await expect(record()).toBe(collect.name)
    await expect(listed).toHaveFocus()

    // On a narrow screen the drawer fills the window, and closing it shows the list (#3717).
    if (!(await resizeViewport(390, 800))) return
    await click(canvas.getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(canvas.queryByRole('dialog')).toBeNull())
    await waitFor(() => expect(roots).toBeVisible())
    await click(listed.closest('[role="row"]')!.querySelector('[role="cell"]')!)
    const drawer = await canvas.findByRole('dialog', { name: 'Task activity' })
    await waitFor(() => {
      const box = drawer.getBoundingClientRect()
      expect([box.left, box.width]).toEqual([0, window.innerWidth])
    })
    await expect(rail()).toBeNull()
  },
}

/**
 * Enter in the list on a Task closes open child details and keeps focus on the list;
 * Enter on a standalone Run opens its waterfall without opening details.
 */
export const ListEnterThenClick: Story = {
  parameters: { initialEntry: '/workspaces/finance/activity?standalone=1' },
  play: async ({ canvasElement }) => {
    loads.open()
    if (!(await inTestBrowser())) return
    const { canvas, row, rail, address, heading } = await surface(canvasElement)
    const roots = canvas.getByRole('table', { name: 'Tasks and runs' })
    const listed = (name: string) => within(roots).getByRole('link', { name })
    const record = () => new URLSearchParams(address()).get('record')

    // The details show a child; Enter on its Task in the list closes them and selects the Task.
    await click(row('Task 2'))
    const open = await within(document.body).findByRole('region', { name: 'Activity details' })
    await heading(open, 'Task 2')
    // The heading can paint before the details take their initial focus.
    await waitFor(() =>
      expect(within(document.body).getByRole('button', { name: 'Close details' })).toHaveFocus(),
    )
    listed('Collect invoices').focus()
    await press('{Enter}')
    await waitFor(() => expect(rail()).toBeNull())
    await expect(record()).toBe(collect.name)
    await expect(listed('Collect invoices')).toHaveFocus()

    // Enter on a standalone Run opens its waterfall and selects nothing.
    listed('Solo run').focus()
    await press('{Enter}')
    await waitFor(() => expect(address()).toContain(encodeURIComponent(solo.name)))
    await expect(record()).toBeNull()
    await expect(rail()).toBeNull()
  },
}

/** The cursor row shows in full beneath the pinned heading, and new detail starts at its top. */
export const RevealAndDetailScroll: Story = {
  parameters: { initialEntry: '/workspaces/finance/activity?calls=1' },
  play: async ({ canvasElement }) => {
    loads.open()
    if (!(await resizeViewport(1200, 420))) return
    const { table, row, cursor, rail, heading } = await surface(canvasElement)
    const visibleTop = (label: string) => {
      // What stays pinned above the row: the column headings.
      const pinned = [...table.querySelectorAll<HTMLElement>('[data-pinned-heading]')].filter(
        (pinnedRow) => !pinnedRow.contains(row(label)) && pinnedRow !== row(label),
      )
      const head = table
        .querySelector('[role="columnheader"]')!
        .closest('[role="rowgroup"]')!
        .getBoundingClientRect().bottom
      return Math.max(
        head,
        ...pinned
          .map((pinnedRow) => pinnedRow.getBoundingClientRect())
          .filter((box) => box.top < row(label).getBoundingClientRect().top + 1)
          .map((box) => box.bottom),
      )
    }
    const inView = (label: string) => {
      const box = row(label).getBoundingClientRect()
      const port = table.getBoundingClientRect()
      return box.top >= visibleTop(label) - 1 && box.bottom <= port.top + table.clientHeight + 1
    }
    table.focus()
    await press('{ArrowDown}'.repeat(15))
    await expect(cursor()).toBe('Call 15')
    await waitFor(() => expect(inView('Call 15')).toBe(true))
    // Back up from the end: the row comes out from under the pinned headings.
    table.scrollTop = table.scrollHeight
    table.dispatchEvent(new Event('scroll'))
    await press('{ArrowUp}')
    await expect(cursor()).toBe('Call 14')
    await waitFor(() => expect(inView('Call 14')).toBe(true))
    await expect(row('Call 14').getBoundingClientRect().top).toBeLessThanOrEqual(
      visibleTop('Call 14') + 1,
    )

    // A new record in the details starts at its top.
    await press('{ArrowDown}'.repeat(20))
    await expect(cursor()).toBe('Long run')
    await press('{Enter}')
    const opened = await within(document.body).findByRole('region', { name: 'Activity details' })
    await heading(opened, 'Long run')
    // A short window leaves the record taller than its pane.
    await resizeViewport(1200, 240)
    /** What scrolls in the details: the panel itself, or a record's pane beside its program. */
    const scrollers = () =>
      [opened, ...opened.querySelectorAll<HTMLElement>('*')].filter((element) =>
        /auto|scroll/.test(getComputedStyle(element).overflowY),
      )
    const record = () =>
      scrollers().find((element) => element.closest('[aria-label="Selected record"]'))!
    await waitFor(() => expect(record().scrollHeight).toBeGreaterThan(record().clientHeight + 50))
    record().scrollTop = record().scrollHeight
    await waitFor(() => expect(record().scrollTop).toBeGreaterThan(0))
    // Focus the details themselves, as a click on their text does.
    opened.focus()
    await waitFor(() => expect(opened).toHaveFocus())
    await press('{ArrowUp}')
    await heading(opened, 'Task 3')
    await expect(rail()).toBe(opened)
    await waitFor(() => expect(scrollers().filter((element) => element.scrollTop > 0)).toEqual([]))
  },
}

/** Tab return reveals the same logical cursor; polling and programmatic focus do not. */
export const FocusReturnAfterScroll: Story = {
  parameters: {
    initialEntry: `/workspaces/finance/activity?calls=1&virtual=1&record=${encodeURIComponent(calls[4].name)}`,
  },
  play: async ({ canvasElement }) => {
    loads.open()
    if (!(await resizeViewport(1200, 800))) return
    const { canvas, table, row, cursor, address } = await surface(canvasElement)
    await settledDrawer(document)
    const target = () => row('Call 5')
    const inView = () => {
      const box = target().getBoundingClientRect()
      const head = table
        .querySelector('[role="columnheader"]')!
        .closest('[role="rowgroup"]')!
        .getBoundingClientRect().bottom
      return (
        box.top >= head - 1 &&
        box.bottom <= table.getBoundingClientRect().top + table.clientHeight + 1
      )
    }
    const refresh = async () => {
      const started = loads.finished
      // Fixture-only revalidation does not move focus or navigate.
      canvas.getByRole('button', { name: 'Refresh fixture' }).click()
      await landed(started + 1)
    }
    const scrollAway = async (delta: number) => {
      const top = table.scrollTop
      await wheel(table, delta)
      await waitFor(() => expect(table.scrollTop).toBeGreaterThan(top + delta - 2))
    }
    const tabBack = async () => {
      await press('{Shift>}{Tab}{/Shift}')
      await expect(canvas.getByRole('searchbox', { name: 'Find in task' })).toHaveFocus()
      await press('{Tab}')
      await expect(table).toHaveFocus()
      await waitFor(() => expect(inView(), 'cursor fully visible').toBe(true))
      await expect(cursor()).toBe('Call 5')
      await showsCursor(table, target())
      await expect(address()).toBe(initialAddress)
    }
    await within(document.body).findByRole('region', { name: 'Activity details' })
    await waitFor(() =>
      expect(within(document.body).getByRole('button', { name: 'Close details' })).toHaveFocus(),
    )
    table.focus({ preventScroll: true })
    await waitFor(() => expect(inView(), 'cursor fully visible').toBe(true))
    const initialAddress = address()
    await expect(cursor()).toBe('Call 5')
    await scrollAway(330)
    // The logical target still mounts in overscan but its indicator is offscreen.
    await expect(target()).toBeInTheDocument()
    await expect(inView()).toBe(false)
    const away = table.scrollTop
    await refresh()
    await expect(table).toHaveFocus()
    await expect(table.scrollTop).toBeCloseTo(away, 0)
    await expect(inView()).toBe(false)
    await tabBack()
    // A measured, already-visible cursor stays put on another return.
    const visible = table.scrollTop
    await tabBack()
    await expect(table.scrollTop).toBeCloseTo(visible, 0)

    // Outside the virtual window, Tab still reveals by identity, not DOM neighbours.
    await scrollAway(2200)
    await waitFor(() => expect(within(table).queryByRole('link', { name: 'Call 5' })).toBeNull())
    const farAway = table.scrollTop
    // Native pointer focus on another control, then programmatic preventScroll restoration.
    await click(canvas.getByRole('button', { name: 'Zoom in' }))
    await refresh()
    await expect(table.scrollTop).toBeCloseTo(farAway, 0)
    table.focus({ preventScroll: true })
    await refresh()
    await expect(table.scrollTop).toBeCloseTo(farAway, 0)
    await expect(within(table).queryByRole('link', { name: 'Call 5' })).toBeNull()
    await tabBack()
  },
}

/** Approved D2-B: compact hover identity, exact Call Path in detail by Enter or click. */
export const CompactCallIdentityInDetails: Story = {
  parameters: { initialEntry: '/workspaces/finance/activity?identity=1' },
  play: async ({ canvasElement }) => {
    loads.open()
    if (!(await inTestBrowser())) return
    const { table, row, screen, rail, address, heading } = await surface(canvasElement)
    const relative = 'invoices.archived.listForReconciliation'
    const call = row(`Accounting ${relative}`)
    await hover(call)
    await waitFor(() => expect(screen.getByRole('tooltip')).toBeVisible())
    await expect(screen.getByRole('tooltip')).toHaveTextContent(relative)
    await expect(screen.getByRole('tooltip')).not.toHaveTextContent(identityPath)
    await expect(call.querySelector('[title]:not([title=""])')).toBeNull()
    await unhover(call)
    await waitFor(() => expect(screen.queryByRole('tooltip')).toBeNull())
    table.focus({ preventScroll: true })
    await press('{ArrowDown}{ArrowDown}{Enter}')
    const opened = await screen.findByRole('region', { name: 'Activity details' })
    await heading(opened, `Accounting ${identityPath}`)
    await expect(new URLSearchParams(address()).get('record')).toBe(identityCall.name)
    await expect(table).toHaveFocus()
    await press('{Escape}')
    await waitFor(() => expect(rail()).toBeNull())
    await click(call)
    await heading(
      await screen.findByRole('region', { name: 'Activity details' }),
      `Accounting ${identityPath}`,
    )
  },
}

/** Escape and clicks that race a pending step, under normal and reduced motion. */
export const KeysDuringLoads: Story = {
  play: async ({ canvasElement, userEvent }) => {
    loads.open()
    if (!(await inTestBrowser())) return
    const { table, row, rail, cursor, address, heading } = await surface(canvasElement)
    const open = async (label: string) => {
      loads.open()
      await userEvent.click(barOf(row(label)))
      const opened = await within(document.body).findByRole('region', { name: 'Activity details' })
      await heading(opened, label)
      // The details take focus as they open; let that land before moving it. A click
      // on the open record's row then returns focus to the table.
      await waitFor(() =>
        expect(within(document.body).getByRole('button', { name: 'Close details' })).toHaveFocus(),
      )
      await userEvent.click(barOf(row(label)))
      await waitFor(() => expect(table.contains(document.activeElement)).toBe(true))
      return opened
    }
    for (const reduced of [false, true]) {
      await emulateReducedMotion(reduced)
      try {
        // Escape during a pending step closes once; the late load does not reopen.
        await open('Task 1')
        const started = loads.finished
        loads.hold()
        // ↓ and Escape in one burst: the close lands before the step registers.
        await press('{ArrowDown}{Escape}')
        await waitFor(() => expect(rail()).toBeNull())
        loads.open()
        await landed(started + 1)
        // The details close before the address does.
        await waitFor(() => expect(address()).not.toContain('record='))
        await expect(rail()).toBeNull()
        // Focus and the cursor return to the record the details last showed.
        await waitFor(() => expect(table.contains(document.activeElement)).toBe(true))
        await expect(cursor()).toBe('Task 1')
        // Back reopens the record; the cancelled step is gone, so ↓ starts from it.
        await userEvent.click(
          within(canvasElement.ownerDocument.body).getByRole('button', { name: 'History back' }),
        )
        await waitFor(() =>
          expect(
            within(document.body).getByRole('button', { name: 'Close details' }),
          ).toHaveFocus(),
        )
        await heading(rail()!, 'Task 1')
        table.focus()
        await press('{ArrowDown}')
        await heading(rail()!, 'Task 2')
        await press('{Escape}')
        await waitFor(() => expect(rail()).toBeNull())

        // Rapid steps each start from the step before, not from the record shown.
        await open('Task 1')
        loads.hold()
        await press('{ArrowDown}{ArrowDown}')
        loads.open()
        const opened = rail()!
        await heading(opened, 'Task 3')
        await expect(rail()).toBe(opened)

        // A click during a pending step wins over the step.
        loads.hold()
        await press('{ArrowUp}')
        await userEvent.click(barOf(row('Task 1')))
        const clicked = loads.finished
        loads.open()
        await heading(opened, 'Task 1')
        await landed(clicked + 1)
        await heading(rail()!, 'Task 1')
        await press('{Escape}')
        await waitFor(() => expect(rail()).toBeNull())
      } finally {
        loads.open()
        await emulateReducedMotion(false)
      }
    }
  },
}

/** At the mobile width the drawer is modal: keys step the details, and the list is out of reach. */
export const Mobile: Story = {
  parameters: {
    initialEntry: `/workspaces/finance/activity?record=${encodeURIComponent(tasks[0].name)}`,
  },
  play: async ({ canvasElement }) => {
    loads.open()
    if (!(await resizeViewport(390, 800))) return
    const { table, row, rail, address, heading } = await surface(canvasElement)
    const opened = await within(document.body).findByRole('region', { name: 'Activity details' })
    await waitFor(() =>
      expect(within(document.body).getByRole('button', { name: 'Close details' })).toHaveFocus(),
    )
    opened.focus()
    await press('{ArrowDown}')
    await heading(opened, 'Task 2')
    await expect(rail()).toBe(opened)
    // Tab stays in the drawer; the list behind it never takes focus.
    const drawer = within(document.body).getByRole('dialog', { name: 'Task activity' })
    for (let step = 0; step < 4; step++) {
      await press('{Tab}')
      await waitFor(() => expect(drawer.contains(document.activeElement)).toBe(true))
    }
    await expect(address()).toContain('t2')
    // Details that close with focus inside leave it to the waterfall's table, and a
    // keyboard pick there keeps it (#3717).
    opened.focus()
    await press('{Escape}')
    await waitFor(() => expect(rail()).toBeNull())
    await waitFor(() => expect(table).toHaveFocus())
    // Pick once the close has landed: the details close before the address does.
    await waitFor(() => expect(address()).not.toContain('record='))
    // The timeline scrolls sideways at this width, and the cursor row's line stays on screen.
    await expect(table.scrollWidth).toBeGreaterThan(table.clientWidth)
    await showsCursor(table, row('Task 2'))
    await press('{Enter}')
    const reopened = await within(document.body).findByRole('region', { name: 'Activity details' })
    await heading(reopened, 'Task 2')
    await expect(table).toHaveFocus()
  },
}

/**
 * The open record and the current match read apart while a step to the match loads: the
 * open row keeps its place, and only the current row shows the end line. Once the step
 * lands, the match is open and current at once. Storybook's own UI stops while the step
 * loads, to show both rows.
 */
export const FindStepWhileLoading: Story = {
  parameters: {
    initialEntry: `/workspaces/finance/activity?record=${encodeURIComponent(tasks[0].name)}`,
  },
  play: async ({ canvasElement, userEvent }) => {
    loads.open()
    const { canvas, table, row, rail, heading } = await surface(canvasElement)
    await heading(
      await within(document.body).findByRole('region', { name: 'Activity details' }),
      'Task 1',
    )
    await userEvent.type(canvas.getByRole('searchbox', { name: 'Find in task' }), 'Task 3')
    loads.hold()
    await userEvent.click(canvas.getByRole('button', { name: 'Next match' }))
    await waitFor(() => expect(row('Task 3')).toHaveAttribute('data-active'))
    await expect(row('Task 3')).not.toHaveAttribute('aria-selected')
    await expect(row('Task 1')).toHaveAttribute('aria-selected', 'true')
    await expect(row('Task 1')).not.toHaveAttribute('data-active')
    if (!(await inTestBrowser())) return
    await showsCursor(table, row('Task 3'))
    await expect(await rowPaint(table, row('Task 1'))).toEqual({
      fill: 'green',
      endLine: false,
      ring: false,
    })
    loads.open()
    await heading(rail()!, 'Task 3')
    await expect(row('Task 3')).toHaveAttribute('aria-selected', 'true')
    await showsCursor(table, row('Task 3'))
    await expect(await rowPaint(table, row('Task 1'))).toEqual({
      fill: 'neutral',
      endLine: false,
      ring: false,
    })
  },
}

/**
 * One indicator shows where the keys act: the table holds focus and its cursor row
 * shows the record, after clicks, Enter and Escape alike. No link or table ring joins it.
 */
export const SingleFocusIndicator: Story = {
  play: async ({ canvasElement }) => {
    loads.open()
    if (!(await inTestBrowser())) return
    const { table, row, rail, heading } = await surface(canvasElement)
    const link = (label: string) => barOf(row(label))
    const indicatesOnly = async (label: string) => {
      await waitFor(() => expect(table).toHaveFocus())
      await waitFor(() => expect(table.querySelectorAll('[data-active]')).toHaveLength(1))
      await expect(row(label)).toHaveAttribute('data-active')
      await showsCursor(table, row(label))
      await showsNoTableRing(table)
      await expect(table.querySelector(':focus')).toBeNull()
    }
    // A click opens the first record; its details take focus as they open.
    await click(link('Task 1'))
    const opened = await within(document.body).findByRole('region', { name: 'Activity details' })
    await heading(opened, 'Task 1')
    await waitFor(() =>
      expect(within(document.body).getByRole('button', { name: 'Close details' })).toHaveFocus(),
    )
    // A click on another record's link, beside the open drawer.
    await click(link('Task 2'))
    await heading(opened, 'Task 2')
    await indicatesOnly('Task 2')
    // Enter with the details open changes nothing.
    await press('{Enter}')
    await indicatesOnly('Task 2')
    // Escape closes the details; the cursor row keeps the record.
    await press('{Escape}')
    await waitFor(() => expect(rail()).toBeNull())
    await indicatesOnly('Task 2')
    // Enter opens it again, beside the table.
    await press('{Enter}')
    await heading(
      await within(document.body).findByRole('region', { name: 'Activity details' }),
      'Task 2',
    )
    await indicatesOnly('Task 2')
    // A click on a row away from its link.
    await click(within(row('Task 3')).getAllByRole('cell')[0]!)
    await heading(rail()!, 'Task 3')
    await indicatesOnly('Task 3')
    await press('{Escape}')
    await waitFor(() => expect(rail()).toBeNull())
    await indicatesOnly('Task 3')
  },
}

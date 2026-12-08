import type { Meta, StoryObj } from '@storybook/react-vite'
import type { ComponentProps } from 'react'
import { createRoutesStub, Outlet, useLoaderData } from 'react-router'
import { expect, spyOn, waitFor, within } from 'storybook/test'
import { Sidebar } from '@/components/sidebar'
import { AppFrame } from '@/wax/components/app-frame'
import { BreadcrumbRoot } from '@/wax/components/breadcrumbs/breadcrumbs'
import { LiveActivity } from '@/routes/activity-live'
import { SEEKER_DEFAULTS, type SeekerSettings } from './seeker-arc'
import { SeekerSettingsContext } from './seeker'
import { PageLayout } from '@/wax/components/page-layout'
import { trail } from '@/views/management/layout'
import { coral } from '@/lib/activity-trace.test-support'
import linearIcon from '../../../recipes/linear/logo.svg'
import linearDarkIcon from '../../../recipes/linear/logo-dark.svg'
import {
  click,
  clickAt,
  drag,
  inTestBrowser,
  movePointer,
  press,
  recordAnimations,
  resizeViewport,
} from '@/wax/storybook/browser'
import { workspace } from './fixtures'
import { instant, traceCall, traceEvent, traceRun, traceTask } from './trace-fixtures'
import { programAt } from './side-panel-fixtures'
import { settledDrawer } from './drawer.story-support'
import {
  approvalStats,
  freezeApprovalStatsClock,
  type ApprovalStatsState,
} from './approval-stats.story-support'
import type { ActivityPage, ActivityRow, RunDetail } from './types'
import type { ProviderMark } from './call-tool'

// Fictional data. Add a Task and its Runs here; each parent key owns its child window.
const providers: readonly ProviderMark[] = [
  {
    callRoot: 'coral.providers.linear',
    displayName: 'Linear',
    icons: { light: linearIcon, dark: linearDarkIcon },
  },
]
const completed = traceTask({
  intent: 'Summarize the open support queue',
  endedAt: instant(12_000),
})
const ongoing = traceTask({
  name: `${workspace}/tasks/research`,
  intent: 'Investigate recurring support themes',
  outcome: 'open',
  startedAt: instant(20_000),
  endedAt: null,
})
// Anchor the last run near the fixture's present and leave time for the agent between runs.
const auditEnd = 94_000
const auditRunCount = 24
let auditRunEnd = auditEnd - 1_000
const auditTimings = Array.from({ length: auditRunCount }, (_, reverseIndex) => {
  const index = auditRunCount - 1 - reverseIndex
  const end = auditRunEnd
  const from = end - (7_200 + (index % 5) * 650)
  auditRunEnd = from - (index === 3 ? 24_000 : 10_000 + (index % 6) * 2_000)
  return { from, end }
}).toReversed()
const audit = traceTask({
  name: `${workspace}/tasks/support-audit`,
  intent: 'Audit support history',
  startedAt: instant(auditTimings[0]!.from - 1_000),
  endedAt: instant(auditEnd),
})
const source = [
  'const issues = await coral.private.collectIssues({ limit: 20 })',
  'coral.emit({ count: issues.length })',
  "console.log('Collected issues', issues.length)",
  'return { count: issues.length }',
].join('\n')
const children: Record<string, ActivityRow[]> = {}
const runs = (task: typeof completed, count: number, start: number, running = false) =>
  Array.from({ length: count }, (_, i) => {
    const from = start + i * 4_000
    const run = traceRun(
      `${task.name.split('/').at(-1)}-${i + 1}`,
      from,
      running && i === count - 1 ? null : from + 2_700,
      {
        task: task.name,
        actor: `Inspect support batch ${i + 1}`,
        intent: `Inspect support batch ${i + 1}`,
        contextImpactBytes: String(-4200 - i * 240),
      },
    )
    const call = traceCall(
      run,
      `${i}-${task.name.split('/').at(-1)}-collect`,
      [from + 100, from + 120, from + 1_700],
      {
        toolKind: 'private',
        provider: '',
        tool: 'collectIssues',
        callPath: 'coral.private.collectIssues',
        sourceLocation: programAt('coral.private.collectIssues', source),
      },
    )
    const nested = traceCall(
      run,
      `${i}-${task.name.split('/').at(-1)}-list`,
      [from + 300, from + 320, from + 1_400],
      {
        callPath: 'coral.providers.linear.listIssues',
        parent: { invocation: call.name, callPath: call.callPath, toolKind: 'private' },
      },
    )
    children[run.name] = [
      call,
      {
        ...traceEvent(run, 1, from + 1_800, 'program.emitted'),
        sourceLocation: programAt('coral.emit', source),
      },
      { ...traceEvent(run, 2, from + 2_000), sourceLocation: programAt('console.log', source) },
    ]
    children[call.name] = [nested]
    return run
  })
children[completed.name] = runs(completed, 2, 1_000)
children[ongoing.name] = runs(ongoing, 5, 21_000, true)
const auditLookups = ['listIssues', 'getIssue', 'listComments']
const auditDirectLookups = [...auditLookups, 'getUser']
const auditFollowUps = ['listIssueLabels', 'listProjects', 'getTeam']
const auditProgram = (withPrivateCall: boolean) =>
  [
    ...auditDirectLookups.map((tool) => `await coral.providers.linear.${tool}({})`),
    ...(withPrivateCall ? ['await coral.private.collectIssues({ limit: 20 })'] : []),
    "console.log('Collected issues', 20)",
    ...auditFollowUps.map((tool) => `await coral.providers.linear.${tool}({})`),
    'coral.emit({ count: 20 })',
  ].join('\n')
const directAuditSource = auditProgram(false)
const mixedAuditSource = auditProgram(true)
const auditSources = new Map<string, string>()
children[audit.name] = auditTimings.map(({ from, end }, index) => {
  const batch = index + 1
  const id = `support-audit-${batch}`
  const run = traceRun(id, from, end, {
    task: audit.name,
    intent: `Audit support batch ${batch}`,
    contextImpactBytes: String(-3200 - index * 190),
  })
  const collect =
    index % 3 === 0
      ? undefined
      : traceCall(run, `${id}-collect`, [from + 100, from + 200, from + 4_200], {
          toolKind: 'private',
          provider: '',
          tool: 'collectIssues',
          callPath: 'coral.private.collectIssues',
          sourceLocation: programAt('coral.private.collectIssues', source),
        })
  const mixed = batch === 1
  const runSource = collect ? source : mixed ? mixedAuditSource : directAuditSource
  auditSources.set(run.name, runSource)
  const lookups = (collect ? auditLookups : auditDirectLookups).map((tool, operation) => {
    const start = from + 280 + operation * 950
    const callPath = `coral.providers.linear.${tool}`
    return traceCall(run, `${id}-${tool}`, [start, start + 40, start + 720 + (index % 4) * 220], {
      tool,
      callPath,
      ...(collect
        ? { parent: { invocation: collect.name, callPath: collect.callPath, toolKind: 'private' } }
        : { sourceLocation: programAt(callPath, runSource) }),
    })
  })
  if (collect) children[collect.name] = lookups
  const middle: ActivityRow[] = []
  if (mixed) {
    const privateCall = traceCall(
      run,
      `${id}-collect`,
      [from + 3_950, from + 4_050, from + 5_100],
      {
        toolKind: 'private',
        provider: '',
        tool: 'collectIssues',
        callPath: 'coral.private.collectIssues',
        sourceLocation: programAt('coral.private.collectIssues', runSource),
      },
    )
    children[privateCall.name] = [
      traceCall(run, `${id}-collect-listIssues`, [from + 4_180, from + 4_220, from + 4_900], {
        parent: {
          invocation: privateCall.name,
          callPath: privateCall.callPath,
          toolKind: 'private',
        },
      }),
    ]
    middle.push(privateCall)
  }
  const followUp = auditFollowUps.map((tool, operation) => {
    const start = from + (mixed ? 5_250 : 4_400) + operation * 640
    const callPath = `coral.providers.linear.${tool}`
    return traceCall(run, `${id}-${tool}`, [start, start + 80, start + 460 + (index % 3) * 160], {
      tool,
      callPath,
      ...(collect ? {} : { sourceLocation: programAt(callPath, runSource) }),
    })
  })
  children[run.name] = [
    ...(collect ? [collect] : lookups),
    ...middle,
    traceEvent(run, 1, from + (mixed ? 5_150 : 4_250)),
    ...followUp,
    traceEvent(run, 2, end - 100, 'program.emitted'),
  ]
  return run
})
const roots = [ongoing, completed, audit]
// Move the entire recorded chronology together: the ongoing Run starts about a minute
// before this fixture loads, while every child retains its own offset and ordering.
const shift = Date.now() - Date.parse(instant(97_000))
const recent = (at: string) => new Date(Date.parse(at) + shift).toISOString()
for (const row of [...roots, ...Object.values(children).flat()]) {
  row.startedAt = recent(row.startedAt)
  if ('endedAt' in row && row.endedAt) row.endedAt = recent(row.endedAt)
  if (row.kind === 'run' && row.state === 'running') row.durationNanos = '60000000000'
  if (row.kind === 'invocation' && row.dispatchedAt) row.dispatchedAt = recent(row.dispatchedAt)
  if (row.kind === 'tool' && row.completedAt) row.completedAt = recent(row.completedAt)
}
const fake = coral(children, roots)
const allRows = [...roots, ...Object.values(children).flat()]
const runContext = (run: Extract<ActivityRow, { kind: 'run' }>): RunDetail => ({
  kind: 'run',
  run,
  source: auditSources.get(run.name) ?? source,
  linkedPrivateTools: [],
  linkedSharedTools: [],
  terminal:
    run.state === 'running'
      ? { kind: 'unavailable' }
      : { kind: 'succeeded', finalValue: '{"count":20}' },
})
/** The same loader serves route navigation and the trace reader's fetcher. */
function load(request: Request): ActivityPage {
  const query = new URL(request.url).searchParams
  const page = fake.load(query)
  const row = allRows.find((item) => item.name === query.get('record'))
  if (!row) return page
  const parent =
    row.kind === 'run'
      ? row
      : 'run' in row
        ? allRows.find((item) => item.kind === 'run' && item.name === row.run)
        : undefined
  const context = parent?.kind === 'run' ? runContext(parent) : undefined
  let detail: ActivityPage['detail'] = null
  if (row.kind === 'task') detail = { kind: 'task', task: row }
  if (row.kind === 'run') detail = runContext(row)
  if (row.kind === 'invocation')
    detail = {
      kind: 'invocation',
      invocation: row,
      context,
      arguments: '{"limit":20}',
      result: { kind: 'upstream_outcome', value: '{"count":20}' },
      requests: [],
      request: null,
      requestUnavailable: false,
    }
  if (row.kind === 'output')
    detail = {
      kind: 'output',
      run: row.run,
      context,
      event:
        row.eventKind === 'program.emitted'
          ? {
              kind: 'program.emitted',
              sequence: row.name.split('/').at(-1)!,
              occurredAt: row.startedAt,
              value: '{"count":20}',
            }
          : {
              kind: 'program.logged',
              sequence: row.name.split('/').at(-1)!,
              occurredAt: row.startedAt,
              level: 'info',
              message: 'Collected issues 20',
            },
    }
  return { ...page, selected: row.name, selectedRow: row, detail }
}
const fixtureWorkspace = {
  path: '/workspaces/finance',
  displayName: 'Finance',
  effectiveRole: 'owner',
  state: 'active',
  mcpEndpoint: 'https://coral.example.com/mcp',
  connectEndpoint: 'https://coral.example.com/mcp',
  etag: 'fixture',
} as const
// Storybook cannot import the route modules' server-only dependencies. Reuse the shell's
// actual layout and navigation components around the real Activity route content instead.
function Shell() {
  return (
    <AppFrame
      navigation={
        <Sidebar
          initialIsMinimized={false}
          workspace={fixtureWorkspace}
          workspaces={[fixtureWorkspace]}
        />
      }
    >
      <BreadcrumbRoot
        value={{
          id: 'workspace',
          type: 'link',
          text: fixtureWorkspace.displayName,
          to: fixtureWorkspace.path,
        }}
      >
        <Outlet />
      </BreadcrumbRoot>
    </AppFrame>
  )
}
function Route() {
  const page = useLoaderData<ActivityPage>()
  return (
    <PageLayout variant="split" breadcrumbs={trail([], 'Activity')}>
      <LiveActivity initial={page} providers={providers} />
    </PageLayout>
  )
}
const activityStub = (loader: typeof load) =>
  createRoutesStub([
    {
      path: '/',
      Component: Shell,
      children: [
        {
          path: 'workspaces/finance/activity',
          loader: ({ request }) => ({
            ...loader(request),
            workspace: fixtureWorkspace,
          }),
          Component: Route,
        },
      ],
    },
  ])
const Stub = activityStub(load)
const approvalExamples = {
  pending: approvalStats('pending'),
  declined: approvalStats('declined'),
  approved: approvalStats('approved'),
}
const approvalStubs = {
  pending: activityStub(approvalExamples.pending.load),
  declined: activityStub(approvalExamples.declined.load),
  approved: activityStub(approvalExamples.approved.load),
}
function ActivityFullPage({
  initialEntry = '/workspaces/finance/activity',
  approvalState,
}: {
  initialEntry?: string
  approvalState?: ApprovalStatsState
}) {
  const Routes = approvalState ? approvalStubs[approvalState] : Stub
  return (
    <div style={{ height: '100vh', display: 'flex', flexDirection: 'column' }}>
      <Routes initialEntries={[initialEntry]} />
    </div>
  )
}
const meta = {
  title: 'Activity/Full page',
  component: ActivityFullPage,
  parameters: { layout: 'fullscreen' },
  beforeEach: () => {
    // No backend: keep observation open; route and fetcher reads use the stub loader.
    const fetch = spyOn(globalThis, 'fetch').mockImplementation(async (_input, init) => {
      const stream = new ReadableStream({
        start(controller) {
          const heartbeat = () =>
            controller.enqueue(new TextEncoder().encode('data: {"kind":"heartbeat"}\n\n'))
          heartbeat()
          const timer = setInterval(heartbeat, 5000)
          init?.signal?.addEventListener(
            'abort',
            () => {
              clearInterval(timer)
              controller.close()
            },
            { once: true },
          )
        },
      })
      return new Response(stream, { headers: { 'Content-Type': 'text/event-stream' } })
    })
    return () => fetch.mockRestore()
  },
} satisfies Meta<typeof ActivityFullPage>
export default meta
type Story = StoryObj<typeof meta>
export const Representative: Story = {}
/** The current Activity page, opened on the completed task for stats design review. */
export const DonutStats: Story = {
  args: {
    initialEntry: `/workspaces/finance/activity?tree=1&record=${encodeURIComponent(completed.name)}&expand=${encodeURIComponent(completed.name)}`,
  },
}
/** Current full-page review, with a fixed clock and the exact recorded approval selected. */
function approvalStatsStory(state: ApprovalStatsState): Story {
  const example = approvalExamples[state]
  return {
    beforeEach: freezeApprovalStatsClock,
    args: { approvalState: state, initialEntry: example.initialEntry },
    parameters: {
      docs: {
        description: {
          story:
            state === 'pending'
              ? 'Pending at the fixed clock: 10s pre-dispatch wait, no provider dispatch.'
              : state === 'declined'
                ? 'Denied after an 8s pre-dispatch wait. The call never dispatches.'
                : 'Approved after an 8s pre-dispatch wait, then a separately recorded 1.5s successful provider call.',
        },
      },
    },
    play: async ({ canvasElement }) => {
      const canvas = within(canvasElement.ownerDocument.body)
      const chart = await canvas.findByRole('group', { name: 'Time breakdown chart' })
      await waitFor(() => expect(chart).not.toHaveAttribute('aria-busy', 'true'))
      const parts = within(chart).getByRole('list', { name: 'Time by part' })
      const times =
        state === 'pending'
          ? ['1.00s', '0ms', '11.0s']
          : state === 'declined'
            ? ['2.00s', '0ms', '10.0s']
            : ['1.50s', '1.50s', '9.00s']
      for (const [index, label] of ['Programs', 'Provider calls', 'Outside Coral'].entries())
        await expect(within(parts).getByText(label).closest('li')).toHaveTextContent(times[index]!)
      // The ring holds the total, or a line under the parts does where it makes room (#3717).
      // One of the two shows, and the other is not drawn.
      const totals = within(chart)
        .getAllByText('12.0s')
        .filter((total) => total.checkVisibility({ visibilityProperty: true }))
      await expect(totals).toHaveLength(1)
      const review = await within(canvasElement.ownerDocument.body).findByRole('region', {
        name: `Review ${example.request.callPath}`,
      })
      await waitFor(() => expect(review).toBeVisible())
      await expect(
        within(review.querySelector('header')!).getByText(
          state === 'pending'
            ? 'Approval required'
            : state === 'declined'
              ? 'Declined'
              : 'Approved',
        ),
      ).toBeVisible()
      if (state !== 'pending') await expect(review).toHaveTextContent(example.request.comment!)
      if (state === 'pending')
        await expect(canvas.getByText('Work is in progress. These values change.')).toBeVisible()
    },
  }
}
export const ApprovalPending: Story = { ...approvalStatsStory('pending'), name: 'Approval pending' }
export const ApprovalDeniedAfterWait: Story = {
  ...approvalStatsStory('declined'),
  name: 'Approval denied after 8s',
}
export const ApprovalApprovedAfterWait: Story = {
  ...approvalStatsStory('approved'),
  name: 'Approval approved after 8s',
}
/**
 * The stacked drawer layout (#3717). No task opens by itself. A task opens a drawer over
 * the list, which stays usable beside it. Full screen widens that same drawer, Escape
 * undoes one step at a time from the list too, and closing returns to the last task.
 */
export const TaskDrawerChecks: Story = {
  play: async ({ canvasElement, userEvent }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const body = within(canvasElement.ownerDocument.body)
    const tasks = within(await body.findByRole('table', { name: 'Tasks and runs' }))
    const link = (name: string) => tasks.getByRole('link', { name })
    await expect(body.queryByRole('dialog')).toBeNull()
    await expect(body.queryByRole('table', { name: 'Activity records' })).toBeNull()

    await userEvent.click(link('Audit support history'))
    const drawer = await settledDrawer(canvasElement.ownerDocument)
    const shows = (title: string) =>
      waitFor(() =>
        expect(within(drawer).getByRole('heading', { name: title, level: 2 })).toBeVisible(),
      )
    await shows('Audit support history')
    // calc(100vw - min(520px, 38vw)) leaves 520px of the list at this width.
    await expect(drawer.getBoundingClientRect().width).toBeCloseTo(920, 0)

    // A press on the page beside the drawer leaves it open.
    await userEvent.click(body.getByRole('heading', { name: 'Your recent activity' }))
    await expect(body.getByRole('dialog', { name: 'Task activity' })).toBe(drawer)

    // Another task replaces the content of this drawer, and the arrows go on from it.
    await userEvent.click(link('Summarize the open support queue'))
    await shows('Summarize the open support queue')
    await waitFor(() => expect(link('Summarize the open support queue')).toHaveFocus())
    await press('{ArrowDown}')
    await shows('Audit support history')
    await expect(link('Audit support history')).toHaveFocus()
    await press('{ArrowUp}')
    await shows('Summarize the open support queue')
    await userEvent.click(link('Audit support history'))
    await shows('Audit support history')
    await expect(body.getByRole('dialog', { name: 'Task activity' })).toBe(drawer)

    const records = within(drawer).getByRole('table', { name: 'Activity records' })
    const row = () =>
      records.querySelector<HTMLElement>('[data-record-key$="/support-audit-1-listIssues"]')!
    await waitFor(() => expect(row()).not.toBeNull())
    await userEvent.click(within(row()).getByRole('link'))
    const details = await within(drawer).findByRole('region', { name: 'Activity details' })
    const program = await within(details).findByRole('region', { name: 'Accepted source' })
    await userEvent.click(within(drawer).getByRole('button', { name: 'Full screen' }))
    await waitFor(() => expect(drawer.getBoundingClientRect().width).toBeCloseTo(1440, 0))
    // Full screen, the drawer is a modal: the list it covers leaves the accessibility tree.
    await waitFor(() => expect(body.queryByRole('table', { name: 'Tasks and runs' })).toBeNull())
    // The same elements, with the same row selected: nothing mounted anew.
    await expect(body.getByRole('dialog', { name: 'Task activity' })).toBe(drawer)
    await expect(within(drawer).getByRole('table', { name: 'Activity records' })).toBe(records)
    await expect(within(details).getByRole('region', { name: 'Accepted source' })).toBe(program)
    await expect(row()).toHaveAttribute('aria-selected', 'true')

    // A short window holds both panels at their least heights, and the divider between
    // them reports the share they have, not the one the drawer opened with.
    await resizeViewport(1440, 600)
    const divider = within(drawer).getByRole('separator', { name: 'Resize timeline and details' })
    const height = (element: Element) => element.getBoundingClientRect().height
    await waitFor(() => {
      const [above, below] = [height(divider.previousElementSibling!), height(details)]
      expect(above / (above + below)).toBeGreaterThan(0.6)
      expect(divider).toHaveAttribute(
        'aria-valuenow',
        `${Math.round((above * 100) / (above + below))}`,
      )
    })
    await resizeViewport(1440, 900)

    // The keyboard reaches the control, and its first Escape still leaves full screen.
    await userEvent.click(within(drawer).getByRole('button', { name: 'Exit full screen' }))
    await userEvent.click(within(drawer).getByRole('button', { name: 'Full screen' }))
    within(drawer).getByRole('button', { name: 'Close details' }).focus()
    await userEvent.tab()
    await expect(within(drawer).getByRole('button', { name: 'Exit full screen' })).toHaveFocus()
    await press('{Escape}')
    await waitFor(() => expect(drawer.getBoundingClientRect().width).toBeCloseTo(920, 0))
    await expect(details).toBeVisible()

    // From the list, one press at a time: full screen, the details, then the drawer.
    await userEvent.click(within(drawer).getByRole('button', { name: 'Full screen' }))
    await press('{Escape}')
    await waitFor(() => expect(drawer.getBoundingClientRect().width).toBeCloseTo(920, 0))
    await expect(details).toBeVisible()
    link('Audit support history').focus()
    await press('{Escape}')
    await waitFor(() => expect(details).not.toBeInTheDocument())
    await expect(body.getByRole('dialog', { name: 'Task activity' })).toBe(drawer)
    await press('{ArrowUp}')
    await shows('Summarize the open support queue')
    await press('{Escape}')
    // The leaving drawer keeps its task until it is gone.
    await waitFor(() => expect(drawer).toHaveAttribute('data-ending-style'))
    await expect(drawer).toHaveTextContent('Summarize the open support queue')
    await waitFor(() => expect(body.queryByRole('dialog')).toBeNull())
    await expect(link('Summarize the open support queue')).toHaveFocus()

    // A full-screen drawer that the window narrows around has no full screen left to
    // leave, so the first press closes the details.
    await userEvent.click(link('Audit support history'))
    const reopened = await settledDrawer(canvasElement.ownerDocument)
    const first = () =>
      reopened.querySelector<HTMLElement>('[data-record-key$="/support-audit-1-listIssues"]')!
    await waitFor(() => expect(first()).not.toBeNull())
    await userEvent.click(within(first()).getByRole('link'))
    const narrowed = await within(reopened).findByRole('region', { name: 'Activity details' })
    await userEvent.click(within(reopened).getByRole('button', { name: 'Full screen' }))
    await resizeViewport(800, 900)
    // The narrow drawer has rendered once it offers no full screen to leave.
    await waitFor(() =>
      expect(within(reopened).queryByRole('button', { name: 'Exit full screen' })).toBeNull(),
    )
    narrowed.focus()
    await press('{Escape}')
    await waitFor(() => expect(narrowed).not.toBeInTheDocument())
    await expect(body.getByRole('dialog', { name: 'Task activity' })).toBe(reopened)
  },
}
export const VirtualizedTimelineChecks: Story = {
  args: {
    initialEntry: `/workspaces/finance/activity?tree=1&record=${encodeURIComponent(audit.name)}&expand=${encodeURIComponent(audit.name)}`,
  },
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1512, 982)
    const table = await within(canvasElement.ownerDocument.body).findByRole('table', {
      name: 'Activity records',
    })
    const first = () => table.querySelector('[data-record-key$="/runs/support-audit-1"]')
    const last = () => table.querySelector('[data-record-key$="/runs/support-audit-24"]')
    const mounted = () => table.querySelectorAll('[data-record-key]').length
    await waitFor(() => expect(first()).toBeInTheDocument())
    expect(last()).not.toBeInTheDocument()
    expect(mounted()).toBeLessThan(80)

    table.scrollTop = table.scrollHeight
    await waitFor(() => {
      expect(last()).toBeInTheDocument()
      expect(first()).not.toBeInTheDocument()
      expect(mounted()).toBeLessThan(80)
    })
  },
}
export const MinimapAndHeaderStackingChecks: Story = {
  args: {
    initialEntry: `/workspaces/finance/activity?tree=1&record=${encodeURIComponent(completed.name)}&expand=${encodeURIComponent(completed.name)}`,
  },
  play: async ({ canvasElement, userEvent }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1512, 982)
    const canvas = within(canvasElement.ownerDocument.body)
    const tasks = await canvas.findByRole('table', { name: 'Tasks and runs' })
    await userEvent.click(within(tasks).getByRole('link', { name: 'Audit support history' }))
    const table = await canvas.findByRole('table', { name: 'Activity records' })
    const records = within(table)
    const [mark] = await records.findAllByRole('link', { name: 'emission #2' })
    const head = records
      .getByRole('columnheader', { name: 'Timeline' })
      .closest('[role="rowgroup"]')!
    const center = ({ top, bottom }: DOMRect) => (top + bottom) / 2
    table.scrollTop += center(mark!.getBoundingClientRect()) - center(head.getBoundingClientRect())
    // A mark under the header must stay behind it and must not intercept its pointer.
    await waitFor(() => {
      const box = mark!.getBoundingClientRect()
      const y = center(box)
      const header = head.getBoundingClientRect()
      expect(y).toBeGreaterThanOrEqual(header.top)
      expect(y).toBeLessThanOrEqual(header.bottom)
      expect(head.contains(document.elementFromPoint((box.left + box.right) / 2, y))).toBe(true)
    })
    for (let step = 0; step < 3; step++)
      await userEvent.click(canvas.getByRole('button', { name: 'Zoom in' }))
    const minimap = canvas.getByRole('slider', { name: 'Visible time range' })
    minimap.focus()
    await press('{Shift>}{ArrowLeft}{ArrowLeft}{ArrowLeft}{/Shift}')
    table.scrollTop = 0
    const start = minimap.getAttribute('aria-valuenow')
    await press('{ArrowRight}')
    await waitFor(() => expect(minimap.getAttribute('aria-valuenow')).not.toBe(start))
    // Revealing the first row can align its border by one CSS pixel.
    expect(table.scrollTop).toBeLessThanOrEqual(1)
    await press('{Shift>}{ArrowRight}{/Shift}')
    await waitFor(() => expect(table.scrollTop).toBeGreaterThan(0))
  },
}
/** A pointer pan changes time, not the reader's vertical position; a click opts into the jump. */
export const MinimapPointerNavigationChecks: Story = {
  args: {
    initialEntry: `/workspaces/finance/activity?tree=1&record=${encodeURIComponent(audit.name)}&expand=${encodeURIComponent(audit.name)}`,
  },
  play: async ({ canvasElement, userEvent }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1512, 982)
    const canvas = within(canvasElement.ownerDocument.body)
    const table = await canvas.findByRole('table', { name: 'Activity records' })
    await within(table).findAllByRole('link')
    for (let step = 0; step < 3; step++)
      await userEvent.click(canvas.getByRole('button', { name: 'Zoom in' }))
    const minimap = canvas.getByRole('slider', { name: 'Visible time range' })
    minimap.focus({ preventScroll: true })
    table.scrollTop = 0
    const top = table.scrollTop
    const strip = minimap.parentElement!.getBoundingClientRect()
    const window = minimap.getBoundingClientRect()
    await drag(
      { x: window.left + window.width / 2, y: window.top + window.height / 2 },
      { x: strip.right - 8, y: window.top + window.height / 2 },
    )
    await expect(table.scrollTop).toBe(top)
    await waitFor(() =>
      expect(
        canvasElement.ownerDocument.body.querySelector('[data-minimap-click-hint]'),
      ).toBeInTheDocument(),
    )
    await waitFor(
      () =>
        expect(
          canvasElement.ownerDocument.body.querySelector('[data-minimap-click-hint]'),
        ).not.toBeInTheDocument(),
      { timeout: 3000 },
    )
    await click(minimap)
    await waitFor(() => expect(table.scrollTop).toBeGreaterThan(top))
    await waitFor(() =>
      expect(
        canvasElement.ownerDocument.body.querySelector('[data-minimap-click-hint]'),
      ).not.toBeInTheDocument(),
    )
  },
}

/** Browser checks live separately so the named preview opens untouched. */
export const OneLineTableChecks: Story = {
  args: {
    initialEntry: `/workspaces/finance/activity?tree=1&record=${encodeURIComponent(ongoing.name)}&expand=${encodeURIComponent(ongoing.name)}`,
  },
  play: async ({ canvasElement, userEvent }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const canvas = within(canvasElement.ownerDocument.body)
    const tasks = await canvas.findByRole('table', { name: 'Tasks and runs' })
    const table = await canvas.findByRole('table', { name: 'Activity records' })
    await userEvent.click(
      within(tasks).getByRole('link', { name: 'Summarize the open support queue' }),
    )
    await waitFor(() =>
      expect(
        within(table).queryByRole('link', { name: 'Inspect support batch 5' }),
      ).not.toBeInTheDocument(),
    )
    await userEvent.click(
      within(tasks).getByRole('link', { name: 'Investigate recurring support themes' }),
    )
    await within(table).findByRole('link', { name: 'Inspect support batch 5' })
    for (const label of ['RECORD', 'DUR', 'CONTEXT'])
      await expect(within(table).getByText(label)).toBeVisible()
    const run = within(table).getByRole('link', { name: 'Inspect support batch 1' })
    const row = run.closest('[role="row"]')!
    const bar = row.querySelector('[data-timeline-bar]')!
    await expect(bar.getBoundingClientRect().top).toBeLessThan(run.getBoundingClientRect().bottom)
    await expect(within(row as HTMLElement).getByText('2.7s')).toBeVisible()
    const child = () => table.querySelector('[data-record-key$="/0-research-list"]')
    const group = within(row as HTMLElement)
    await waitFor(() => expect(child()).toBeInTheDocument())
    await userEvent.click(group.getByRole('button', { name: 'Collapse record' }))
    await waitFor(() => expect(child()).not.toBeInTheDocument())
    await userEvent.click(group.getByRole('button', { name: 'Expand record' }))
    await waitFor(() => expect(child()).toBeInTheDocument())
    await userEvent.click(run)
    // The drawer animates in, so check it until it shows, not once.
    await waitFor(() =>
      expect(within(canvasElement.ownerDocument.body).getByRole('dialog')).toBeVisible(),
    )
    await expect(table).toHaveFocus()
    await press('[Space]')
    await waitFor(() => expect(child()).not.toBeInTheDocument())
    await press('[Space]')
    await waitFor(() => expect(child()).toBeInTheDocument())
  },
}
/** Browser-only interaction coverage; the preview story above never drives itself. */
export const InteractiveChecks: Story = {
  ...Representative,
  play: async ({ canvasElement, userEvent }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const canvas = within(canvasElement.ownerDocument.body)
    await expect(await canvas.findByRole('link', { name: 'Tools' })).toBeVisible()
    await expect(canvas.getByRole('link', { name: 'Activity' })).toHaveAttribute(
      'href',
      '/workspaces/finance/activity',
    )
    const tasks = within(await canvas.findByRole('table', { name: 'Tasks and runs' }))
    await waitFor(() =>
      expect(
        tasks.getByRole('link', { name: 'Investigate recurring support themes' }),
      ).toBeVisible(),
    )
    await userEvent.click(tasks.getByRole('link', { name: 'Summarize the open support queue' }))
    await waitFor(() =>
      expect(fake.calls.some((query) => query.getAll('expand').includes(completed.name))).toBe(
        true,
      ),
    )
    await expect(await canvas.findByRole('table', { name: 'Activity records' })).toBeVisible()
    // The Task you leave also has an "Inspect support batch 1", so wait for this Task's Run.
    const run = await waitFor(() => {
      const link = canvasElement.ownerDocument.body.querySelector<HTMLElement>(
        '[data-record-link][href*="invoices-1"]',
      )
      expect(link).toBeVisible()
      return link!
    })
    await waitFor(() => expect(fake.calls.some((query) => query.get('load') === 'page')).toBe(true))
    await userEvent.click(run)
    const runRow = run.closest('[role="row"]')!
    await waitFor(() => expect(runRow).toHaveAttribute('aria-selected', 'true'))
    const timeline = canvas.getByRole('table', { name: 'Activity records' })
    const childRow = await waitFor(() => {
      const row = timeline.querySelector<HTMLElement>('[data-record-key$="/0-invoices-list"]')
      expect(row).toBeInTheDocument()
      return row!
    })
    for (const shape of ['circle', 'diamond']) {
      await waitFor(() => {
        const mark = childRow.querySelector<HTMLElement>(`[data-timeline-mark="${shape}"]`)!
        expect(mark).not.toBeNull()
        const box = mark.getBoundingClientRect()
        // The two marks sit a few pixels apart once the whole Task has loaded, and the later
        // one lies on top. The diamond comes first, so only its leading edge is sure to be bare.
        const x = shape === 'diamond' ? box.x + 3 : box.x + box.width / 2
        expect(document.elementFromPoint(x, box.y + box.height / 2)).toBe(mark)
      })
    }
    const log = within(childRow).getByRole('link', { name: 'log #2' })
    await userEvent.click(log)
    await expect(
      await within(canvasElement.ownerDocument.body).findByText('Collected issues 20'),
    ).toBeVisible()
    const call = within(timeline).getAllByRole('link', { name: 'coral.private.collectIssues' })[0]!
    await userEvent.click(call)
    // A step from the call starts only once the call is the selected record.
    await waitFor(() =>
      expect(call.closest('[role="row"]')).toHaveAttribute('aria-selected', 'true'),
    )
    const motion = recordAnimations((target) =>
      Boolean(target.closest('[aria-label="Selected record"]')),
    )
    try {
      // The nested call is loaded by the trace reader, outside the Run's own window.
      timeline.focus({ preventScroll: true })
      await press('{ArrowDown}')
      await waitFor(() => expect(childRow).toHaveAttribute('aria-selected', 'true'))
      await waitFor(() =>
        expect(
          motion.started.some(
            ({ note, transforms }) =>
              note && transforms.join(',') === 'translateY(100%),translateY(0)',
          ),
        ).toBe(true),
      )
    } finally {
      motion.stop()
    }
    for (const name of ['emission #1', 'log #2']) {
      await press('{ArrowDown}')
      await waitFor(() =>
        expect(within(childRow).getByRole('link', { name })).toHaveAttribute(
          'aria-current',
          'true',
        ),
      )
    }
    // With no siblings at either tool level, → goes to the enclosing Run's next sibling.
    timeline.focus({ preventScroll: true })
    await press('{ArrowRight}')
    await waitFor(() =>
      expect(timeline.querySelector('[data-record-key$="/runs/invoices-2"]')).toHaveAttribute(
        'aria-selected',
        'true',
      ),
    )
  },
}

/** Opens the audit task, which holds far more records than the table draws at once. */
async function openAudit(canvasElement: HTMLElement) {
  await resizeViewport(1512, 982)
  const canvas = within(canvasElement.ownerDocument.body)
  const tasks = await canvas.findByRole('table', { name: 'Tasks and runs' })
  await click(within(tasks).getByRole('link', { name: 'Audit support history' }))
  const table = await canvas.findByRole('table', { name: 'Activity records' })
  const row = (id: string) => table.querySelector<HTMLElement>(`[data-record-key$="/${id}"]`)
  await waitFor(() => expect(row('invocations/support-audit-1-listComments')).not.toBeNull())
  /** Waits until `id` is the current match, drawn, tinted and inside the table. */
  const current = (id: string, kind = 'invocations') =>
    waitFor(() => {
      const found = row(`${kind}/${id}`)!
      expect(found).toHaveAttribute('data-found')
      expect(found).toHaveAttribute('data-active')
      expect(found.getBoundingClientRect().top).toBeGreaterThanOrEqual(
        table.getBoundingClientRect().top,
      )
      expect(found.getBoundingClientRect().bottom).toBeLessThanOrEqual(
        table.getBoundingClientRect().bottom,
      )
    })
  const ticks = (kind = '') =>
    canvasElement.ownerDocument.body.querySelectorAll(
      `[data-timeline-match${kind && `="${kind}"`}]`,
    )
  const field = canvas.getByRole('searchbox', { name: 'Find in task' })
  const button = (name: string) => canvas.getByRole('button', { name })
  const details = () =>
    within(canvasElement.ownerDocument.body).queryByRole('region', { name: 'Activity details' })
  return { canvas, tasks, table, row, current, ticks, field, button, details }
}

/** The request: search in a task marks its matches and gives a way to step through them. */
export const FindInTaskChecks: Story = {
  ...Representative,
  play: async ({ canvasElement, userEvent }) => {
    if (!(await inTestBrowser())) return
    const { canvas, tasks, table, row, current, ticks, field, button, details } =
      await openAudit(canvasElement)

    await userEvent.type(field, 'COMMENTS')
    await canvas.findByText('1 of 24')
    await current('support-audit-1-listComments')
    const first = row('invocations/support-audit-1-listComments')!
    await expect(first.querySelector('mark')).toHaveTextContent('Comments')
    // Marking hides no row, and typing opens nothing.
    await expect(row('invocations/support-audit-1-listIssues')).not.toHaveAttribute('data-found')
    await expect(details()).not.toBeInTheDocument()
    await expect(ticks()).toHaveLength(24)
    await expect(ticks('current')).toHaveLength(1)

    // Back past the first reaches the last, far below what the table had drawn.
    await expect(row('invocations/support-audit-24-listComments')).not.toBeInTheDocument()
    await press('{Shift>}{Enter}{/Shift}')
    await canvas.findByText('24 of 24')
    await current('support-audit-24-listComments')
    await press('{Enter}')
    await canvas.findByText('1 of 24')
    await current('support-audit-1-listComments')
    await userEvent.click(button('Next match'))
    await canvas.findByText('2 of 24')
    await current('support-audit-2-listComments')
    await userEvent.click(button('Previous match'))
    await canvas.findByText('1 of 24')

    // Matches that collapsed records hide still count. A step opens only their own records.
    await userEvent.click(button('Collapse all records'))
    await waitFor(() => expect(row('invocations/support-audit-1-listComments')).toBeNull())
    await expect(canvas.getByText('24 matches')).toBeVisible()
    await expect(ticks()).toHaveLength(24)
    await userEvent.click(button('Next match'))
    await current('support-audit-1-listComments')
    await expect(row('invocations/support-audit-2-listComments')).toBeNull()
    await userEvent.click(button('Next match'))
    await current('support-audit-2-listComments')
    await expect(row('invocations/support-audit-3-listComments')).toBeNull()

    // A zoomed time axis moves to a match outside it and keeps its zoom.
    await userEvent.click(field)
    for (let step = 0; step < 3; step++) await userEvent.click(button('Zoom in'))
    const shown = canvas.getByRole('slider', { name: 'Visible time range' })
    const before = shown.getBoundingClientRect()
    await userEvent.click(field)
    await press('{Shift>}{Enter}{Enter}{Enter}{/Shift}')
    await current('support-audit-23-listComments')
    await waitFor(() => {
      const after = shown.getBoundingClientRect()
      expect(after.left).toBeGreaterThan(before.right)
      expect(Math.abs(after.width - before.width)).toBeLessThan(1)
    })

    // A run is found by its intent, which its row then spells. A step brings you back to
    // the only match after you scrolled away from it.
    await userEvent.click(button('Expand all records'))
    await userEvent.clear(field)
    await userEvent.type(field, 'audit support batch 23')
    await canvas.findByText('1 of 1')
    await current('support-audit-23', 'runs')
    await expect(row('runs/support-audit-23')!.querySelector('mark')).toHaveTextContent(
      'Audit support batch 23',
    )
    table.scrollTop = 0
    await waitFor(() => expect(row('runs/support-audit-23')).toBeNull())
    await userEvent.click(field)
    await press('{Enter}')
    await current('support-audit-23', 'runs')

    // Only a logo stands for the provider in a row, so a match on its name spells it.
    await userEvent.clear(field)
    await userEvent.type(field, 'linear.getUser')
    await waitFor(() => expect(table.querySelector('mark')).toHaveTextContent('linear.getUser'))

    await userEvent.clear(field)
    await userEvent.type(field, 'zebra')
    await canvas.findByText('No matches')
    await expect(ticks()).toHaveLength(0)
    await expect(table.querySelector('[data-found]')).toBeNull()
    await expect(button('Next match')).toBeDisabled()
    await userEvent.click(button('Clear search'))
    await expect(field).toHaveValue('')

    // The text stays when another task opens.
    await userEvent.type(field, 'collect')
    await userEvent.click(
      within(tasks).getByRole('link', { name: 'Summarize the open support queue' }),
    )
    await waitFor(() => expect(row('runs/support-audit-1')).toBeNull())
    await expect(canvas.getByRole('searchbox', { name: 'Find in task' })).toHaveValue('collect')
  },
}

/** Open details follow a step through the matches, and typing never changes them. */
export const FindWithDetailsChecks: Story = {
  ...Representative,
  play: async ({ canvasElement, userEvent }) => {
    if (!(await inTestBrowser())) return
    const { canvas, table, row, current, field, details } = await openAudit(canvasElement)
    await userEvent.type(field, 'comments')
    await current('support-audit-1-listComments')
    const link = (batch: number) =>
      within(row(`invocations/support-audit-${batch}-listComments`)!).getByRole('link')
    const shown = (id: string) =>
      waitFor(() => expect(row(`invocations/${id}`)).toHaveAttribute('aria-selected', 'true'))
    await userEvent.click(link(1))
    await shown('support-audit-1-listComments')
    await waitFor(() => expect(details()).toBeVisible())
    // Step once the details have taken their place under the table: until then the table
    // is still taking its new size.
    await waitFor(() => {
      const panel = details()!.getBoundingClientRect()
      expect(panel.right).toBeLessThanOrEqual(window.innerWidth)
      expect(table.getBoundingClientRect().bottom).toBeLessThanOrEqual(panel.top)
    })

    await userEvent.click(field)
    await press('{Enter}')
    await shown('support-audit-2-listComments')
    await current('support-audit-2-listComments')
    await canvas.findByText('2 of 24')

    await userEvent.clear(field)
    await userEvent.type(field, 'getUser')
    await waitFor(() => expect(table.querySelector('[data-found]')).toBeInTheDocument())
    await expect(row('invocations/support-audit-2-listComments')).toHaveAttribute(
      'aria-selected',
      'true',
    )
    await expect(details()).toBeVisible()
  },
}

// Intent: the requested semicircle reference above the overview strip, with the
// requested blurred background over the controls that reaches 8 px past the icons.
const seekerOf = async (canvasElement: HTMLElement) => {
  await settledDrawer(canvasElement.ownerDocument)
  const group = await within(canvasElement.ownerDocument.body).findByRole('group', {
    name: 'Records on the overview',
  })
  const dot = (id: string) =>
    group.querySelector<HTMLElement>(`[data-seeker-record$="/${id}"]`) as HTMLElement
  const arc = group.querySelector<HTMLElement>('[data-seeker-arc]')!
  /** Where the dots of one audit batch, its Run and its calls, are. */
  const batch = (index: number) =>
    [...group.querySelectorAll('[data-seeker-record]')]
      .filter((icon) =>
        new RegExp(`/support-audit-${index}(-[a-z]+)?$`, 'i').test(
          icon.getAttribute('data-seeker-record')!,
        ),
      )
      .map((icon) => middle(icon).x)
  const lifted = () => [...group.querySelectorAll<HTMLElement>('[data-seeker-lifted]')]
  return {
    group,
    dot,
    dots: () => within(group).queryAllByRole('button'),
    lifted,
    liftedIds: () => lifted().map((icon) => icon.dataset.seekerRecord!.split('/').at(-1)),
    /** The counts beside the arc, left then right, as they show. */
    more: () =>
      [...group.querySelectorAll<HTMLElement>('[data-seeker-more]')].map((badge) =>
        badge.hidden ? '' : badge.textContent,
      ),
    arc,
    /** A place no dot is near: halfway between the third audit batch and the fourth. */
    emptyTime: () => (Math.max(...batch(3)) + Math.min(...batch(4))) / 2,
    center: () => middle(arc).x,
    apex: () => lifted().find((icon) => Math.abs(middle(icon).x - middle(arc).x) < 1),
  }
}
const middle = (element: Element) => {
  const box = element.getBoundingClientRect()
  return { x: box.left + box.width / 2, y: box.top + box.height / 2 }
}
const auditEntry = `/workspaces/finance/activity?tree=1&record=${encodeURIComponent(audit.name)}&expand=${encodeURIComponent(audit.name)}`
/** The tenth audit Run's records: dots within 10 px of each other, 30 px or more from the next Run's. */
const tenth = [
  'support-audit-10-getIssue',
  'support-audit-10-listComments',
  'support-audit-10-getUser',
  'support-audit-10-listIssueLabels',
  'support-audit-10-listProjects',
]

export const OverviewSeekerPointerChecks: Story = {
  args: { initialEntry: auditEntry },
  play: async ({ canvasElement, userEvent }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const canvas = within(canvasElement.ownerDocument.body)
    const table = await canvas.findByRole('table', { name: 'Activity records' })
    const seeker = await seekerOf(canvasElement)
    await waitFor(() => expect(seeker.dot('support-audit-24-getTeam')).not.toBeNull())
    expect(within(seeker.group).queryByRole('button', { name: 'Audit support history' })).toBeNull()

    // A dot sits where its record starts on the axis, as its bar in the table does.
    const run = seeker.dot('runs/support-audit-2')
    const row = table.querySelector('[data-record-key$="/runs/support-audit-2"]')!
    const track = row.querySelector('[data-timeline-track]')!.getBoundingClientRect()
    const bar = row.querySelector('[data-timeline-bar]')!.getBoundingClientRect()
    const axis = seeker.group.getBoundingClientRect()
    expect((middle(run).x - axis.left) / axis.width).toBeCloseTo(
      (bar.left - track.left) / track.width,
      2,
    )

    // A clear lane under the dots, over the strip and under the controls.
    const dots = middle(seeker.dot('support-audit-10-getUser'))
    const strip = canvas.getByRole('slider', { name: 'Visible time range' }).parentElement!
    const controls = canvas.getByRole('group', { name: 'Timeline controls' })
    expect(strip.getBoundingClientRect().top - dots.y).toBeCloseTo(15, 0)
    expect(controls.getBoundingClientRect().bottom).toBeLessThanOrEqual(axis.top)
    expect(seeker.arc).not.toBeVisible()

    // The arc lifts the 5 records nearest the pointer and counts the other 3 beside it.
    await movePointer(dots)
    await waitFor(() => expect(seeker.liftedIds()).toEqual(tenth))
    expect(seeker.more()).toEqual(['+2', '+1'])
    expect(
      within(seeker.group)
        .getAllByRole('img', { name: /more record/ })
        .map((badge) => badge.getAttribute('aria-label')),
    ).toEqual(['2 more records on the left', '1 more record on the right'])
    expect(within(seeker.group).queryByRole('tooltip')).toBeNull()
    await waitFor(() => expect(seeker.arc).toBeVisible())
    // They fill the arc, 44 px around its centre, in timeline order.
    const apex = await waitFor(() => {
      const top = seeker.apex()!
      expect(middle(top).y).toBeCloseTo(dots.y - 44, 0)
      expect(seeker.lifted()[0]!.getBoundingClientRect().left).toBeLessThan(seeker.center() - 50)
      expect(middle(seeker.lifted()[4]!).x - seeker.center()).toBeCloseTo(42, 0)
      return top
    })
    // The background ends 8 px past the icon at the top of the arc.
    await waitFor(() =>
      expect(apex.getBoundingClientRect().top - seeker.arc.getBoundingClientRect().top).toBeCloseTo(
        8,
        0,
      ),
    )

    // Out in the scrub strip the arc does not jump to the pointer: it creeps toward it.
    await movePointer({ x: seeker.center() + 30, y: dots.y })
    expect(seeker.liftedIds()).toContain('support-audit-10-getUser')
    await waitFor(() => expect(seeker.more()).not.toEqual(['+2', '+1']), { timeout: 4000 })
    expect(seeker.liftedIds().every((id) => id!.startsWith('support-audit-10'))).toBe(true)

    // Just past the scrub edge, it jumps on to the next records inside that end.
    await movePointer({ x: dots.x, y: dots.y + 60 })
    await movePointer(dots)
    await waitFor(() => expect(seeker.liftedIds()).toEqual(tenth))
    await movePointer({ x: seeker.center() + 60, y: dots.y })
    await waitFor(() =>
      expect(seeker.liftedIds().every((id) => id!.startsWith('support-audit-11-'))).toBe(true),
    )
    await expect(seeker.lifted()).toHaveLength(5)

    // Over the strip itself the arc follows the pointer directly, over empty time too.
    const stripY = strip.getBoundingClientRect().top + 8
    await movePointer({ x: middle(seeker.dot('support-audit-20-getIssue')).x, y: stripY })
    await waitFor(() =>
      expect(seeker.liftedIds().every((id) => id!.startsWith('support-audit-20'))).toBe(true),
    )
    await movePointer({ x: seeker.emptyTime(), y: stripY })
    await waitFor(() => expect(seeker.lifted()).toHaveLength(0))
    expect(seeker.arc).toBeVisible()
    expect(seeker.more()).toEqual(['', ''])

    // A hovered icon shows its card, and the others make a little room for it.
    await movePointer({ x: dots.x, y: dots.y + 60 })
    await movePointer(dots)
    await waitFor(() => expect(seeker.liftedIds()).toEqual(tenth))
    const top = await waitFor(() => {
      expect(middle(seeker.apex()!).y).toBeCloseTo(dots.y - 44, 0)
      return seeker.apex()!
    })
    const beside = seeker.lifted()[seeker.lifted().indexOf(top) + 1]!
    const was = await waitFor(() => {
      const x = middle(beside).x
      expect(x - seeker.center()).toBeGreaterThan(30)
      return x
    })
    await movePointer(middle(top))
    const card = await within(seeker.group).findByRole('tooltip')
    // It names the record, and the Run it is in.
    const [call, parent] = top.getAttribute('aria-label')!.split(' · ')
    expect(card).toHaveTextContent(call!.split('.').at(-1)!)
    expect(card).toHaveTextContent(`in${parent}`)
    // The card shows whole. The drawer has no room for it above the arc here, so it opens
    // under the strip, clear of the icons.
    expect(card.getBoundingClientRect().top).toBeGreaterThanOrEqual(
      strip.getBoundingClientRect().bottom,
    )
    expect(card.getBoundingClientRect().bottom).toBeLessThanOrEqual(window.innerHeight)
    await waitFor(() => expect(middle(beside).x).toBeGreaterThan(was + 1))

    // Between two icons the pointer is over the controls, and the arc holds its records.
    const between = { x: seeker.center(), y: dots.y - 24 }
    expect(between.y).toBeLessThan(controls.getBoundingClientRect().bottom)
    expect(document.elementFromPoint(between.x, between.y)).toBe(seeker.arc)
    await movePointer(between)
    await waitFor(() => expect(within(seeker.group).queryByRole('tooltip')).toBeNull())
    expect(seeker.liftedIds()).toEqual(tenth)

    // Leaving the seeker closes it.
    await movePointer({ x: dots.x, y: table.getBoundingClientRect().bottom - 20 })
    await waitFor(() => expect(seeker.lifted()).toHaveLength(0))
    await waitFor(() => expect(seeker.arc).not.toBeVisible())

    // A collapsed Run keeps its own dot and gives up its calls' dots.
    const before = seeker.dots().length
    const first = table.querySelector<HTMLElement>('[data-record-key$="/runs/support-audit-1"]')!
    await userEvent.click(within(first).getByRole('button', { name: 'Collapse record' }))
    await waitFor(() => expect(seeker.dots()).toHaveLength(before - 9))
    expect(seeker.dot('runs/support-audit-1')).not.toBeNull()

    // A click on an icon centres the view on its record, shows its row and opens it.
    for (let step = 0; step < 3; step++)
      await userEvent.click(canvas.getByRole('button', { name: 'Zoom in' }))
    const places = new Map(
      seeker.dots().map((dot) => [dot.getAttribute('data-seeker-record')!, middle(dot).x]),
    )
    const far = seeker.dot('support-audit-20-getIssue')
    expect(table.querySelector('[data-record-key$="/support-audit-20-getIssue"]')).toBeNull()
    await movePointer({ x: middle(far).x, y: dots.y })
    const icon = await waitFor(() => {
      const raised = seeker.apex()!
      expect(middle(raised).y).toBeCloseTo(dots.y - 44, 0)
      return raised
    })
    const picked = icon.getAttribute('data-seeker-record')!
    await click(icon)
    await waitFor(() => expect(icon).toHaveAttribute('aria-current', 'true'))
    expect(seeker.lifted()).toHaveLength(0)
    await waitFor(() =>
      expect(table.querySelector(`[data-record-key="${picked}"]`)).toHaveAttribute(
        'aria-selected',
        'true',
      ),
    )
    const view = canvas.getByRole('slider', { name: 'Visible time range' })
    // Opening the record narrows the strip, so compare places as parts of its width.
    const place = (places.get(picked)! - axis.left) / axis.width
    await waitFor(() => {
      const narrowed = view.parentElement!.getBoundingClientRect()
      expect((middle(view).x - narrowed.left) / narrowed.width).toBeCloseTo(place, 2)
    })
    await expect(await within(canvasElement.ownerDocument.body).findByRole('dialog')).toBeVisible()
  },
}

// Intent: the reported fault. Scrubbing to the next record lets one record off the arc and one
// on, each change in its turn, however crowded the dots are.
export const OverviewSeekerCrowdChecks: Story = {
  args: { initialEntry: auditEntry },
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    await waitFor(() => expect(seeker.dot('support-audit-24-getTeam')).not.toBeNull())
    const dots = middle(seeker.dot('support-audit-10-getUser'))
    await movePointer(dots)
    await waitFor(() => expect(seeker.liftedIds()).toEqual(tenth))
    const changes: { at: number; ids: ReturnType<typeof seeker.liftedIds> }[] = [
      { at: 0, ids: tenth },
    ]
    const watch = new MutationObserver(() => {
      const ids = seeker.liftedIds()
      if (ids.join() !== changes.at(-1)!.ids.join()) changes.push({ at: performance.now(), ids })
    })
    watch.observe(seeker.group, { subtree: true, attributeFilter: ['data-seeker-lifted'] })
    // A busy page: up to the first change, each frame's work starts 80 ms after the frame's
    // own time, so that change is drawn late and the ones after it on time.
    const frames = window.requestAnimationFrame
    window.requestAnimationFrame = (draw) =>
      frames.call(window, (time) => {
        const late = performance.now() + 80
        while (changes.length === 1 && performance.now() < late);
        draw(time)
      })
    try {
      await movePointer({ x: seeker.center() - 52, y: dots.y })
      await waitFor(() => expect(changes.length).toBeGreaterThan(3), { timeout: 4000 })
    } finally {
      window.requestAnimationFrame = frames
      watch.disconnect()
    }
    changes.slice(1).forEach(({ at, ids }, step) => {
      const before = changes[step]!.ids
      expect(ids.filter((id) => !before.includes(id)).length).toBeLessThanOrEqual(1)
      expect(before.filter((id) => !ids.includes(id)).length).toBeLessThanOrEqual(1)
      // 250 ms apart as drawn, less the jitter of the two clock readings.
      if (step) expect(at - changes[step]!.at).toBeGreaterThan(230)
    })
  },
}

// Intent: the reported fault. The circle's translation and the icons stay together.
export const OverviewSeekerSyncChecks: Story = {
  args: { initialEntry: auditEntry },
  play: async ({ canvasElement, userEvent }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const canvas = within(canvasElement.ownerDocument.body)
    const seeker = await seekerOf(canvasElement)
    await waitFor(() => expect(seeker.dot('support-audit-24-getTeam')).not.toBeNull())
    // With every Run closed, a window holds one record, at the top of its circle.
    await userEvent.click(canvas.getByRole('button', { name: 'Collapse all records' }))
    await waitFor(() => expect(seeker.dots()).toHaveLength(24))
    const strip = canvas.getByRole('slider', { name: 'Visible time range' }).parentElement!
    const rest = middle(seeker.dot('runs/support-audit-10'))
    const y = strip.getBoundingClientRect().top + 8
    await movePointer({ x: rest.x - 6, y })
    await waitFor(() => expect(middle(seeker.lifted()[0]!).y).toBeCloseTo(rest.y - 44, 0))
    await waitFor(() => expect(seeker.center()).toBeCloseTo(rest.x - 6, 0))
    // Read in the very change that redraws the circle, before anything could ease after it.
    const path = seeker.group.querySelector('[data-seeker-path="arc"]')!
    const apart = new Promise<number[]>((resolve) => {
      const watch = new MutationObserver(() => {
        watch.disconnect()
        const drawn = path.getBoundingClientRect()
        const [, from, to] = /L ([\d.]+) [\d.]+ A [\d. ]+? 0 0 1 ([\d.]+)/.exec(
          path.getAttribute('d')!,
        )!
        const circle = seeker.group.getBoundingClientRect().left + (Number(from) + Number(to)) / 2
        resolve([drawn.height, middle(seeker.lifted()[0]!).x - circle, seeker.center() - circle])
      })
      watch.observe(path, { attributeFilter: ['d'] })
    })
    await movePointer({ x: rest.x + 6, y })
    const [height, icon, background] = await apart
    expect(height).toBeGreaterThan(40)
    expect(Math.abs(icon!)).toBeLessThan(0.5)
    expect(Math.abs(background!)).toBeLessThan(0.5)
  },
}

/** A click on the dots' line, where the apex's record rests, picks that record. */
export const OverviewSeekerLineChecks: Story = {
  args: { initialEntry: auditEntry },
  play: async ({ canvasElement, userEvent }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const table = await within(canvasElement.ownerDocument.body).findByRole('table', {
      name: 'Activity records',
    })
    const seeker = await seekerOf(canvasElement)
    await waitFor(() => expect(seeker.dot('support-audit-24-getTeam')).not.toBeNull())
    // With every Run closed, each has one dot, 30 px from the next.
    await userEvent.click(
      within(canvasElement.ownerDocument.body).getByRole('button', {
        name: 'Collapse all records',
      }),
    )
    await waitFor(() => expect(seeker.dots()).toHaveLength(24))
    const dot = seeker.dot('runs/support-audit-10')
    const rest = middle(dot)
    await movePointer(rest)
    await waitFor(() => expect(middle(dot).y).toBeCloseTo(rest.y - 44, 0))
    expect(seeker.liftedIds()).toEqual(['support-audit-10'])
    expect(seeker.more()).toEqual(['', ''])
    await clickAt(rest)
    await waitFor(() =>
      expect(table.querySelector('[data-record-key$="/runs/support-audit-10"]')).toHaveAttribute(
        'aria-selected',
        'true',
      ),
    )
  },
}

/** The settings of the reference, as controls. The app keeps the defaults. */
export const OverviewSeekerSettings: StoryObj<
  ComponentProps<typeof ActivityFullPage> & SeekerSettings
> = {
  args: {
    ...SEEKER_DEFAULTS,
    initialEntry: auditEntry,
    circle: 'invisible',
    baseline: true,
    scrubOverlay: true,
    dismissWhenEmpty: true,
  },
  argTypes: {
    circle: {
      control: 'select',
      options: ['invisible', 'line', 'radial', 'dotted', 'halo', 'double'],
    },
  },
  render: ({ initialEntry, ...settings }) => (
    <SeekerSettingsContext value={settings}>
      <ActivityFullPage initialEntry={initialEntry} />
    </SeekerSettingsContext>
  ),
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    await waitFor(() => expect(seeker.dot('support-audit-24-getTeam')).not.toBeNull())
    const dots = middle(seeker.dot('support-audit-10-getUser'))
    const line = seeker.group.querySelector('[data-seeker-path="arc"]')!
    const baseline = seeker.group.querySelector('[data-seeker-path="baseline"]')!
    const scrub = seeker.group.querySelector('[data-seeker-scrub]')!
    await movePointer(dots)
    await waitFor(() => expect(seeker.lifted()).toHaveLength(5))
    // The icons lift with no circle, over the line that opens under them and the scrub strip.
    expect(line).not.toBeVisible()
    expect(baseline.getAttribute('d')!.match(/M/g)).toHaveLength(2)
    expect(scrub).toBeVisible()
    // Over empty time there is nothing to show.
    await movePointer({ x: seeker.emptyTime(), y: dots.y + 20 })
    await waitFor(() => expect(seeker.lifted()).toHaveLength(0))
    await waitFor(() => expect(seeker.arc).not.toBeVisible())
  },
}

// Intent: the requested record keys: one Tab stop, arrows, Home, End, Enter, and Escape.
export const OverviewSeekerKeyboardChecks: Story = {
  args: { initialEntry: auditEntry },
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    await waitFor(() => expect(seeker.dot('support-audit-1-getTeam')).not.toBeNull())
    const dots = () => seeker.dots()
    const stops = () => dots().filter((dot) => dot.tabIndex === 0)
    expect(stops()).toEqual([dots()[0]])
    // Focus as Tab would bring it, so the browser shows it as keyboard focus.
    dots()[0]!.focus({ focusVisible: true } as FocusOptions)
    await press('{ArrowRight}')
    await expect(dots()[1]).toHaveFocus()
    const card = await within(seeker.group).findByRole('tooltip')
    await waitFor(() => expect(dots()[1]).toHaveAttribute('data-seeker-lifted'))
    expect(seeker.lifted()).toHaveLength(5)
    expect(dots()[1]).toHaveAttribute('aria-describedby', card.id)
    expect(stops()).toEqual([dots()[1]])
    await press('{End}')
    await expect(dots().at(-1)).toHaveFocus()
    await press('{ArrowLeft}')
    await expect(dots().at(-2)).toHaveFocus()
    await press('{Home}')
    await expect(dots()[0]).toHaveFocus()
    await press('{ArrowRight}')
    await within(seeker.group).findByRole('tooltip')
    await press('{Escape}')
    await waitFor(() => expect(within(seeker.group).queryByRole('tooltip')).toBeNull())
    await expect(dots()[1]).toHaveFocus()
    const picked = dots()[1]!.getAttribute('data-seeker-record')!
    await press('{Enter}')
    const table = await within(canvasElement.ownerDocument.body).findByRole('table', {
      name: 'Activity records',
    })
    await waitFor(() =>
      expect(table.querySelector(`[data-record-key="${picked}"]`)).toHaveAttribute(
        'aria-selected',
        'true',
      ),
    )
  },
}

/**
 * Runs `check` after so much time passes at once that the next tick of the clock moves the
 * dot of work in progress 40 px left of `rest`, past the 16 px that a window left in place
 * would reach. A Storybook spy reads the time itself, so the clock is replaced by hand.
 */
async function afterTimePasses(rest: number, check: () => Promise<unknown>) {
  const now = Date.now
  const jump = ((now() - Date.parse(ongoing.startedAt)) * 40) / (rest - 40)
  Date.now = () => now() + jump
  try {
    await check()
  } finally {
    Date.now = now
  }
}

/** Work in progress lays the dots out again as time passes. The open arc stays with them. */
export const OverviewSeekerLiveChecks: Story = {
  args: {
    initialEntry: `/workspaces/finance/activity?tree=1&record=${encodeURIComponent(ongoing.name)}&expand=${encodeURIComponent(ongoing.name)}`,
  },
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    await waitFor(() => expect(seeker.dot('runs/research-4')).not.toBeNull())
    const run = seeker.dot('runs/research-4')
    // Where the dot rests on the strip, which lifting it does not move.
    const rest = run.offsetLeft
    await movePointer(middle(run))
    await waitFor(() => expect(run).toHaveAttribute('data-seeker-lifted'))
    await afterTimePasses(rest, () =>
      waitFor(
        () => {
          expect(rest - run.offsetLeft).toBeGreaterThan(30)
          expect(run).toHaveAttribute('data-seeker-lifted')
        },
        { timeout: 3000 },
      ),
    )
  },
}

// Intent: the requested Escape key dismisses the record card, while work in progress too.
export const OverviewSeekerDismissChecks: Story = {
  args: OverviewSeekerLiveChecks.args,
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    await waitFor(() => expect(seeker.dot('runs/research-4')).not.toBeNull())
    const run = seeker.dot('runs/research-4')
    const rest = run.offsetLeft
    run.focus({ focusVisible: true } as FocusOptions)
    await within(seeker.group).findByRole('tooltip')
    await press('{Escape}')
    await waitFor(() => expect(within(seeker.group).queryByRole('tooltip')).toBeNull())
    await afterTimePasses(rest, async () => {
      await waitFor(() => expect(rest - run.offsetLeft).toBeGreaterThan(30), { timeout: 3000 })
      // The key put away the card alone: the drawer around it is still open.
      await settledDrawer(canvasElement.ownerDocument)
      await expect(run).toBeVisible()
      expect(within(seeker.group).queryByRole('tooltip')).toBeNull()
    })
  },
}

// Intent: the requested reference marks the selected record on the line. A selected Event has
// no dot of its own, so the dot of the record whose row holds its selection is marked.
const auditEvent = children[children[audit.name]![0]!.name]!.find((row) => row.kind === 'output')!
export const OverviewSeekerEventChecks: Story = {
  args: {
    initialEntry: `/workspaces/finance/activity?tree=1&record=${encodeURIComponent(auditEvent.name)}&expand=${encodeURIComponent(audit.name)}&expand=${encodeURIComponent(children[audit.name]![0]!.name)}`,
  },
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    const table = await within(canvasElement.ownerDocument.body).findByRole('table', {
      name: 'Activity records',
    })
    // The row the table gives the Event's selection to.
    const holder = 'invocations/support-audit-1-collect-listIssues'
    await waitFor(() =>
      expect(table.querySelector(`[data-record-key$="${holder}"]`)).toHaveAttribute(
        'aria-selected',
        'true',
      ),
    )
    await waitFor(() => expect(seeker.dot(holder)).toHaveAttribute('aria-current', 'true'))
  },
}

// Intent: the requested circle stays with its record, when the page changes width too.
export const OverviewSeekerResizeChecks: Story = {
  args: { initialEntry: auditEntry },
  play: async ({ canvasElement }) => {
    if (!(await inTestBrowser())) return
    await resizeViewport(1440, 900)
    const seeker = await seekerOf(canvasElement)
    await waitFor(() => expect(seeker.dot('support-audit-24-getTeam')).not.toBeNull())
    const dot = seeker.dot('runs/support-audit-10')
    // Where the dot rests on the line, which lifting it does not move, against the circle.
    const off = () => seeker.center() - seeker.group.getBoundingClientRect().left - dot.offsetLeft
    dot.focus({ focusVisible: true } as FocusOptions)
    await waitFor(() => expect(Math.abs(off())).toBeLessThan(1.5))
    const rest = dot.offsetLeft
    await resizeViewport(1200, 900)
    await waitFor(() => expect(rest - dot.offsetLeft).toBeGreaterThan(20))
    await waitFor(() => expect(Math.abs(off())).toBeLessThan(1.5))
  },
}

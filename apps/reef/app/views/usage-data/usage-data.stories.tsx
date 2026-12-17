import type { Meta, StoryObj } from '@storybook/react-vite'
import { useState } from 'react'
import { createRoutesStub } from 'react-router'
import { expect, screen, userEvent, waitFor, within } from 'storybook/test'
import { press } from '@/wax/storybook/browser'
import type { UsageDataView } from './types'
import { UsageDataPage } from './usage-data-page'

/**
 * A fixture shape for one daily report. Coral owns the real one and hands the page its exact JSON: a random install ID, dates, counts and
 * values from fixed lists. Each report is a full snapshot. The collector keeps the first date of
 * each milestone, the latest totals, and adds up the days.
 */
interface UsageReport {
  v: 2
  install: string
  coral: {
    version: string
    os: 'macos' | 'linux' | 'windows'
    arch: 'arm64' | 'x86_64'
    kind: 'desktop' | 'server'
    /** `disabled` is one local user; `required` is sign-in for many. */
    auth: 'disabled' | 'required'
    database: 'sqlite' | 'postgres'
  }
  build: 'release' | 'source'
  /** When each first happened. A date never changes once it is set. */
  milestones: {
    first_successful_run: string | null
    first_private_tool: string | null
    private_tool_reused_in_later_task: string | null
  }
  /** What happened on one UTC day. The next report starts again from zero. */
  day: {
    date: string
    runs: { succeeded: number; failed: number; timed_out: number; canceled: number }
    /** Coral's own failure kinds, never an error message. */
    run_failures: Partial<Record<RunFailure, number>>
    tool_invocations: { succeeded: number; failed: number; approval_required: number }
    approvals: { approved: number; denied: number; expired: number }
    private_tools: { saved: number; called: number; tasks_reusing_one: number }
    shared_tools: { published: number; removed: number; called: number }
    tasks: { started: number }
    /** Runs by MCP client, mapped to a fixed list. Any other client is `other`. */
    clients: Partial<Record<McpClient, number>>
  }
  /** How much exists now. A total can go down. */
  totals: {
    workspaces: number
    users: number
    agents: number
    private_tools: number
    shared_tools: number
    /** Providers made from a Coral recipe, by recipe. Custom providers are only counted. */
    providers: {
      recipe: Record<string, number>
      custom_openapi: number
      custom_mcp: number
    }
    accounts: { oauth: number; secret: number }
  }
}

type RunFailure = 'compile' | 'tool_error' | 'timeout' | 'cpu_budget' | 'interrupted'
type McpClient = 'claude-code' | 'claude-desktop' | 'cursor' | 'codex' | 'chatgpt' | 'other'

// Fixtures. The install ID is random per install. The next report covers today so far.
const report: UsageReport = {
  v: 2,
  install: '3f9c8d2e-5b41-4c7a-9e06-1d7b2c4fa21e',
  coral: {
    version: '0.14.2',
    os: 'macos',
    arch: 'arm64',
    kind: 'desktop',
    auth: 'disabled',
    database: 'sqlite',
  },
  build: 'release',
  milestones: {
    first_successful_run: '2026-11-04',
    first_private_tool: '2026-11-05',
    private_tool_reused_in_later_task: '2026-11-06',
  },
  day: {
    date: '2026-11-06',
    runs: { succeeded: 41, failed: 6, timed_out: 1, canceled: 0 },
    run_failures: { compile: 3, tool_error: 2, timeout: 1, cpu_budget: 1 },
    tool_invocations: { succeeded: 212, failed: 9, approval_required: 4 },
    approvals: { approved: 3, denied: 1, expired: 0 },
    private_tools: { saved: 2, called: 17, tasks_reusing_one: 3 },
    shared_tools: { published: 1, removed: 0, called: 8 },
    tasks: { started: 9 },
    clients: { 'claude-code': 30, cursor: 11, other: 7 },
  },
  totals: {
    workspaces: 2,
    users: 1,
    agents: 1,
    private_tools: 5,
    shared_tools: 2,
    providers: { recipe: { github: 1, linear: 1, gmail: 1 }, custom_openapi: 1, custom_mcp: 0 },
    accounts: { oauth: 3, secret: 1 },
  },
}
// Yesterday's report: the reuse milestone had not happened yet, and there was less set up.
const earlier: UsageReport = {
  ...report,
  milestones: { ...report.milestones, private_tool_reused_in_later_task: null },
  day: {
    date: '2026-11-05',
    runs: { succeeded: 12, failed: 4, timed_out: 0, canceled: 1 },
    run_failures: { compile: 3, tool_error: 1 },
    tool_invocations: { succeeded: 58, failed: 5, approval_required: 2 },
    approvals: { approved: 2, denied: 0, expired: 0 },
    private_tools: { saved: 3, called: 4, tasks_reusing_one: 0 },
    shared_tools: { published: 1, removed: 0, called: 2 },
    tasks: { started: 5 },
    clients: { 'claude-code': 17 },
  },
  totals: {
    ...report.totals,
    private_tools: 3,
    shared_tools: 1,
    providers: { recipe: { github: 1, linear: 1 }, custom_openapi: 1, custom_mcp: 0 },
    accounts: { oauth: 2, secret: 1 },
  },
}
// The same reports from a server: many users sign in, and it keeps its data in Postgres.
const onServer = (r: UsageReport): UsageReport => ({
  ...r,
  coral: {
    ...r.coral,
    os: 'linux',
    arch: 'x86_64',
    kind: 'server',
    auth: 'required',
    database: 'postgres',
  },
})
const sharing: UsageDataView = {
  choice: 'on',
  kind: 'desktop',
  next: JSON.stringify(report),
  lastSent: { at: '2026-11-06T00:00:00Z', json: JSON.stringify(earlier) },
}

/** The page with a working switch. A real owner's choice goes to the server. */
function Demo({ view: initial, error }: { view: UsageDataView; error?: string }) {
  const [view, setView] = useState(initial)
  return (
    <UsageDataPage
      view={view}
      error={error}
      onChoose={(share) => setView((v) => ({ ...v, choice: share ? 'on' : 'off' }))}
    />
  )
}

const meta = {
  title: 'Reef/Usage data',
  component: Demo,
  parameters: { layout: 'fullscreen' },
  decorators: [
    (Story) => {
      const Stub = createRoutesStub([{ path: '*', Component: () => <Story /> }])
      // The app shell bounds a page's height, so the page's scroll area scrolls.
      return (
        <div style={{ height: '100vh', display: 'flex', flexDirection: 'column' }}>
          <Stub />
        </div>
      )
    },
  ],
} satisfies Meta<typeof Demo>
export default meta
type Story = StoryObj<typeof meta>

/** Sharing is on by default. */
export const Sharing: Story = {
  args: { view: sharing },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const toggle = canvas.getByRole('switch', { name: 'Share anonymous usage data' })
    await userEvent.click(toggle)
    await expect(toggle).not.toBeChecked()
    await expect(canvas.getByText('Coral sends no usage data while sharing is off.')).toBeVisible()
  },
}

export const NotSharing: Story = {
  args: { view: { ...sharing, choice: 'off' } },
}

/**
 * DO_NOT_TRACK or CORAL_DISABLE_USAGE_DATA stops sending from one Coral process. A change would
 * not take effect, so the switch shows off and takes none, whatever the choice is.
 */
// Catches: a switch that shows the stored "on" or takes a change while a block holds, or a
// reason that a hover on the switch does not show.
export const TurnedOffByDoNotTrack: Story = {
  args: { view: { ...sharing, block: { kind: 'environment', variable: 'DO_NOT_TRACK' } } },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const toggle = canvas.getByRole('switch', { name: 'Share anonymous usage data' })
    await expect(toggle).not.toBeChecked()
    await expect(toggle).toHaveAttribute('aria-disabled', 'true')
    await userEvent.hover(toggle)
    // The tooltip renders outside the canvas, apart from the reason kept for screen readers.
    await waitFor(() => {
      const popup = screen
        .getAllByText('You cannot turn on sharing while DO_NOT_TRACK is set on your computer.')
        .find((element) => !canvasElement.contains(element))
      expect(popup).toBeVisible()
    })
  },
}

/** On a server, the reason names the variable and this server. */
// Catches: a reason that keyboard focus does not show, as the disabled switch takes no focus.
export const TurnedOffByCoralDisableUsageData: Story = {
  args: {
    view: {
      ...sharing,
      kind: 'server',
      next: JSON.stringify(onServer(report)),
      lastSent: { ...sharing.lastSent!, json: JSON.stringify(onServer(earlier)) },
      block: { kind: 'environment', variable: 'CORAL_DISABLE_USAGE_DATA' },
    },
  },
  play: async ({ canvasElement }) => {
    const reason =
      'You cannot turn on sharing while CORAL_DISABLE_USAGE_DATA is set on this server.'
    const toggle = within(canvasElement).getByRole('switch', { name: 'Share anonymous usage data' })
    const wrapper = toggle.closest<HTMLElement>('[tabindex="0"]')!
    // Focus opens the reason only when it matches :focus-visible. After another story's real
    // mouse click, the focus that userEvent.tab() moves does not match it in Chromium; a real
    // Tab's does.
    for (let step = 0; step < 10 && document.activeElement !== wrapper; step++)
      if (!(await press('{Tab}'))) await userEvent.tab()
    await expect(wrapper).toHaveFocus()
    // The popover renders outside the canvas, apart from the reason kept for screen readers.
    await waitFor(() => {
      const popup = screen.getAllByText(reason).find((element) => !canvasElement.contains(element))
      expect(popup).toBeVisible()
    })
    // Focus stays on the switch, so the next Tab moves on from it.
    await expect(wrapper).toHaveFocus()
  },
}

/** A reason from a newer Coral that this Reef cannot name still turns the switch off. */
// Catches: a reason that a tap does not show, as a touch screen opens no tooltip.
export const TurnedOffForAnUnknownReason: Story = {
  args: { view: { ...sharing, block: { kind: 'unknown' } } },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const toggle = canvas.getByRole('switch', { name: 'Share anonymous usage data' })
    await expect(toggle).toHaveAttribute('aria-disabled', 'true')
    await userEvent.pointer({ keys: '[TouchA]', target: toggle })
    await waitFor(() => {
      const popup = screen
        .getAllByText('You cannot turn on sharing for your computer.')
        .find((element) => !canvasElement.contains(element))
      expect(popup).toBeVisible()
    })
  },
}

const refused =
  'Coral could not change usage data sharing. You do not have permission for this action.'

/** The owner's change failed; the switch shows what Coral still has. */
export const ChangeFailed: Story = {
  args: { view: sharing, error: refused },
  // Coral refused the change, so a click changes nothing here either.
  render: ({ view, error }) => <UsageDataPage view={view} error={error} onChoose={() => {}} />,
  play: async ({ canvasElement }) => {
    await expect(within(canvasElement).getByRole('alert')).toHaveTextContent(refused)
  },
}

/** Source and dev builds show the report as a preview but never send it. */
export const SourceBuild: Story = {
  args: {
    view: {
      ...sharing,
      block: { kind: 'build' },
      next: JSON.stringify({ ...report, build: 'source' }),
      lastSent: undefined,
    },
  },
}

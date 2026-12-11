import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub, useLoaderData, useNavigate } from 'react-router'
import { expect, waitFor, within } from 'storybook/test'
import { PageLayout } from '@/wax/components/page-layout'
import { trail } from '@/views/management/layout'
import { ActionReviewSession } from '../actions/review'
import { Activity } from './activity'
import { activityPage, invocationRow, runRow } from './fixtures'
import type { ActivityPage, ActivityRow, RunDetail } from './types'
import { settledDrawer } from './drawer.story-support'
import { inTestBrowser, press, recordAnimations } from '@/wax/storybook/browser'

// Switching the selected record between tools of one Run, in Chromium: the details
// show the picked tool at once, with no slide, by click, by ↑ and ↓, and by Back.

type Tool = Extract<ActivityRow, { kind: 'invocation' }>
const reminders = runRow('reminders', '', { actor: 'Reminder run', intent: 'Send reminders' })
const programSource = Array.from({ length: 80 }, (_, line) => `// line ${line + 1}`).join('\n')

const tool = (id: string, callPath: string, position: number): Tool =>
  invocationRow(reminders.name, id, {
    tool: callPath.split('.').at(-1)!,
    callPath,
    position,
    sourceLocation: { document: { kind: 'program' }, line: 2 + position, column: 1 },
  })
const list = tool('list', 'billing.list', 0)
const send = tool('send', 'mail.send', 1)
const check = tool('check', 'mail.check', 2)
const notify = tool('notify', 'mail.notify', 3)
const tools = [list, send, check, notify]

const runDetail: RunDetail = {
  kind: 'run',
  run: reminders,
  request: null,
  requestUnavailable: false,
  source: programSource,
  linkedSharedTools: [],
  linkedPrivateTools: [],
  terminal: { kind: 'unavailable' },
}

function pageFor(url: URL): ActivityPage {
  const selectedRow = tools.find((row) => row.name === url.searchParams.get('record')) ?? null
  return activityPage({
    rows: [reminders],
    expanded: [reminders.name],
    branches: {
      [reminders.name]: { rows: tools, offset: 0, total: '4', next: '', unavailable: false },
    },
    selected: selectedRow?.name ?? null,
    selectedRow,
    detail: selectedRow && {
      kind: 'invocation',
      invocation: selectedRow,
      // A tall argument, so the selected record scrolls.
      arguments: JSON.stringify(
        Object.fromEntries(Array.from({ length: 80 }, (_, key) => [`key${key}`, key])),
        null,
        2,
      ),
      result: { kind: 'upstream_outcome', value: '{}' },
      requests: [],
      request: null,
      requestUnavailable: false,
      context: runDetail,
    },
  })
}

function SwitchRoute() {
  const page = useLoaderData<ActivityPage>()
  const navigate = useNavigate()
  return (
    <ActionReviewSession request={null}>
      <button type="button" onClick={() => navigate(-1)}>
        History back
      </button>
      <Activity page={page} windowKey="switch" />
    </ActionReviewSession>
  )
}

const meta = {
  title: 'Activity/Detail switching',
  parameters: {
    layout: 'fullscreen',
    chromatic: { disableSnapshot: true },
  },
  decorators: [
    () => {
      const Stub = createRoutesStub([
        {
          path: '*',
          Component: SwitchRoute,
          HydrateFallback: () => null,
          loader: ({ request }) => pageFor(new URL(request.url)),
        },
      ])
      return (
        <div style={{ height: '100vh', display: 'flex', flexDirection: 'column' }}>
          <PageLayout variant="split" breadcrumbs={trail([], 'Activity')}>
            <Stub
              initialEntries={[
                `/workspaces/finance/activity?tree=1&expand=${reminders.name}&record=${send.name}`,
              ]}
            />
          </PageLayout>
        </div>
      )
    },
  ],
  render: () => <></>,
} satisfies Meta
export default meta
type Story = StoryObj<typeof meta>
type Play = Parameters<NonNullable<Story['play']>>[0]

async function surface({ canvasElement, userEvent }: Play) {
  const body = within(canvasElement.ownerDocument.body)
  const table = await body.findByRole('table', { name: 'Activity records', hidden: true })
  const rail = () => body.getByRole('region', { name: 'Activity details' })
  const selected = () => within(rail()).getByRole('region', { name: 'Selected record' })
  const recorder = recordAnimations((target) =>
    Boolean(rail().querySelector('[aria-label="Selected record"]')?.contains(target)),
  )
  return {
    rail,
    selected,
    recorder,
    /** Waits until the details show `heading`, then returns the animations the switch started there. */
    shows: async (heading: string) => {
      await waitFor(() =>
        expect(within(selected()).getByRole('heading', { name: heading, level: 2 })).toBeVisible(),
      )
      const moved = recorder.started.filter(({ note }) => note)
      recorder.clear()
      return moved
    },
    select: (label: string) => userEvent.click(within(table).getByRole('link', { name: label })),
    back: () => userEvent.click(body.getByRole('button', { name: 'History back' })),
  }
}

/** The scrolling viewports inside `root`. */
const viewports = (root: Element) =>
  [...root.querySelectorAll<HTMLElement>('*')].filter(
    (element) =>
      /auto|scroll/.test(getComputedStyle(element).overflowY) &&
      // A payload scrolls inside its own card; it is no record's viewport.
      !element.matches('[aria-label="Payload content"]'),
  )

/** A click, ↓, ↑ and Back each show the picked tool at once, with nothing animated. */
export const SwitchesAtOnce: Story = {
  play: async (context) => {
    if (!(await inTestBrowser())) return
    const { rail, recorder, shows, select, back } = await surface(context)
    try {
      await shows('mail.send')
      await select('mail.check')
      await expect(await shows('mail.check')).toEqual([])
      await back()
      await expect(await shows('mail.send')).toEqual([])

      rail().focus()
      await press('{ArrowDown}')
      await expect(await shows('mail.check')).toEqual([])
      await press('{ArrowUp}')
      await expect(await shows('mail.send')).toEqual([])
      await expect(rail()).toHaveFocus()

      await select('mail.notify')
      await expect(await shows('mail.notify')).toEqual([])
      await select('billing.list')
      await expect(await shows('billing.list')).toEqual([])
    } finally {
      recorder.stop()
    }
  },
}

/**
 * The picked tool opens at its top, the divider holds still, and the source keeps its
 * own viewport and scrolls it to the new tool's line.
 */
export const OpensAtTopBesideTheSource: Story = {
  play: async (context) => {
    if (!(await inTestBrowser())) return
    const { rail, selected, recorder, shows, select } = await surface(context)
    try {
      await shows('mail.send')
      // The divider has its place only once the drawer has slid in.
      await settledDrawer(document)
      const drawer = within(rail())
      const separator = drawer.getByRole('separator', { name: 'Resize detail and source panes' })
      const source = drawer.getByRole('region', { name: 'Accepted source' })
      const [code] = viewports(source)
      // Scroll the source past the next tool's line, so following it must move the source.
      code!.scrollTop = 200
      await waitFor(() => expect(code!.scrollTop).toBe(200))
      const [detail] = viewports(selected())
      detail!.scrollTop = 300
      await waitFor(() => expect(detail!.scrollTop).toBe(300))
      const divider = separator.getBoundingClientRect().left

      await select('mail.check')
      await expect(await shows('mail.check')).toEqual([])
      await expect(viewports(selected()).map((element) => element.scrollTop)).toEqual([0])
      await expect(separator.getBoundingClientRect().left).toBe(divider)
      await expect(viewports(source)).toEqual([code])
      await waitFor(() => {
        const line = code!.querySelector('[data-highlighted]')
        expect(line).toHaveAttribute('data-line', '4')
        const shown = code!.getBoundingClientRect()
        const { top, bottom } = line!.getBoundingClientRect()
        expect(top).toBeGreaterThanOrEqual(shown.top)
        expect(bottom).toBeLessThanOrEqual(shown.bottom)
      })
      await expect(code!.scrollTop).toBeLessThan(200)
    } finally {
      recorder.stop()
    }
  },
}

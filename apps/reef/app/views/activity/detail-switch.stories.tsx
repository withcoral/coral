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
// show the picked tool at once and start no animation, by click, by ↑ and ↓, and by
// Back. Source locations own the source pane and the divider during a switch.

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
  return {
    rail,
    selected,
    /** Waits until the details show `heading`. */
    shows: (heading: string) =>
      waitFor(() =>
        expect(within(selected()).getByRole('heading', { name: heading, level: 2 })).toBeVisible(),
      ),
    select: (label: string) => userEvent.click(within(table).getByRole('link', { name: label })),
    back: () => userEvent.click(body.getByRole('button', { name: 'History back' })),
  }
}

/**
 * Every motion that starts until `stop`: a Web Animation or a CSS animation or transition
 * on an element inside `region`, and any view transition, which draws over the whole
 * document. A CSS motion shorter than a frame still fires its start event.
 */
function recordMotion(region: () => Element) {
  const css: string[] = []
  const inside = (target: EventTarget | null) =>
    target instanceof Element && region().contains(target)
  const web = recordAnimations(inside)
  const onCss = (event: Event) => {
    if (inside(event.target)) css.push(event.type)
  }
  const kinds = ['animationstart', 'transitionrun'] as const
  for (const kind of kinds) document.addEventListener(kind, onCss, true)
  const startViewTransition = Document.prototype.startViewTransition
  // A real view transition in the test page closes Vitest's browser connection, so record
  // it and apply its update at once instead, and the story's own assertion reports it.
  Document.prototype.startViewTransition = function (
    options?: Parameters<typeof startViewTransition>[0],
  ) {
    css.push('view transition')
    // It takes the update itself, or an object that holds it.
    const update = typeof options === 'function' ? options : options?.update
    const done = Promise.resolve(update?.())
    return {
      finished: done,
      ready: done,
      updateCallbackDone: done,
      skipTransition: () => {},
    } as unknown as ViewTransition
  } as typeof startViewTransition
  return {
    /**
     * What started since the last call, by kind. Chromium sends CSS start events in its
     * next rendering update, which a showing heading does not wait for, so wait for two.
     */
    take: async () => {
      for (let frame = 0; frame < 2; frame++)
        await new Promise((resolve) => requestAnimationFrame(resolve))
      const started = [...web.started.filter(({ note }) => note).map(() => 'animate'), ...css]
      web.clear()
      css.splice(0)
      return started
    },
    stop: () => {
      web.stop()
      for (const kind of kinds) document.removeEventListener(kind, onCss, true)
      Document.prototype.startViewTransition = startViewTransition
    },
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
    const { rail, selected, shows, select, back } = await surface(context)
    await shows('mail.send')
    // The drawer's own reveal is not a switch.
    await settledDrawer(document)
    const motion = recordMotion(selected)
    try {
      await select('mail.check')
      await shows('mail.check')
      await expect(await motion.take()).toEqual([])
      await back()
      await shows('mail.send')
      await expect(await motion.take()).toEqual([])

      rail().focus()
      await press('{ArrowDown}')
      await shows('mail.check')
      await expect(await motion.take()).toEqual([])
      await press('{ArrowUp}')
      await shows('mail.send')
      await expect(await motion.take()).toEqual([])
      await expect(rail()).toHaveFocus()

      await select('mail.notify')
      await shows('mail.notify')
      await expect(await motion.take()).toEqual([])
      await select('billing.list')
      await shows('billing.list')
      await expect(await motion.take()).toEqual([])
    } finally {
      motion.stop()
    }
  },
}

/** The picked tool opens at its top, wherever you scrolled the one before it. */
export const OpensAtItsTop: Story = {
  play: async (context) => {
    if (!(await inTestBrowser())) return
    const { selected, shows, select } = await surface(context)
    await shows('mail.send')
    const [detail] = viewports(selected())
    detail!.scrollTop = 300
    await waitFor(() => expect(detail!.scrollTop).toBe(300))
    await select('mail.check')
    await shows('mail.check')
    await expect(viewports(selected()).map((element) => element.scrollTop)).toEqual([0])
  },
}

import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub } from 'react-router'
import { ActionSignalContext } from '@/lib/use-action-signal'
import {
  approval,
  approvalContext,
  approvalRequest,
  invocationRow,
  run,
  workspace,
} from '../activity/fixtures'
import { freezeStoryClock, minutesAfterStoryNow } from '../activity/story-clock'
import type { SettledApproval } from '../activity/types'
import { ApprovalsPage } from './approvals-page'

const path = `/${workspace}`
const MAIL_SEND = 'coral.providers.mail.send'

const meta = {
  title: 'Approvals/Page',
  component: ApprovalsPage,
  beforeEach: freezeStoryClock,
  parameters: { layout: 'fullscreen', chromatic: { viewports: [390, 1440] } },
  decorators: [
    (Story) => {
      const Stub = createRoutesStub([{ path: '*', Component: Story }])
      return (
        <div style={{ height: '100vh', display: 'flex', flexDirection: 'column' }}>
          <Stub initialEntries={[`/${workspace}/approvals`]} />
        </div>
      )
    },
  ],
} satisfies Meta<typeof ApprovalsPage>
export default meta
type Story = StoryObj<typeof meta>

// An Agent's request, your own, and a Run with no intent, most urgent first.
export const Pending: Story = {
  args: {
    workspacePath: path,
    providers: [
      { callRoot: 'coral.providers.mail', displayName: 'Mail' },
      { callRoot: 'coral.providers.calendar', displayName: 'Calendar' },
    ],
    approvals: [
      {
        action: { ...approval, callPath: MAIL_SEND, deadline: minutesAfterStoryNow(5) },
        run,
      },
      {
        action: {
          ...approval,
          name: `${workspace}/approvals/calendar`,
          callPath: 'coral.providers.calendar.createEvent',
          deadline: minutesAfterStoryNow(15),
        },
        run: {
          ...run,
          name: `${workspace}/runs/calendar`,
          agent: '',
          actorLabel: 'You',
          intent: 'Book the quarterly review',
        },
      },
      {
        action: {
          ...approval,
          name: `${workspace}/approvals/plain`,
          deadline: minutesAfterStoryNow(45),
        },
        run: { ...run, name: `${workspace}/runs/plain`, agent: '', actorLabel: 'You', intent: '' },
      },
    ],
  },
}

const settled = (
  request: string,
  outcome: SettledApproval['outcome'],
  minutesAgo: number,
  approverLabel: string,
  intent: string,
  agent = true,
): SettledApproval => ({
  name: `${workspace}/approvals/${request}`,
  outcome,
  settledAt: minutesAfterStoryNow(-minutesAgo),
  approverLabel,
  callPath: MAIL_SEND,
  providerLabel: 'Mail',
  run: agent
    ? { ...run, name: `${workspace}/runs/${request}`, intent }
    : { ...run, name: `${workspace}/runs/${request}`, agent: '', actorLabel: 'You', intent },
})

// Each outcome shows an icon and a word. An expired request names nobody, and its time is
// its deadline.
const history = {
  approvals: [
    settled('approved', 'approved', 3, 'You', 'Send the overdue reminders'),
    settled('declined', 'declined', 40, 'Ada Lovelace', 'Email every customer'),
    settled('expired', 'expired', 180, '', 'Archive last year’s threads', false),
  ],
  next: 'older',
}

const reading = {
  detail: {
    ...approvalRequest,
    callPath: MAIL_SEND,
    providerLabel: 'Mail',
    deadline: minutesAfterStoryNow(5),
  },
  context: approvalContext,
  call: invocationRow(run.name, 'one', {
    agent: run.agent,
    sourceLocation: { document: { kind: 'program' }, line: 1, column: 14 },
  }),
}

// The review in its drawer over the cards: a pending request, then one that someone else settled.
export const Reviewing: Story = {
  args: { ...Pending.args, selected: approval.name, review: reading },
}

// A busy workspace: 200 identical requests, the first one's review open. The cards scroll with
// the page, and the drawer floats over them.
const MANY = 200
const many = Array.from({ length: MANY }, (_, index) => ({
  action: {
    ...approval,
    name: `${workspace}/approvals/many-${index}`,
    callPath: 'coral.providers.calendar.createEvent',
    deadline: minutesAfterStoryNow(13),
  },
  run: {
    ...run,
    name: `${workspace}/runs/many-${index}`,
    agent: '',
    actorLabel: 'You',
    intent: 'Submit 99 additional calendar test events for approval',
  },
}))

// The review is the selected request's own: a calendar call, as the card says.
export const Hundreds: Story = {
  args: {
    ...Pending.args,
    approvals: many,
    selected: many[0].action.name,
    review: {
      ...reading,
      detail: {
        ...reading.detail,
        name: many[0].action.name,
        run: many[0].run.name,
        invocation: `${workspace}/invocations/many-0`,
        provider: `${workspace}/providers/calendar`,
        callPath: many[0].action.callPath,
        providerLabel: 'Calendar',
        arguments: '{"title":"Test event 1"}',
        deadline: many[0].action.deadline,
      },
      context: {
        ...reading.context,
        run: many[0].run,
        source: 'return await coral.providers.calendar.createEvent({ title: "Test event 1" })',
      },
      call: invocationRow(many[0].run.name, 'many-0', {
        agent: '',
        provider: `${workspace}/providers/calendar`,
        tool: 'createEvent',
        callPath: 'calendar.createEvent',
        sourceLocation: { document: { kind: 'program' }, line: 1, column: 14 },
      }),
    },
  },
}

export const SettledInReview: Story = {
  args: {
    ...Pending.args,
    approvals: Pending.args.approvals.slice(1),
    selected: approval.name,
    review: {
      ...reading,
      detail: {
        ...reading.detail,
        state: 'declined',
        actionable: false,
        approver: 'someone',
        approverLabel: 'Ada Lovelace',
        decidedAt: minutesAfterStoryNow(-2),
        comment: 'Wrong recipient.',
      },
    },
  },
}

export const RequestUnavailable: Story = {
  args: { ...Pending.args, selected: `${workspace}/approvals/hidden` },
}

export const Empty: Story = { args: { workspacePath: path, approvals: [] } }

// Pending requests first, then what already happened, with more to load.
export const WithHistory: Story = { args: { ...Pending.args, settled: history } }

// The drawer over the cards and the history, whose links the drawer's edge can cover.
export const ReviewingWithHistory: Story = {
  args: { ...Reviewing.args, settled: history },
}

// Nothing waits: the page says so above history.
export const NothingPending: Story = {
  args: { ...Pending.args, approvals: [], settled: { ...history, next: '' } },
}

// The shell's stream dropped. The rows stay, marked as unavailable, and take no decision.
export const Unavailable: Story = {
  args: Pending.args,
  decorators: [
    (Story) => (
      <ActionSignalContext value={{ counts: null, connected: false }}>
        <Story />
      </ActionSignalContext>
    ),
  ],
}

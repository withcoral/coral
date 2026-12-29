/** @vitest-environment happy-dom */
import { act, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it, vi } from 'vitest'
import { markupRoute, renderLivePage, renderRoute } from '@/test-support/route'
import { ActivityDetail } from './detail'
import { ActionReviewSession } from '../actions/review'
import { approvalRequest, personalPage, run, workspace } from './fixtures'
import { stored } from './discovery/fixtures'
import { discoveryView } from './discovery/response'
import { ActivityConnectedContext } from './live'
import type {
  ActionPage,
  ActivityPage,
  ActivityRow,
  DiscoveryContext,
  InteractionEvidence,
  InteractionRow,
  InvocationDetail,
  InvocationRow,
  ProgramError,
  RequestDetail,
  RunDetail,
  RunEvent,
} from './types'

function expectInstant(value: Element | null, instant: string) {
  expect(value?.querySelector('time')).toHaveAttribute('dateTime', instant)
}
function markup(value: ActivityPage) {
  return markupRoute(
    <ActionReviewSession>
      <ActivityDetail page={value} />
    </ActionReviewSession>,
    '/activity',
  )
}
/** One record's panel, as static markup in a container. */
const show = (detail: Detail, selected: string | null = null) => {
  const container = document.createElement('div')
  container.innerHTML = markup({ ...personalPage, selected, selectedRow: null, detail })
  return container
}
function runDetail(actions: typeof run.actionPage, request: typeof approvalRequest) {
  return markup({
    ...personalPage,
    selected: run.name,
    selectedRow: { ...run, actionPage: actions },
    detail: {
      kind: 'run',
      run: { ...run, actionPage: actions },
      request,
      source: 'return null;',
      linkedSharedTools: [],
      linkedPrivateTools: [],
      terminal: { kind: 'unavailable' },
    },
  })
}

it('offers what the Run waits on now beside a settled selection, but not beside a current one', () => {
  const next = {
    ...run.actionPage!.actions[0],
    name: 'workspaces/finance/approvals/two',
  }
  const settled = runDetail(
    { total: '1', actions: [next], next: '' },
    {
      ...approvalRequest,
      actionable: false,
      state: 'approved',
      approver: 'reviewer',
    },
  )
  expect(settled).toContain('Approved')
  expect(settled).toContain('Review mail.send')
  expect(settled).toContain('request=workspaces%2Ffinance%2Fapprovals%2Ftwo')
  const current = runDetail(
    { total: '2', actions: [run.actionPage!.actions[0], next], next: '' },
    approvalRequest,
  )
  expect(current).toMatch(/>Approve</)
  expect(current).not.toContain('request=workspaces%2Ffinance%2Fapprovals%2Ftwo')
})
it('shows purpose and caller once, with nothing but the call to decide on', () => {
  const selected = { ...run, actorLabel: 'You', agent: '' }
  const html = markup({
    ...personalPage,
    selected: run.name,
    selectedRow: selected,
    detail: {
      kind: 'run',
      run: selected,
      request: approvalRequest,
      source: 'exact-program-source',
      linkedSharedTools: [],
      linkedPrivateTools: [],
      terminal: { kind: 'unavailable' },
    },
  })
  const container = document.createElement('div')
  container.innerHTML = html
  expect(html.match(/Send invoice reminders/g)).toHaveLength(1)
  // The approval review names the caller once, beside the workspace, in place of a Run heading.
  expect(within(container).getByText(/\bYou\b/)).toHaveTextContent('You · Finance')
  expect(within(container).queryByRole('heading', { level: 2 })).not.toBeInTheDocument()
  expect(html).not.toContain('Requested purpose:')
  expect(html).not.toContain('1 action needs you.')
  expect(html).not.toContain('Approval needed')
  // No technical details, no raw request ID, and no program body, history link or Run cancel.
  expect(html).not.toContain('Technical details')
  // The decision form still posts the exact request; it just is not shown.
  expect(container.textContent).not.toContain(approvalRequest.name)
  for (const gone of ['View in history', 'Cancel run', 'Program body', 'Accepted program source'])
    expect(container.textContent).not.toContain(gone)
})
it.each([true, false])(
  'exposes approval controls only after exact review when current availability is %s',
  (actionable) => {
    const call: InvocationRow = {
      ...run,
      name: 'workspaces/finance/invocations/one',
      run: run.name,
      state: 'pending',
      outcome: 'unknown',
      dispatchedAt: null,
      waitingNanos: '0',
      toolKind: 'provider',
      provider: 'workspaces/finance/providers/mail',
      tool: 'send',
      callPath: 'coral.providers.mail.send',
    }
    const html = markup({
      ...personalPage,
      selected: call.name,
      selectedRow: { ...call, kind: 'invocation' },
      detail: {
        kind: 'invocation',
        context: {
          kind: 'run',
          run,
          source: 'return null;',
          linkedSharedTools: [],
          linkedPrivateTools: [],
          terminal: { kind: 'unavailable' },
        },
        invocation: call,
        arguments: '{"logical":"exact-native"}',
        result: { kind: 'unknown' },
        requests: [],
        requestUnavailable: false,
        request: {
          ...approvalRequest,
          invocation: call.name,
          callPath: call.callPath,
          arguments: '{"logical":"review-native"}',
          actionable,
        },
      },
    })
    expect(html).toContain('review-native')
    expect(html).not.toContain('exact-native')
    expect(html).toContain('Arguments (1)')
    expect(html).not.toContain('Retained request detail')
    expect(html.indexOf(call.callPath)).toBeLessThan(html.indexOf('review-native'))
    expect(html.includes('Approve')).toBe(actionable)
    expect(html.includes('Decline')).toBe(actionable)
    if (actionable) expect(html.indexOf('review-native')).toBeLessThan(html.indexOf('Approve'))
    else expect(html).toContain('Approval unavailable')
  },
)

it.each([true, false])(
  'leads with the selected call and exact arguments with Run context %s',
  (withRun) => {
    const call: InvocationRow = {
      ...run,
      name: `${workspace}/invocations/selected`,
      run: run.name,
      state: 'ended',
      outcome: 'upstream_outcome',
      startedAt: '2026-09-22T09:00:05Z',
      endedAt: '2026-09-22T09:00:07Z',
      durationNanos: '2000000000',
      dispatchedAt: '2026-09-22T09:00:06Z',
      waitingNanos: '1000000',
      toolKind: 'provider',
      provider: `${workspace}/providers/mail`,
      tool: 'send',
      callPath: 'coral.providers.mail.send',
    }
    const container = document.createElement('div')
    container.innerHTML = markup({
      ...personalPage,
      selected: call.name,
      selectedRow: { ...call, kind: 'invocation' },
      detail: {
        kind: 'invocation',
        invocation: call,
        arguments: '{"recipient":"exact","count":2}',
        result: { kind: 'unknown' },
        requests: [],
        request: null,
        requestUnavailable: false,
        context: withRun
          ? {
              kind: 'run',
              run,
              source: 'exact-source',
              linkedSharedTools: [],
              linkedPrivateTools: [],
              terminal: { kind: 'unavailable' },
            }
          : undefined,
      },
    })
    expect(within(container).getByRole('heading', { level: 2 })).toHaveTextContent(call.callPath)
    // The provider's resource name is an ID, not a name you read: the call path names it.
    expect(container.textContent).not.toContain('Provider:')
    expect(container.textContent).not.toContain(call.provider)
    const label = within(container).getByText('recipient', { selector: 'dt' })
    expect(label.nextElementSibling).toHaveTextContent('"exact"')
    // The call's own timing reads the same with or without its Run.
    const fact = (term: string) => factIn(container, term)
    expectInstant(fact('Started'), call.startedAt)
    expect(fact('Duration')).toHaveTextContent('2.0s')
    expectInstant(fact('Ended'), call.endedAt!)
    expect(within(container).queryByText('Initiated by')).toBeNull()
    // Under a second of waiting reads in milliseconds, rounded down.
    expect(fact('Waiting time')).toHaveTextContent('1ms')
    expectInstant(fact('Sent to provider'), call.dispatchedAt!)
    // The header badge states the call's outcome; no State row repeats it.
    expect(within(container).queryByText('State', { selector: 'dt' })).toBeNull()
    expect(within(container.querySelector('header')!).getByText('completed')).toBeTruthy()
    expect(container.textContent).not.toContain('upstream')
    expect(container.textContent).not.toContain('Technical details')
    expect(container.textContent).not.toContain(call.name)
    if (withRun) {
      // The Run's intent leads the list.
      expect(fact('Run intent')).toHaveTextContent('Send invoice reminders')
    } else expect(container.textContent).not.toContain('Send invoice reminders')
  },
)

// Catches: a tool badge that shows Coral's internal outcome name, or that calls a response
// a success or failure that its retained evidence does not prove. Coral classes a 2xx against
// the statuses the Tool declares, which Reef never receives, so nothing here proves success.
it.each([
  [
    'an HTTP status outside 2xx',
    '{"status":404,"data":{"message":"Not found"},"metadata":{"kind":"http"}}',
    'failed',
  ],
  [
    'an HTTP 2xx, which may still be undeclared',
    '{"status":200,"data":{"ok":false},"metadata":{"kind":"http"}}',
    'completed',
  ],
  [
    'an MCP isError, which errs only for a tool call',
    '{"data":{"content":[],"isError":true},"metadata":{"kind":"mcp"}}',
    'completed',
  ],
  ['a status without the HTTP envelope', '{"status":500,"data":{}}', 'completed'],
  ['an unclassified payload', '{"error":"looks bad","success":true}', 'completed'],
  ['malformed JSON', '{"status":', 'completed'],
] as const)('names a call answered with %s by what its response proves', (_, value, label) => {
  const container = show({
    ...invocationPanel({}),
    result: { kind: 'upstream_outcome', value },
  })
  const header = container.querySelector('header')!
  expect(within(header).getByText(label)).toBeTruthy()
  expect(header.textContent).not.toMatch(/succeeded|upstream/)
  // The response itself shows exactly as retained.
  expect(within(container).getByRole('region', { name: 'Provider response' })).toBeTruthy()
})

// Catches: a tool badge that shows Coral's outcome names instead of words you read. The
// card under the header keeps the exact distinction.
it.each([
  [
    'coral_failure',
    { kind: 'coral_failure', code: 'tool_disabled', message: 'Disabled.' },
    'failed',
    'Tool call failed',
  ],
  [
    'run_terminated',
    { kind: 'run_terminated' },
    'run ended',
    'The run ended before this call was sent.',
  ],
  [
    'indeterminate',
    { kind: 'indeterminate' },
    'result unknown',
    'The call was sent, but no response was recorded. The action may still have completed.',
  ],
  ['unknown', { kind: 'unknown' }, 'result unknown', ''],
] as const)('names a call that ended with %s in plain words', (outcome, result, label, card) => {
  const container = show({ ...invocationPanel({ outcome }), result })
  const header = container.querySelector('header')!
  expect(within(header).getByText(label)).toBeTruthy()
  expect(header.textContent).not.toMatch(/coral failure|run terminated|indeterminate|_/)
  if (card) expect(container.textContent).toContain(card)
})

// Catches: a Run failure headed by Coral's code, or a heading that drops the exact code, message
// or frames.
it.each([
  ['program_rejected', 'The program threw an error'],
  ['invalid_program_value', 'The program returned an unsupported value'],
  ['resource_limit_exceeded', 'A value or the output was too large'],
  ['memory_limit_exceeded', 'The program ran out of memory'],
  ['cpu_limit_exceeded', 'The program used too much CPU time'],
  ['program_execution_failed', 'The program failed'],
  ['run_authority_lost', 'The run lost the access it needed'],
] as const)(
  'heads a Run that failed with %s in plain words, its code a diagnostic',
  (code, heading) => {
    const container = show({
      ...runPanel({ state: 'failed', endedAt: '2026-09-22T09:05:00Z' }),
      terminal: {
        kind: 'failed',
        code,
        message: 'exact-run-message',
        error: {
          name: 'TypeError',
          message: 'exact-error',
          frames: [{ source: 'program.ts', line: 3, column: 7 }],
          toolCode: 'upstream_rejected',
          toolTraceId: 'exact-trace',
          toolStatus: 0,
          toolBody: '',
          toolBodyTruncated: false,
          cause: null,
          errors: [],
          truncated: false,
          causeOmitted: false,
          omittedErrors: 0,
          circular: false,
        },
      },
    } as RunDetail)
    const card = within(container).getByRole('region', { name: 'Error' })
    expect(within(card).getByText(heading)).toBeTruthy()
    for (const exact of [
      'exact-run-message',
      `Code: ${code}`,
      'program.ts:3:7',
      'upstream_rejected',
      'exact-trace',
    ])
      expect(card.textContent).toContain(exact)
  },
)

/** A Program error named `name`, with upstream response data that says so. */
const failure = (name: string, more: Partial<ProgramError> = {}): ProgramError => ({
  name,
  message: '',
  frames: [],
  toolCode: '',
  toolTraceId: '',
  toolStatus: 502,
  toolBody: `{"from":"${name}"}`,
  toolBodyTruncated: false,
  cause: null,
  errors: [],
  truncated: false,
  causeOmitted: false,
  omittedErrors: 0,
  circular: false,
  ...more,
})

// Catches: upstream response data that every error in a chain names alike, so a screen
// reader hears the same region, Expand, Copy and Download for each; or, under an error with
// no name, a name that ends in "cause of " or "grouped error 1 of ". Each is named by its
// error and that error's place, even when names repeat or are empty.
it.each([
  [
    'named errors, some alike',
    failure('ToolError', {
      cause: failure('ToolError', { cause: failure('ToolError') }),
      errors: [failure('ToolError'), failure('RangeError')],
    }),
    [
      'Provider response for ToolError',
      'Provider response for ToolError, cause of ToolError',
      'Provider response for ToolError, cause of ToolError, cause of ToolError',
      'Provider response for ToolError, grouped error 1 of ToolError',
      'Provider response for RangeError, grouped error 2 of ToolError',
    ],
  ],
  [
    'an error with no name',
    failure('', { cause: failure('TypeError'), errors: [failure(''), failure('')] }),
    [
      'Provider response',
      'Provider response for TypeError, cause of the error',
      'Provider response for grouped error 1 of the error',
      'Provider response for grouped error 2 of the error',
    ],
  ],
])('names each upstream response by its error and where it sits: %s', (_, error, names) => {
  const container = show({
    ...runPanel({ state: 'failed', endedAt: '2026-09-22T09:05:00Z' }),
    terminal: { kind: 'failed', code: 'program_rejected', message: '', error },
  } as RunDetail)
  const regions = within(container)
    .getAllByRole('region')
    .map((region) => region.getAttribute('aria-label'))
    .filter((label) => label?.startsWith('Provider response'))
  expect(regions.toSorted()).toEqual(names.toSorted())
  for (const name of names)
    expect(within(container).getAllByRole('button', { name: `Expand ${name}` })).toHaveLength(1)
})

it('heads a Run that failed for a reason this Reef does not know, without a code line', () => {
  const container = show({
    ...runPanel({ state: 'failed', endedAt: '2026-09-22T09:05:00Z' }),
    terminal: { kind: 'failed', code: 'unknown', message: 'exact-run-message', error: null },
  } as RunDetail)
  const card = within(container).getByRole('region', { name: 'Error' })
  expect(card).toHaveTextContent('The run failed')
  expect(card).toHaveTextContent('exact-run-message')
  expect(card).not.toHaveTextContent('Code:')
})

const invoiceTask = {
  name: `${workspace}/tasks/invoices`,
  workspace,
  agent: '',
  actor: 'opaque-principal',
  intent: 'Find invoices',
  startedAt: run.startedAt,
}

it.each([
  ['open', null, 'In progress', undefined],
  ['success', '2026-09-22T09:05:00Z', '5m 0s', undefined],
  ['failure', null, 'End time unknown', 'No export tool.\nSearch returned nothing.'],
] as const)(
  'shows the outcome, duration and retained feedback for a %s Task',
  (outcome, endedAt, duration, feedback) => {
    const task = { ...invoiceTask, outcome, endedAt }
    const container = show({ kind: 'task', task, feedback }, task.name)
    const header = container.querySelector('header')!
    expect(within(header).getByRole('heading', { level: 2 })).toHaveTextContent(task.intent)
    expect(within(header).getByText(outcome)).toBeTruthy()
    expectInstant(factIn(container, 'Started'), task.startedAt)
    expect(factIn(container, 'Duration')).toHaveTextContent(duration)
    if (endedAt) expectInstant(factIn(container, 'Ended'), endedAt)
    else expect(within(container).queryByText('Ended', { selector: 'dt' })).toBeNull()
    if (feedback) expect(factIn(container, 'Feedback')?.textContent).toBe(feedback)
    else expect(within(container).queryByText('Feedback', { selector: 'dt' })).toBeNull()
    expect(container.textContent).not.toContain(task.name)
  },
)

it.each([
  ['2026-09-22T09:00:01.250Z', '1.2s'],
  [null, 'End time unknown'],
] as const)('states the duration of a tool call completed at %s', (completedAt, duration) => {
  const container = show(tool({ completedAt }, { kind: 'unknown' }))
  expect(factIn(container, 'Duration')).toHaveTextContent(duration)
})

/** A page that selects `task` and shows its detail, as the loader returns it. */
function taskDetailPage(task: Omit<ActivityRow & { kind: 'task' }, 'kind'>): ActivityPage {
  return {
    ...personalPage,
    selected: task.name,
    selectedRow: { ...task, kind: 'task' },
    detail: { kind: 'task', task },
  }
}

// Catches: a live page that refreshes the Task but leaves its context total stale.
it('replaces the Task context total when a live page brings a new one', async () => {
  const task = {
    ...invoiceTask,
    outcome: 'open',
    endedAt: null,
    contextImpactBytes: '-55500',
    contextImpactPartial: true,
  }
  const { update } = renderLivePage(
    (page) => (
      <ActionReviewSession>
        <ActivityDetail page={page} />
      </ActionReviewSession>
    ),
    taskDetailPage(task),
    { entry: '/activity' },
  )
  const before = screen.getByLabelText('55.5 kB saved so far')
  expect(before).toHaveTextContent('−55.5 kB')
  await update(
    taskDetailPage({
      ...task,
      outcome: 'success',
      endedAt: '2026-09-22T09:05:00Z',
      contextImpactBytes: '-2200000',
      contextImpactPartial: false,
    }),
  )
  expect(screen.queryByLabelText('55.5 kB saved so far')).toBeNull()
  expect(screen.getByLabelText('2.2 MB saved')).toHaveTextContent('−2.2 MB')
})

const interaction: InteractionRow = {
  agent: '',
  name: `${workspace}/tasks/one/interactions/one`,
  tool: 'search',
  intent: 'Find mail tools',
  outcome: 'succeeded',
  startedAt: run.startedAt,
  completedAt: run.startedAt,
  acceptedRun: '',
}
const searched = (query: string | null): InteractionEvidence => ({
  kind: 'discovery',
  context: { kind: 'search', query, provider: null, limit: 5, offset: 0 },
  response: '{}',
  view: { kind: 'raw' },
})
type Detail = NonNullable<ActivityPage['detail']>
const tool = (overrides: Partial<InteractionRow>, evidence: InteractionEvidence): Detail => ({
  kind: 'tool',
  task: `${workspace}/tasks/one`,
  interaction: { ...interaction, ...overrides },
  evidence,
})
const runPanel = (overrides: Partial<typeof run>, submission?: InteractionRow): RunDetail => ({
  kind: 'run',
  run: { ...run, ...overrides, actionPage: { total: '0', actions: [], next: '' } },
  submission,
  request: null,
  source: 'return null;',
  linkedSharedTools: [],
  linkedPrivateTools: [],
  terminal: { kind: 'unavailable' },
})
const invocationPanel = (overrides: Partial<InvocationRow>): InvocationDetail => ({
  kind: 'invocation',
  invocation: {
    ...run,
    name: `${workspace}/invocations/one`,
    run: run.name,
    state: 'ended',
    outcome: 'upstream_outcome',
    dispatchedAt: run.startedAt,
    waitingNanos: '0',
    toolKind: 'provider',
    provider: `${workspace}/providers/mail`,
    tool: 'send',
    callPath: 'coral.providers.mail.send',
    ...overrides,
  },
  arguments: '{}',
  result: { kind: 'unknown' },
  requests: [],
  request: null,
  requestUnavailable: false,
})
const event = (value: RunEvent): Extract<Detail, { kind: 'output' }> => ({
  kind: 'output',
  run: run.name,
  event: value,
})
const at = { sequence: '4', occurredAt: run.startedAt }
it.each<[string, Detail, string]>([
  [
    'a Run by its submission intent',
    runPanel({}, { ...interaction, tool: 'exec', intent: 'Remind overdue owners' }),
    'Remind overdue owners',
  ],
  ['a Run by its own intent', runPanel({}), run.intent!],
  ['a Run without an intent, by its kind alone', runPanel({ intent: '' }), 'Program run'],
  ['a tool call without a call path', invocationPanel({ callPath: '' }), 'send'],
  [
    'a search without an intent, by its query',
    tool({ intent: '' }, searched('mail send')),
    'mail send',
  ],
  ['a search without a query', tool({}, searched(null)), interaction.intent],
  ['a search with nothing specific', tool({ intent: '' }, { kind: 'unknown' }), 'search'],
  [
    // A save states no target: its reference is an ID that no page opens.
    'a private tool without an intent by its tool, not its ID',
    tool(
      { tool: 'save_private_tool', intent: '' },
      { kind: 'private_tool', reference: `${workspace}/privateTools/reminders` },
    ),
    'Save private tool',
  ],
  [
    'a deleted private tool without an intent by its tool, not its ID',
    tool(
      { tool: 'delete_private_tool', intent: '' },
      { kind: 'private_tool', reference: `${workspace}/privateTools/reminders` },
    ),
    'Delete private tool',
  ],
  [
    'another tool with nothing specific by its tool',
    tool({ tool: 'inspect', intent: '' }, { kind: 'unknown' }),
    'inspect',
  ],
  [
    'a cancellation request',
    event({ ...at, kind: 'run.cancellation_requested', actor: 'you', actorKind: 'user' }),
    'Cancellation requested',
  ],
  [
    'a tool call start',
    event({ ...at, kind: 'invocation.started', invocation: `${workspace}/invocations/one` }),
    'Tool call started',
  ],
  [
    'a tool call that got a response, in plain words',
    event({
      ...at,
      kind: 'invocation.ended',
      invocation: `${workspace}/invocations/one`,
      outcome: 'upstream_outcome',
    }),
    'Tool call ended: completed',
  ],
  [
    'a tool call the Run ended, in plain words',
    event({
      ...at,
      kind: 'invocation.ended',
      invocation: `${workspace}/invocations/one`,
      outcome: 'run_terminated',
    }),
    'Tool call ended: run ended',
  ],
  [
    'a tool call with no complete result, in plain words',
    event({
      ...at,
      kind: 'invocation.ended',
      invocation: `${workspace}/invocations/one`,
      outcome: 'indeterminate',
    }),
    'Tool call ended: result unknown',
  ],
  [
    'a tool call end by its outcome',
    event({
      ...at,
      kind: 'invocation.ended',
      invocation: `${workspace}/invocations/one`,
      outcome: 'coral_failure',
    }),
    'Tool call ended: failed',
  ],
  ['an unknown event', event({ ...at, kind: 'unknown' }), 'Unknown run event'],
])('names %s', (_, detail, title) => {
  expect(within(show(detail)).getByRole('heading', { level: 2 }).textContent).toBe(title)
})

it.each<[string, RunDetail, string | null]>([
  ['running', runPanel({ requiresAction: false }), null],
  // Catches: a waiting Run that reads its acceptance as its start.
  ['waiting', runPanel({ requiresAction: false, executionStartedAt: undefined }), null],
  // Catches: a Run canceled while it waited that still reads "Waiting to start".
  [
    'canceled',
    {
      ...runPanel({
        state: 'canceled',
        endedAt: '2026-09-22T09:05:00Z',
        requiresAction: false,
        executionStartedAt: undefined,
      }),
      terminal: { kind: 'canceled' },
    },
    null,
  ],
  [
    'succeeded',
    {
      ...runPanel({ state: 'succeeded', endedAt: '2026-09-22T09:05:00Z', requiresAction: false }),
      terminal: { kind: 'succeeded', finalValue: '{"reminded":24}' },
    },
    '"reminded"',
  ],
  [
    'failed',
    {
      ...runPanel({ state: 'failed', endedAt: '2026-09-22T09:05:00Z', requiresAction: false }),
      terminal: {
        kind: 'failed',
        code: 'program_execution_failed',
        message: 'exact-run-failure',
        error: null,
      },
    },
    'exact-run-failure',
  ],
])('shows timing and outcome for a %s Run without retained internals', (_, base, outcome) => {
  const detail: RunDetail = {
    ...base,
    submission: {
      ...interaction,
      tool: 'exec',
      name: `${workspace}/tasks/one/interactions/exec`,
    },
    source: 'exact-accepted-source',
    linkedSharedTools: [],
    linkedPrivateTools: [
      { privateTool: 'snapshot-id', path: 'billing.remind', source: 'exact-snapshot' },
    ],
  }
  const container = show(detail)
  const timing = container.querySelector('dl')!
  const ended = detail.run.endedAt
  const started = detail.run.executionStartedAt
  // A Run with no start mark shows that it waits only while it runs.
  const running = detail.run.state === 'running'
  expect(terms(timing)).toEqual([
    'Duration',
    'Accepted',
    ...(started || running ? ['Started'] : []),
    ...(ended ? ['Ended'] : []),
  ])
  const fact = (term: string) => factIn(timing, term)
  expectInstant(fact('Accepted'), detail.run.startedAt)
  if (started) expectInstant(fact('Started'), started)
  else if (running) expect(fact('Started')).toHaveTextContent('Waiting to start')
  if (ended) expectInstant(fact('Ended'), ended)
  for (const gone of [
    'Context',
    'Requested by',
    'Run state',
    'View in history',
    'Technical details',
    'Inspect original exec submission',
    'Accepted program source',
    'exact-accepted-source',
    'Private tool snapshot',
    'exact-snapshot',
    detail.run.name,
  ])
    expect(container.textContent).not.toContain(gone)
  if (outcome) expect(container.textContent).toContain(outcome)
  expect(Boolean(within(container).queryByRole('button', { name: 'Cancel run' }))).toBe(running)
})

const searchContext = {
  kind: 'search',
  query: 'github pulls',
  provider: null,
  limit: 5,
  offset: 0,
} as const
const discovered = (context: DiscoveryContext, response: string): InteractionEvidence => ({
  kind: 'discovery',
  context,
  response,
  view: discoveryView(context, response),
})
/** A retained search; `current` stands in for the loader resolving today's catalog links. */
const searchPanel = (response: string, current: (index: number) => string | null = () => null) => {
  const evidence = discovered(searchContext, response)
  if (evidence.kind === 'discovery' && evidence.view.kind === 'search')
    evidence.view.page.hits.forEach((hit, index) => (hit.currentHref = current(index)))
  return show(tool({ tool: 'search' }, evidence))
}
const factIn = (list: Element, term: string) =>
  within(list as HTMLElement).getByText(term, { selector: 'dt' }).nextElementSibling
const terms = (list: Element) =>
  within(list as HTMLElement)
    .getAllByRole('term')
    .map((term) => term.textContent)

it('shows the search query, provider, page, intent and timing', () => {
  const container = searchPanel(stored.complete)
  const [asked, call] = container.querySelectorAll('dl')
  expect(within(container).getByRole('heading', { name: 'Search', level: 3 })).toBeTruthy()
  expect(terms(asked)).toEqual(['Query', 'Provider', 'Page'])
  expect(factIn(asked, 'Query')).toHaveTextContent('“github pulls”')
  expect(factIn(asked, 'Provider')).toHaveTextContent('all providers')
  expect(factIn(asked, 'Page')).toHaveTextContent('first page, up to 5 results')
  expect(within(container).getAllByText('Query', { selector: 'dt' })).toHaveLength(1)
  expect(within(container).getByRole('heading', { level: 2 }).textContent).toBe(interaction.intent)
  expect(terms(call)).toEqual(['Duration', 'Started', 'Completed'])
  expectInstant(factIn(call, 'Started'), interaction.startedAt)
  expectInstant(factIn(call, 'Completed'), interaction.completedAt!)
  for (const heading of ['Context', 'Call'])
    expect(within(container).queryByRole('heading', { name: heading })).toBeNull()
  for (const gone of ['Submission outcome', 'Raw response', 'Technical details', 'searched'])
    expect(container.textContent).not.toContain(gone)
})

/** A stored trimmed search page with `count` tool hits. */
const trimmedPage = (count: number, nextOffset?: number, statuses?: unknown[]) =>
  JSON.stringify({
    hits: Array.from({ length: count }, (_, index) => ({
      call_path: `coral.providers.github.pulls.op${index}`,
      signature_line: `op${index}(input: {}): Promise<unknown>`,
      description_snippet: '',
    })),
    ...(nextOffset !== undefined && { next_offset: nextOffset }),
    ...(statuses && { retriever_statuses: statuses }),
  })
const failedTools = {
  retriever: 'provider_tool',
  state: 'error',
  coverage: {
    eligible_units: 3,
    searched_units: 0,
    failed_units: 3,
    returned_count: 0,
    has_more: false,
  },
}

// Catches: a heading that counts the limit, invents a total, or drops a coverage warning.
// Coral stores no total match count: only the page's hits and whether more remain.
it.each<[string, string, typeof searchContext | undefined, string, string[]]>([
  ['a complete page', trimmedPage(2), undefined, 'Results (2)', []],
  ['a page with more after it', stored.complete, undefined, 'Results (5+)', []],
  ['an empty page', trimmedPage(0), undefined, 'Results (0)', []],
  [
    'a later page, counting only its own results',
    trimmedPage(3, 23),
    { ...searchContext, offset: 20 } as unknown as typeof searchContext,
    'Results (3+)',
    [],
  ],
  [
    'partial coverage',
    stored.partial,
    undefined,
    'Results (3)',
    ['1 of 3 providers failed', 'Results may be missing.'],
  ],
  [
    'a kind that could not be searched',
    stored.error,
    undefined,
    'Results (1)',
    ['could not search', 'Results are missing.'],
  ],
  [
    'an empty page whose search failed',
    trimmedPage(0, undefined, [failedTools]),
    undefined,
    'Results (0)',
    ['could not search', 'Results are missing.'],
  ],
  [
    'an untrimmed page with per-kind counts',
    stored.untrimmed,
    undefined,
    'Results (5+)',
    ['100+ found', 'no matches'],
  ],
])('heads %s with its own count', (_, response, context, heading, coverage) => {
  const evidence = discovered(context ?? searchContext, response)
  const container = show(tool({ tool: 'search' }, evidence))
  const view =
    evidence.kind === 'discovery' && evidence.view.kind === 'search' ? evidence.view : null
  const title = within(container).getByRole('heading', { name: heading })
  const section = title.closest('section')!
  // The count is the results Coral returned on this page, not the page limit.
  expect(section.querySelectorAll('[aria-label="Results in rank order"] > li')).toHaveLength(
    view!.page.hits.length,
  )
  if (view!.page.hits.length === 0) expect(section).toHaveTextContent('This page has no results.')
  const strip = section.querySelector('[aria-label="Search coverage"]')
  if (coverage.length === 0) expect(strip).toBeNull()
  for (const text of coverage) expect(strip).toHaveTextContent(text)
  expect(container.textContent).not.toContain('More results were available')
  expect(container.textContent).not.toMatch(/Results \(\d+\/\d+\)/)
})

/** Today's catalog page for each result, except the second, which is gone. */
const catalogHref = (index: number) =>
  index === 1 ? null : `/${workspace}/providers/github/tools/pulls.${index}`
it("links only the results that still exist in today's catalog", () => {
  const container = searchPanel(stored.complete, catalogHref)
  const hits = container.querySelectorAll('[aria-label="Results in rank order"] > li')
  expect(hits.length).toBeGreaterThan(1)
  hits.forEach((hit, index) => {
    const path = hit.querySelector('code')!.textContent!
    const link = hit.querySelector('a')
    if (catalogHref(index) === null) {
      // A target gone from today's catalog keeps its call path and gets no link.
      expect(link).toBeNull()
      return
    }
    expect(link).toHaveAttribute('href', catalogHref(index))
    expect(link).toHaveAttribute('aria-label', `Open current tool ${path}`)
    expect(link).not.toHaveAttribute('target')
  })
  expect(container.textContent).not.toContain('Open current tool')
})

it.each([
  ['tools', stored.complete],
  ['tools and private tools', stored.mixed],
  ['tools that carry no evidence', stored.current],
])('shows each %s result as one compact row in its retained order', (_, response) => {
  const view = discoveryView(searchContext, response)
  if (view.kind !== 'search') throw new Error('expected a search page')
  const hits = view.page.hits
  const container = searchPanel(response)
  const rows = [...container.querySelectorAll('[aria-label="Results in rank order"] > li')]
  expect(rows.map((row) => row.querySelector('code')!.textContent)).toEqual(
    hits.map((hit) => hit.callPath),
  )
  rows.forEach((row, index) => {
    const hit = hits[index]
    expect(row).toHaveTextContent(hit.title)
    expect(row).toHaveTextContent(hit.kind === 'provider_tool' ? 'tool' : 'private tool')
    if (hit.matched.fields.length + hit.matched.tags.length > 0)
      expect(row).toHaveTextContent('Matched in')
    else expect(row.textContent).not.toContain('Matched in')
    // Approval shows as the Tools page's Ask hand, named, never as a text badge.
    const approval = row.querySelector('[role="img"][aria-label^="Ask"]')
    expect(Boolean(approval)).toBe(Boolean(hit.tool?.approvalRequired))
    expect(row.textContent).not.toContain('approval required')
    if (hit.tool?.deprecated) expect(row).toHaveTextContent('deprecated')
    for (const [hint, label] of [
      ['readOnly', 'read-only'],
      ['destructive', 'destructive'],
      ['idempotent', 'idempotent'],
      ['openWorld', 'open world'],
    ] as const) {
      // Only a hint declared true shows; a false one has no "not" label.
      const declared = hit.tool?.hints[hint]
      if (declared) expect(row).toHaveTextContent(label)
      expect(row.textContent).not.toContain(`not ${label}`)
    }
    // Matched paths show as a count chip; the paths themselves stay with the data.
    const paths = hit.matched.paths.length
    if (paths > 0)
      expect(row).toHaveTextContent(
        paths === 1 ? '1 declaration path' : `${paths} declaration paths`,
      )
    expect(row.textContent).not.toContain('Matched declaration paths')
    expect(row.textContent!.startsWith(String(index + 1))).toBe(false)
    // The card's own closed Details, at its foot, holds the retained signature, description
    // and guidance exactly; the summary above it shows none of them.
    const details = row.querySelector('details')!
    expect(details).not.toHaveAttribute('open')
    expect(details.querySelector('summary')!.textContent).toBe('Details')
    expect(details.querySelector('pre')!.textContent).toBe(hit.signatureLine)
    expect(within(details as HTMLElement).getByText('Signature')).toBeTruthy()
    expect(details.textContent).toContain(hit.descriptionSnippet)
    if (hit.guidanceSnippet === null) expect(details.textContent).not.toContain('Guidance')
    else expect(factIn(details, 'Guidance')!.textContent).toBe(hit.guidanceSnippet)
    const summary = row.cloneNode(true) as HTMLElement
    summary.querySelector('details')!.remove()
    expect(summary.querySelector('pre')).toBeNull()
    expect(summary.textContent).not.toContain(hit.signatureLine)
    if (hit.descriptionSnippet)
      expect(summary.textContent).not.toContain(hit.descriptionSnippet.slice(0, 40))
    expect(summary.textContent).not.toContain('Guidance')
  })
})

// Catches: an empty Details toggle on a result that retained no documentation, or a Details
// that shows a part the result did not retain.
it.each<[string, Record<string, unknown>, string[] | null]>([
  ['nothing beyond its call path', { signature_line: '', description_snippet: ' ' }, null],
  [
    'only guidance',
    { signature_line: '', description_snippet: '', guidance_snippet: 'Ask first.' },
    ['Guidance', 'Ask first.'],
  ],
  [
    'only a signature',
    { signature_line: 'get(input: {}): Promise<unknown>', description_snippet: '' },
    ['Signature', 'get(input: {}): Promise<unknown>'],
  ],
])('gives a result with %s Details only for what it retained', (_, retained, shown) => {
  const container = searchPanel(
    JSON.stringify({
      hits: [{ call_path: 'coral.providers.github.pulls.get', ...retained }],
      has_more: false,
    }),
  )
  const row = container.querySelector('[aria-label="Results in rank order"] > li')!
  expect(row.querySelector('code')!.textContent).toBe('coral.providers.github.pulls.get')
  const details = row.querySelector('details')
  if (shown === null) {
    expect(details).toBeNull()
    expect(row.textContent).not.toContain('Details')
    return
  }
  expect(details).not.toBeNull()
  for (const text of shown) expect(details).toHaveTextContent(text)
  for (const absent of ['Guidance', 'Signature'].filter((part) => !shown.includes(part)))
    expect(details).not.toHaveTextContent(absent)
})

it('shows a search stored in an earlier shape as stored', () => {
  const container = searchPanel(stored.earlierShape)
  expect(container.textContent).toContain('Older response format')
  expect(container.querySelector('pre')!.textContent).toContain('typescript_declaration')
  expect(container.textContent).not.toContain('Technical details')
})

type Described = Extract<DiscoveryContext, { kind: 'describe' }>
const describedTool: Described = {
  kind: 'describe',
  callPath: 'coral.providers.github.issues.create',
  types: [],
}
const describedPrivateTool: Described = {
  kind: 'describe',
  callPath: 'coral.private.github.openIssuesByLabel',
  types: ['Issue', 'Label'],
}
function toolPanel(
  overrides: Partial<InteractionRow> & Pick<InteractionRow, 'tool'>,
  evidence: InteractionEvidence,
) {
  const name = `${workspace}/tasks/one/interactions/${overrides.tool}`
  return { container: show(tool({ ...overrides, name }, evidence), name), name }
}
const describePanel = (evidence: InteractionEvidence, overrides: Partial<InteractionRow> = {}) =>
  toolPanel({ tool: 'describe', intent: 'Check the inputs', ...overrides }, evidence)
const detailsOf = (container: HTMLElement) =>
  within(container).getByText('Details', { selector: 'summary' }).closest('details')!

// Catches: a describe panel that buries its target under generic headings, or drops
// retained documentation when it folds it away.
it.each([
  {
    case: 'a tool',
    context: describedTool,
    response: stored.describeTool,
    asked: ['Call path', 'Provider', 'Intent'],
    title: 'Create an issue',
    kind: 'tool',
    summary: ['issues'],
    folded: ['namespace issues', 'Any user with pull access', 'API method documentation'],
  },
  {
    case: 'a private tool with diagnostics',
    context: describedPrivateTool,
    response: stored.describePrivateTool,
    asked: ['Call path', 'Types', 'Intent'],
    title: 'coral.private.github.openIssuesByLabel',
    kind: 'private tool',
    summary: ['1 error'],
    folded: [
      'function openIssuesByLabel',
      'const limit = input.limit ?? 20',
      "Cannot find name 'coral'.",
      'error TS2304',
    ],
  },
])('shows a describe of $case like a search, with its documentation in Details', (row) => {
  const evidence = discovered(row.context, row.response)
  const { container, name } = describePanel(evidence)
  const header = container.querySelector('header')!
  expect(within(header).getByRole('heading', { level: 2 }).textContent).toBe(row.context.callPath)
  // One list without a heading, as the title names the call: what the agent asked, then
  // the call's own times, so no section gap splits them. Details holds lists of its own.
  const lists = [...container.querySelectorAll('dl')].filter((list) => !list.closest('details'))
  expect(lists).toHaveLength(1)
  const [asked] = lists
  expect(within(container).queryByRole('heading', { name: 'Describe' })).toBeNull()
  expect(terms(asked)).toEqual([...row.asked, 'Duration', 'Started', 'Completed'])
  expect(factIn(asked, 'Call path')).toHaveTextContent(row.context.callPath)
  if (row.context.types.length)
    expect(factIn(asked, 'Types')).toHaveTextContent(row.context.types.join(''))
  expect(factIn(asked, 'Intent')).toHaveTextContent('Check the inputs')
  expectInstant(factIn(asked, 'Completed'), interaction.completedAt!)
  for (const heading of ['Context', 'Call'])
    expect(within(container).queryByRole('heading', { name: heading })).toBeNull()
  for (const gone of ['Submission outcome', 'Technical details'])
    expect(container.textContent).not.toContain(gone)
  // A compact Result names the target, its kind and its exact call path.
  const result = within(container).getByRole('heading', { name: 'Result' }).closest('section')!
  expect(result).toHaveTextContent(row.title)
  expect(result).toHaveTextContent(row.kind)
  expect(result.querySelector('code')!.textContent).toBe(row.context.callPath)
  for (const text of row.summary) expect(result).toHaveTextContent(text)
  const details = detailsOf(result as HTMLElement)
  expect(details).not.toHaveAttribute('open')
  for (const text of row.folded) expect(details).toHaveTextContent(text)
  const summary = result.cloneNode(true) as HTMLElement
  summary.querySelector('details')!.remove()
  for (const text of row.folded) expect(summary).not.toHaveTextContent(text)
  for (const text of row.summary) expect(summary).toHaveTextContent(text)
  expect(details).toHaveTextContent(name)
  // A describe shows its documentation, not the raw response it was read from.
  expect(container.textContent).not.toContain('Raw response')
  expect(container.querySelectorAll('details')).toHaveLength(1)
})

it('keeps every retained tool fact when it folds the documentation away', () => {
  const evidence = discovered(describedTool, stored.describeTool)
  if (evidence.kind !== 'discovery' || evidence.view.kind !== 'describe') throw new Error()
  const { container } = describePanel(evidence)
  const description = evidence.view.description
  const details = detailsOf(container)
  expect(details.querySelector('pre')!.textContent).toBe(description.declaration)
  expect(factIn(container.querySelector('dl')!, 'Provider')).toHaveTextContent(
    description.tool!.providerLabel,
  )
})

it.each<[string, InteractionEvidence, Partial<InteractionRow>, string[]]>([
  [
    'a rejected describe',
    { kind: 'rejection', code: 'invalid_argument', message: 'Unknown call path' },
    { outcome: 'rejected' },
    ['Request rejected', 'Unknown call path'],
  ],
  [
    'a describe whose completion is unknown',
    { kind: 'unknown' },
    { outcome: 'unknown', completedAt: null },
    ['This call may not have finished. Some changes may still have taken effect.'],
  ],
  [
    'a describe whose request context is unavailable',
    {
      kind: 'discovery',
      context: { kind: 'unknown' },
      response: '{"opaque":true}',
      view: { kind: 'raw' },
    },
    {},
    ['Request details are unavailable.'],
  ],
  [
    'a describe stored in an earlier shape',
    discovered(describedTool, '{"opaque":true}'),
    {},
    ['Older response format', 'This response uses an older format.'],
  ],
])('shows only the notice for %s, with no Details', (_, evidence, overrides, notices) => {
  const { container, name } = describePanel(evidence, overrides)
  for (const notice of notices) expect(container.textContent).toContain(notice)
  const lists = container.querySelectorAll('dl')
  expect(lists).toHaveLength(1)
  // The call's own times close its one list.
  const times = overrides.completedAt === null ? ['Started'] : ['Started', 'Completed']
  expect(terms(lists[0]).slice(-times.length)).toEqual(times)
  // Nothing retained to describe: no Details holding only the record name, and no raw response.
  expect(container.querySelector('details')).toBeNull()
  expect(container.textContent).not.toContain(name)
  for (const gone of [
    'Details',
    'Raw response',
    'opaque',
    'Showing the saved response from this search.',
  ])
    expect(container.textContent).not.toContain(gone)
  expect(within(container).queryByRole('heading', { name: 'Result' })).toBeNull()
})

function expectRejection(container: HTMLElement, message?: string) {
  const error = within(container).queryByRole('region', { name: 'Error' })
  if (message === undefined) expect(error).toBeNull()
  else expect(error?.textContent).toBe(message)
}

const diagnostic =
  "program.ts(3,7): error TS2304: Cannot find name 'invoices'.\n    const total = invoices.length\n          ^"

// Catches: an exec submission that buries its error under generic headings, prose or a
// disclosure, or that claims more than the submission itself proves.
it.each<{
  case: string
  overrides: Partial<InteractionRow>
  evidence: InteractionEvidence
  error?: string
  notice?: string
}>([
  {
    case: 'an accepted submission',
    overrides: { outcome: 'succeeded', acceptedRun: run.name },
    evidence: { kind: 'run', reference: run.name },
  },
  {
    case: 'a rejected submission',
    overrides: { outcome: 'rejected' },
    evidence: { kind: 'rejection', code: 'program_admission_failed', message: diagnostic },
    error: diagnostic,
  },
  {
    case: 'a rejected submission without a message',
    overrides: { outcome: 'rejected' },
    evidence: { kind: 'rejection', code: 'program_admission_failed', message: ' ' },
    notice: 'Request rejected with no error message.',
  },
  {
    // The badge, the icon and the outcome row already say it; no sentence repeats it.
    case: 'a submission whose completion is unknown',
    overrides: { outcome: 'unknown', completedAt: null },
    evidence: { kind: 'unknown' },
  },
  {
    case: 'a submission whose evidence is unavailable',
    overrides: { outcome: 'succeeded' },
    evidence: { kind: 'unknown' },
    notice: 'Submission details are unavailable.',
  },
])('shows $case with its times and intent, and its outcome only in the badge', (row) => {
  const { container, name } = toolPanel(
    { tool: 'exec', intent: 'Send invoice reminders', ...row.overrides },
    row.evidence,
  )
  const header = container.querySelector('header')!
  expect(within(header).getByRole('heading', { level: 2 }).textContent).toBe(
    'Send invoice reminders',
  )
  // One list, without a heading: the times together, then the intent and the outcome.
  const lists = container.querySelectorAll('dl')
  expect(lists).toHaveLength(1)
  const completed = row.overrides.completedAt !== null
  // The title is the intent, so no Intent row repeats it.
  expect(terms(lists[0])).toEqual(['Duration', 'Started', ...(completed ? ['Completed'] : [])])
  expectInstant(factIn(lists[0], 'Started'), interaction.startedAt)
  // The header badge states the submission outcome, once; no row repeats it.
  const badge = row.overrides.outcome === 'unknown' ? 'result unknown' : row.overrides.outcome!
  expect(within(header).getByText(badge)).toBeTruthy()
  expect(within(container).getAllByText(badge)).toHaveLength(1)
  expect(container.textContent).not.toContain('Submission outcome')
  for (const heading of ['Context', 'Call'])
    expect(within(container).queryByRole('heading', { name: heading })).toBeNull()
  for (const gone of ['Run accepted', 'Open execution', 'Technical details', 'Rejected:', name])
    expect(container.textContent).not.toContain(gone)
  expect(container.querySelector('details')).toBeNull()
  expect(container.querySelector('a')).toBeNull()
  expectRejection(container, row.error)
  if (row.notice) expect(container.textContent).toContain(row.notice)
  if (row.overrides.outcome === 'unknown') {
    expect(header).not.toHaveTextContent('incomplete')
    expect(container.textContent).not.toContain('Completion is unknown')
    expect(container.textContent).not.toContain('External effects may be uncertain')
  }
  // A submission's outcome is the submission's, not the Run's.
  expect(container.textContent).not.toMatch(/Run (succeeded|completed|accepted)/)
})

const privateToolId = '0199a7c2-3b4d-7e5f-8a6b-1c2d3e4f5a6b'
const privateTool = `${workspace}/privateTools/${privateToolId}`
const functionCalls = [
  {
    tool: 'save_private_tool',
    intent: 'Save the reminder batch',
    // A save states no target: it retained only an ID that no page opens.
    done: null,
    noun: 'save',
    notices: false,
    code: 'private_tool_admission_failed',
    message: 'reminders.ts(1,1): error TS1128: Declaration or statement expected.\n  }\n  ^',
  },
  {
    tool: 'delete_private_tool',
    intent: 'Remove the old reminder batch',
    done: 'Deleted',
    noun: 'delete',
    notices: true,
    code: 'not_found',
    message: "Private tool 'billing.oldReminders' does not exist.\n  path: billing.oldReminders",
  },
]
const functionCases = functionCalls.flatMap((call) =>
  (
    [
      {
        case: `a ${call.noun} that succeeded`,
        overrides: { outcome: 'succeeded' },
        evidence: { kind: 'private_tool', reference: privateTool },
      },
      {
        case: `a rejected ${call.noun}`,
        overrides: { outcome: 'rejected' },
        evidence: { kind: 'rejection', code: call.code, message: call.message },
        error: call.message,
      },
      {
        case: `a rejected ${call.noun} without a message`,
        overrides: { outcome: 'rejected' },
        evidence: { kind: 'rejection', code: call.code, message: '' },
        // A save without a message shows only its badge: no fallback sentence.
        notice: call.notices ? 'Request rejected with no error message.' : undefined,
      },
      {
        case: `a ${call.noun} whose completion is unknown`,
        overrides: { outcome: 'unknown', completedAt: null },
        evidence: { kind: 'unknown' },
      },
      {
        case: `a ${call.noun} whose evidence is unavailable`,
        overrides: { outcome: 'succeeded' },
        evidence: { kind: 'unknown' },
        notice: call.notices
          ? `${call.noun[0]!.toUpperCase()}${call.noun.slice(1)} details are unavailable.`
          : undefined,
      },
    ] as {
      case: string
      overrides: Partial<InteractionRow>
      evidence: InteractionEvidence
      error?: string
      notice?: string
    }[]
  ).map((row) => ({ ...row, call })),
)

// Catches: a save or delete that buries what it changed or why it failed under generic
// headings, repeats its outcome, shows its record path or workspace, or shows a private tool's
// documentation that the call did not retain.
it.each(functionCases)('shows $case with its intent, target, then times', (row) => {
  const { call } = row
  const { container, name } = toolPanel(
    { tool: call.tool, intent: call.intent, ...row.overrides },
    row.evidence,
  )
  const header = container.querySelector('header')!
  expect(within(header).getByRole('heading', { level: 2 }).textContent).toBe(call.intent)
  // One list without a heading: the intent, the private tool it changed, then the times at the
  // end. The badge states the outcome once.
  const lists = container.querySelectorAll('dl')
  expect(lists).toHaveLength(1)
  const completed = row.overrides.completedAt !== null
  const changed = row.evidence.kind === 'private_tool' && call.done !== null
  // The title is the intent, so no Intent row repeats it.
  expect(terms(lists[0])).toEqual([
    ...(changed ? [call.done!] : []),
    'Duration',
    'Started',
    ...(completed ? ['Completed'] : []),
  ])
  expectInstant(factIn(lists[0], 'Started'), interaction.startedAt)
  const badge = row.overrides.outcome === 'unknown' ? 'result unknown' : row.overrides.outcome!
  expect(within(header).getByText(badge)).toBeTruthy()
  expect(within(container).getAllByText(badge)).toHaveLength(1)
  for (const heading of ['Context', 'Call', 'Result'])
    expect(within(container).queryByRole('heading', { name: heading })).toBeNull()
  for (const gone of [
    'Submission outcome',
    'Technical details',
    'Workspace',
    'Rejected:',
    'Completion is unknown',
    name,
    privateTool,
    'workspaces/',
  ])
    expect(container.textContent).not.toContain(gone)
  // The call kept no source, declaration or diagnostics, so nothing folds into Details.
  expect(container.querySelector('details')).toBeNull()
  // It retained only the private tool's ID. No route opens a private tool by ID, so it has no link.
  expect(container.querySelector('a')).toBeNull()
  if (changed) expect(factIn(lists[0], call.done!)!.textContent).toBe(privateToolId)
  else {
    expect(within(container).queryByText('Saved', { selector: 'dt' })).toBeNull()
    expect(container.textContent).not.toContain(privateToolId)
  }
  expectRejection(container, row.error)
  if (row.notice) expect(container.textContent).toContain(row.notice)
  if (!call.notices)
    for (const gone of [
      'Request rejected with no error message.',
      'details are unavailable',
      call.code,
    ])
      expect(container.textContent).not.toContain(gone)
})

// Catches: a rejected search that repeats its outcome as a "Rejected: code" line, hides its
// exact error, or shows results it never returned.
it.each([
  ['a one-line error', 'invalid_cursor', 'Search cursor does not match this request'],
  [
    'a multi-line error',
    'invalid_argument',
    'limit must be between 1 and 50\n  got: 500\n    at search(limit)',
  ],
])('shows the exact reason for a search rejected with %s', (_, code, message) => {
  const { container } = toolPanel(
    { tool: 'search', outcome: 'rejected' },
    { kind: 'rejection', code, message },
  )
  const header = container.querySelector('header')!
  expect(within(header).getByRole('heading', { level: 2 }).textContent).toBe(interaction.intent)
  expect(within(container).getAllByText('rejected')).toHaveLength(1)
  const lists = container.querySelectorAll('dl')
  expect(lists).toHaveLength(1)
  expect(terms(lists[0])).toEqual(['Duration', 'Started', 'Completed'])
  for (const gone of ['Rejected:', code, 'Results', 'Raw response', 'Technical details'])
    expect(container.textContent).not.toContain(gone)
  expect(container.querySelector('details')).toBeNull()
  expectRejection(container, message)
})

const succeeded = (finalValue: string | null): RunDetail => ({
  ...runPanel({ state: 'succeeded', endedAt: '2026-09-22T09:05:00Z', requiresAction: false }),
  terminal: { kind: 'succeeded', finalValue },
})
it.each<[string, Detail, string | null]>([
  ['a Run that returned nothing', succeeded(null), null],
  ['a Run that returned JSON null', succeeded('null'), 'null'],
  [
    'a Run that returned a large integer',
    succeeded('12345678901234567890'),
    '12345678901234567890',
  ],
])(
  'shows what %s returned in a Return value card, or nothing when it returned nothing',
  (_, detail, value) => {
    const container = show(detail)
    const card = container.querySelector('[aria-label="Return value"]')
    // No value shows no card and no sentence; JSON null is a value and has its card.
    if (value === null) expect(card).toBeNull()
    else
      expect(
        within(card as HTMLElement).getByRole('group', { name: 'Structure' }).textContent,
      ).toContain(value)
    expect(container.textContent).not.toContain('returned no final value')
    expect(within(container).queryByText('Return value', { selector: 'summary' })).toBeNull()
  },
)

const owner = `${workspace}/tasks/one`
it.each<[string, Detail, ActivityRow | null]>([
  ['a Run', runPanel({ task: owner }), null],
  ['a tool call', invocationPanel({ task: owner }), null],
  [
    'a tool call',
    tool({ tool: 'exec' }, { kind: 'run', reference: run.name }),
    { ...interaction, kind: 'tool', workspace, task: owner },
  ],
  [
    'an output record',
    event({ ...at, kind: 'program.emitted', value: '{}' }),
    {
      kind: 'output',
      name: `${run.name}/events/4`,
      workspace,
      run: run.name,
      label: 'emission #4',
      startedAt: run.startedAt,
      eventKind: 'program.emitted',
      agent: '',
      task: owner,
    },
  ],
])('offers no parent navigation from %s', (_, detail, selectedRow) => {
  const container = document.createElement('div')
  container.innerHTML = markup({ ...personalPage, selected: null, selectedRow, detail })
  expect(container.textContent).not.toContain('Open task')
  expect(container.textContent).not.toContain('Open parent execution')
})

it('states a Run end once, in its title, not again in the body', () => {
  const container = show(event({ ...at, kind: 'run.ended', state: 'timed_out' }))
  expect(within(container).getByRole('heading', { level: 2 })).toHaveTextContent(
    'Program run ended: timed out',
  )
  expect(container.textContent).not.toContain('Run state')
  expect(container.textContent!.match(/timed.out/g)).toHaveLength(1)
})

const outputOf = (value: RunEvent): ActivityRow => ({
  kind: 'output',
  name: `${run.name}/events/${value.sequence}`,
  workspace,
  run: run.name,
  label: `record #${value.sequence}`,
  startedAt: value.occurredAt,
  eventKind: value.kind,
  agent: '',
})
it.each<[string, RunEvent, boolean, string, string[], string | null]>([
  [
    'a warning log',
    { ...at, kind: 'program.logged', level: 'warn', message: 'Fetched page 2\n  then page 3' },
    true,
    'Log message',
    // One numbered line each, the indent kept.
    ['1Fetched page 2', '2  then page 3'],
    'warn',
  ],
  [
    'a log at a level this Reef does not know',
    { ...at, kind: 'program.logged', level: 'unknown', message: 'Retained as sent' },
    true,
    'Log message',
    ['Retained as sent'],
    'unknown',
  ],
  [
    'an object emission',
    { ...at, kind: 'program.emitted', value: '{"amount":1.50,"note":"  spaced"}' },
    true,
    'Emitted value',
    ['1.50', '"  spaced"'],
    null,
  ],
  [
    'a scalar emission reached without its row',
    { ...at, kind: 'program.emitted', value: '"done"' },
    false,
    'Emitted value',
    ['"done"'],
    null,
  ],
])(
  'shows %s under its call title with one readable time and only its exact content in a card',
  (_, value, withRow, card, content, level) => {
    const container = document.createElement('div')
    container.innerHTML = markup({
      ...personalPage,
      selected: null,
      selectedRow: withRow ? outputOf(value) : null,
      detail: event(value),
    })
    // The title names the call, level and record; the facts list keeps only the time.
    const title = level ? `console.${level} #4` : 'coral.emit #4'
    expect(within(container).getByRole('heading', { level: 2 }).textContent).toBe(title)
    const context = container.querySelector('dl')!
    expect(terms(context)).toEqual(['Started'])
    expectInstant(factIn(context, 'Started'), value.occurredAt)
    // The payload viewer is named for assistive technology; its payload is exact.
    const body = container.querySelector<HTMLElement>(`[aria-label="${card}"]`)!
    const code = within(body).getByRole('group', { name: level ? 'Lines' : 'Structure' })
    for (const text of content) expect(code.textContent).toContain(text)
  },
)

it('shows the time of a Run start without its record path', () => {
  const name = `${run.name}/events/${at.sequence}`
  const container = show(event({ ...at, kind: 'run.started' }), name)
  expect(container.querySelector('header')).toHaveTextContent('Program run started')
  expectInstant(factIn(container, 'Started'), at.occurredAt)
  expect(container.textContent).not.toContain(name)
})

const runActions = () => screen.getByRole('region', { name: 'Run actions' })

// Catches: a Run's action list that loses an action's identity, its exact review, its
// deadline or the next page.
it('lists what the Run waits on as cards, each opening its exact review', () => {
  const approval = {
    kind: 'approval' as const,
    name: `${workspace}/approvals/send`,
    callPath: 'coral.providers.mail.send',
    providerLabel: 'Mail',
    deadline: '2030-09-22T09:15:00Z',
  }
  const connection = {
    kind: 'account_connection' as const,
    name: `${workspace}/accountConnections/linear`,
    callPath: '',
    providerLabel: 'Linear',
    deadline: '2030-09-22T09:20:00Z',
  }
  const waiting = {
    ...run,
    requiresAction: true,
    actionPage: { total: '2', next: '', actions: [approval, connection] },
  }
  renderRoute(
    <ActionReviewSession>
      <ActivityDetail
        page={{
          ...personalPage,
          selected: waiting.name,
          selectedRow: waiting,
          detail: {
            kind: 'run',
            run: waiting,
            request: null,
            source: 'return null;',
            linkedSharedTools: [],
            linkedPrivateTools: [],
            terminal: { kind: 'unavailable' },
          },
        }}
      />
    </ActionReviewSession>,
    { entry: '/activity' },
  )
  const nav = within(runActions()).getByRole('navigation', { name: 'Actions in this run' })
  // The count is the Run's total, and the list holds every one of them.
  expect(within(nav).getByText('2 actions need your attention')).toBeInTheDocument()
  const list = within(nav).getByRole('list')
  const items = within(list).getAllByRole('listitem')
  expect(items).toHaveLength(2)
  const [first, second] = items
  // An approval names its exact call path; a connection names its provider account.
  expect(first.querySelector('code')!.textContent).toBe(approval.callPath)
  expect(within(first).getByText('approval')).toBeInTheDocument()
  expect(within(second).getByText('Connect your Linear account')).toBeInTheDocument()
  expect(within(second).getByText('account connection')).toBeInTheDocument()
  for (const [item, action, label] of [
    [first, approval, 'Review coral.providers.mail.send'],
    [second, connection, 'Connect your Linear account'],
  ] as const) {
    const link = within(item).getByRole('link', { name: label })
    expect(new URL(link.getAttribute('href')!, 'http://reef').searchParams.get('request')).toBe(
      action.name,
    )
    expect(item.querySelector('time')).toHaveAttribute('dateTime', action.deadline)
  }
  // Two actions fit, so the list is whole: nothing shows more or links to another page.
  expect(within(nav).queryByRole('link', { name: /actions in this run|First actions/ })).toBeNull()
  expect(within(nav).queryByRole('button', { name: 'Show more actions' })).toBeNull()
  expect(within(nav).queryByText(/^Showing/)).toBeNull()
  expect(within(nav).queryByRole('status')).toBeNull()
})

// Catches: a list that hides the actions a failed page left out, or claims to be whole.
it('says how many actions loaded when a page of them failed, and offers to try again', () => {
  const waiting = {
    ...run,
    requiresAction: true,
    actionPage: {
      total: '150',
      next: '',
      incomplete: true,
      actions: Array.from({ length: 100 }, (_, index) => ({
        kind: 'approval' as const,
        name: `${workspace}/approvals/action-${index}`,
        callPath: `coral.providers.mail.send${index}`,
        providerLabel: 'Mail',
        deadline: '2030-09-22T09:15:00Z',
      })),
    },
  }
  renderRoute(
    <ActionReviewSession>
      <ActivityDetail
        page={{
          ...personalPage,
          selected: waiting.name,
          selectedRow: waiting,
          detail: {
            kind: 'run',
            run: waiting,
            request: null,
            source: 'return null;',
            linkedSharedTools: [],
            linkedPrivateTools: [],
            terminal: { kind: 'unavailable' },
          },
        }}
      />
    </ActionReviewSession>,
    { entry: '/activity' },
  )
  const nav = within(runActions()).getByRole('navigation', { name: 'Actions in this run' })
  expect(within(nav).getByText('150 actions need your attention')).toBeInTheDocument()
  expect(within(within(nav).getByRole('list')).getAllByRole('listitem')).toHaveLength(5)
  expect(within(nav).getByRole('status')).toHaveTextContent(
    "Loaded 100 of 150 actions. Some couldn't be loaded.",
  )
  expect(within(nav).getByRole('button', { name: 'Try again' })).toBeInTheDocument()
})

// Helpers for a Run that waits on more than five actions.
const actionAt = (index: number) => ({
  kind: 'approval' as const,
  name: `${workspace}/approvals/action-${index}`,
  callPath: `coral.providers.mail.send${index}`,
  providerLabel: 'Mail',
  deadline: '2030-09-22T09:15:00Z',
})
const actions = (count: number) => Array.from({ length: count }, (_, index) => actionAt(index))
function showActions(
  actionPage: ActionPage,
  {
    request = null,
    query = 'request=stale',
  }: { request?: RequestDetail | null; query?: string } = {},
) {
  const waiting = { ...run, requiresAction: true, actionPage }
  renderRoute(
    <ActionReviewSession>
      <ActivityDetail
        page={{
          ...personalPage,
          selected: waiting.name,
          selectedRow: waiting,
          detail: {
            kind: 'run',
            run: waiting,
            request,
            source: 'return null;',
            linkedSharedTools: [],
            linkedPrivateTools: [],
            terminal: { kind: 'unavailable' },
          },
        }}
      />
    </ActionReviewSession>,
    { entry: `/activity?record=${encodeURIComponent(run.name)}&${query}` },
  )
  return screen.queryByRole('navigation', { name: 'Actions in this run' })
}
const listedActions = (nav: HTMLElement) =>
  within(within(nav).getByRole('list'))
    .getAllByRole('listitem')
    .map((item) => item.querySelector('code')!.textContent)
const linkQuery = (link: HTMLElement) =>
  new URL(link.getAttribute('href')!, 'http://reef').searchParams

describe('a Run that waits on more than five actions', () => {
  // Catches: a list that shows every action at once, loses Coral's order, or claims to be whole.
  it.each([
    { loaded: 0, total: '0', shown: null, more: false },
    { loaded: 1, total: '1', shown: null, more: false },
    { loaded: 5, total: '5', shown: null, more: false },
    { loaded: 6, total: '6', shown: 'Showing 5 of 6 actions.', more: true },
    { loaded: 100, total: '150', shown: 'Showing 5 of 150 actions.', more: true },
    // Coral counted an action Reef cannot open: the count stays exact and nothing offers it.
    { loaded: 5, total: '6', shown: 'Showing 5 of 6 actions.', more: false },
  ])(
    'shows the first five of $loaded loaded actions of $total',
    ({ loaded, total, shown, more }) => {
      const nav = showActions({ actions: actions(loaded), total, next: '' })
      if (total === '0') return expect(nav).toBeNull()
      expect(
        within(nav!).getByText(
          `${total} ${total === '1' ? 'action needs' : 'actions need'} your attention`,
        ),
      ).toBeInTheDocument()
      expect(listedActions(nav!)).toEqual(actions(Math.min(loaded, 5)).map((item) => item.callPath))
      if (shown) expect(within(nav!).getByText(shown)).toBeInTheDocument()
      else expect(within(nav!).queryByText(/^Showing/)).toBeNull()
      expect(Boolean(within(nav!).queryByRole('button', { name: 'Show more actions' }))).toBe(more)
    },
  )

  // Catches: remaining actions that no control reaches, or a reveal that reads Coral again.
  it('shows the rest of the page on request, then links to the next page', async () => {
    const nav = showActions({ actions: actions(100), total: '150', next: 'cursor-1' })!
    // The next page waits until the whole first page is on screen.
    expect(within(nav).queryByRole('link', { name: 'More actions in this run' })).toBeNull()
    const more = within(nav).getByRole('button', { name: 'Show more actions' })
    expect(more).toHaveAttribute('aria-expanded', 'false')
    await userEvent.click(more)
    expect(listedActions(nav)).toEqual(actions(100).map((item) => item.callPath))
    expect(within(nav).getByRole('button', { name: 'Show fewer actions' })).toHaveAttribute(
      'aria-expanded',
      'true',
    )
    expect(within(nav).getByText('Showing 100 of 150 actions.')).toBeInTheDocument()
    const next = linkQuery(within(nav).getByRole('link', { name: 'More actions in this run' }))
    expect(next.get('actionsAfter')).toBe('cursor-1')
    expect(next.get('record')).toBe(run.name)
    // The next page lists the Run's actions; it does not reopen a selected review.
    expect(next.has('request')).toBe(false)
    expect(within(nav).queryByRole('link', { name: 'First actions' })).toBeNull()
  })

  // Catches: a later page that reads as the start of the list, or has no way back.
  it('names a later page as later, and links back to the first actions', () => {
    const nav = showActions({
      actions: actions(3),
      total: '150',
      next: '',
      after: 'cursor-1',
    })!
    expect(listedActions(nav)).toEqual(actions(3).map((item) => item.callPath))
    expect(within(nav).getByText('Showing 3 more of 150 actions.')).toBeInTheDocument()
    expect(
      linkQuery(within(nav).getByRole('link', { name: 'First actions' })).has('actionsAfter'),
    ).toBe(false)
    expect(within(nav).queryByRole('link', { name: 'More actions in this run' })).toBeNull()
  })

  // A later page that holds a pending approval and a connection, as a "More actions" link opens it.
  const laterConnection: Extract<RequestDetail, { kind: 'account_connection' }> = {
    kind: 'account_connection',
    name: `${workspace}/accountConnections/later`,
    provider: `${workspace}/providers/linear`,
    state: 'pending',
    expiresAt: '2030-09-22T09:15:00Z',
  }
  const laterPage: ActionPage = {
    actions: [
      {
        kind: 'approval',
        name: approvalRequest.name,
        callPath: approvalRequest.callPath,
        providerLabel: 'Mail',
        deadline: '2030-09-22T09:15:00Z',
      },
      {
        kind: 'account_connection',
        name: laterConnection.name,
        callPath: '',
        providerLabel: 'Linear',
        deadline: '2030-09-22T09:15:00Z',
      },
    ],
    total: '102',
    next: '',
    after: 'cursor-1',
  }

  // Catches: a review link that drops the page it came from, so the review reads the first page.
  it('opens each review on a later page with that page still named', () => {
    const nav = showActions(laterPage, { query: 'actionsAfter=cursor-1' })!
    const links = within(within(nav).getByRole('list')).getAllByRole('link')
    expect(links.map((link) => linkQuery(link).get('request'))).toEqual(
      laterPage.actions.map((item) => item.name),
    )
    for (const link of links) expect(linkQuery(link).get('actionsAfter')).toBe('cursor-1')
  })

  // Catches: a review from a later page that lists the Run's actions under it, or a connection
  // that loses its provider's name.
  it.each([
    ['an approval', approvalRequest, `Review ${approvalRequest.callPath}`],
    ['a connection', laterConnection, 'Connect your Linear account'],
  ] as const)('reviews %s from a later page as its own request', (_kind, request, name) => {
    const nav = showActions(laterPage, {
      request,
      query: `actionsAfter=cursor-1&request=${encodeURIComponent(request.name)}`,
    })
    expect(nav).toBeNull()
    if (request.kind === 'approval')
      expect(screen.getByRole('region', { name })).toContainElement(
        screen.getByRole('button', { name: 'Approve' }),
      )
    else {
      expect(screen.getByRole('heading', { name })).toBeInTheDocument()
      expect(screen.getByRole('button', { name: 'Connect Linear' })).toBeInTheDocument()
    }
  })
})

describe('an account connection the Run waits on', () => {
  const connection: Extract<RequestDetail, { kind: 'account_connection' }> = {
    kind: 'account_connection',
    name: `${workspace}/accountConnections/one`,
    provider: `${workspace}/providers/linear`,
    state: 'pending',
    expiresAt: '2030-09-22T09:15:00Z',
  }
  const waiting = {
    ...run,
    actionPage: {
      total: '1',
      next: '',
      actions: [
        {
          kind: 'account_connection' as const,
          name: connection.name,
          callPath: '',
          providerLabel: 'Linear',
          deadline: connection.expiresAt!,
        },
      ],
    },
  }

  function renderConnection(
    request: typeof connection,
    {
      connected = true,
      decline,
      ended,
    }: {
      connected?: boolean
      decline?: (form: FormData) => void
      /** How the Run ended after the request settled. */
      ended?: Extract<RunDetail['terminal'], { kind: 'succeeded' | 'failed' }>
    } = {},
  ) {
    const settled = request.state !== 'pending'
    const selected = settled
      ? {
          ...waiting,
          actionPage: { total: '0', next: '', actions: [] },
          ...(ended && { state: ended.kind, endedAt: '2026-09-22T09:05:00Z' }),
        }
      : waiting
    return renderRoute(
      <ActivityConnectedContext value={connected}>
        <ActionReviewSession>
          <ActivityDetail
            page={{
              ...personalPage,
              selected: selected.name,
              selectedRow: selected,
              detail: {
                kind: 'run',
                run: selected,
                request,
                source: 'return null;',
                linkedSharedTools: [],
                linkedPrivateTools: [],
                terminal: ended ?? { kind: 'unavailable' },
              },
            }}
          />
        </ActionReviewSession>
      </ActivityConnectedContext>,
      {
        entry: '/activity',
        csrf: 'test-csrf',
        routes: [
          {
            path: '/activity/resolve',
            action: async ({ request: submitted }) => {
              decline?.(await submitted.formData())
              // The decline stays in flight.
              return new Promise(() => {})
            },
          },
        ],
      },
    )
  }

  it.each([
    ['connected', 'Account connected.'],
    ['declined', 'Connection declined.'],
  ] as const)('states a %s connection and offers nothing more to do', (state, outcome) => {
    renderConnection({ ...connection, state })
    expect(within(runActions()).getByRole('status')).toHaveTextContent(outcome)
    expect(within(runActions()).queryByRole('button')).not.toBeInTheDocument()
  })

  it('names the shared connection, not one call, and keeps Connect and Decline in its footer', () => {
    renderConnection(connection)
    expect(
      within(runActions()).getByRole('heading', { level: 3, name: 'Connect your Linear account' }),
    ).toBeInTheDocument()
    expect(within(runActions()).queryByRole('button', { name: 'Approve' })).not.toBeInTheDocument()
    const footer = screen.getByRole('button', { name: 'Decline' }).closest('footer')!
    expect(within(footer).getByRole('button', { name: 'Connect Linear' })).toBeInTheDocument()
  })

  // Catches: a selected connection request under the Run's own header, with Run controls or
  // prose it does not need.
  it.each(['pending', 'declined', 'expired', 'connected'] as const)(
    'leads a %s connection request with its own header, then the Run as context',
    (state) => {
      renderConnection({ ...connection, state })
      // One header, the request's: no program run header, title or badge.
      const headers = document.querySelectorAll('header')
      expect(headers).toHaveLength(1)
      const header = headers[0]
      // A settled request has left the Run's pending actions, which name its provider.
      expect(within(header).getByRole('heading', { level: 3 }).textContent).toBe(
        state === 'pending' ? 'Connect your Linear account' : 'Connect your account',
      )
      expect(within(header).getByText(state)).toBeInTheDocument()
      expect(screen.queryByRole('heading', { level: 2 })).not.toBeInTheDocument()
      expect(document.body).not.toHaveTextContent('program run')
      // A pending request's deadline reads in the header, as an approval's does.
      const deadline = header.querySelector('time')
      if (state === 'pending') expect(deadline).toHaveAttribute('dateTime', connection.expiresAt)
      else expect(deadline).toBeNull()
      // The Run follows as context, below the header, its times labelled as the Run's.
      const list = document.querySelector('dl')!
      expect(header.compareDocumentPosition(list) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
      expect(terms(list)).toEqual([
        'Run intent',
        'Requested by',
        'Run duration',
        'Run accepted',
        'Run started',
      ])
      expect(factIn(list, 'Run intent')).toHaveTextContent(run.intent!)
      expect(factIn(list, 'Requested by')).toHaveTextContent('Collections agent · Finance')
      expectInstant(factIn(list, 'Run accepted'), run.startedAt)
      expectInstant(factIn(list, 'Run started'), run.executionStartedAt!)
      // No Run cancel and no extra sentence about several calls.
      expect(screen.queryByRole('button', { name: 'Cancel run' })).not.toBeInTheDocument()
      expect(document.body).not.toHaveTextContent('One connection can unblock')
      if (state === 'pending') {
        expect(document.body).toHaveTextContent('To continue, connect your Linear account.')
        const footer = screen.getByRole('button', { name: 'Decline' }).closest('footer')!
        expect(within(footer).getByRole('button', { name: 'Connect Linear' })).toBeInTheDocument()
        expect(footer.querySelector('time')).toBeNull()
      } else expect(within(runActions()).getByRole('status')).toBeInTheDocument()
      // Nothing of an approval review: its Decline is the connection's own.
      expect(screen.queryByRole('button', { name: 'Approve' })).not.toBeInTheDocument()
      expect(screen.queryAllByRole('button', { name: 'Decline' }).length).toBeLessThanOrEqual(1)
      expect(document.body).not.toHaveTextContent('Arguments')
    },
  )

  it('keeps Cancel run on the Run itself when no request is selected', () => {
    renderRoute(
      <ActionReviewSession>
        <ActivityDetail
          page={{
            ...personalPage,
            selected: waiting.name,
            selectedRow: waiting,
            detail: {
              kind: 'run',
              run: waiting,
              request: null,
              source: 'return null;',
              linkedSharedTools: [],
              linkedPrivateTools: [],
              terminal: { kind: 'unavailable' },
            },
          }}
        />
      </ActionReviewSession>,
      { entry: '/activity' },
    )
    expect(screen.getByRole('heading', { level: 2 })).toHaveTextContent(run.intent!)
    expect(screen.getByRole('button', { name: 'Cancel run' })).toBeInTheDocument()
    expect(
      within(runActions()).getByRole('link', { name: 'Connect your Linear account' }),
    ).toBeInTheDocument()
  })

  // Catches: a settled connection showing its Run's final value or failure, where they read as
  // the request's own outcome.
  it.each([
    [
      'succeeded',
      { kind: 'succeeded', finalValue: '{"exact-run-final-value":1}' },
      /exact-run-final-value/,
    ],
    [
      'failed',
      { kind: 'failed', code: 'program_rejected', message: 'exact-run-failure', error: null },
      /exact-run-failure|program_rejected/,
    ],
  ] as const)(
    'keeps a connection on a Run that %s to the Run state, without its outcome',
    (state, ended, outcome) => {
      renderConnection({ ...connection, state: 'connected' }, { ended })
      expect(document.body).toHaveTextContent(`program run: ${state}`)
      expect(screen.queryByRole('region', { name: 'Return value' })).toBeNull()
      expect(screen.queryByRole('region', { name: 'Error' })).toBeNull()
      expect(document.body.textContent).not.toMatch(outcome)
    },
  )

  function renderCallWithConnection(selected: boolean) {
    const detail = invocationPanel({
      name: `${workspace}/invocations/waiting`,
      state: 'pending',
      outcome: 'unknown',
      dispatchedAt: null,
      provider: connection.provider,
      tool: 'list',
      callPath: 'coral.providers.linear.list',
    })
    const call = detail.invocation
    detail.requests = [{ kind: 'account_connection', name: connection.name }]
    if (selected) {
      detail.requests.push(
        { kind: 'approval', name: `${workspace}/approvals/other` },
        { kind: 'unknown' },
      )
      detail.request = connection
      detail.context = { ...runPanel({}), run: waiting }
    }
    renderRoute(
      <ActionReviewSession>
        <ActivityDetail
          page={{
            ...personalPage,
            selected: call.name,
            selectedRow: { ...call, kind: 'invocation' },
            detail,
          }}
        />
      </ActionReviewSession>,
      { entry: '/activity' },
    )
    return call
  }

  it('shows a connection reached from one call as retained context, with nothing to act on', () => {
    const call = renderCallWithConnection(true)
    expect(screen.getByRole('heading', { level: 2 })).toHaveTextContent(call.callPath)
    // The retained connection shows in a card with its state and deadline, not its raw ID.
    const card = screen.getByRole('region', { name: 'Account connection' })
    expect(card.querySelector('time')).toHaveAttribute('dateTime', connection.expiresAt)
    expect(document.body).not.toHaveTextContent(connection.name)
    expect(screen.queryByRole('button', { name: /Connect|Decline/ })).not.toBeInTheDocument()
    // The call and the retained connection each keep their own state, named apart.
    expect(screen.queryByText('State', { selector: 'dt' })).not.toBeInTheDocument()
    expect(within(document.querySelector('header')!).getByText('pending')).toBeInTheDocument()
    expect(document.body).not.toHaveTextContent('Run state')
    // The whole card is the one link: it opens the connection on its Run, where you act on it.
    const open = within(card).getByRole('link', {
      name: 'Open account connection request: pending',
    })
    expect(open).toHaveTextContent('connection request: pending')
    const target = new URL(open.getAttribute('href')!, 'http://reef')
    expect(target.searchParams.get('record')).toBe(run.name)
    expect(target.searchParams.get('request')).toBe(connection.name)
    // No second link for the same request; other requests keep theirs.
    expect(screen.queryByRole('link', { name: 'View account connection' })).toBeNull()
    expect(screen.getAllByRole('link', { name: /account connection/ })).toEqual([open])
    const approval = screen.getByRole('link', { name: 'View approval' })
    expect(new URL(approval.getAttribute('href')!, 'http://reef').searchParams.get('request')).toBe(
      `${workspace}/approvals/other`,
    )
    expect(document.body).toHaveTextContent('This request is unavailable.')
  })

  // Catches: a connection link that reopens the same call instead of the request you act on.
  it("links a call's connection to its Run, where you can act on it", () => {
    renderCallWithConnection(false)
    const link = screen.getByRole('link', { name: 'View account connection' })
    const target = new URL(link.getAttribute('href')!, 'http://reef')
    expect(target.searchParams.get('record')).toBe(run.name)
    expect(target.searchParams.get('request')).toBe(connection.name)
  })

  it('holds Connect and Decline while the live view reconnects', () => {
    renderConnection(connection, { connected: false })
    expect(screen.getByRole('button', { name: 'Connect Linear' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Decline' })).toBeDisabled()
  })

  it('declines this exact connection once, and holds Decline while it is in flight', async () => {
    const declines: FormData[] = []
    renderConnection(connection, { decline: (form) => declines.push(form) })
    await userEvent.click(screen.getByRole('button', { name: 'Decline' }))
    expect(declines.map((form) => Object.fromEntries(form))).toEqual([
      {
        csrf: 'test-csrf',
        name: connection.name,
        intent: 'decline_connection',
      },
    ])
    expect(screen.getByRole('button', { name: 'Decline' })).toBeDisabled()
    await userEvent.click(screen.getByRole('button', { name: 'Decline' }))
    expect(declines).toHaveLength(1)
  })
})

// Catches: an approval review that adds its Run's state, failure or final value under its own
// decision, where they read as this call's.
const failed = {
  kind: 'failed',
  code: 'program_execution_failed',
  message: 'exact-run-failure',
  error: null,
} as const
const completed = { kind: 'succeeded', finalValue: '{"exact-run-final-value":1}' } as const
const reviewed = { approver: 'owner', approverLabel: 'You', decidedAt: '2026-09-22T09:01:00Z' }
it.each([
  ['pending', 'Approval required', { kind: 'unavailable' }, null],
  ['approved', 'Approved', failed, 'Fine.'],
  ['declined', 'Declined', completed, 'Wrong recipient.'],
  ['expired', 'Expired', failed, null],
  ['closed', 'Closed', completed, null],
] as const)(
  'shows a %s approval separately from its Run outcome',
  (state, label, terminal, comment) => {
    const pending = state === 'pending'
    const container = show(
      {
        ...runPanel(
          terminal.kind === 'unavailable'
            ? {}
            : {
                state: terminal.kind,
                endedAt: '2026-09-22T09:05:00Z',
                requiresAction: false,
              },
        ),
        request: {
          ...approvalRequest,
          state,
          actionable: pending,
          ...(comment && reviewed),
          comment,
        },
        terminal,
      },
      run.name,
    )
    const review = within(container).getByRole('region', { name: /^Review / })
    expect(within(review).getByText(label)).toBeTruthy()
    expect(review).toHaveTextContent('exact-recipient')
    if (!pending) expect(within(review).queryByRole('button', { name: 'Approve' })).toBeNull()
    if (comment) {
      const decision = within(container).getByText('Reviewed by', { selector: 'dt' }).closest('dl')!
      expect(terms(decision)).toEqual(['Reviewed by', 'Decided', 'Comment'])
      expect(factIn(decision, 'Comment')).toHaveTextContent(comment)
    }
    expect(within(container).queryByRole('region', { name: 'Error' })).toBeNull()
    expect(within(container).queryByRole('region', { name: 'Return value' })).toBeNull()
    expect(container.textContent).not.toMatch(
      /program run:|exact-run-failure|exact-run-final-value/,
    )
  },
)

it('says the run is canceling until the live read shows it ended', async () => {
  const running = { ...run, requiresAction: false, actionPage: undefined }
  const pageOf = (current: typeof running, terminal: RunDetail['terminal']): ActivityPage => ({
    ...personalPage,
    selected: current.name,
    selectedRow: current,
    detail: {
      kind: 'run',
      run: current,
      request: null,
      source: 'return null;',
      linkedSharedTools: [],
      linkedPrivateTools: [],
      terminal,
    },
  })
  const { update } = renderLivePage(
    (page) => (
      <ActionReviewSession>
        <ActivityDetail page={page} />
      </ActionReviewSession>
    ),
    pageOf(running, { kind: 'unavailable' }),
    {
      entry: '/activity',
      routes: [{ path: '/activity/resolve', action: () => ({ recording: true }) }],
    },
  )
  const user = userEvent.setup()
  await user.click(screen.getByRole('button', { name: 'Cancel run' }))
  await user.click(within(screen.getByRole('dialog')).getByRole('button', { name: 'Cancel run' }))

  expect(await screen.findByText('Canceling the run…')).toHaveAttribute('role', 'status')
  expect(screen.getByRole('button', { name: 'Cancel run' })).toBeDisabled()

  await update(
    pageOf(
      { ...running, state: 'canceled', endedAt: '2026-09-22T09:05:00Z' },
      { kind: 'canceled' },
    ),
  )
  expect(screen.queryByText('Canceling the run…')).toBeNull()
})

// Catches: a pinned decision that leaves the named review, so navigating by region skips it.
it('keeps the pinned Decline and Approve inside the one named review region', () => {
  const pending = { ...run, state: 'running' as const, endedAt: null, requiresAction: true }
  renderRoute(
    <ActionReviewSession>
      <ActivityDetail
        page={{
          ...personalPage,
          selected: run.name,
          selectedRow: pending,
          detail: { ...runPanel(pending), request: approvalRequest },
        }}
      />
    </ActionReviewSession>,
    { entry: '/activity' },
  )
  const review = screen.getByRole('region', { name: `Review ${approvalRequest.callPath}` })
  const approve = within(review).getByRole<HTMLButtonElement>('button', { name: 'Approve' })
  const decline = within(review).getByRole<HTMLButtonElement>('button', { name: 'Decline' })
  expect(approve.form).not.toBeNull()
  expect(review).toContainElement(approve.form)
  expect(decline.form).toBe(approve.form)
})

describe('each record states only what helps, once', () => {
  const ended = { state: 'failed' as const, endedAt: '2026-09-22T09:05:00Z' }

  it.each([
    ['canceled', 'canceled'],
    ['timed_out', 'timed_out'],
    ['interrupted', 'unavailable'],
  ] as const)('shows no error or return value for a %s Run', (state, kind) => {
    const container = show({ ...runPanel({ ...ended, state }), terminal: { kind } })
    for (const name of ['Error', 'Return value'])
      expect(within(container).queryByRole('region', { name })).toBeNull()
  })

  // Catches: a tool call that shows raw IDs, hides its error, or ends with its parent Run's
  // footer (its state, final value, Details, history link or Cancel run): the Run's own panel
  // holds those, and a running Run's badge under a finished call mixes the two lifecycles.
  const finished = { endedAt: '2026-09-22T09:05:00Z' }
  it.each<
    [
      string,
      InvocationDetail['result'],
      Partial<typeof run>,
      RunDetail['terminal'],
      string[],
      string[],
    ]
  >([
    [
      'a Coral failure in a running Run',
      { kind: 'coral_failure', code: 'tool_disabled', message: 'The tool is disabled.' },
      { state: 'running', endedAt: null },
      { kind: 'unavailable' },
      ['Tool call failed', 'Code: tool_disabled', 'The tool is disabled.'],
      [],
    ],
    [
      'an upstream result in a running Run',
      { kind: 'upstream_outcome', value: '{"status":200}' },
      { state: 'running', endedAt: null },
      { kind: 'unavailable' },
      ['"status": 200'],
      ['HTTP status and MCP isError'],
    ],
    [
      'an upstream result in a succeeded Run',
      { kind: 'upstream_outcome', value: '{"status":200}' },
      { state: 'succeeded', ...finished },
      { kind: 'succeeded', finalValue: '{"exact-run-final-value":1}' },
      ['"status": 200'],
      ['exact-run-final-value'],
    ],
    [
      'no retained result in a failed Run',
      { kind: 'unknown' },
      ended,
      { kind: 'failed', code: 'program_rejected', message: 'exact-run-failure', error: null },
      [],
      ['No retained outcome', 'exact-run-failure'],
    ],
    [
      'an incomplete dispatch in a running Run',
      { kind: 'indeterminate' },
      { state: 'running', endedAt: null },
      { kind: 'unavailable' },
      ['The call was sent, but no response was recorded. The action may still have completed.'],
      [],
    ],
  ])(
    'shows a tool call with %s, without the Run footer or raw IDs',
    (_, result, parent, terminal, shown, gone) => {
      const detail: InvocationDetail = {
        ...invocationPanel({}),
        arguments: '{"exact-argument":1}',
        result,
        context: {
          ...runPanel(parent, {
            ...interaction,
            tool: 'exec',
            name: `${workspace}/tasks/one/interactions/exec`,
          }),
          source: 'exact-accepted-source',
          terminal,
        },
      }
      const container = show(detail)
      // The call's own header, arguments and outcome stay.
      expect(container.querySelector('header')).toHaveTextContent(detail.invocation.callPath)
      expect(container.textContent).toContain('exact-argument')
      for (const text of shown) expect(container.textContent).toContain(text)
      for (const hidden of [...gone, detail.invocation.name, run.name, 'exact-accepted-source'])
        expect(container.textContent).not.toContain(hidden)
      expect(within(container).queryByRole('button', { name: 'Cancel run' })).toBeNull()
      expect(within(container).queryByRole('link', { name: 'View in history' })).toBeNull()
      expect(within(container).queryByText('Details', { selector: 'summary' })).toBeNull()
      expect(within(container).queryByRole('region', { name: 'Return value' })).toBeNull()
      // One list, its times last.
      const lists = [...container.querySelectorAll('dl')].filter((list) => !list.closest('details'))
      expect(lists).toHaveLength(1)
      const times = ['Duration', 'Started', ...(detail.invocation.endedAt ? ['Ended'] : [])]
      expect(terms(lists[0]).slice(-times.length)).toEqual(times)
    },
  )

  // Catches: an approval review that keeps raw IDs, the program body or the Run's controls, or
  // that dates the request by its Run or its deadline.
  it.each([
    ['from its Run', false],
    ['from its call', true],
  ])('reviews an approval reached %s with only the call to decide on', (_, fromCall) => {
    const context = { ...runPanel({}), source: 'exact-program-source' }
    const call: InvocationDetail = {
      ...invocationPanel({
        state: 'pending',
        outcome: 'unknown',
        startedAt: '2026-09-22T09:01:00Z',
        endedAt: null,
      }),
      request: approvalRequest,
      context,
    }
    const container = show(fromCall ? call : { ...context, request: approvalRequest }, run.name)
    for (const id of [approvalRequest.name, approvalRequest.provider, workspace])
      expect(container.textContent).not.toContain(id)
    expect(container.textContent).not.toContain(context.source)
    expect(within(container).queryByRole('button', { name: 'Cancel run' })).toBeNull()
    expect(within(container).queryByRole('link', { name: 'View in history' })).toBeNull()
    expect(container.textContent).toContain('exact-recipient')
    expect(within(container).queryByRole('button', { name: 'Approve' })).not.toBeNull()
    // The call's own start, when the call is loaded; never the Run's start or the deadline.
    const list = within(container).getByText('Requested by', { selector: 'dt' }).closest('dl')!
    if (fromCall) {
      expect(terms(list).slice(-2)).toEqual(['Requested by', 'Call started'])
      expectInstant(factIn(list, 'Call started'), call.invocation.startedAt)
    } else expect(terms(list).at(-1)).toBe('Requested by')
    expect(within(list).queryByText('Started', { selector: 'dt' })).toBeNull()
  })

  // Catches: a part of zero bytes that adds a row, or a saving claimed for a Run that added
  // context or read no tool results.
  it.each([
    [
      'a Run that saved context',
      { toolResultBytes: '2000', finalValueBytes: '15', outputBytes: '0' },
      '-1985',
      ['Tool results kept out', 'Return value sent', 'Net'],
      '(99% saved)',
    ],
    [
      'a Run that called no tool',
      { toolResultBytes: '0', finalValueBytes: '15', outputBytes: '4' },
      '19',
      ['Return value sent', 'Outputs and logs sent', 'Net'],
      null,
    ],
    [
      'a Run that sent nothing back',
      { toolResultBytes: '0', finalValueBytes: '0', outputBytes: '0' },
      '0',
      ['Net'],
      null,
    ],
  ])('shows the context parts of %s', (_, contextImpact, net, rows, share) => {
    const container = show({
      ...runPanel({ state: 'succeeded', contextImpactBytes: net, requiresAction: false }),
      contextImpact,
    })
    const section = within(container)
      .getByRole('heading', { name: 'Agent context' })
      .closest('section')!
    expect(terms(section)).toEqual(rows)
    if (share) expect(section).toHaveTextContent(share)
    else expect(section).not.toHaveTextContent('saved)')
  })

  // Catches: an ended Run's minutes that drop their seconds, or round up time not yet passed.
  it("states an ended Run's duration in minutes and whole seconds", () => {
    const container = show(
      runPanel({
        state: 'succeeded',
        durationNanos: '263001000000',
        endedAt: '2026-09-22T09:05:00Z',
        requiresAction: false,
      }),
    )
    expect(factIn(container.querySelector('dl')!, 'Duration')).toHaveTextContent('4m 23s')
  })
  // Catches: a counting duration whose last digit sits still between its one-second ticks.
  it('counts a running Run up in whole seconds', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval', 'performance'] })
    try {
      renderRoute(
        <ActivityConnectedContext value>
          <ActionReviewSession>
            <ActivityDetail
              page={{
                ...personalPage,
                selected: null,
                selectedRow: null,
                detail: runPanel({
                  state: 'running',
                  durationNanos: '999000000',
                  endedAt: null,
                  requiresAction: false,
                }),
              }}
            />
          </ActionReviewSession>
        </ActivityConnectedContext>,
        { entry: '/activity' },
      )
      const term = screen.getByText('Duration', { selector: 'dt' })
      expect(term.nextElementSibling!.textContent).toBe('0s')
      await act(async () => {
        vi.advanceTimersByTime(1000)
      })
      expect(term.nextElementSibling!.textContent).toBe('1s')
    } finally {
      vi.useRealTimers()
    }
  })

  it('uses the intent as the title for an unrecognized tool without exposing its record path', () => {
    const { container, name } = toolPanel(
      { tool: 'inspect', intent: 'Send reminders' },
      { kind: 'unknown' },
    )
    expect(within(container).getByRole('heading', { level: 2 }).textContent).toBe('Send reminders')
    expect(within(container).queryByText('Intent', { selector: 'dt' })).toBeNull()
    expect(container.textContent).not.toContain(name)
  })

  it('names the person who requested cancellation without exposing the record path', () => {
    const name = `${run.name}/events/${at.sequence}`
    const container = show(
      event({ ...at, kind: 'run.cancellation_requested', actorKind: 'user', actor: 'Avery' }),
      name,
    )
    for (const text of [name, 'record #', run.startedAt])
      expect(container.textContent).not.toContain(text)
    expect(container).toHaveTextContent('Avery')
  })
})

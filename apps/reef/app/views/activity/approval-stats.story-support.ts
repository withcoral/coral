import { coral } from '@/lib/activity-trace.test-support'
import { approval, approvalDetail, mailArguments, settle } from './side-panel-fixtures'
import { freezeStoryClock, minutesAfterStoryNow, storyNow } from './story-clock'
import { instant, T0, traceCall, traceRun, traceTask } from './trace-fixtures'
import type { ActivityPage, ActivityRow, RunDetail } from './types'

export type ApprovalStatsState = 'pending' | 'declined' | 'approved'

/** Elapsed row labels use the monotonic clock between snapshots; hold those too. */
export function freezeApprovalStatsClock() {
  const restoreClock = freezeStoryClock()
  const realNow = performance.now
  performance.now = () => 0
  return () => {
    performance.now = realNow
    restoreClock()
  }
}

/** Fixed 12-second histories. A call starts 2s in; a decision is recorded 8s later.
 * Pending has no decision or dispatch, so its wait reaches the fixed clock at 10s.
 * Approved also records a separate 1.5s successful provider execution after the wait.
 * The summary still computes interval unions from these rows, not these descriptions.
 */
export function approvalStats(state: ApprovalStatsState) {
  const pending = state === 'pending'
  const approved = state === 'approved'
  const start = storyNow - T0 - 12_000
  const task = traceTask({
    name: `workspaces/finance/tasks/approval-${state}`,
    intent: pending
      ? 'Send invoice reminder · approval pending'
      : approved
        ? 'Send invoice reminder · approved after 8s'
        : 'Send invoice reminder · denied after 8s',
    startedAt: instant(start),
    endedAt: pending ? null : instant(start + 12_000),
    outcome: pending ? 'open' : approved ? 'success' : 'failure',
  })
  const requestName = `workspaces/finance/approvals/stats-${state}`
  const run = traceRun(
    `approval-${state}`,
    start + 1_000,
    pending ? null : start + (approved ? 12_000 : 11_000),
    {
      task: task.name,
      intent: 'Send the invoice reminder after approval',
      state: pending ? 'running' : approved ? 'succeeded' : 'failed',
      requiresAction: pending,
      actionPage: {
        total: pending ? '1' : '0',
        next: '',
        actions: pending
          ? [
              {
                kind: 'approval',
                name: requestName,
                callPath: 'coral.providers.mail.send',
                providerLabel: 'Mail',
                deadline: minutesAfterStoryNow(15),
              },
            ]
          : [],
      },
      ...(pending && { durationNanos: '11000000000' }),
    },
  )
  const source = `return await coral.providers.mail.send(${mailArguments})`
  const request = approval({
    ...(pending ? {} : settle(state)),
    name: requestName,
    run: run.name,
    invocation: `workspaces/finance/invocations/approval-${state}`,
    deadline: minutesAfterStoryNow(15),
    decidedAt: pending ? null : instant(start + 10_000),
    comment: pending
      ? null
      : approved
        ? 'Approved after 8 seconds. The provider call then completed successfully.'
        : 'Denied after 8 seconds. Do not send this reminder.',
  })
  const evidence = approvalDetail(request, { context: run, source })
  const call = traceCall(
    run,
    `approval-${state}`,
    [
      start + 2_000,
      approved ? start + 10_000 : null,
      pending ? null : start + (approved ? 11_500 : 10_000),
    ],
    {
      provider: request.provider,
      tool: 'send',
      callPath: request.callPath,
      requiresAction: pending,
      outcome: pending ? 'unknown' : approved ? 'upstream_outcome' : 'coral_failure',
      sourceLocation: evidence.invocation.sourceLocation,
      ...(pending && { durationNanos: '10000000000', waitingNanos: '10000000000' }),
    },
  )
  const context: RunDetail = {
    ...evidence.context!,
    terminal: pending
      ? { kind: 'unavailable' }
      : approved
        ? {
            kind: 'succeeded',
            finalValue: '{"status":202,"data":{"id":"msg_01J8","status":"queued"}}',
          }
        : {
            kind: 'failed',
            code: 'program_rejected',
            message: 'An authorized user declined this call.',
            error: null,
          },
  }
  const fake = coral({ [task.name]: [run], [run.name]: [call] }, task)
  const all: ActivityRow[] = [task, run, call]
  const load = (input: Request): ActivityPage => {
    const query = new URL(input.url).searchParams
    const page = fake.load(query)
    const selected = all.find((row) => row.name === query.get('record')) ?? task
    const detail: ActivityPage['detail'] =
      selected.kind === 'task'
        ? { kind: 'task', task }
        : selected.kind === 'run'
          ? context
          : {
              ...evidence,
              invocation: call,
              context,
              request: query.get('request') === requestName ? evidence.request : null,
            }
    return { ...page, selected: selected.name, selectedRow: selected, detail }
  }
  const query = new URLSearchParams({ tree: '1', record: call.name, request: requestName })
  query.append('expand', task.name)
  query.append('expand', run.name)
  return { load, initialEntry: `/workspaces/finance/activity?${query}`, task, run, call, request }
}

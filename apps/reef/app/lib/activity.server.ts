import { Code, ConnectError } from '@connectrpc/connect'
import { redirect } from 'react-router'
import {
  ActivityApprovalOutcome,
  ActivityRequiredActionKind,
  ActivityRunState,
  ActivityInvocationState,
  ActivityInvocationOutcome,
  ActivityLogLevel,
  ActivityPrincipalKind,
  ActivityRunFailureCode,
  ActivityToolKind,
} from '@/generated/coral/management/v1/activity_pb'
import type {
  ActivityTask,
  ActivityActionSummary,
  ActivityInteraction,
  InspectTaskInteractionResponse,
  ActivityRun,
  ActivityInvocation,
  ActivityInvocationParent,
  ActivityProgramError,
  ActivityDiscovery,
  InspectApprovalResponse,
  InspectInvocationResponse,
  ActivityRequestReference,
  ActivityRunEvent,
  ActivitySourceLocation,
  InspectRunResponse,
} from '@/generated/coral/management/v1/activity_pb'
import type {
  TaskRow,
  ActionSummary,
  InteractionRow,
  InteractionEvidence,
  DiscoveryView,
  ActivityPage,
  ActivityRow,
  SettledApproval,
  SettledPage,
  ActivityBranch,
  ExecutionRow,
  InvocationRow,
  ProgramError,
  InvocationResult,
  DiscoveryContext,
  RunState,
  InvocationState,
  ParentInvocation,
  ToolKind,
  InvocationOutcome,
  RequestReference,
  ApprovalDetail,
  ApprovalReading,
  RunEvent,
  RunTerminal,
  RunFailureCode,
  ActionPage,
  RunDetail,
  RecordSourceLocation,
  LiveAction,
  LiveLatest,
  PendingAction,
} from '@/views/activity/types'
import {
  privateHeaders,
  resourcePath,
  workspaceName,
  type ManagementApi,
} from './management.server'
import { privateToolHref } from '@/views/tools/addresses'
import { listAllTools, listAllProviders, providerPath } from './providers.server'
import { privateToolPath, toolOwner } from './call-root'
import { connectionState } from './accounts.server'
import { liveScopeOf, MAX_EXPANDED_RECORDS, type RunRow } from '@/views/activity/types'
import {
  childWindow,
  expandable,
  liveHold,
  recentTask,
  unfinishedRun,
  type TaskRecord,
} from '@/views/activity/navigation'
import { WorkspaceState } from '@/generated/coral/management/v1/workspace_pb'
import { discoveryView } from '@/views/activity/discovery/response'
import {
  ACTIVITY_CHILD_WINDOW,
  retainRows,
  type ActivityReadingWindow,
} from './activity-live-types'
import { ACTIVITY_PAGE_SIZE } from './activity-list'
import { activityPageFetchKey } from './activity-page-fetch'
import {
  ACTIVITY_FILTER_MAX_CHARS,
  activityFilter,
  activityFilterKey,
  listedRows,
} from './activity-filter'

/** Activity and its requests, and the current catalog that discovery links open. */
export type ActivityApi = Pick<
  ManagementApi,
  'activity' | 'accounts' | 'providers' | 'privateTools'
> &
  // Page live mode reads whether the Workspace is archived. Without it, it counts as active.
  Partial<Pick<ManagementApi, 'workspaces'>>
/** One Workspace's list: the caller's own activity, or one Agent's. */
type ActivityScope = { workspace: string; agent?: string }
const runStates = {
  running: ActivityRunState.RUNNING,
  succeeded: ActivityRunState.SUCCEEDED,
  failed: ActivityRunState.FAILED,
  canceled: ActivityRunState.CANCELED,
  timed_out: ActivityRunState.TIMED_OUT,
  interrupted: ActivityRunState.INTERRUPTED,
} satisfies Record<Exclude<RunState, 'unknown'>, ActivityRunState>
const invocationStates = {
  pending: ActivityInvocationState.PENDING,
  dispatching: ActivityInvocationState.DISPATCHING,
  ended: ActivityInvocationState.ENDED,
} satisfies Record<Exclude<InvocationState, 'unknown'>, ActivityInvocationState>
const invocationOutcomes = {
  upstream_outcome: ActivityInvocationOutcome.UPSTREAM_OUTCOME,
  coral_failure: ActivityInvocationOutcome.CORAL_FAILURE,
  run_terminated: ActivityInvocationOutcome.RUN_TERMINATED,
  indeterminate: ActivityInvocationOutcome.INDETERMINATE,
} satisfies Record<Exclude<InvocationOutcome, 'unknown'>, ActivityInvocationOutcome>
const toolKinds = {
  provider: ActivityToolKind.PROVIDER,
  private: ActivityToolKind.PRIVATE,
  shared: ActivityToolKind.SHARED,
} satisfies Record<Exclude<ToolKind, 'unknown'>, ActivityToolKind>
function enumLabel<T extends string>(values: Record<T, number>, value: number): T | 'unknown' {
  return (Object.keys(values) as T[]).find((key) => values[key] === value) ?? 'unknown'
}
const timestamp = (value: bigint) => new Date(Number(value / 1_000_000n)).toISOString()
function taskView(task: ActivityTask): TaskRow {
  return {
    name: task.name,
    contextImpactBytes: task.contextImpactBytes?.toString(),
    contextImpactPartial: task.contextImpactPartial,
    workspace: task.workspace,
    intent: task.intent,
    outcome: task.outcome,
    startedAt: timestamp(task.startedAtUnixNanos),
    endedAt: task.endedAtUnixNanos === undefined ? null : timestamp(task.endedAtUnixNanos),
    actor: task.actor,
    agent: task.agent,
    ...(task.intentMatches !== undefined && { intentMatches: task.intentMatches }),
    ...(task.matchingRunCount > 0 && {
      matchingRun: {
        intent: task.matchingRunIntent,
        count: task.matchingRunCount,
      },
    }),
  }
}
function rootViews(roots: RootRead[]) {
  return roots.flatMap(({ record }): ActivityRow[] => {
    if (record.case === 'task') return [{ ...taskView(record.value), kind: 'task' }]
    if (record.case === 'run') return [{ ...runView(record.value), kind: 'run' }]
    return []
  })
}
function interactionView(value: ActivityInteraction): InteractionRow {
  return {
    position: value.position === undefined ? undefined : Number(value.position),
    name: value.name,
    contextImpactBytes: value.contextImpactBytes?.toString(),
    agent: value.agent,
    tool:
      (
        {
          submit: 'exec',
          save: 'save_private_tool',
          delete: 'delete_private_tool',
        } as Record<string, string>
      )[value.kind] ?? value.kind,
    acceptedRun: value.acceptedRun,
    intent: value.intent,
    outcome: value.outcome,
    startedAt: timestamp(value.startedAtUnixNanos),
    completedAt:
      value.completedAtUnixNanos === undefined ? null : timestamp(value.completedAtUnixNanos),
  }
}
function discoveryContextView({ context }: ActivityDiscovery): DiscoveryContext {
  switch (context.case) {
    case 'search':
      return {
        kind: 'search',
        query: context.value.query ?? null,
        provider: context.value.provider ?? null,
        limit: context.value.limit,
        offset: context.value.offset,
      }
    case 'describe':
      return { kind: 'describe', callPath: context.value.callPath, types: [...context.value.types] }
    default:
      return { kind: 'unknown' }
  }
}
/** A catalog list the caller cannot read links nothing, as an empty one would. */
async function listedOrNone<T>(read: () => Promise<T[]>) {
  try {
    return await read()
  } catch (error) {
    if (unavailable(error)) return []
    throw error
  }
}
/**
 * Links each discovery target to today's catalog. A target keeps no link when
 * its tool, provider or private tool is gone, or when the caller cannot list them.
 */
async function linkCurrentTargets(
  view: DiscoveryView,
  interaction: ActivityInteraction,
  api: ActivityApi,
) {
  const targets =
    view.kind === 'search' ? view.page.hits : view.kind === 'describe' ? [view.description] : []
  const workspace = workspaceOf(interaction.name)
  if (targets.some((target) => target.kind === 'provider_tool')) {
    const providers = await listedOrNone(() => listAllProviders(api, workspace))
    const linked = targets.flatMap((target) => {
      const owner = target.kind === 'provider_tool' ? toolOwner(target.callPath, providers) : null
      if (!owner) return []
      // An untitled tool shows its path inside the provider, as the provider page does.
      if (target.title === target.callPath) target.title = owner.relativePath
      return [{ target, provider: owner.provider.name, path: owner.relativePath }]
    })
    // An update can remove a tool and keep its provider, so read the
    // current tools of each provider that a target names.
    const tools = new Map(
      await Promise.all(
        [...new Set(linked.map(({ provider }) => provider))].map(
          async (provider) =>
            [
              provider,
              new Set(
                (await listedOrNone(() => listAllTools(api, provider))).map(
                  (tool) => tool.relativePath,
                ),
              ),
            ] as const,
        ),
      ),
    )
    for (const { target, provider, path } of linked)
      if (tools.get(provider)?.has(path))
        target.currentHref = `${providerPath(resourcePath(workspace), provider)}/tools/${encodeURIComponent(path)}`
  }
  // Reef opens only the caller's own private tools. One that an Agent's search
  // found belongs to the Agent, so the same path can name another private tool.
  if (!interaction.agent && targets.some((target) => target.kind === 'private_tool')) {
    const paths = new Set(
      await listedOrNone(async () => {
        const all: string[] = []
        let after = ''
        do {
          const page = await api.privateTools.listPrivateTools({
            parent: workspace,
            pageSize: 100,
            after,
          })
          all.push(...page.privateTools.map((privateTool) => privateTool.path))
          after = page.nextAfter
        } while (after)
        return all
      }),
    )
    for (const target of targets) {
      const path = target.kind === 'private_tool' ? privateToolPath(target.callPath) : null
      if (path && paths.has(path))
        target.currentHref = privateToolHref(resourcePath(workspace), path)
    }
  }
}
async function evidenceView(
  value: InspectTaskInteractionResponse,
  interaction: ActivityInteraction,
  api: ActivityApi,
): Promise<InteractionEvidence> {
  const evidence = value.evidence
  switch (evidence.case) {
    case 'discovery': {
      const context = discoveryContextView(evidence.value)
      const view = discoveryView(context, evidence.value.responseJson)
      await linkCurrentTargets(view, interaction, api)
      return { kind: 'discovery', context, response: evidence.value.responseJson, view }
    }
    case 'rejection':
      return {
        kind: 'rejection',
        code: evidence.value.code,
        message: evidence.value.message,
      }
    case 'run':
      return { kind: 'run', reference: evidence.value }
    case 'privateTool':
      return { kind: 'private_tool', reference: evidence.value }
    default:
      return { kind: 'unknown' }
  }
}
function executionFacts(
  run: Pick<
    ActivityRun,
    | 'name'
    | 'workspace'
    | 'startedAtUnixNanos'
    | 'endedAtUnixNanos'
    | 'durationNanos'
    | 'requiresAction'
    | 'task'
    | 'actor'
    | 'agent'
    | 'contextImpactBytes'
  >,
): Omit<ExecutionRow, 'state'> {
  return {
    name: run.name,
    contextImpactBytes: run.contextImpactBytes?.toString(),
    workspace: run.workspace,
    agent: run.agent,
    startedAt: timestamp(run.startedAtUnixNanos),
    endedAt: run.endedAtUnixNanos === undefined ? null : timestamp(run.endedAtUnixNanos),
    durationNanos: run.durationNanos.toString(),
    requiresAction: run.requiresAction,
    task: run.task,
    actor: run.actor,
  }
}
function runView(value: ActivityRun): ExecutionRow {
  return {
    ...executionFacts(value),
    executionStartedAt:
      value.executionStartedAtUnixNanos === undefined
        ? undefined
        : timestamp(value.executionStartedAtUnixNanos),
    state: enumLabel(runStates, value.state),
    intent: value.intent,
    actorLabel: value.actorLabel,
    workspaceLabel: value.workspaceLabel,
    actionPage: value.actionPage
      ? {
          actions: value.actionPage.actions.flatMap(actionSummaryView),
          total: value.actionPage.total.toString(),
          next: value.actionPage.nextAction,
        }
      : undefined,
  }
}
/**
 * The later page of a Run's actions that a "More actions" link asks for, after `cursor`. Coral
 * returns up to 100 actions a page. A page that fails leaves the first page, marked incomplete.
 */
async function laterRunActions(
  api: ActivityApi,
  run: string,
  first: ActionPage,
  cursor: string,
  signal: AbortSignal | undefined,
): Promise<ActionPage> {
  try {
    const value = await api.activity.inspectRun(
      { name: run, pageSize: 1, actionAfter: cursor },
      { signal },
    )
    const page = value.run?.actionPage
    if (page)
      return {
        actions: page.actions.flatMap(actionSummaryView),
        total: page.total.toString(),
        next: page.nextAction,
        after: cursor,
      }
  } catch (error) {
    if (signal?.aborted) throw error
  }
  return { ...first, incomplete: true }
}
function actionSummaryView(value: ActivityActionSummary): ActionSummary[] {
  if (!value.request) return []
  const reference = requestReferenceView(value.request)
  return reference.kind === 'unknown'
    ? []
    : [
        {
          ...reference,
          callPath: value.callPath,
          providerLabel: value.providerLabel,
          deadline: timestamp(value.deadlineAtUnixNanos),
        },
      ]
}
function invocationView(value: ActivityInvocation): InvocationRow {
  return {
    ...executionFacts(value),
    dispatchedAt:
      value.dispatchedAtUnixNanos === undefined ? null : timestamp(value.dispatchedAtUnixNanos),
    waitingNanos:
      value.dispatchedAtUnixNanos === undefined
        ? value.durationNanos.toString()
        : (value.dispatchedAtUnixNanos - value.startedAtUnixNanos).toString(),
    state: enumLabel(invocationStates, value.state),
    run: value.run,
    provider: value.provider,
    tool: value.tool,
    callPath: value.callPath,
    outcome: enumLabel(invocationOutcomes, value.outcome),
    toolKind: enumLabel(toolKinds, value.toolKind),
    sourceLocation: sourceLocationView(value.sourceLocation),
    parent: value.parent && parentView(value.parent),
  }
}
function parentView(value: ActivityInvocationParent): ParentInvocation {
  const toolKind = enumLabel(toolKinds, value.toolKind)
  return {
    invocation: value.invocation,
    callPath: value.callPath,
    toolKind,
    sharedToolRevision:
      toolKind === 'shared' && value.sharedToolRevision
        ? value.sharedToolRevision.toString()
        : undefined,
  }
}
/** A stored location in a document this client knows; anything else is unavailable. */
function sourceLocationView(
  value: ActivitySourceLocation | undefined,
): RecordSourceLocation | undefined {
  if (!value) return undefined
  const { document, line, column } = value
  switch (document.case) {
    case 'program':
      return { document: { kind: 'program' }, line, column }
    case 'privateTool':
      return { document: { kind: 'private_tool', privateTool: document.value }, line, column }
    case 'sharedTool':
      return { document: { kind: 'shared_tool', sharedTool: document.value }, line, column }
    default:
      return undefined
  }
}
function errorView(value: ActivityProgramError): ProgramError {
  return {
    name: value.name,
    message: value.message,
    frames: value.frames.map(({ source, line, column }) => ({
      source,
      line,
      column,
    })),
    toolCode: value.toolCode,
    toolTraceId: value.toolTraceId,
    toolStatus: value.toolStatus,
    toolBody: value.toolBody,
    toolBodyTruncated: value.toolBodyTruncated,
    cause: value.cause ? errorView(value.cause) : null,
    errors: value.errors.map(errorView),
    truncated: value.truncated,
    causeOmitted: value.causeOmitted,
    omittedErrors: value.omittedErrors,
    circular: value.circular,
  }
}
function runEventView(event: ActivityRunEvent): RunEvent {
  const facts = {
    sequence: event.sequence.toString(),
    occurredAt: timestamp(event.occurredAtUnixNanos),
  }
  const { payload } = event
  switch (payload.case) {
    case 'started':
      return { ...facts, kind: 'run.started' }
    case 'invocationStarted':
      return {
        ...facts,
        kind: 'invocation.started',
        invocation: payload.value.invocation,
      }
    case 'invocationEnded':
      return {
        ...facts,
        kind: 'invocation.ended',
        invocation: payload.value.invocation,
        outcome: enumLabel(invocationOutcomes, payload.value.outcome),
      }
    case 'programEmitted':
      return {
        ...facts,
        kind: 'program.emitted',
        value: payload.value.valueJson,
      }
    case 'programLogged':
      return {
        ...facts,
        kind: 'program.logged',
        level: enumLabel(
          {
            debug: ActivityLogLevel.DEBUG,
            info: ActivityLogLevel.INFO,
            warn: ActivityLogLevel.WARN,
            error: ActivityLogLevel.ERROR,
          },
          payload.value.level,
        ),
        message: payload.value.message,
      }
    case 'cancellationRequested':
      return {
        ...facts,
        kind: 'run.cancellation_requested',
        actor: payload.value.actor,
        actorKind: enumLabel(
          {
            user: ActivityPrincipalKind.USER,
            agent: ActivityPrincipalKind.AGENT,
          },
          payload.value.actorKind,
        ),
      }
    case 'ended': {
      const state = enumLabel(runStates, payload.value.state)
      return {
        ...facts,
        kind: 'run.ended',
        state: state === 'running' ? 'unknown' : state,
      }
    }
    default:
      return { ...facts, kind: 'unknown' }
  }
}
function runTerminalView({ terminal }: InspectRunResponse): RunTerminal {
  switch (terminal.case) {
    case 'succeeded':
      return {
        kind: 'succeeded',
        finalValue: terminal.value.finalValueJson ?? null,
      }
    case 'failed':
      return {
        kind: 'failed',
        code: enumLabel(
          {
            program_rejected: ActivityRunFailureCode.PROGRAM_REJECTED,
            invalid_program_value: ActivityRunFailureCode.INVALID_PROGRAM_VALUE,
            resource_limit_exceeded: ActivityRunFailureCode.RESOURCE_LIMIT_EXCEEDED,
            memory_limit_exceeded: ActivityRunFailureCode.MEMORY_LIMIT_EXCEEDED,
            cpu_limit_exceeded: ActivityRunFailureCode.CPU_LIMIT_EXCEEDED,
            program_execution_failed: ActivityRunFailureCode.PROGRAM_EXECUTION_FAILED,
            run_authority_lost: ActivityRunFailureCode.RUN_AUTHORITY_LOST,
          } satisfies Record<Exclude<RunFailureCode, 'unknown'>, ActivityRunFailureCode>,
          terminal.value.code,
        ),
        message: terminal.value.message,
        error: terminal.value.error ? errorView(terminal.value.error) : null,
      }
    case 'canceled':
      return { kind: 'canceled' }
    case 'timedOut':
      return { kind: 'timed_out' }
    case 'interrupted':
      return { kind: 'interrupted' }
    default:
      return { kind: 'unavailable' }
  }
}
function invocationResultView({ outcome }: InspectInvocationResponse): InvocationResult {
  switch (outcome.case) {
    case 'upstreamOutcomeJson':
      return { kind: 'upstream_outcome', value: outcome.value }
    case 'coralFailure':
      return {
        kind: 'coral_failure',
        code: outcome.value.code,
        message: outcome.value.message,
      }
    case 'runTerminated':
      return { kind: 'run_terminated' }
    case 'indeterminate':
      return { kind: 'indeterminate' }
    default:
      return { kind: 'unknown' }
  }
}
function requestReferenceView({ request }: ActivityRequestReference): RequestReference {
  switch (request.case) {
    case 'approval':
      return { kind: 'approval', name: request.value }
    case 'accountConnection':
      return { kind: 'account_connection', name: request.value }
    default:
      return { kind: 'unknown' }
  }
}
function eventCursor(value: string | null) {
  if (!value) return 0n
  if (!/^\d{1,20}$/.test(value) || BigInt(value) > 2n ** 64n - 1n)
    throw new Response('Invalid event page', {
      status: 400,
      headers: privateHeaders,
    })
  return BigInt(value)
}

function unavailable(error: unknown) {
  return (
    error instanceof ConnectError &&
    (error.code === Code.NotFound || error.code === Code.PermissionDenied)
  )
}
/** A passing Coral fault. Only optional context may leave it out; sign-in, validation and a
 * cancelled load still fail the read. */
export function transient(error: unknown) {
  return (
    error instanceof ConnectError &&
    (error.code === Code.Unavailable || error.code === Code.Internal)
  )
}
function invalid(message: string): never {
  throw new Response(message, { status: 400, headers: privateHeaders })
}
function workspaceOf(name: string) {
  return name.split('/').slice(0, 2).join('/')
}
function recordKind(name: string) {
  if (/^workspaces\/[^/]+\/tasks\/[^/]+\/interactions\/[^/]+$/.test(name)) return 'tool'
  if (/^workspaces\/[^/]+\/runs\/[^/]+\/events\/\d+$/.test(name)) return 'output'
  if (/^workspaces\/[^/]+\/runs\/[^/]+\/final$/.test(name)) return 'final'
  if (/^workspaces\/[^/]+\/tasks\/[^/]+$/.test(name)) return 'task'
  if (/^workspaces\/[^/]+\/runs\/[^/]+$/.test(name)) return 'run'
  if (/^workspaces\/[^/]+\/invocations\/[^/]+$/.test(name)) return 'invocation'
  return invalid('Invalid activity record')
}
const toolRow = (row: ActivityInteraction): ActivityRow => ({
  ...interactionView(row),
  kind: 'tool',
  workspace: workspaceOf(row.name),
  task: row.name.split('/interactions/')[0],
})
function eventLabel(kind: string, sequence: string) {
  switch (kind) {
    case 'program.emitted':
      return `emission #${sequence}`
    case 'program.logged':
      return `log #${sequence}`
    case 'run.started':
      return 'execution accepted'
    case 'run.ended':
      return 'execution ended'
    case 'run.cancellation_requested':
      return 'cancellation requested'
    default:
      return 'run event'
  }
}
function outputRow(
  run: string,
  event: {
    sequence: string
    occurredAt: string
    kind: string
    contextImpactBytes?: bigint
    sourceLocation?: ActivitySourceLocation
  },
  task = '',
  agent = '',
): Extract<ActivityRow, { kind: 'output' }> {
  return {
    kind: 'output',
    contextImpactBytes: event.contextImpactBytes?.toString(),
    name: `${run}/events/${event.sequence}`,
    workspace: workspaceOf(run),
    run,
    label: eventLabel(event.kind, event.sequence),
    startedAt: event.occurredAt,
    eventKind: event.kind,
    task,
    agent,
    sourceLocation: sourceLocationView(event.sourceLocation),
  }
}

/** A Run with its accepted source and outcome, and no request selected. */
function runDetailView(value: InspectRunResponse, run: ExecutionRow): RunDetail {
  return {
    kind: 'run',
    request: null,
    requestUnavailable: false,
    run,
    source: value.submittedSource,
    submission: value.submission ? interactionView(value.submission) : undefined,
    linkedPrivateTools: value.linkedPrivateTools.map(({ privateTool, path, source }) => ({
      privateTool,
      path,
      source,
    })),
    linkedSharedTools: value.linkedSharedTools.map(({ sharedTool, path, revision, source }) => ({
      sharedTool,
      path,
      revision: revision.toString(),
      source,
    })),
    terminal: runTerminalView(value),
    contextImpact: value.contextImpact && {
      finalValueBytes: value.contextImpact.finalValueBytes.toString(),
      outputBytes: value.contextImpact.outputBytes.toString(),
      toolResultBytes: value.contextImpact.toolResultBytes.toString(),
    },
  }
}

const APPROVAL_NAME = /^workspaces\/[^/]+\/approvals\/[^/]+$/

function approvalView(request: InspectApprovalResponse): ApprovalDetail {
  return {
    kind: 'approval',
    actionable: request.actionable,
    name: request.name,
    run: request.run,
    invocation: request.invocation,
    provider: request.provider,
    providerLabel: request.providerLabel,
    approverLabel: request.approverLabel,
    callPath: request.callPath,
    arguments: request.argumentsJson,
    state: request.state,
    deadline: timestamp(request.deadlineAtUnixNanos),
    approver: request.approver,
    decidedAt:
      request.decidedAtUnixNanos === undefined ? null : timestamp(request.decidedAtUnixNanos),
    comment: request.comment ?? null,
  }
}

/** Adds why the Task started. The Run names its Task only when the caller can see it; an
 * unavailable Task, or a passing fault on this optional read, leaves the intent out, not the
 * review. */
async function addTaskIntent(
  review: ApprovalDetail,
  api: Pick<ActivityApi, 'activity'>,
  task: string,
  signal: AbortSignal,
) {
  try {
    const value = await api.activity.inspectTask({ name: task, pageSize: 1 }, { signal })
    if (value.task?.intent) review.taskIntent = value.task.intent
  } catch (error) {
    if (!unavailable(error) && !transient(error)) throw error
  }
}

async function selectedDetail(
  page: ActivityPage,
  query: URLSearchParams,
  api: ActivityApi,
  signal: AbortSignal,
  selectInitialRequest: boolean,
) {
  const name = page.selected
  if (!name) return
  let retainedConnection: string | undefined
  let selectedRequest = query.get('request') ?? ''
  try {
    switch (recordKind(name)) {
      case 'task': {
        const value = await api.activity.inspectTask({ name, pageSize: 1 }, { signal })
        if (!value.task) throw new ConnectError('unavailable', Code.NotFound)
        const task = taskView(value.task)
        page.detail = { kind: 'task', task, feedback: value.feedback }
        page.selectedRow = { ...task, kind: 'task' }
        break
      }
      case 'tool': {
        const value = await api.activity.inspectTaskInteraction({ name }, { signal })
        if (!value.interaction) throw new ConnectError('unavailable', Code.NotFound)
        page.detail = {
          kind: 'tool',
          task: name.split('/interactions/')[0],
          interaction: interactionView(value.interaction),
          evidence: await evidenceView(value, value.interaction, api),
        }
        page.selectedRow = toolRow(value.interaction)
        break
      }
      case 'output': {
        const [run, sequence] = name.split('/events/')
        const value = await api.activity.inspectRunEvent(
          {
            run,
            sequence: eventCursor(sequence),
          },
          { signal },
        )
        if (!value.event) throw new ConnectError('unavailable', Code.NotFound)
        const event = runEventView(value.event)
        const detail: NonNullable<ActivityPage['detail']> & { kind: 'output' } = {
          kind: 'output',
          run,
          event,
        }
        page.detail = detail
        page.selectedRow = outputRow(
          run,
          {
            ...event,
            contextImpactBytes: value.contextImpactBytes,
            sourceLocation: value.event.sourceLocation,
          },
          value.run?.task,
          value.run?.agent,
        )
        const context = await runSourceContext(run, page, query, api, signal)
        if (context) detail.context = context
        break
      }
      case 'run':
      // A link from before a Run's return value left its rows opens the Run, which shows it.
      case 'final': {
        const run = name.replace(/\/final$/, '')
        const value = await api.activity.inspectRun(
          {
            name: run,
            pageSize: 1,
            // The first page of actions. A "More actions" link reads its later page on its own.
            actionAfter: '',
            accountConnection: /^workspaces\/[^/]+\/accountConnections\/[^/]+$/.test(
              selectedRequest,
            )
              ? selectedRequest
              : '',
          },
          { signal },
        )
        retainedConnection = value.accountConnection || undefined
        if (!value.run) throw new ConnectError('unavailable', Code.NotFound)
        const row = runView(value.run)
        // The Run's list, and a review opened from it, keep the page a "More actions" link named.
        // A separate read, so a page that fails leaves the Run and its exact review readable.
        const cursor = name === run ? query.get('actionsAfter') : null
        if (row.actionPage && cursor)
          row.actionPage = await laterRunActions(api, run, row.actionPage, cursor, signal)
        if (selectInitialRequest && !query.has('request') && name === run && !cursor) {
          const first = row.actionPage?.actions[0]
          if (first?.kind === 'account_connection') {
            selectedRequest = first.name
            page.initialRequest = first.name
          }
        }
        page.detail = runDetailView(value, row)
        page.selected = run
        page.selectedRow = {
          ...row,
          kind: 'run',
          submission: page.detail.submission,
        }
        break
      }
      case 'invocation': {
        const value = await api.activity.inspectInvocation({ name }, { signal })
        if (!value.invocation) throw new ConnectError('unavailable', Code.NotFound)
        const row = invocationView(value.invocation)
        const detail: NonNullable<ActivityPage['detail']> & {
          kind: 'invocation'
        } = {
          kind: 'invocation',
          invocation: row,
          arguments: value.argumentsJson,
          result: invocationResultView(value),
          requests: value.requests.map(requestReferenceView),
          request: null,
          requestUnavailable: false,
        }
        if (selectInitialRequest && !query.has('request') && row.requiresAction) {
          const first = detail.requests.find((reference) => reference.kind === 'approval')
          if (first?.kind === 'approval') {
            selectedRequest = first.name
            page.initialRequest = first.name
          }
        }
        page.detail = detail
        page.selectedRow = { ...row, kind: 'invocation' }
        // An approval review reads this Run itself below; reading it here too would repeat it.
        if (!selectedRequest) {
          const context = await runSourceContext(row.run, page, query, api, signal)
          if (context) detail.context = context
        }
      }
    }
    const detail = page.detail
    if (detail?.kind === 'run' || detail?.kind === 'invocation') {
      if (!selectedRequest) return
      const reference = (
        detail.kind === 'run' ? (detail.run.actionPage?.actions ?? []) : detail.requests
      ).find((ref) => ref.kind !== 'unknown' && ref.name === selectedRequest)
      const run = detail.kind === 'run' ? detail.run.name : detail.invocation.run
      try {
        if (
          reference?.kind === 'approval' ||
          (detail.kind === 'run' && APPROVAL_NAME.test(selectedRequest))
        ) {
          const request = await api.activity.inspectApproval(
            {
              name: selectedRequest,
            },
            { signal },
          )
          if (
            request.run !== run ||
            (detail.kind === 'invocation' && request.invocation !== detail.invocation.name)
          )
            throw new ConnectError('unavailable', Code.NotFound)
          const review = approvalView(request)
          if (detail.kind === 'run') {
            // Approval belongs to this exact tool, not its containing Run.
            // Resolve it in this response rather than redirecting and rereading history.
            const value = await api.activity.inspectInvocation(
              { name: request.invocation },
              { signal },
            )
            if (
              !value.invocation ||
              value.invocation.run !== run ||
              value.invocation.name !== request.invocation
            )
              throw new ConnectError('unavailable', Code.NotFound)
            const invocation = invocationView(value.invocation)
            page.detail = {
              kind: 'invocation',
              invocation,
              arguments: value.argumentsJson,
              result: invocationResultView(value),
              requests: value.requests.map(requestReferenceView),
              request: review,
              requestUnavailable: false,
              context: detail,
            }
            page.selected = invocation.name
            page.selectedRow = { ...invocation, kind: 'invocation' }
            page.initialRecord = invocation.name
          } else {
            // Use the same authorized Run composition without fetching its request twice.
            const context: ActivityPage = {
              ...page,
              selected: run,
              detail: null,
              selectedRow: null,
            }
            const contextQuery = new URLSearchParams(query)
            contextQuery.set('request', '')
            await selectedDetail(context, contextQuery, api, signal, false)
            // Approval review needs its Run. An unavailable Run conceals the approval too.
            if (context.detail?.kind !== 'run') throw new ConnectError('unavailable', Code.NotFound)
            detail.context = context.detail
            detail.request = review
          }
          // Approval review shows why the Task started.
          const owner =
            page.detail?.kind === 'invocation' ? page.detail.context?.run.task : undefined
          if (owner) await addTaskIntent(review, api, owner, signal)
        } else if (
          reference?.kind === 'account_connection' ||
          selectedRequest === retainedConnection
        ) {
          const request = await api.accounts.getAccountConnectionRequest(
            {
              name: selectedRequest,
            },
            { signal },
          )
          detail.request = {
            kind: 'account_connection',
            name: request.name,
            provider: request.provider,
            state: connectionState(request.state),
            expiresAt: request.expireTime
              ? timestamp(
                  request.expireTime.seconds * 1_000_000_000n + BigInt(request.expireTime.nanos),
                )
              : null,
          }
        } else detail.requestUnavailable = true
      } catch (error) {
        if (unavailable(error)) detail.requestUnavailable = true
        else throw error
      }
      // Only a successful approval review reads the Run above. Any other request, or one
      // that is unavailable, leaves the tool with the Run's own authorized source.
      if (detail.kind === 'invocation' && !detail.context) {
        const context = await runSourceContext(run, page, query, api, signal)
        if (context) detail.context = context
      }
    }
  } catch (error) {
    if (!unavailable(error)) throw error
    page.detail = null
    page.selectedRow = null
    page.unavailable = true
  }
}

/**
 * The containing Run's accepted source and terminal evidence, for Activity's source pane.
 * It reads through the same `inspectRun` the Run's own detail uses, so the caller's access
 * to the Run authorizes it independently of the selected record. An unavailable Run, or a
 * passing fault on this optional read, resolves to no context and leaves the record's own
 * detail in place; any other failure propagates like every other read here.
 */
async function runSourceContext(
  run: string,
  page: ActivityPage,
  query: URLSearchParams,
  api: ActivityApi,
  signal: AbortSignal,
): Promise<RunDetail | undefined> {
  const context: ActivityPage = { ...page, selected: run, detail: null, selectedRow: null }
  const contextQuery = new URLSearchParams(query)
  contextQuery.set('request', '')
  try {
    await selectedDetail(context, contextQuery, api, signal, false)
  } catch (error) {
    if (!transient(error)) throw error
    return undefined
  }
  return context.detail?.kind === 'run' ? context.detail : undefined
}

/** Children one scan read takes, Coral's largest page. */
const ACTION_SCAN_PAGE = 100
/** Top-level records one read of page live mode takes, Coral's largest page. */
const ROOT_SCAN_PAGE = 100

/**
 * The oldest action you can take in the selected record's Run, while live mode follows
 * it, or in the read after an approval review's decision. It reads every page of the
 * Run's current requests from the first, and times each by the tool that waits on
 * it: the earliest start, then the lowest tool identity, decides across every
 * page. An approval counts only when you can decide it, and an account connection only
 * while it is pending. A request Reef cannot read is skipped.
 */
async function oldestRunAction(
  page: ActivityPage,
  query: URLSearchParams,
  api: ActivityApi,
  scope: ActivityScope,
  signal: AbortSignal,
  snapshot: boolean,
): Promise<LiveAction | undefined> {
  const detail = page.detail
  const context =
    detail?.kind === 'run'
      ? detail
      : detail?.kind === 'invocation' || detail?.kind === 'output'
        ? detail.context
        : undefined
  // After an approval decision, the read that follows it advances the review to the next
  // action. A live snapshot of the review never does, so it reads nothing for it.
  const settled =
    !snapshot &&
    detail?.kind === 'invocation' &&
    detail.request?.kind === 'approval' &&
    detail.request.state !== 'pending'
  const actions = context?.run.actionPage
  if (!context || !actions || actions.total === '0') return undefined
  if (!liveScopeOf(query.get('live')) && !settled) return undefined
  // The first action page, whichever page the review shows.
  const first = query.get('actionsAfter') ? undefined : actions
  const timed = await runActions(context.run.name, first, api, scope, signal)
  return withCalls(timed.toSorted(older)[0], api, signal)
}

/** `timed`'s action, with the tool calls that hold its record, so live mode opens them. */
async function withCalls(timed: TimedAction | undefined, api: ActivityApi, signal: AbortSignal) {
  if (!timed?.parent) return timed?.action
  return { ...timed.action, calls: await enclosingCalls(api, timed.parent, signal) }
}

/** Deepest tool-call nesting Reef reveals; Coral keeps no deeper limit on its own. */
const MAX_CALL_DEPTH = 16

/**
 * The tool calls that enclose a call whose body `parent` made, outermost first, with
 * `parent` last. It reads each enclosing call once. A call Reef cannot read ends the chain
 * where it is.
 */
async function enclosingCalls(api: ActivityApi, parent: string, signal: AbortSignal) {
  const calls = [parent]
  while (calls.length < MAX_CALL_DEPTH) {
    try {
      const { invocation } = await api.activity.inspectInvocation({ name: calls[0]! }, { signal })
      const next = invocation?.parent?.invocation
      if (!next) break
      calls.unshift(next)
    } catch (error) {
      if (!unavailable(error)) throw error
      break
    }
  }
  return calls
}

/**
 * What one load read of Coral that page live mode reuses, with Coral's own times: when
 * each top-level record started, and by Task, a read whose window holds its newest child.
 */
interface LoadEvidence {
  /** By top-level record, when it started: a Task, or a standalone Run when accepted. */
  roots: Map<string, bigint>
  ends: Map<string, TaskRead>
}
type TaskRead = Awaited<ReturnType<ActivityApi['activity']['inspectTask']>>
type RootRead = Awaited<ReturnType<ActivityApi['activity']['browseActivityRoots']>>['roots'][number]
/** Notes when `root`, a top-level record Coral listed, started. */
function noteRoot(seen: LoadEvidence, { record }: RootRead) {
  if (record.value) seen.roots.set(record.value.name, record.value.startedAtUnixNanos)
}
/** Notes `value`, a read of the Task `task`, when its window holds the newest child. */
function noteEnd(seen: LoadEvidence, task: string, value: TaskRead) {
  if (Number(value.offset) + value.interactions.length >= Number(value.total))
    seen.ends.set(task, value)
}

/**
 * What page live mode needs past the list and its loaded windows, while it follows the
 * newest activity and no listed running Run holds it. It reads top-level records in the
 * list's scope, past the loaded list too, and only the Runs it may follow: a standalone
 * Run at any age, or one of a Task that started `TAKS_MAX_AGE` ago or less.
 * - `action`: the oldest action you can take in any of those Runs. Each is timed as
 *   `oldestRunAction` times it, by the tool that waits on it, so the tool
 *   that started waiting first wins, not the request made first: Coral states no
 *   request time. The candidates are the Runs that run and wait on you that the list,
 *   a loaded window or your pending requests show. Those list a shared connection
 *   once, under one Run, so while they hold a connection, every Task whose
 *   row says a Run of it runs is read in full for the other Runs that wait. That read
 *   also finds its newest Run that runs, so no window is read twice. An archived
 *   workspace takes no action, so it reads none.
 * - `running`: every standalone Run that runs, and by Task, its newest Run that runs,
 *   read back from its end one window at a time.
 * - `newest`: the newest top-level record, when the page does not hold it, such as a
 *   snapshot of only the records you watch.
 * - `latest`: with no action and no Run that runs, the newest record it may follow, once
 *   it read every record. A Task's top-level record says when the Task started, not when
 *   its newest child did, so it reads the newest child of each such Task: from a window
 *   of this load that holds the end, else with one read of one child.
 * - `complete`: it read every top-level record and every Task it looked in, so
 *   `running` names every Run that runs that it may follow.
 * Under a filter it decides only among the records the filter lists. An older Coral may
 * return other records too, which it skips; a running Run outside the list holds nothing
 * (`heldOutside`).
 * It reads the Runs of a Task only while its row in the list says a child Run runs
 * (`contextImpactPartial`). In a top-level record of this list, Coral sets it from the
 * state of each child Run you may see, apart from its byte measurement (coral-task
 * `context_totals`, coral-run `history_repository::running`). A Task read elsewhere
 * can carry no impact at all. The flag can lag a Run's end, so only the Run's own
 * record counts as running.
 */
async function liveLatestWork(
  page: ActivityPage,
  newestPage: ActivityRow[] | undefined,
  seen: LoadEvidence,
  query: URLSearchParams,
  api: ActivityApi,
  scope: ActivityScope,
  signal: AbortSignal,
): Promise<LiveLatest | undefined> {
  if (liveScopeOf(query.get('live')) !== 'latest') return undefined
  // A Run that runs holds live mode, whatever waits elsewhere, unless the filter leaves
  // it out. A page that newer records come before reads the newest first. A snapshot of
  // only the records you watch says newer ones exist too, which this reads from the top.
  const held = Boolean(liveHold(page))
  const heldOutside = held && !(await filterListsSelected(page, api, scope, signal))
  if (held && !heldOutside) return undefined
  const found: LiveLatest = heldOutside ? { heldOutside } : {}
  if (newestPage && page.hasBefore) return heldOutside ? found : undefined
  const now = Date.now()
  const { roots, complete } = await everyRoot()
  const tasks = roots.filter(
    (row): row is TaskRecord =>
      row.kind === 'task' && recentTask(row, now) && Boolean(row.contextImpactPartial),
  )
  // The Runs that wait on you, with their Task.
  const asking = new Map<string, string>()
  // By Task, its newest Run that runs, as `readRuns` read it.
  const newestRunning = new Map<string, RunRow | undefined>()
  // Whether `readRuns` read every Task it looked in.
  let tasksRead = true
  for (const row of roots)
    if (unfinishedRun(page, row) && row.requiresAction) asking.set(row.name, '')
  for (const task of tasks)
    for (const row of page.branches[task.name]?.rows ?? [])
      if (unfinishedRun(page, row) && row.requiresAction) asking.set(row.name, task.name)
  const actionable =
    (asking.size > 0 || tasks.length > 0) &&
    (!api.workspaces ||
      (await api.workspaces.getWorkspace({ name: scope.workspace }, { signal })).state !==
        WorkspaceState.ARCHIVED)
  if (actionable) {
    const waiting = tasks.length ? await pendingActions(api, scope.workspace, signal) : []
    const eligible = new Set(tasks.map((task) => task.name))
    for (const { run } of waiting)
      if (unfinishedRun(page, run) && (eligible.has(run.task) || asking.has(run.name)))
        asking.set(run.name, run.task)
    if (waiting.some(({ action }) => action.kind === 'account_connection'))
      for (const task of tasks) await readRuns(task.name, { waiting: true })
    const timed = await Promise.all(
      [...asking.keys()].map((run) => runActions(run, undefined, api, scope, signal)),
    )
    const oldest = await withCalls(timed.flat().toSorted(older)[0], api, signal)
    if (oldest) found.action = { task: asking.get(oldest.run) ?? '', action: oldest }
  }
  const listed = new Set(page.rows.map((row) => row.name))
  for (const row of roots)
    if (row.kind === 'run' && unfinishedRun(page, row)) (found.running ??= {})[row.name] = row
  for (const task of tasks) {
    if (!newestRunning.has(task.name)) await readRuns(task.name, { waiting: false })
    const run = newestRunning.get(task.name)
    if (run) (found.running ??= {})[task.name] = run
  }
  if (roots[0] && !listed.has(roots[0].name)) found.newest = roots[0].name
  if (!found.action && !found.running && complete && tasksRead)
    found.latest = await newestRecordOf()
  if (complete && tasksRead && roots.length) found.complete = true
  // Even empty, it says the loader looked past the list.
  return found

  /**
   * The newest record page live mode may follow, as `LiveLatest.latest` names it. A
   * Task's top-level record says when the Task started, not when its newest child did,
   * so it reads the newest child of each such Task. Roots come newest first, so at an
   * equal time the newer one wins. Undefined when Reef cannot read one of them, which
   * could hold the newest.
   */
  async function newestRecordOf(): Promise<LiveLatest['latest']> {
    let best: { root: string; record: string; run: boolean; at: bigint } | undefined
    for (const root of roots) {
      if (root.kind === 'task' && !recentTask(root, now)) continue
      const started = seen.roots.get(root.name)
      const child = root.kind === 'task' ? await newestChild(root.name) : undefined
      if (child === null || started === undefined) return undefined
      const record = child ?? { name: root.name, at: started, run: root.kind === 'run' }
      if (!best || record.at > best.at)
        best = { root: root.name, record: record.name, run: record.run, at: record.at }
    }
    return best && { root: best.root, record: best.record, run: best.run }
  }

  /**
   * The newest child of `task` as Coral orders them, and when its tool call started: a
   * Run by the call that submitted it. Undefined while it has none, and null when Reef
   * cannot read it.
   */
  async function newestChild(
    task: string,
  ): Promise<{ name: string; at: bigint; run: boolean } | undefined | null> {
    // A read of this load that reached the end holds it already. An offset past the end
    // reads the last window.
    const value = seen.ends.get(task) ?? (await taskRead(task, Number.MAX_SAFE_INTEGER, 1))
    if (!value) return null
    const item = value.interactions.at(-1)
    if (!item) return undefined
    return {
      name: item.run ? item.run.name : item.name,
      at: item.startedAtUnixNanos,
      run: Boolean(item.run),
    }
  }

  /**
   * Reads the Runs of `task` from its newest back, once per snapshot, for its newest
   * Run that runs. With `waiting`, it reads every Run, for the Runs that wait on you too.
   */
  async function readRuns(task: string, { waiting }: { waiting: boolean }) {
    let run: RunRow | undefined
    const read = await newestRunsOf(task, (row) => {
      if (!unfinishedRun(page, row)) return false
      run ??= row
      if (waiting && row.requiresAction) asking.set(row.name, task)
      return !waiting
    })
    newestRunning.set(task, run)
    // A read cut short may miss a Run that runs or waits.
    if (!read) tasksRead = false
  }

  /**
   * Every top-level record in the list's scope, newest first: the newest page the list
   * loaded, then every older page. A standalone Run counts at any age.
   */
  async function everyRoot(): Promise<{ roots: ActivityRow[]; complete: boolean }> {
    const rows = listedRows(page, [...(newestPage ?? [])])
    // A Coral one release older answers with records the filter leaves out, so the
    // cursor follows what it answered, not what is listed.
    let after = newestPage?.at(-1)?.name ?? ''
    let more = newestPage ? page.hasAfter : true
    while (more) {
      let value
      try {
        value = await api.activity.browseActivityRoots(
          { scope, after, pageSize: ROOT_SCAN_PAGE, query: page.query },
          { signal },
        )
      } catch (error) {
        // An older page Reef cannot read hides what is past it, until the next snapshot.
        if (!unavailable(error)) throw error
        return { roots: rows, complete: false }
      }
      const answered = rootViews(value.roots)
      rows.push(...listedRows(page, answered))
      for (const root of value.roots) noteRoot(seen, root)
      after = answered.at(-1)?.name ?? ''
      more = value.hasAfter && answered.length > 0
    }
    return { roots: rows, complete: true }
  }

  /**
   * Visits the Runs of `task` from its newest back until `visit` says stop: those its
   * loaded window holds through its end, then the rest read from Coral. False when Reef
   * could not read a window before it stopped.
   */
  async function newestRunsOf(task: string, visit: (row: RunRow) => boolean) {
    const branch = page.expanded.includes(task) ? page.branches[task] : undefined
    let offset: number | undefined
    if (branch && !branch.unavailable) {
      const { items, total } = childWindow(branch)
      const end = Math.max(branch.offset ?? 0, ...items.map(({ index }) => index + 1))
      if (end >= total) {
        for (const { row } of items.toSorted((a, b) => b.index - a.index))
          if (row.kind === 'run' && visit(row)) return true
        offset = branch.offset ?? 0
      }
    }
    if (offset === undefined) {
      const head = await taskRead(task)
      if (!head) return false
      offset = Number(head.total)
    }
    while (offset > 0) {
      const from = Math.max(0, offset - ACTIVITY_CHILD_WINDOW)
      const value = await taskRead(task, from)
      if (!value) return false
      for (const item of value.interactions.slice(0, offset - from).toReversed())
        if (item.run && visit({ ...runView(item.run), kind: 'run' })) return true
      offset = from
    }
    return true
  }

  /**
   * The Task `name`, with `size` children from `offset`, or undefined when Reef cannot
   * read it. Without `offset`, its first child.
   */
  async function taskRead(name: string, offset?: number, size = ACTIVITY_CHILD_WINDOW) {
    let value
    try {
      value = await api.activity.inspectTask(
        {
          name,
          pageSize: offset === undefined ? 1 : size,
          scope,
          viewport:
            offset === undefined ? undefined : { offset: BigInt(offset), anchor: '', preceding: 0 },
        },
        { signal },
      )
    } catch (error) {
      if (!unavailable(error)) throw error
      return undefined
    }
    noteEnd(seen, name, value)
    return value
  }
}

/** Every pending request in `workspace` that waits on the caller, most urgent first, each
 * with a Run that waits on it. A `kind` keeps only that kind. */
export async function pendingActions(
  api: Pick<ManagementApi, 'activity'>,
  workspace: string,
  signal: AbortSignal,
  kind = ActivityRequiredActionKind.UNSPECIFIED,
): Promise<PendingAction[]> {
  const actions: PendingAction[] = []
  let after = ''
  do {
    const value = await api.activity.browseRequiredActions(
      { workspace, after, pageSize: 100, kind },
      { signal },
    )
    for (const { action, run } of value.actions)
      if (action && run)
        for (const summary of actionSummaryView(action))
          actions.push({ action: summary, run: { ...runView(run), kind: 'run' } })
    after = value.nextAfter
  } while (after)
  return actions
}

const settledOutcomes = {
  [ActivityApprovalOutcome.APPROVED]: 'approved',
  [ActivityApprovalOutcome.DECLINED]: 'declined',
  [ActivityApprovalOutcome.EXPIRED]: 'expired',
} as const satisfies Partial<Record<ActivityApprovalOutcome, SettledApproval['outcome']>>

/** One page of `workspace`'s settled approvals that you can inspect, newest first, after
 * `after` or from the newest. A row whose outcome this build does not know is left out. */
export async function settledApprovals(
  api: Pick<ManagementApi, 'activity'>,
  workspace: string,
  after: string,
  signal: AbortSignal,
): Promise<SettledPage> {
  const value = await api.activity.browseSettledApprovals({ workspace, after }, { signal })
  return {
    approvals: value.approvals.flatMap((row): SettledApproval[] => {
      const outcome = settledOutcomes[row.outcome as keyof typeof settledOutcomes]
      if (!outcome || !row.run) return []
      return [
        {
          name: row.name,
          outcome,
          settledAt: timestamp(row.settledAtUnixNanos),
          approverLabel: row.approverLabel,
          callPath: row.callPath,
          providerLabel: row.providerLabel,
          run: { ...runView(row.run), kind: 'run' },
        },
      ]
    }),
    next: value.nextAfter,
  }
}

/**
 * The review of `name`, read as the caller. Null when `name` is no approval of `workspace` or
 * Coral conceals it or its Run: an address grants no authority. Coral keeps every state of a
 * retained request readable, so a settled one still has its review.
 */
export async function approvalReading(
  api: Pick<ManagementApi, 'activity'>,
  workspace: string,
  name: string,
  signal: AbortSignal,
): Promise<ApprovalReading | null> {
  if (!APPROVAL_NAME.test(name) || !name.startsWith(`${workspace}/`)) return null
  try {
    const request = await api.activity.inspectApproval({ name }, { signal })
    const [call, run] = await Promise.all([
      api.activity.inspectInvocation({ name: request.invocation }, { signal }),
      api.activity.inspectRun({ name: request.run, pageSize: 1, actionAfter: '' }, { signal }),
    ])
    if (!run.run || call.invocation?.run !== request.run) return null
    const context = runDetailView(run, runView(run.run))
    const detail = approvalView(request)
    if (context.run.task) await addTaskIntent(detail, api, context.run.task, signal)
    return { detail, context, call: { ...invocationView(call.invocation), kind: 'invocation' } }
  } catch (error) {
    if (unavailable(error)) return null
    throw error
  }
}

/**
 * Every action you can take in `run`, each timed by the tool that waits on it. It
 * reads every page of the Run's current requests from `first`, or from the start. An
 * approval counts only when you can decide it, and an account connection only while it
 * is pending. A request Reef cannot read is skipped.
 */
async function runActions(
  run: string,
  first: ActionPage | undefined,
  api: ActivityApi,
  scope: ActivityScope,
  signal: AbortSignal,
): Promise<TimedAction[]> {
  try {
    const requests: ActionSummary[] = []
    let shown = first
    let after = ''
    do {
      if (!shown) {
        const value = await api.activity.inspectRun(
          { name: run, pageSize: 1, actionAfter: after },
          { signal },
        )
        shown = value.run ? runView(value.run).actionPage : undefined
      }
      requests.push(...(shown?.actions ?? []))
      after = shown?.next ?? ''
      shown = undefined
    } while (after)
    const approvals = await Promise.all(
      requests.flatMap((action) =>
        action.kind === 'approval' ? [approvalAction(action.name, run, api, signal)] : [],
      ),
    )
    const timed = approvals.filter((action) => action !== undefined)
    const connections = requests.flatMap((action) =>
      action.kind === 'account_connection' ? [action.name] : [],
    )
    if (connections.length)
      timed.push(...(await connectionActions(connections, run, api, scope, signal)))
    return timed
  } catch (error) {
    if (!unavailable(error)) throw error
    return []
  }
}

/** An action, with when its tool started and that tool's identity. */
interface TimedAction {
  startedAt: bigint
  tool: string
  action: LiveAction
  /** The tool call whose body made the tool, if any. */
  parent?: string
}
/** Earlier start first, then the lower tool identity, then the lower request. */
const older = (a: TimedAction, b: TimedAction) =>
  Number(a.startedAt > b.startedAt) - Number(a.startedAt < b.startedAt) ||
  Number(a.tool > b.tool) - Number(a.tool < b.tool) ||
  Number(a.action.request > b.action.request) - Number(a.action.request < b.action.request)

/**
 * The approval `name`, when you can decide it and its tool in `run` still waits on
 * it. The approval names its tool, which says when it started.
 */
async function approvalAction(
  name: string,
  run: string,
  api: ActivityApi,
  signal: AbortSignal,
): Promise<TimedAction | undefined> {
  try {
    const approval = await api.activity.inspectApproval({ name }, { signal })
    if (!approval.actionable || approval.run !== run) return undefined
    const { invocation } = await api.activity.inspectInvocation(
      { name: approval.invocation },
      { signal },
    )
    if (!invocation || invocation.run !== run || !invocation.requiresAction) return undefined
    return {
      startedAt: invocation.startedAtUnixNanos,
      tool: invocation.name,
      action: { run, record: invocation.name, request: name },
      parent: invocation.parent?.invocation,
    }
  } catch (error) {
    if (!unavailable(error)) throw error
    return undefined
  }
}

/**
 * The pending connections among `names`, each timed by its oldest waiting tool.
 * Coral exposes neither a request time nor a tool link on a connection. Read
 * every child page: admission order cannot break equal-time ties across pages, and
 * several tools can share one connection. This scan runs only for pending,
 * readable connections; approvals use exact reads instead of scanning history.
 */
async function connectionActions(
  names: string[],
  run: string,
  api: ActivityApi,
  scope: ActivityScope,
  signal: AbortSignal,
): Promise<TimedAction[]> {
  const states = await Promise.all(
    names.map(async (name) => {
      try {
        const value = await api.accounts.getAccountConnectionRequest({ name }, { signal })
        return connectionState(value.state) === 'pending' ? [name] : []
      } catch (error) {
        if (!unavailable(error)) throw error
        return []
      }
    }),
  )
  const pending = new Set(states.flat())
  const found = new Map<string, TimedAction>()
  for (let after = 0n; pending.size;) {
    const value = await api.activity.browseRunEntries(
      { name: run, after, pageSize: ACTION_SCAN_PAGE, scope },
      { signal },
    )
    const waiting = value.entries.flatMap(({ record }) =>
      record.case === 'invocation' && record.value.requiresAction ? [record.value] : [],
    )
    const read = await Promise.all(
      waiting.map((tool) =>
        api.activity.inspectInvocation({ name: tool.name }, { signal }).catch((error) => {
          if (!unavailable(error)) throw error
          return undefined
        }),
      ),
    )
    const candidates = waiting.flatMap((tool, index) =>
      (read[index]?.requests.map(requestReferenceView) ?? []).flatMap((reference) =>
        reference.kind === 'account_connection' && pending.has(reference.name)
          ? [
              {
                startedAt: tool.startedAtUnixNanos,
                tool: tool.name,
                action: { run, record: run, request: reference.name },
              },
            ]
          : [],
      ),
    )
    for (const candidate of candidates) {
      const previous = found.get(candidate.action.request)
      if (!previous || older(candidate, previous) < 0)
        found.set(candidate.action.request, candidate)
    }
    if (!value.hasMore || value.nextAfter <= after) break
    after = value.nextAfter
  }
  return [...found.values()]
}

/**
 * Whether the page's filter lists the top-level record of the selected Run. True too
 * while Reef cannot read it, so a failed read keeps live mode where it is.
 */
async function filterListsSelected(
  page: ActivityPage,
  api: ActivityApi,
  scope: ActivityScope,
  signal: AbortSignal,
) {
  const row = page.selectedRow
  if (!page.query || !row) return true
  // No filter lists a standalone Run: it has no intent.
  const task = row.kind === 'task' ? row.name : 'task' in row ? row.task : ''
  if (!task) return false
  try {
    // Coral applies the filter to the records a retained read names, too.
    const value = await api.activity.browseActivityRoots(
      { scope, retained: { names: [task] }, pageSize: 1, query: page.query },
      { signal },
    )
    return listedRows(page, rootViews(value.roots)).length > 0
  } catch (error) {
    if (!unavailable(error)) throw error
    return true
  }
}

const missingBranch = (): ActivityBranch => ({ rows: [], next: '', unavailable: true })

/**
 * Before continuous loading, a page link named the record next to it. The reader now
 * opens at an anchor, so the link redirects to the first record of the page it named.
 */
async function redirectToAnchor(
  request: Request,
  api: ActivityApi,
  scope: ActivityScope,
  filter: string,
) {
  const url = new URL(request.url)
  const before = url.searchParams.get('before') ?? ''
  const after = url.searchParams.get('after') ?? ''
  for (const name of [before, after])
    if (name && !['task', 'run'].includes(recordKind(name))) invalid('Invalid activity page')
  url.searchParams.delete('before')
  url.searchParams.delete('after')
  url.searchParams.delete('anchor')
  try {
    const value = await api.activity.browseActivityRoots(
      { scope, before, after, anchor: '', pageSize: ACTIVITY_PAGE_SIZE, query: filter },
      { signal: request.signal },
    )
    const first = value.roots[0]?.record.value?.name
    if (first) url.searchParams.set('anchor', first)
  } catch (error) {
    // The destination reports an unavailable list itself.
    if (!unavailable(error)) throw error
  }
  throw redirect(`${url.pathname}${url.search}`, { headers: privateHeaders })
}

const EXPANSION_CONCURRENCY = 16

const loadedRows = (page: Pick<ActivityPage, 'rows' | 'branches'>): ActivityRow[] => [
  ...page.rows,
  ...Object.values(page.branches).flatMap((branch) => branch.rows),
]

/**
 * Reads `items` with at most `EXPANSION_CONCURRENCY` calls in flight, returning each item with its
 * result in `items` order, or `null` when Coral reports the record unavailable.
 */
async function readExpansionWave<T, R>(
  items: readonly T[],
  read: (item: T) => Promise<R>,
): Promise<Array<readonly [T, R | null]>> {
  if (items.length === 0) return []
  const results = Array.from<readonly [T, R | null]>({ length: items.length })
  let next = 0
  let failed = false
  await Promise.all(
    Array.from({ length: Math.min(EXPANSION_CONCURRENCY, items.length) }, async () => {
      while (!failed && next < items.length) {
        const index = next++
        const item = items[index]!
        try {
          results[index] = [item, await read(item)]
        } catch (error) {
          if (!unavailable(error)) {
            failed = true
            throw error
          }
          results[index] = [item, null]
        }
      }
    }),
  )
  return results
}

export async function loadActivity(
  request: Request,
  api: ActivityApi,
  options: {
    scope: ActivityScope
    run?: string
    reading?: ActivityReadingWindow
    /** Where the reader navigates when it is embedded outside the Activity page. */
    listPath?: string
  },
): Promise<ActivityPage> {
  const query = new URL(request.url).searchParams
  const { signal } = request
  const seen: LoadEvidence = { roots: new Map(), ends: new Map() }
  const filter = activityFilter(query.get(activityFilterKey))
  if ([...filter].length > ACTIVITY_FILTER_MAX_CHARS)
    invalid('Filter with at most 1,024 characters')
  // Observation names its reading window directly; navigation names only an anchor.
  const reading = options.reading
  if (
    !reading &&
    (query.has('before') || query.has('after')) &&
    query.get(activityPageFetchKey) !== 'page'
  )
    await redirectToAnchor(request, api, options.scope, filter)
  const expanded = [...new Set(query.getAll('expand'))]
  if (expanded.length > MAX_EXPANDED_RECORDS) invalid('Expand at most 20 records at a time')
  for (const name of expanded)
    if (!['task', 'run', 'invocation'].includes(recordKind(name)))
      invalid('Invalid expanded record')
  const rootAnchor = query.get('anchor')
  if (rootAnchor && !['task', 'run'].includes(recordKind(rootAnchor)))
    invalid('Invalid activity anchor')
  const selectedRecord = query.get('record')
  const selected =
    options.run && selectedRecord && recordKind(selectedRecord) === 'invocation'
      ? selectedRecord
      : (options.run ?? selectedRecord)
  if (selected) recordKind(selected)
  const { scope } = options
  const page: ActivityPage = {
    rows: [],
    branches: {},
    expanded,
    hasBefore: false,
    hasAfter: false,
    anchorUnavailable: false,
    listUnavailable: false,
    agent: scope.agent ?? null,
    detail: null,
    unavailable: false,
    selected,
    selectedRow: null,
    ...(filter && { query: filter }),
    listPath:
      options.listPath ?? (scope.agent ? `/${scope.agent}` : `/${scope.workspace}/activity`),
  }
  const automaticAnchors = new Map<string, string>()
  const anchor = (name: string) =>
    query.getAll(`cursor.${name}`).length
      ? ''
      : (query.get(`anchor.${name}`) ?? automaticAnchors.get(name) ?? '')
  const viewport = (name: string) => {
    const value = reading?.branches[name]
    if (value) return { ...value, offset: BigInt(value.offset) }
    const offset = query.get(`offset.${name}`)
    if (offset === null || (anchor(name) && !query.has(`preceding.${name}`))) return undefined
    const index = Number(offset)
    const preceding = Number(query.get(`preceding.${name}`) ?? 0)
    if (
      !Number.isSafeInteger(index) ||
      index < 0 ||
      !Number.isInteger(preceding) ||
      preceding < 0 ||
      preceding >= ACTIVITY_CHILD_WINDOW
    )
      invalid('Invalid activity viewport')
    return { offset: BigInt(index), anchor: anchor(name), preceding }
  }
  const taskPage = (name: string) =>
    api.activity.inspectTask(
      {
        name,
        after: viewport(name) ? '' : (query.getAll(`cursor.${name}`).at(-1) ?? ''),
        pageSize: ACTIVITY_CHILD_WINDOW,
        scope,
        anchor: viewport(name) ? '' : anchor(name),
        viewport: viewport(name),
      },
      { signal },
    )
  /** A window of `run`'s top level, or of the calls the body of the tool call `parent` made. */
  const runPage = (run: string, parent?: string) => {
    const name = parent ?? run
    return api.activity.browseRunEntries(
      {
        name: run,
        after: viewport(name) ? 0n : eventCursor(query.getAll(`cursor.${name}`).at(-1) ?? null),
        pageSize: ACTIVITY_CHILD_WINDOW,
        scope,
        anchor: viewport(name) ? '' : anchor(name),
        viewport: viewport(name),
        level: parent ? { case: 'parent', value: parent } : { case: 'topLevel', value: {} },
      },
      { signal },
    )
  }
  /** Opens the tool calls `calls`, outermost first, each at the call inside it, ending at
   * `record`. The Run's own window opens at the outermost call. */
  const revealCalls = (run: string, calls: string[], record: string) => {
    const inside = [...calls.slice(1), record]
    automaticAnchors.set(run, calls[0] ?? record)
    calls.forEach((call, index) => {
      automaticAnchors.set(call, inside[index]!)
      if (!page.expanded.includes(call) && page.expanded.length < MAX_EXPANDED_RECORDS)
        page.expanded.push(call)
    })
  }
  // Exact selection does not borrow authority from the surrounding list.
  await selectedDetail(page, query, api, signal, !options.reading)
  if (
    options.run &&
    page.detail?.kind === 'invocation' &&
    page.detail.invocation.run !== options.run
  ) {
    page.detail = null
    page.selectedRow = null
    page.unavailable = true
    page.initialRecord = undefined
    page.initialRequest = undefined
  }
  // The record a link opens is also the selected row, so one read of the calls
  // that hold it serves both reveals below.
  let held: { parent: string; calls: string[] } | undefined
  const callsHolding = async (parent: string) => {
    if (held?.parent !== parent) held = { parent, calls: await enclosingCalls(api, parent, signal) }
    return held.calls
  }
  if (page.initialRecord && page.detail?.kind === 'invocation') {
    const { run, parent } = page.detail.invocation
    const calls = parent ? await callsHolding(parent.invocation) : []
    // The Run and each call that holds the record open at the record inside them.
    const inside = [...calls, page.initialRecord]
    for (const [index, name] of [run, ...calls].entries()) {
      query.set(`anchor.${name}`, inside[index]!)
      for (const prefix of ['cursor', 'offset', 'preceding']) query.delete(`${prefix}.${name}`)
    }
    if (!page.expanded.includes(run) && page.expanded.length < MAX_EXPANDED_RECORDS)
      page.expanded.push(run)
    revealCalls(run, calls, page.initialRecord)
  }
  const liveAction = await oldestRunAction(page, query, api, scope, signal, Boolean(reading))
  if (liveAction) page.liveAction = liveAction
  // Initial direct links reveal only their bounded ancestor windows. Explicit tree/page state wins.
  if (!query.has('tree') && !query.has('expand') && page.selectedRow) {
    const row = page.selectedRow
    const task = 'task' in row ? (row.task ?? '') : ''
    const run = row.kind === 'invocation' || row.kind === 'output' ? row.run : ''
    if (task) automaticAnchors.set(task, run || row.name)
    if (run) automaticAnchors.set(run, row.name)
    for (const name of [task, run])
      if (name && !page.expanded.includes(name)) page.expanded.push(name)
    // A call a tool's body made opens inside the calls that hold it.
    if (row.kind === 'invocation' && row.parent)
      revealCalls(row.run, await callsHolding(row.parent.invocation), row.name)
  }
  try {
    const value = await api.activity.browseActivityRoots(
      {
        scope,
        before: reading ? '' : (query.get('before') ?? ''),
        after: reading ? '' : (query.get('after') ?? ''),
        // A page request continues the list from its cursor alone.
        anchor: reading || query.has('before') || query.has('after') ? '' : (rootAnchor ?? ''),
        retained: reading && !reading.followRoot ? { names: reading.roots } : undefined,
        pageSize: ACTIVITY_PAGE_SIZE,
        query: filter,
      },
      { signal },
    )
    for (const root of value.roots) noteRoot(seen, root)
    page.rows = rootViews(value.roots)
    if (reading && !reading.followRoot) page.rows = retainRows(page.rows, reading.roots)
    page.hasBefore = value.hasBefore
    page.hasAfter = value.hasAfter
    page.anchorUnavailable = value.anchorUnavailable
  } catch (error) {
    if (!unavailable(error)) throw error
    page.rows = []
    page.listUnavailable = true
  }
  /** A window of the records a Run, or a tool call of `run`, holds. */
  function executionBranch(
    value: Awaited<ReturnType<typeof runPage>>,
    row: Pick<ExecutionRow, 'task' | 'actor' | 'agent'> & { run: string },
  ): ActivityBranch {
    return {
      total: value.total.toString(),
      offset: Number(value.offset),
      anchorUnavailable: value.anchorUnavailable,
      next: value.hasMore ? value.nextAfter.toString() : '',
      unavailable: false,
      rows: value.entries.flatMap(({ record }, index): ActivityRow[] => {
        const position = Number(value.offset) + index
        if (record.case === 'invocation')
          return [
            {
              ...invocationView(record.value),
              task: row.task,
              actor: row.actor,
              kind: 'invocation',
              position,
            },
          ]
        if (record.case !== 'event') return []
        return [
          {
            ...outputRow(
              row.run,
              {
                sequence: record.value.sequence.toString(),
                kind: record.value.kind,
                contextImpactBytes: record.value.contextImpactBytes,
                occurredAt: timestamp(record.value.occurredAtUnixNanos),
                sourceLocation: record.value.sourceLocation,
              },
              row.task,
              row.agent,
            ),
            position,
          },
        ]
      }),
    }
  }
  const tasks = page.rows.flatMap((row) => (row.kind === 'task' ? [row.name] : []))
  // An open Task retains its waterfall even when the filter leaves it out of the list.
  const open = page.selectedRow
  const openTask = open?.kind === 'task' ? open.name : open && 'task' in open ? open.task : ''
  if (page.query && openTask && !tasks.includes(openTask)) tasks.push(openTask)
  const expandedTasks = tasks.filter((name) => page.expanded.includes(name))
  for (const [name, value] of await readExpansionWave(expandedTasks, taskPage)) {
    if (!value) {
      page.branches[name] = missingBranch()
      continue
    }
    noteEnd(seen, name, value)
    page.branches[name] = {
      total: value.total.toString(),
      offset: Number(value.offset),
      anchorUnavailable: value.anchorUnavailable,
      rows: value.interactions.map((interaction, index): ActivityRow => ({
        ...(interaction.run
          ? {
              ...runView(interaction.run),
              kind: 'run' as const,
              submission: interactionView(interaction),
            }
          : toolRow(interaction)),
        position: Number(value.offset) + index,
      })),
      next: value.nextAfter,
      unavailable: false,
    }
  }
  // A snapshot of the records you watch holds only those, not the newest page.
  const newestPage = reading && !reading.followRoot ? undefined : page.rows
  const liveLatest = await liveLatestWork(page, newestPage, seen, query, api, scope, signal)
  if (liveLatest) page.liveLatest = liveLatest
  const liveScope = liveScopeOf(query.get('live'))
  if (page.query && liveScope && liveScope !== 'latest')
    page.liveExcluded = !(await filterListsSelected(page, api, scope, signal))
  // Expanded executions stay represented even outside their Task's active child viewport.
  // Their owning read supplies the authorized association and ordinal; references never pin content.
  const knownRows = loadedRows(page)
  const hasAvailableTaskBranch = tasks.some(
    (task) => page.branches[task] && !page.branches[task].unavailable,
  )
  const expandedRuns = page.expanded.flatMap((name) => {
    if (recordKind(name) !== 'run') return []
    const row = knownRows.find(
      (item): item is Extract<ActivityRow, { kind: 'run' }> =>
        item.kind === 'run' && item.name === name,
    )
    return row || hasAvailableTaskBranch ? [{ name, row }] : []
  })
  for (const [{ name, row: existingRow }, value] of await readExpansionWave(expandedRuns, (item) =>
    runPage(item.name),
  )) {
    let row = existingRow
    if (!value) {
      if (row) page.branches[name] = missingBranch()
      continue
    }
    if (!row) {
      const parent = value.run?.task && page.branches[value.run.task]
      if (!parent || parent.unavailable || !value.run || value.submission?.position === undefined)
        continue
      row = {
        ...runView(value.run),
        kind: 'run',
        submission: interactionView(value.submission),
        position: Number(value.submission.position),
      }
      parent.rows.push(row)
      parent.rows.sort((a, b) => (a.position ?? 0) - (b.position ?? 0))
    }
    page.branches[name] = executionBranch(value, { ...row, run: row.name })
  }
  // An expanded tool call holds the calls its body made. It loads once the window that holds
  // it has, so an outer call loads before the calls inside it.
  const expandedCalls = page.expanded.filter((value) => recordKind(value) === 'invocation')
  for (;;) {
    const shown = loadedRows(page)
    const wave = expandedCalls.flatMap((name) => {
      if (page.branches[name]) return []
      const row = shown.find((item) => item.name === name)
      return row?.kind === 'invocation' && expandable(row) ? [{ name, row }] : []
    })
    if (wave.length === 0) break
    for (const [{ name, row }, value] of await readExpansionWave(wave, (call) =>
      runPage(call.row.run, call.name),
    )) {
      page.branches[name] = value ? executionBranch(value, row) : missingBranch()
    }
  }
  // Emissions normalize the server request's tree state, not the browser URL. Preserve
  // effective anchors so a later close/expand still carries an implicit direct-link window.
  page.anchors = Object.fromEntries(
    page.expanded.flatMap((parent) => {
      const value = query.get(`anchor.${parent}`) ?? automaticAnchors.get(parent)
      return value ? [[parent, value]] : []
    }),
  )
  return page
}

// A Run identifier: four or five lowercase words of at most 20 letters joined
// by hyphens, or the canonical UUID of a Run from before Coral named Runs with
// words. The same pattern as `SCHEMA_PATTERN` in `crates/coral-identifier`.
const RUN_IDENTIFIER =
  /^([a-z]{1,20}(-[a-z]{1,20}){3,4}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$/

export function loadRunActivity(
  request: Request,
  api: ActivityApi,
  params: { workspace: string; run: string },
) {
  const workspace = workspaceName(params.workspace)
  if (!RUN_IDENTIFIER.test(params.run))
    throw new Response('Not found', { status: 404, headers: privateHeaders })
  return loadActivity(request, api, {
    scope: { workspace },
    run: `${workspace}/runs/${params.run}`,
  })
}

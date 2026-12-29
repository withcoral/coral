import type { ProviderLogo, ProviderView } from '@/views/providers/types'
import type { ActivitySummaryData, CallerCalls, StopReason } from '@/lib/activity-summary'
import { toolOwner } from '@/lib/call-root'
import { compareText, type SortColumn } from '@/wax/components/table'

export const STOP_REASONS: readonly StopReason[] = ['blocked', 'notAllowed', 'needsSetup']

/** A provider in the workspace, which names the rows under its Call Root and opens their pages. */
export type SummaryProvider = Pick<ProviderView, 'callRoot' | 'displayName' | 'path' | 'icons'>

export interface ToolRow {
  /** The tool's resource name. Two tools that held one Call Path are two rows. */
  tool: string
  callPath: string
  /** The provider's name, or its namespace when the workspace no longer has it. */
  provider: string
  /** The last part of the provider's Call Root, which tells apart two providers with one name. */
  namespace: string
  icons?: ProviderLogo
  /** The Call Path after the provider's Call Root. */
  relativePath: string
  /** The tool's pages, when its provider is in the workspace. */
  pages?: { tool: string; settings: string }
  calls: number
  /** Who made the calls, busiest first. */
  callers: readonly CallerCalls[]
  stops: Record<StopReason, number>
  stopped: number
}

/**
 * A column of tools, in the order their cells read: provider, namespace, then tool. Two tools
 * that held one Call Path read alike, so their resource names order them.
 */
export const TOOL_ORDER: SortColumn<ToolRow> = {
  compare: (a, b) =>
    compareText(a.provider, b.provider) ||
    compareText(a.namespace, b.namespace) ||
    compareText(a.relativePath, b.relativePath) ||
    compareText(a.tool, b.tool),
  first: 'ascending',
}

/** A removed provider leaves only its Call Path: `coral.providers.<namespace>.<tool>`. */
const REMOVED_ROOT = 'coral.providers.'

/** Who owns a Call Path, and the tool's name and pages under that owner. */
function named(callPath: string, providers: readonly SummaryProvider[]) {
  const owner = toolOwner(callPath, providers)
  if (owner) {
    const { provider, relativePath } = owner
    return {
      provider: provider.displayName,
      namespace: provider.callRoot.split('.').at(-1)!,
      icons: provider.icons,
      relativePath,
      pages: {
        tool: `${provider.path}/tools/${encodeURIComponent(relativePath)}`,
        settings: `${provider.path}/settings`,
      },
    }
  }
  const [namespace = '', ...rest] = callPath.startsWith(REMOVED_ROOT)
    ? callPath.slice(REMOVED_ROOT.length).split('.')
    : []
  return { provider: namespace || callPath, namespace, relativePath: rest.join('.') || callPath }
}

const stoppedOf = (stops: Record<StopReason, number>) =>
  STOP_REASONS.reduce((total, reason) => total + stops[reason], 0)

/**
 * The busiest tools and the stopped ones as one list, one row per tool.
 * The summary lists them apart, and a tool can be stopped without being among
 * the busiest; it joins with its stopped calls as its calls.
 */
export function toolRows(
  summary: Pick<ActivitySummaryData, 'tools' | 'stopped'>,
  providers: readonly SummaryProvider[] = [],
): ToolRow[] {
  const stopped = new Map(summary.stopped.map((tool) => [tool.tool, tool]))
  const called = new Set(summary.tools.map((tool) => tool.tool))
  return [
    ...summary.tools,
    ...summary.stopped
      .filter((tool) => !called.has(tool.tool))
      .map(({ tool, callPath, ...stops }) => ({
        tool,
        callPath,
        calls: stoppedOf(stops),
        callers: [],
      })),
  ].map(({ tool, callPath, calls, callers }) => {
    const stoppedTool = stopped.get(tool)
    const stops = {
      blocked: stoppedTool?.blocked ?? 0,
      notAllowed: stoppedTool?.notAllowed ?? 0,
      needsSetup: stoppedTool?.needsSetup ?? 0,
    }
    return {
      tool,
      callPath,
      ...named(callPath, providers),
      calls,
      callers,
      stops,
      stopped: stoppedOf(stops),
    }
  })
}

/**
 * The page that fixes a stop: the tool's drawer, where you change its access, for a
 * blocked call; the provider's settings for one that needs setup.
 */
export function fixFor(reason: Exclude<StopReason, 'notAllowed'>, pages: ToolRow['pages']) {
  if (!pages) return undefined
  return reason === 'blocked' ? pages.tool : pages.settings
}

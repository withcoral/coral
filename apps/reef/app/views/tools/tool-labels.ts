import { selectionKey } from '@/views/providers/selection'
import type { ProviderView, ToolCallCounts, ToolUsage, ToolView } from '@/views/providers/types'

export const LOADING_TOOLS = 'Loading tools…'
export const FAILED_TOOLS = 'Could not load these tools.'
export const UNLISTED_TOOL = 'Could not load the policy of this tool.'

// The rail lists the shared and the private group under "Custom tools", so one word names each.
export function providerLabel(provider: ProviderView) {
  if (provider.kind === 'private') return 'Private'
  if (provider.kind === 'shared') return 'Shared'
  return provider.displayName || provider.namespace
}

/** The name that tells a tool apart in a control's label: two private tools can share a path. */
export const toolLabel = (tool: ToolView) =>
  tool.agent ? `${tool.relativePath} of agent ${tool.agent.label}` : tool.relativePath

// A tool with no calls, one shared value per window, so a memoized row keeps it.
const noUsage = new Map<number, ToolUsage>()
function unused(days: number) {
  let usage = noUsage.get(days)
  if (!usage) {
    usage = { calls: 0, daily: Array.from({ length: days }, () => 0), callers: [] }
    noUsage.set(days, usage)
  }
  return usage
}

/** A tool's usage over the window; null while Coral cannot count calls. */
export function usageOf(toolCalls: ToolCallCounts | null, provider: ProviderView, tool: ToolView) {
  if (!toolCalls) return null
  return toolCalls.tools[selectionKey(provider.id, tool.key)] ?? unused(toolCalls.days)
}

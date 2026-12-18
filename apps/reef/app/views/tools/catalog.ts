import type { ToolView } from '@/views/providers/types'

/** What a group's heading and a provider's page count of its tools. */
export function toolCounts(tools: readonly ToolView[]) {
  return { readyCount: tools.filter((tool) => tool.available).length, totalCount: tools.length }
}

/** Each provider's read of its tools, by provider id, as the Tools loader streams them. */
export type ToolReads = Readonly<Record<string, Promise<ToolView[]>>>

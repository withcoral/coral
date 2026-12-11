import { useEffect, useMemo, useState } from 'react'
import type { ProviderView, ToolView } from '@/views/providers/types'
import { toolCounts, type ToolReads } from '@/views/tools/catalog'

/** A read that settled: its tools, or null when it failed. */
type Arrival = { read: Promise<ToolView[]>; tools: ToolView[] | null }

/**
 * The catalog as its reads arrive. A group with no read, as the shared and the
 * private group, is whole already. Arrivals settle in an effect, not in
 * Suspense, so a reload keeps the tools on screen until its own read arrives,
 * and a read that a newer one replaced never lands. Arrivals that settle
 * together land in one frame, so the table rebuilds once for them.
 */
export function useArrivedCatalog(groups: ProviderView[], reads: ToolReads): ProviderView[] {
  const [arrivals, setArrivals] = useState<ReadonlyMap<string, Arrival>>(() => new Map())
  useEffect(() => {
    let current = true
    let landed = new Map<string, Arrival>()
    let frame: number | null = null
    const flush = () => {
      frame = null
      const batch = landed
      landed = new Map()
      setArrivals((before) => new Map([...before, ...batch]))
    }
    const land = (id: string, read: Promise<ToolView[]>, tools: ToolView[] | null) => {
      if (!current) return
      landed.set(id, { read, tools })
      frame ??= requestAnimationFrame(flush)
    }
    for (const [id, read] of Object.entries(reads))
      read.then(
        (tools) => land(id, read, tools),
        () => land(id, read, null),
      )
    return () => {
      current = false
      if (frame !== null) cancelAnimationFrame(frame)
    }
  }, [reads])
  return useMemo(
    () => groups.map((group) => arrived(group, reads[group.id], arrivals.get(group.id))),
    [groups, reads, arrivals],
  )
}

function arrived(
  group: ProviderView,
  read: Promise<ToolView[]> | undefined,
  arrival: Arrival | undefined,
): ProviderView {
  if (!read) return group
  // An earlier read's tools stay until this read arrives; its failure does not.
  if (arrival?.tools)
    return {
      ...group,
      ...toolCounts(arrival.tools),
      tools: arrival.tools,
      ...(arrival.read !== read && { rereading: true }),
    }
  return { ...group, toolsRead: arrival?.read === read ? 'failed' : 'loading' }
}

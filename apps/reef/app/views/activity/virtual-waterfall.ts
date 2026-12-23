import { useCallback, useLayoutEffect, useMemo, useRef, type RefObject } from 'react'
import { useVirtualRows } from '@/wax/components/table'
import type { WaterfallRow } from './trace'

export interface VirtualWaterfallItem {
  index: number
  end: number
  /** Number of group headings that can pin above this item. */
  depth: number
  row: WaterfallRow
  children: readonly VirtualWaterfallItem[]
}

const WINDOW_THRESHOLD = 80

function virtualLayout(rows: readonly WaterfallRow[], taskHeads: boolean) {
  const flat: VirtualWaterfallItem[] = []
  const keys: string[] = []
  const records = new Map<string, VirtualWaterfallItem>()
  let cursor = 0

  const append = (row: WaterfallRow, depth: number): VirtualWaterfallItem => {
    const index = flat.length
    const item = { index, end: index, depth, row, children: [] }
    const name = row.kind === 'record' ? row.row.name : row.key
    flat.push(item)
    keys.push(name)
    if (row.kind === 'record') records.set(name, item)
    return item
  }

  const collect = (parentDepth: number, depth: number): VirtualWaterfallItem[] => {
    const items: VirtualWaterfallItem[] = []
    while (cursor < rows.length && rows[cursor]!.depth > parentDepth) {
      const source = rows[cursor++]!
      if (taskHeads && source.kind === 'record' && source.depth === 0) continue
      const row = taskHeads ? { ...source, depth: source.depth - 1 } : source
      const item = append(row, depth)
      items.push(item)
      if (
        row.kind === 'record' &&
        row.row.kind === 'invocation' &&
        row.expandable &&
        row.expanded
      ) {
        item.children = collect(source.depth, depth + 1)
        item.end = flat.length - 1
      }
    }
    return items
  }

  const items = collect(-1, 0)
  return { items, flat, keys, records }
}

/** Share one flat scroll index between the visible rows and their pinned group tree. */
export function useVirtualWaterfall({
  rows,
  taskHeads = false,
  port,
  reveal,
  paused,
  estimateSize,
}: {
  rows: readonly WaterfallRow[]
  taskHeads?: boolean
  port: RefObject<HTMLDivElement | null>
  reveal?: string
  paused?: boolean
  estimateSize: (item: VirtualWaterfallItem) => number
}) {
  const { items, flat, keys, records } = useMemo(
    () => virtualLayout(rows, taskHeads),
    [rows, taskHeads],
  )
  const getItemKey = useCallback((index: number) => keys[index]!, [keys])
  // A short trace fits in a couple of viewports. Keep it readable without waiting
  // for a scroll-port measurement or installing row measurement observers.
  const windowed = flat.length > WINDOW_THRESHOLD
  const virtualWindow = useVirtualRows({
    count: flat.length,
    enabled: windowed,
    density: 'compact',
    estimateSize: (index) => estimateSize(flat[index]!),
    getItemKey,
    scrollRef: port,
    overscan: 12,
  })
  const virtual = useMemo(
    () =>
      windowed
        ? virtualWindow
        : { ...virtualWindow, range: { first: 0, last: flat.length - 1 }, measureRow: null },
    [flat.length, virtualWindow, windowed],
  )
  const current = useRef(virtual)
  useLayoutEffect(() => {
    current.current = virtual
  }, [virtual])

  // ReadingPosition reveals mounted rows. An offscreen row must first be brought into
  // the mounted window, then checked again after the virtualizer measures it.
  const target = reveal ? records.get(reveal) : undefined
  const index = target?.index
  const depth = target?.depth
  const revealed = useRef<string | undefined>(undefined)
  useLayoutEffect(() => {
    if (!reveal) revealed.current = undefined
    if (!windowed || paused || !reveal || index === undefined || revealed.current === reveal) return
    const mounted = () => port.current?.querySelector(`[data-index="${index}"]`)
    if (mounted()) {
      revealed.current = reveal
      return
    }
    current.current.revealIndex(index, { depth })
    let retries = 8
    let frame: number
    const settle = () => {
      current.current.revealIndex(index, { depth })
      if (mounted()) revealed.current = reveal
      else if (--retries > 0) frame = requestAnimationFrame(settle)
    }
    frame = requestAnimationFrame(settle)
    return () => cancelAnimationFrame(frame)
  }, [depth, index, paused, port, reveal, windowed])

  return {
    items,
    virtual,
    isRecordVisible: (name: string) => {
      const item = records.get(name)
      return item ? virtual.isIndexVisible(item.index, { depth: item.depth }) : false
    },
    locateRecord: (name: string) => {
      const item = records.get(name)
      return item && virtual.startOf(item.index)
    },
    scrollToRecord: (name: string, options?: { keepVisible?: boolean; reveal?: boolean }) => {
      const item = records.get(name)
      if (!item) return
      // Mounted rows have measured geometry: reveal only the clipped portion. An
      // unmounted target uses the existing estimate/mount/measurement settling path.
      if (options?.reveal && port.current?.querySelector(`[data-index="${item.index}"]`))
        virtual.revealIndex(item.index, { depth: item.depth })
      else virtual.scrollToIndex(item.index, { depth: item.depth, ...options })
    },
  }
}

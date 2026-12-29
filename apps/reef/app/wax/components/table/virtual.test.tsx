/** @vitest-environment happy-dom */
import { act, render, renderHook, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import { GROUP_HEADING_HEIGHT_PX, HEADING_HEIGHT_PX } from './constants'
import { Container } from './container'
import { Group } from './group'
import { Head } from './head'
import { useVirtualRows } from './virtual'

const columns = [{ label: 'Name', width: 'fill' }] as const
const ROW = 40
const VIEWPORT = 200

/** A row's top in the scroll port: the head above the list, plus the rows above it. */
const top = (index: number) => HEADING_HEIGHT_PX.default + index * ROW

// The rows we jump to are offscreen, so their positions come from the estimate.
// Give only this table a viewport and enough scrollable height for the jumps.
function renderCatalog() {
  const count = 21
  render(
    <Container
      columns={columns}
      layout="scroll"
      ref={(table) => {
        if (table)
          Object.defineProperties(table, {
            clientHeight: { configurable: true, value: VIEWPORT },
            scrollHeight: { configurable: true, value: count * ROW },
          })
      }}
    >
      <Head />
      <Group label="Tools">{null}</Group>
    </Container>,
  )
  const table = screen.getByRole<HTMLDivElement>('table')
  const scrollRef = { current: table }
  const { result } = renderHook(() => useVirtualRows({ count, estimateSize: () => ROW, scrollRef }))
  return { table, virtual: result.current }
}

describe('Table virtual rows', () => {
  it('aligns a row below the pinned headings at its depth', async () => {
    const { table, virtual } = renderCatalog()
    await act(async () => virtual.scrollToIndex(10, { depth: 1 }))
    expect(table.scrollTop).toBe(
      top(10) - HEADING_HEIGHT_PX.default - GROUP_HEADING_HEIGHT_PX.default,
    )
    // A top-level heading sits under the head alone.
    await act(async () => virtual.scrollToIndex(7))
    expect(table.scrollTop).toBe(top(7) - HEADING_HEIGHT_PX.default)
  })

  it('reveals a row just above the horizontal scrollbar', async () => {
    const { table, virtual } = renderCatalog()
    await act(async () => virtual.revealIndex(6, { depth: 1 }))
    expect(table.scrollTop).toBe(top(7) - VIEWPORT)
    // With scroll padding at the port's foot, as a sideways-scrolling table's lane
    // sets, the row stops above the padding.
    const padding = 20
    table.style.scrollPaddingBottom = `${padding}px`
    await act(async () => virtual.revealIndex(6, { depth: 1 }))
    expect(table.scrollTop).toBe(top(7) - (VIEWPORT - padding))
  })

  // Catches: a table that pins its group headings over the only room a row has above the
  // lane at a sideways-scrolling table's foot, or a jump that still leaves room for
  // headings that scroll away with their rows.
  it('scrolls a row under the head alone once the lane leaves no room to pin headings', async () => {
    const { table, virtual } = renderCatalog()
    // The head, a heading and a row of the heading's height fit with 8 px to spare.
    const port = HEADING_HEIGHT_PX.default + 2 * GROUP_HEADING_HEIGHT_PX.default + 8
    Object.defineProperty(table, 'clientHeight', { get: () => port })
    await act(async () => virtual.scrollToIndex(10, { depth: 1 }))
    expect(table.scrollTop).toBe(
      top(10) - HEADING_HEIGHT_PX.default - GROUP_HEADING_HEIGHT_PX.default,
    )
    // The table starts to scroll sideways, and its lane takes 20 px of the foot.
    await act(async () => {
      table.style.scrollPaddingBottom = '20px'
      table.setAttribute('data-has-overflow-x', '')
    })
    await act(async () => virtual.scrollToIndex(10, { depth: 1 }))
    expect(table.scrollTop).toBe(top(10) - HEADING_HEIGHT_PX.default)
  })
})

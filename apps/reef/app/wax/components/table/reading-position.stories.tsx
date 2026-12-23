import type { Meta, StoryObj } from '@storybook/react-vite'
import { useEffect, useRef, useState } from 'react'
import { expect, userEvent, waitFor, within } from 'storybook/test'
import * as Button from '@/wax/components/button'
import { Body } from './body'
import { Cell } from './cell'
import { Container } from './container'
import { Head } from './head'
import { Row } from './row'
import { useVirtualRows, VirtualRows } from './virtual'

const meta: Meta = { title: 'Wax/Table/Reading restoration' }
export default meta
type Story = StoryObj

/** Concealment drops the virtual window; restoration has to remount and measure it. */
function ReconnectingTable({
  measureFirst = false,
  reading = true,
  sideways = false,
}: {
  measureFirst?: boolean
  /** Whether the table keeps a reading position. */
  reading?: boolean
  /** Too narrow for its column, so it scrolls sideways and has a lane at its foot. */
  sideways?: boolean
}) {
  const port = useRef<HTMLDivElement>(null)
  const [concealed, conceal] = useState(false)
  const [measuring, measure] = useState(false)
  const [grown, grow] = useState(false)
  const [selected, select] = useState<string>()
  const [refreshes, refresh] = useState(0)
  const [above, loadAbove] = useState(0)
  const rows = Array.from({ length: concealed ? 0 : 200 + above }, (_, index) => ({ index }))
  // The records that load above count down from -1, so the others keep their names.
  const record = (index: number) => index - above
  const virtual = useVirtualRows({
    count: rows.length,
    enabled: rows.length > 80,
    estimateSize: () => 33,
    getItemKey: (index) => `record-${record(index)}`,
    density: 'compact',
    scrollRef: port,
    overscan: 12,
  })
  useEffect(() => {
    if (!measuring) return
    const frame = requestAnimationFrame(() => measure(false))
    return () => cancelAnimationFrame(frame)
  }, [measuring])
  return (
    <>
      <Button.TextButton onClick={() => virtual.scrollToIndex(100)}>Read middle</Button.TextButton>
      <Button.TextButton onClick={() => conceal(true)}>Conceal records</Button.TextButton>
      <Button.TextButton
        onClick={() => {
          measure(measureFirst)
          conceal(false)
        }}
      >
        Restore records
      </Button.TextButton>
      <Button.TextButton onClick={() => grow(!grown)}>Resize record 100</Button.TextButton>
      <Button.TextButton onClick={() => select('record-104')}>Select record 104</Button.TextButton>
      <Button.TextButton onClick={() => select('record-108')}>Select record 108</Button.TextButton>
      <Button.TextButton onClick={() => refresh(refreshes + 1)}>Refresh records</Button.TextButton>
      <Button.TextButton onClick={() => loadAbove(above + 300)}>Load 300 above</Button.TextButton>
      <div style={{ display: 'flex', height: 200, width: sideways ? 300 : 500 }}>
        <Container
          ariaLabel="Reconnecting records"
          columns={[{ label: 'Record', width: sideways ? 400 : 'fill' }]}
          density="compact"
          layout="scroll"
          ref={port}
          readingKey={reading ? 'records' : undefined}
          readingPaused={concealed || measuring}
          revealRecord={selected}
          locateRecord={(key) => virtual.startOf(Number(key.replace('record-', '')) + above)}
        >
          <Head />
          <Body>
            <VirtualRows rows={rows} virtual={virtual}>
              {({ index }) => (
                <Row
                  key={index}
                  recordKey={`record-${record(index)}`}
                  data-index={index}
                  ref={virtual.measureRow}
                  style={{ height: grown && record(index) === 100 ? 64 : 32, minHeight: 32 }}
                >
                  <Cell>
                    Record {record(index)}
                    {refreshes > 0 && `, refresh ${refreshes}`}
                  </Cell>
                </Row>
              )}
            </VirtualRows>
          </Body>
        </Container>
      </div>
    </>
  )
}

const frame = () => new Promise<void>((resolve) => requestAnimationFrame(() => resolve()))
const frames = async (count: number) => {
  for (let index = 0; index < count; index++) await frame()
}
/** What the table's records measure, and a scroll as these stories make one. */
function measured(canvasElement: HTMLElement) {
  const canvas = within(canvasElement)
  const table = canvas.getByRole('table', { name: 'Reconnecting records' })
  const row = (index: number) =>
    table.querySelector<HTMLElement>(`[data-record-key="record-${index}"]`)
  const top = (index: number) =>
    row(index)!.getBoundingClientRect().top - table.getBoundingClientRect().top
  // Where the rows start to show: under the whole head, not only its cell.
  const heading = () =>
    canvas.getByRole('columnheader').closest('[role=rowgroup]')!.getBoundingClientRect().bottom -
    table.getBoundingClientRect().top
  const scrollBy = async (distance: number) => {
    table.scrollTop += distance
    table.dispatchEvent(new Event('scroll'))
    await frames(2)
  }
  return { canvas, table, row, top, heading, scrollBy }
}
/** The table scrolled to record 100, and what its records measure. */
async function readMiddle(canvasElement: HTMLElement) {
  const records = measured(canvasElement)
  await userEvent.click(records.canvas.getByRole('button', { name: 'Read middle' }))
  await waitFor(() => expect(records.row(100)).not.toBeNull())
  // `scrollToIndex` corrects where it landed over its next frames.
  await frames(6)
  return records
}
/**
 * Record 100, whole above the view, changes height by a render and by its own content.
 * The records in view must not move. It ends at the height it started with.
 */
async function resizeAbove({ canvas, row, top, heading }: ReturnType<typeof measured>) {
  // Record 100 is out of view whole; record 101 stays partly under the heading.
  await expect(top(100) + 32).toBeLessThan(heading())
  await expect(top(101) + 32).toBeGreaterThan(heading())
  const reading = [top(101), top(102)]
  const kept = async () => {
    await frames(6)
    await expect(Math.abs(top(101) - reading[0]!)).toBeLessThan(0.5)
    await expect(Math.abs(top(102) - reading[1]!)).toBeLessThan(0.5)
  }
  const resize = canvas.getByRole('button', { name: 'Resize record 100' })
  for (const height of [64, 32]) {
    await userEvent.click(resize)
    await waitFor(() => expect(row(100)!.getBoundingClientRect().height).toBe(height))
    await kept()
  }
  // Its content can also resize it with no render, as when an image loads.
  for (const height of [64, 32]) {
    row(100)!.style.height = `${height}px`
    await expect(row(100)!.getBoundingClientRect().height).toBe(height)
    await kept()
  }
}

async function reconnect(canvasElement: HTMLElement) {
  const canvas = within(canvasElement)
  const table = canvas.getByRole('table', { name: 'Reconnecting records' })
  await userEvent.click(canvas.getByRole('button', { name: 'Read middle' }))
  const row = () => table.querySelector<HTMLElement>('[data-record-key="record-100"]')!
  await waitFor(() => expect(row()).not.toBeNull())
  // Leave the row at a non-default offset, rather than merely asserting it reappears.
  await frame()
  await frame()
  table.scrollTop -= 9
  table.dispatchEvent(new Event('scroll'))
  await frame()
  const offset = () => row().getBoundingClientRect().top - table.getBoundingClientRect().top
  const before = offset()
  await userEvent.click(canvas.getByRole('button', { name: 'Conceal records' }))
  await waitFor(() => expect(table.querySelectorAll('[data-record-key]')).toHaveLength(0))
  await userEvent.click(canvas.getByRole('button', { name: 'Restore records' }))
  await waitFor(async () => {
    await expect(row()).not.toBeNull()
    await frame()
    await frame()
    await expect(Math.abs(offset() - before)).toBeLessThan(0.5)
  })
  // Once restoration settles, ordinary scrolling is not pulled back to the old anchor.
  table.scrollTop += 64
  table.dispatchEvent(new Event('scroll'))
  await frame()
  await frame()
  await expect(offset()).toBeLessThan(before - 50)
  // That scroll left record 100 whole above the view. After a real restoration too, its
  // change of height moves nothing you read.
  await resizeAbove(measured(canvasElement))
  // Scroll back, so the record that grows is in full view, under the one at the heading.
  table.scrollTop -= 64
  table.dispatchEvent(new Event('scroll'))
  await frame()
  await frame()
  const top = (index: number) =>
    table.querySelector(`[data-record-key="record-${index}"]`)!.getBoundingClientRect().top -
    table.getBoundingClientRect().top
  const [reading, resized, next] = [top(99), top(100), top(101)]
  const heading = canvas.getByRole('columnheader').getBoundingClientRect()
  await expect(resized).toBeGreaterThan(heading.bottom - table.getBoundingClientRect().top)
  await expect(next).toBeLessThan(table.clientHeight)
  await userEvent.click(canvas.getByRole('button', { name: 'Resize record 100' }))
  await waitFor(() => expect(row().getBoundingClientRect().height).toBe(64))
  await frame()
  await frame()
  // It grows down: what you read stays, and only the records under it move.
  await expect(Math.abs(top(99) - reading)).toBeLessThan(0.5)
  await expect(Math.abs(top(100) - resized)).toBeLessThan(0.5)
  await expect(Math.abs(top(101) - next - 32)).toBeLessThan(0.5)
  // Once it unmounts, only its measured height keeps the records after it in place.
  const place = () => top(115) + table.scrollTop
  const placed = place()
  table.scrollTop += 480
  table.dispatchEvent(new Event('scroll'))
  await waitFor(() => expect(row()).toBeNull())
  await frame()
  await frame()
  await expect(Math.abs(place() - placed)).toBeLessThan(0.5)
}

export const RestoreBeforeMeasurement: Story = {
  render: () => <ReconnectingTable />,
  play: ({ canvasElement }) => reconnect(canvasElement),
}
export const MeasureBeforeRestore: Story = {
  render: () => <ReconnectingTable measureFirst />,
  play: ({ canvasElement }) => reconnect(canvasElement),
}

/**
 * A record that changes height above what you read moves nothing you see: its change is
 * corrected once, whether a render or its own content resized it.
 */
export const GrowthAboveViewport: Story = {
  render: () => <ReconnectingTable />,
  play: async ({ canvasElement }) => {
    const records = await readMiddle(canvasElement)
    await records.scrollBy(55)
    await resizeAbove(records)
  },
}

/**
 * A table that keeps no reading position leaves the same change to its virtualizer, which
 * still corrects it.
 */
export const GrowthAboveViewportWithoutReadingPosition: Story = {
  render: () => <ReconnectingTable reading={false} />,
  play: async ({ canvasElement }) => {
    const records = await readMiddle(canvasElement)
    await records.scrollBy(55)
    await resizeAbove(records)
  },
}

/**
 * A long list can load above the record you read, more of it at once than the table mounts,
 * as an Activity trace opened on a late call does. That record stays where it is.
 */
export const LoadAboveKeepsReadingPlace: Story = {
  render: () => <ReconnectingTable />,
  play: async ({ canvasElement }) => {
    const { canvas, row, top, scrollBy } = await readMiddle(canvasElement)
    await scrollBy(9)
    const reading = top(102)
    for (const first of [-300, -600]) {
      await userEvent.click(canvas.getByRole('button', { name: 'Load 300 above' }))
      await waitFor(() => expect(row(102)).not.toBeNull())
      await frames(6)
      await expect(Math.abs(top(102) - reading)).toBeLessThan(0.5)
      // The records that loaded lie above it, out of the mounted window.
      await expect(row(first)).toBeNull()
    }
    // Once it is back, a scroll moves it as usual.
    await scrollBy(64)
    await frames(4)
    await expect(Math.abs(top(102) - (reading - 64))).toBeLessThan(0.5)
  },
}

/**
 * A refresh keeps the row you read where it is, also after you scroll away from the
 * selected record or leave it cut by an edge. Only a new selection reveals a record.
 */
export const RefreshKeepsReadingPlace: Story = {
  render: () => <ReconnectingTable />,
  play: async ({ canvasElement }) => {
    const { canvas, table, row, top, heading, scrollBy } = await readMiddle(canvasElement)
    await userEvent.click(canvas.getByRole('button', { name: 'Select record 104' }))
    await frames(2)
    let refreshes = 0
    const refreshed = async (first: number) => {
      const reading = top(first)
      const position = table.scrollTop
      await userEvent.click(canvas.getByRole('button', { name: 'Refresh records' }))
      refreshes++
      await waitFor(() =>
        expect(row(first)).toHaveTextContent(`Record ${first}, refresh ${refreshes}`),
      )
      await frames(6)
      await expect(Math.abs(top(first) - reading)).toBeLessThan(0.5)
      await expect(table.scrollTop).toBe(position)
    }
    // The selected record is in full view and a refresh leaves it there.
    await refreshed(100)
    // You scroll away from it: it is still mounted, whole above the view.
    await scrollBy(200)
    await expect(top(104) + 32).toBeLessThan(heading())
    await refreshed(107)
    // You leave it cut by the heading, then by the bottom edge. It stays cut.
    await scrollBy(top(104) - (heading() - 10))
    await frames(4)
    await expect(Math.abs(top(104) - (heading() - 10))).toBeLessThan(1)
    await refreshed(105)
    await scrollBy(top(104) + 32 - (table.clientHeight + 10))
    await frames(4)
    await expect(Math.abs(top(104) + 32 - (table.clientHeight + 10))).toBeLessThan(1)
    await refreshed(103)
    // A new selection is an intent to see that record: it comes into full view.
    await expect(top(108)).toBeGreaterThan(table.clientHeight)
    await userEvent.click(canvas.getByRole('button', { name: 'Select record 108' }))
    await waitFor(() => expect(top(108) + 32).toBeLessThanOrEqual(table.clientHeight + 0.5))
    await expect(top(108)).toBeGreaterThanOrEqual(heading() - 0.5)
    await refreshed(108)
  },
}

/**
 * In a table that scrolls sideways, a selected record under the lane at its foot is off
 * screen. A record that changes height above it keeps the rows you see in place, and
 * moves the hidden one.
 */
export const HiddenSelectionUnderTheLane: Story = {
  render: () => <ReconnectingTable sideways />,
  // Catches: a reading position that anchors on the selected record while the lane hides
  // it, so a change between that record and the rows you see moves those rows.
  play: async ({ canvasElement }) => {
    const { canvas, table, row, top, scrollBy } = await readMiddle(canvasElement)
    await waitFor(() => expect(table.scrollWidth).toBeGreaterThan(table.clientWidth))
    await userEvent.click(canvas.getByRole('button', { name: 'Select record 104' }))
    await frames(2)
    // You leave the selected record's top 10 px above the foot, under the lane.
    await scrollBy(top(104) - (table.clientHeight - 10))
    await frames(4)
    await expect(Math.abs(top(104) - (table.clientHeight - 10))).toBeLessThan(1)
    const [reading, hidden] = [top(100), top(104)]
    await userEvent.click(canvas.getByRole('button', { name: 'Resize record 100' }))
    await waitFor(() => expect(row(100)!.getBoundingClientRect().height).toBe(64))
    await frames(6)
    // Record 100 grows down by 32 px: it stays where you read it, and the records under it,
    // the selected one too, move down.
    await expect(Math.abs(top(100) - reading)).toBeLessThan(0.5)
    await expect(Math.abs(top(104) - hidden - 32)).toBeLessThan(0.5)
  },
}

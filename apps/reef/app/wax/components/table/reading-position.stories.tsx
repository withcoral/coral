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
function ReconnectingTable({ measureFirst = false }: { measureFirst?: boolean }) {
  const port = useRef<HTMLDivElement>(null)
  const [concealed, conceal] = useState(false)
  const [measuring, measure] = useState(false)
  const [grown, grow] = useState(false)
  const rows = Array.from({ length: concealed ? 0 : 200 }, (_, index) => ({ index }))
  const virtual = useVirtualRows({
    count: rows.length,
    enabled: rows.length > 80,
    estimateSize: () => 33,
    getItemKey: (index) => `record-${index}`,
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
      <Button.TextButton onClick={() => grow(!grown)}>Resize visible record</Button.TextButton>
      <div style={{ display: 'flex', height: 200, width: 500 }}>
        <Container
          ariaLabel="Reconnecting records"
          columns={[{ label: 'Record', width: 'fill' }]}
          density="compact"
          layout="scroll"
          ref={port}
          readingKey="records"
          readingPaused={concealed || measuring}
        >
          <Head />
          <Body>
            <VirtualRows rows={rows} virtual={virtual}>
              {({ index }) => (
                <Row
                  key={index}
                  recordKey={`record-${index}`}
                  data-index={index}
                  ref={virtual.measureRow}
                  style={{ height: grown && index === 100 ? 64 : 32, minHeight: 32 }}
                >
                  <Cell>Record {index}</Cell>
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
  await userEvent.click(canvas.getByRole('button', { name: 'Resize visible record' }))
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

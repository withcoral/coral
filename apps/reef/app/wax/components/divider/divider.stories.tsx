import { useState } from 'react'
import type { Meta, StoryObj } from '@storybook/react-vite'
import { expect, within } from 'storybook/test'
import { Typography } from '@/wax/components/typography'
import { drag } from '@/wax/storybook/browser'
import { Divider } from './divider'

function SplitExample() {
  const [percent, setPercent] = useState(50)
  return (
    <div style={{ height: 400, display: 'flex', flexDirection: 'column' }}>
      <div style={{ flexGrow: percent, flexBasis: 0 }}>
        <Typography.Body>Detail pane</Typography.Body>
      </div>
      <Divider
        label="Resize example panes"
        percent={percent}
        onResize={(delta) =>
          setPercent((current) => Math.min(85, Math.max(15, current + delta / 4)))
        }
      />
      <div style={{ flexGrow: 100 - percent, flexBasis: 0 }}>
        <Typography.Body>Source pane</Typography.Body>
      </div>
    </div>
  )
}
const meta = {
  title: 'Wax/Divider',
  component: SplitExample,
  parameters: { layout: 'padded' },
} satisfies Meta<typeof SplitExample>
export default meta
type Story = StoryObj<typeof meta>
export const HorizontalSplit: Story = {
  play: async ({ canvasElement }) => {
    const separator = within(canvasElement).getByRole('separator', { name: 'Resize example panes' })
    await expect(separator).toHaveAttribute('aria-orientation', 'horizontal')
    await expect(separator).toHaveAttribute('aria-valuenow', '50')
  },
}

export const DragWithoutTextSelection: Story = {
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const separator = canvas.getByRole('separator', { name: 'Resize example panes' })
    const box = separator.getBoundingClientRect()
    const target = canvas.getByText('Source pane').getBoundingClientRect()
    const selection = canvasElement.ownerDocument.getSelection()!
    selection.removeAllRanges()
    expect(getComputedStyle(separator).userSelect).toBe('none')
    if (
      !(await drag(
        { x: box.left + box.width / 2, y: box.top + box.height / 2 },
        { x: target.left + 50, y: target.top + target.height / 2 },
      ))
    )
      return
    expect(separator.getAttribute('aria-valuenow')).not.toBe('50')
    expect(selection.toString()).toBe('')
    await expect(separator).toHaveFocus()
    const moved = canvas.getByText('Source pane').getBoundingClientRect()
    await drag(
      { x: moved.left + 1, y: moved.top + moved.height / 2 },
      { x: moved.left + 70, y: moved.top + moved.height / 2 },
    )
    expect(selection.toString()).not.toBe('')
    selection.removeAllRanges()
  },
}

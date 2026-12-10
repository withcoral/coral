import type { Meta, StoryObj } from '@storybook/react-vite'

import { ProgressBar } from './progress-bar'

const meta = {
  component: ProgressBar,
  tags: ['autodocs'],
  title: 'Wax/ProgressBar',
  args: {
    label: 'Included executions used',
    max: 25000,
    value: 12500,
  },
} satisfies Meta<typeof ProgressBar>

export default meta
type Story = StoryObj<typeof meta>

export const Default: Story = {
  render: (args) => (
    <div style={{ maxWidth: 480 }}>
      <ProgressBar {...args} />
    </div>
  ),
}

export const OverAllowance: Story = {
  args: {
    max: 100000,
    tone: 'warning',
    value: 108500,
  },
  render: (args) => (
    <div style={{ maxWidth: 480 }}>
      <ProgressBar {...args} />
    </div>
  ),
}

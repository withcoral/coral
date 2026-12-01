import type { Meta, StoryObj } from '@storybook/react-vite'
import { expect, waitFor, within } from 'storybook/test'
import { TimeBreakdown } from './time-breakdown'

const meta = {
  title: 'Activity/Time breakdown',
  component: TimeBreakdown,
  args: {
    root: 'example',
    taskTools: true,
    announced: false,
    summary: {
      state: 'ready',
      total: 12_000,
      programs: 3_000,
      discovery: 160,
      calls: 2_160,
      waiting: 80,
      agentModel: 6_600,
      ongoing: false,
      unknownEnds: 0,
    },
  },
} satisfies Meta<typeof TimeBreakdown>
export default meta
type Story = StoryObj<typeof meta>

export const Ready: Story = {
  play: async ({ canvasElement, userEvent }) => {
    const canvas = within(canvasElement)
    const ring = canvas.getByRole('button', { name: 'Programs · 3.16s · 26%' })
    await userEvent.hover(ring.querySelector('span')!)
    await waitFor(() =>
      expect(within(document.body).getByText('Programs · 3.16s · 26%')).toBeVisible(),
    )
    await userEvent.unhover(ring.querySelector('span')!)
    await userEvent.tab()
    await expect(ring).toHaveFocus()
    await waitFor(() =>
      expect(within(document.body).getByText('Programs · 3.16s · 26%')).toBeVisible(),
    )
    await userEvent.keyboard('{Escape}')
    await userEvent.pointer({ keys: '[TouchA]', target: ring.querySelector('span')! })
    await waitFor(() =>
      expect(within(document.body).getByText('Programs · 3.16s · 26%')).toBeVisible(),
    )
    await userEvent.keyboard('{Escape}')
    await userEvent.click(canvas.getByRole('button', { name: 'About Outside Coral' }))
    const explanation = await within(document.body).findByRole('dialog', {
      name: 'About Outside Coral',
    })
    await waitFor(() => expect(explanation).toBeVisible())
    expect(explanation).toHaveTextContent(
      'Time waiting before calls start, or with no recorded Coral activity.',
    )
    expect(explanation).toHaveTextContent(
      'This can include approvals, agent or client work, network delays, or idle time.',
    )
  },
}
export const Loading: Story = { args: { summary: { state: 'loading' } } }
export const Failed: Story = { args: { summary: { state: 'failed' } } }
export const Unavailable: Story = { args: { summary: { state: 'unavailable' } } }
export const Zero: Story = {
  args: {
    summary: {
      state: 'ready',
      total: 0,
      programs: 0,
      discovery: 0,
      calls: 0,
      waiting: 0,
      agentModel: 0,
      ongoing: false,
      unknownEnds: 0,
    },
  },
}
export const Ongoing: Story = {
  args: { summary: { ...meta.args.summary, ongoing: true, unknownEnds: 1 } },
}
export const SinglePart: Story = {
  args: {
    summary: {
      ...meta.args.summary,
      programs: 0,
      discovery: 0,
      waiting: 0,
      agentModel: 0,
      calls: 12_000,
    },
  },
}

import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub } from 'react-router'
import { expect, fn, within } from 'storybook/test'
import { NotificationsPage } from './notifications-page'

const meta = {
  title: 'Reef/Notifications',
  component: NotificationsPage,
  parameters: { layout: 'fullscreen' },
  decorators: [
    (Story) => {
      const Stub = createRoutesStub([{ path: '*', Component: Story }])
      return <Stub />
    },
  ],
  args: { enabled: false, blocked: false, onChoose: fn(), onTest: fn() },
} satisfies Meta<typeof NotificationsPage>
export default meta
type Story = StoryObj<typeof meta>

export const Off: Story = {}
export const On: Story = { args: { enabled: true } }

export const Sending: Story = {
  args: { enabled: true, status: 'test' },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByRole('button', { name: 'Send a test' })).toHaveAttribute(
      'aria-busy',
      'true',
    )
    await expect(canvas.getByRole('switch')).toHaveAttribute('aria-disabled', 'true')
  },
}

export const Accepted: Story = {
  args: { enabled: true, status: 'accepted' },
  play: async ({ canvasElement }) => {
    await expect(
      within(canvasElement).getByText('Test notification accepted by the push service.'),
    ).toBeVisible()
  },
}

export const Blocked: Story = {
  args: { blocked: true },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(
      canvas.getByRole('switch', { name: 'Notifications in this browser' }),
    ).toHaveAttribute('aria-disabled', 'true')
    await expect(canvas.getByRole('status')).toHaveTextContent(
      'Allow notifications in your browser settings.',
    )
  },
}

export const Unavailable: Story = {
  args: { unavailable: 'This browser does not support notifications.' },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.queryByRole('switch')).toBeNull()
    await expect(canvas.getByText('This browser does not support notifications.')).toBeVisible()
  },
}

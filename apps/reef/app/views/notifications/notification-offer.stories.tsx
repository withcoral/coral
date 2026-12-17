import type { Meta, StoryObj } from '@storybook/react-vite'
import { expect, fn, within } from 'storybook/test'
import { NotificationOfferBar } from './notification-offer'

const meta = {
  title: 'Reef/Notifications/Offer',
  component: NotificationOfferBar,
  parameters: { layout: 'fullscreen' },
  args: { onTurnOn: fn(), onDismiss: fn() },
} satisfies Meta<typeof NotificationOfferBar>
export default meta
type Story = StoryObj<typeof meta>

export const Offer: Story = {
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByRole('status')).toHaveTextContent(
      'Get a notification when a request needs you.',
    )
  },
}

import type { Meta, StoryObj } from '@storybook/react-vite'
import { expect, fn, userEvent, within } from 'storybook/test'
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
  play: async ({ args, canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByRole('status')).toHaveTextContent(
      'Get a notification when a request needs you.',
    )
    await userEvent.click(canvas.getByRole('button', { name: 'Not now' }))
    await expect(args.onDismiss).toHaveBeenCalledOnce()
    await expect(args.onTurnOn).not.toHaveBeenCalled()
  },
}

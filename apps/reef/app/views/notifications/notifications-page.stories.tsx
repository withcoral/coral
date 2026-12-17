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
    const canvas = within(canvasElement)
    const result = canvas
      .getAllByRole('status')
      .find((status) => status.textContent?.includes('push service'))
    await expect(result).toHaveTextContent('The push service accepted your test notification.')
    // A page cannot see that the system blocks the browser, so it says where to look.
    await expect(result).toHaveTextContent(
      'If you see no notification, allow notifications for your browser in your system settings.',
    )
    await expect(result).toBeVisible()
    await expect(result).toAppearBefore(canvas.getByRole('switch'))
  },
}

export const Failed: Story = {
  args: { enabled: true, error: 'Cannot confirm the test result.' },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const result = canvas.getByRole('alert')
    await expect(result).toHaveTextContent('Cannot confirm the test result.')
    await expect(result).toBeVisible()
    await expect(result).toAppearBefore(canvas.getByRole('switch'))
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
  args: { unavailable: 'This browser does not support Web Push.' },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.queryByRole('switch')).toBeNull()
    await expect(canvas.getByText('This browser does not support Web Push.')).toBeVisible()
  },
}

export const BeforeHomeScreen: Story = {
  args: {
    unavailable: 'Add Coral to your Home Screen to get notifications.',
    homeScreenGuide: true,
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.queryByRole('switch')).toBeNull()
    const guide = canvas.getByRole('list', { name: 'Add Coral to your Home Screen' })
    await expect(
      within(guide)
        .getAllByRole('listitem')
        .map((step) => step.textContent),
    ).toEqual([
      'Tap Share.',
      'Tap Add to Home Screen.',
      'Open Coral from the Home Screen.',
      'Turn on notifications there.',
    ])
  },
}

export const OldIos: Story = {
  args: { unavailable: 'You need iOS or iPadOS 16.4 or later to get notifications.' },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.queryByRole('list', { name: 'Add Coral to your Home Screen' })).toBeNull()
    await expect(
      canvas.getByText('You need iOS or iPadOS 16.4 or later to get notifications.'),
    ).toBeVisible()
  },
}

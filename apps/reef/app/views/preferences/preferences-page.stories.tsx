import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub } from 'react-router'
import { expect, fn, within } from 'storybook/test'
import { PreferencesPage } from './preferences-page'

const meta = {
  title: 'Reef/Settings/Preferences',
  component: PreferencesPage,
  parameters: { layout: 'fullscreen' },
  decorators: [
    (Story) => {
      const Stub = createRoutesStub([{ path: '*', Component: Story }])
      return <Stub />
    },
  ],
  args: { enabled: false, blocked: false, onChoose: fn(), onTest: fn() },
} satisfies Meta<typeof PreferencesPage>
export default meta
type Story = StoryObj<typeof meta>

// Each group keeps the title, description and docs link it had as a page of its own.
export const Off: Story = {
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByRole('heading', { level: 1, name: 'Preferences' })).toBeVisible()
    const appearance = canvas.getByRole('region', { name: 'Appearance' })
    const notifications = canvas.getByRole('region', { name: 'Notifications' })
    await expect(appearance).toAppearBefore(notifications)
    await expect(
      within(appearance).getByRole('heading', { level: 2, name: 'Appearance' }),
    ).toBeVisible()
    await expect(within(appearance).getByRole('heading', { level: 3, name: 'Theme' })).toBeVisible()
    await expect(within(notifications).getByRole('link', { name: 'Learn more' })).toHaveAttribute(
      'href',
      'https://withcoral.com/docs/guides/notifications',
    )
    await expect(notifications).toHaveAttribute('id', 'notifications')
  },
}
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

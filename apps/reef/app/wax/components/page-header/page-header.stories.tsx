import type { Meta, StoryObj } from '@storybook/react-vite'
import { expect, within } from 'storybook/test'

import { Button } from '@/wax/components'

import { PageHeader } from './index'

const meta = {
  title: 'Components/PageHeader',
  component: PageHeader,
  args: {
    title: 'Secret stores',
    description: 'Choose which workspaces can read from each secret store.',
    link: { href: 'https://example.com/docs', label: 'Learn more' },
  },
} satisfies Meta<typeof PageHeader>
export default meta
type Story = StoryObj<typeof meta>

export const WithDocs: Story = {
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByRole('heading', { level: 1, name: 'Secret stores' })).toBeVisible()
    const docs = canvas.getByRole('link', { name: 'Learn more' })
    await expect(docs).toHaveAttribute('target', '_blank')
    // The link ends the description, so a reader meets it after the text it explains.
    await expect(canvas.getByText(/Choose which workspaces/)).toContainElement(docs)
  },
}

export const WithoutDocs: Story = {
  args: { title: 'General', description: 'Manage your Coral Cloud organization.', link: undefined },
}

export const WithActions: Story = {
  args: {
    actions: (
      <Button.Container>
        <Button.Icon name="Plus" />
        <Button.Text>Invite</Button.Text>
      </Button.Container>
    ),
  },
}

// A group of settings on a page that gathers several keeps its own docs link.
export const Group: Story = {
  args: {
    level: 2,
    title: 'Notifications',
    description: 'Get notified when you need to approve a request or connect an account.',
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByRole('heading', { level: 2, name: 'Notifications' })).toBeVisible()
    await expect(canvas.queryByRole('heading', { level: 1 })).toBeNull()
    await expect(canvas.getByRole('link', { name: 'Learn more' })).toBeVisible()
  },
}

export const LongDescription: Story = {
  args: {
    description:
      'Choose which workspaces can read from each secret store. A workspace reads only the secrets that its providers name, and only while the store is in config.toml.',
  },
}

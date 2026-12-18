import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub } from 'react-router'
import { expect, within } from 'storybook/test'
import { Section } from '@/views/management/layout'
import { Switch } from '@/wax/components/inputs/switch'
import { SettingsPage, SettingsSections } from './settings-page'

const meta = {
  title: 'Reef/Settings/SettingsPage',
  component: SettingsPage,
  parameters: { layout: 'fullscreen' },
  decorators: [
    (Story) => {
      const Stub = createRoutesStub([
        {
          path: '*',
          Component: () => (
            <div style={{ height: '100vh' }}>
              <Story />
            </div>
          ),
        },
      ])
      return <Stub />
    },
  ],
  args: {
    title: 'Usage data',
    description: 'Choose whether Coral sends anonymous usage data.',
    docsUrl: 'https://example.com/docs',
    children: (
      <SettingsSections>
        <Section
          title="Share anonymous usage data"
          description="This applies to the whole organization."
          actions={
            <Switch aria-label="Share anonymous usage data" checked onCheckedChange={() => {}} />
          }
        />
        <Section title="What Coral sent last" description="Coral has not sent a report." />
      </SettingsSections>
    ),
  },
} satisfies Meta<typeof SettingsPage>
export default meta
type Story = StoryObj<typeof meta>

export const WithDocs: Story = {
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    // The page's heading names it; the top bar repeats nothing.
    await expect(canvas.getByRole('heading', { level: 1, name: 'Usage data' })).toBeVisible()
    await expect(canvas.queryByRole('navigation', { name: 'breadcrumb' })).toBeNull()
    await expect(canvas.getByRole('link', { name: 'Learn more' })).toHaveAttribute(
      'target',
      '_blank',
    )
  },
}

export const WithoutDocs: Story = {
  args: {
    title: 'General',
    description: 'Manage your Coral Cloud organization.',
    docsUrl: undefined,
  },
  play: async ({ canvasElement }) => {
    await expect(within(canvasElement).queryByRole('link', { name: 'Learn more' })).toBeNull()
  },
}

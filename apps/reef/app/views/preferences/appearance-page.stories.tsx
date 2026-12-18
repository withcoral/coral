import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub } from 'react-router'
import { AppearancePage } from './appearance-page'

const meta = {
  title: 'Reef/Settings/Appearance',
  component: AppearancePage,
  parameters: { layout: 'fullscreen' },
  decorators: [
    (Story) => {
      const Stub = createRoutesStub([{ path: '*', Component: Story }])
      return <Stub />
    },
  ],
} satisfies Meta<typeof AppearancePage>
export default meta
type Story = StoryObj<typeof meta>

export const Default: Story = {}

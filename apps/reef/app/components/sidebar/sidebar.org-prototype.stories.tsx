// PROTOTYPE: options for showing the organization in the sidebar. Throwaway;
// do not merge. Each option has an expanded, a collapsed and an open-menu story.
import type { Meta, StoryObj } from '@storybook/react-vite'
import { userEvent } from 'storybook/test'
import base from './sidebar.stories'

const meta = {
  ...base,
  title: 'Components/Sidebar/Org prototype',
  args: {
    ...base.args,
    organizationName: 'Acme Robotics',
    cloudManaged: true,
    organizationOwner: true,
    consoleUrl: 'https://console.coral.example',
  },
} satisfies Meta<typeof base.component>
export default meta
type Story = StoryObj<typeof meta>

const open =
  (name: RegExp): Story['play'] =>
  async ({ canvas }) => {
    await userEvent.click(canvas.getByRole('button', { name }))
  }
const account = open(/^Open account menu/)
const workspace = open(/Workspace: /)
const org = open(/^Organization: /)

export const CurrentExpanded: Story = { args: { prototypeOrg: 'current' } }
export const CurrentCollapsed: Story = {
  args: { prototypeOrg: 'current', initialIsMinimized: true },
}
export const CurrentAccountMenu: Story = { args: { prototypeOrg: 'current' }, play: account }

export const LockupExpanded: Story = { args: { prototypeOrg: 'lockup' } }
export const LockupCollapsed: Story = { args: { prototypeOrg: 'lockup', initialIsMinimized: true } }
export const LockupAccountMenu: Story = { args: { prototypeOrg: 'lockup' }, play: account }

export const MenuExpanded: Story = { args: { prototypeOrg: 'menu' } }
export const MenuCollapsed: Story = { args: { prototypeOrg: 'menu', initialIsMinimized: true } }
export const MenuOpen: Story = { args: { prototypeOrg: 'menu' }, play: org }

export const StackedExpanded: Story = { args: { prototypeOrg: 'stacked' } }
export const StackedCollapsed: Story = {
  args: { prototypeOrg: 'stacked', initialIsMinimized: true },
}
export const StackedOpen: Story = { args: { prototypeOrg: 'stacked' }, play: workspace }

export const AccountExpanded: Story = { args: { prototypeOrg: 'account' } }
export const AccountCollapsed: Story = {
  args: { prototypeOrg: 'account', initialIsMinimized: true },
}
export const AccountOpen: Story = { args: { prototypeOrg: 'account' }, play: account }

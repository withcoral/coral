import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub } from 'react-router'
import { userEvent, within } from 'storybook/test'
import { MemberWorkspacesPage } from './member-workspaces-page'
import type { MemberWorkspaceView } from './types'

const workspace = (
  id: string,
  displayName: string,
  role: MemberWorkspaceView['role'],
  state: MemberWorkspaceView['state'] = 'active',
): MemberWorkspaceView => ({
  name: `workspaces/${id}`,
  displayName,
  path: state === 'archived' ? `/workspaces/${id}/activity` : `/workspaces/${id}`,
  state,
  role,
  etag: 'etag',
})

const meta = {
  title: 'Reef/Settings/Your workspaces',
  component: MemberWorkspacesPage,
  parameters: { layout: 'fullscreen', chromatic: { viewports: [390, 1280] } },
  decorators: [
    (Story) => {
      const Stub = createRoutesStub([{ path: '*', Component: Story }])
      return <Stub initialEntries={['/settings/workspaces']} />
    },
  ],
  args: {
    workspaces: [
      workspace('ops', 'Operations team', 'owner'),
      workspace('research', 'Research', 'member'),
      workspace('support', 'Support escalations', 'owner'),
      workspace('old', 'Old operations', 'owner', 'archived'),
    ],
    form: { csrf: 'storybook', requestId: 'storybook' },
  },
} satisfies Meta<typeof MemberWorkspacesPage>
export default meta
type Story = StoryObj<typeof meta>

export const Default: Story = {}
export const NoWorkspaces: Story = { args: { workspaces: [] } }

const openRow =
  (name: string, command?: string): Story['play'] =>
  async ({ canvas, canvasElement }) => {
    await userEvent.click(canvas.getByRole('button', { name: `Actions for ${name}` }))
    if (!command) return
    const body = within(canvasElement.ownerDocument.body)
    await userEvent.click(await body.findByRole('menuitem', { name: command }))
    await body.findByRole('dialog', { name: command })
  }
export const RowActions: Story = { play: openRow('Operations team') }
export const ArchiveWorkspace: Story = { play: openRow('Operations team', 'Archive workspace') }
export const RestoreWorkspace: Story = { play: openRow('Old operations', 'Restore workspace') }

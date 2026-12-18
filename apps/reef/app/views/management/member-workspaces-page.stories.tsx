import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub } from 'react-router'
import { userEvent, within } from 'storybook/test'
import { MemberWorkspacesPage } from './member-workspaces-page'
import type { MemberWorkspaceView, OwnerView } from './types'

const person = (id: string, name: string, enabled = true): OwnerView => ({
  user: `users/${id}`,
  profile: { user: `users/${id}`, name, email: `${id}@example.com`, local: false },
  enabled,
})
const you = person('alex', 'Alex Morgan')
const jordan = person('jordan', 'Jordan Lee')
const sam = person('sam', 'Sam Patel', false)

const workspace = (
  id: string,
  displayName: string,
  owners: OwnerView[],
  state: MemberWorkspaceView['state'] = 'active',
): MemberWorkspaceView => ({
  name: `workspaces/${id}`,
  displayName,
  path: state === 'archived' ? `/workspaces/${id}/activity` : `/workspaces/${id}`,
  state,
  role: owners.includes(you) ? 'owner' : 'member',
  etag: 'etag',
  owners,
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
      workspace('ops', 'Operations team', [you, jordan]),
      workspace('research', 'Research', [jordan]),
      workspace('support', 'Support escalations', [you]),
      workspace('old', 'Old operations', [you], 'archived'),
      // Archived and only yours to read: its owners are who can restore it.
      workspace('pilot', 'Pilot', [jordan, sam], 'archived'),
    ],
    currentUser: you.user,
    people: true,
    organizationOwner: false,
    form: { csrf: 'storybook', requestId: 'storybook' },
  },
} satisfies Meta<typeof MemberWorkspacesPage>
export default meta
type Story = StoryObj<typeof meta>

export const Default: Story = {}
// An organization owner learns where every workspace is.
export const OrganizationOwner: Story = { args: { organizationOwner: true } }
// One person owns every workspace, so the page shows no owners.
export const LocalDeployment: Story = {
  args: {
    people: false,
    workspaces: [
      workspace('ops', 'Operations team', []),
      workspace('old', 'Old operations', [], 'archived'),
    ].map((w) => ({ ...w, role: 'owner' })),
  },
}
export const NoWorkspaces: Story = { args: { workspaces: [] } }
export const CreateWorkspace: Story = {
  ...NoWorkspaces,
  play: async ({ canvas, canvasElement }) => {
    await userEvent.click(canvas.getByRole('button', { name: 'Create workspace' }))
    await within(canvasElement.ownerDocument.body).findByRole('dialog', {
      name: 'Create workspace',
    })
  },
}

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

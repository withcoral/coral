import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub } from 'react-router'
import { userEvent, within } from 'storybook/test'
import { AppFrame } from '@/wax/components/app-frame'
import { PageLayout } from '@/wax/components/page-layout'
import { Typography } from '@/wax/components/typography'
import { Sidebar } from './sidebar'

const meta = {
  component: Sidebar,
  decorators: [
    (Story, context) => {
      const Stub = createRoutesStub([{ path: '*', Component: Story }])
      return <Stub initialEntries={[context.parameters.initialEntry ?? '/workspaces/demo']} />
    },
  ],
  parameters: { layout: 'fullscreen' },
  render: (args) => (
    <AppFrame navigation={<Sidebar {...args} />}>
      <PageLayout breadcrumbs={[{ id: 'overview', type: 'text', text: 'Overview' }]}>
        <Typography.Body>Workspace overview</Typography.Body>
      </PageLayout>
    </AppFrame>
  ),
  args: {
    auth: { mode: 'required', csrfToken: 'storybook' },
    userName: 'Alex Morgan',
    initialIsMinimized: false,
    workspace: {
      path: '/workspaces/demo',
      displayName: 'Operations team',
      effectiveRole: 'owner',
      mcpEndpoint: 'https://coral.example.com/mcp',
      etag: 'etag',
      state: 'active',
    },
    workspaces: [
      {
        displayName: 'Operations team',
        path: '/workspaces/demo',
        effectiveRole: 'owner',
        mcpEndpoint: 'https://coral.example.com/mcp',
        etag: 'etag',
        state: 'active',
      },
      {
        displayName: 'Research',
        path: '/workspaces/research',
        effectiveRole: 'member',
        mcpEndpoint: 'https://coral.example.com/mcp',
        etag: 'etag',
        state: 'active',
      },
    ],
    form: { csrf: 'storybook', requestId: 'storybook' },
  },
  title: 'Components/Sidebar',
} satisfies Meta<typeof Sidebar>
export default meta
type Story = StoryObj<typeof meta>
export const Owner: Story = {}
export const Activity: Story = {
  parameters: { initialEntry: '/workspaces/demo/activity' },
}
// The current Workspace shows each count on its page; the switcher the total of the others.
export const ActionCount: Story = {
  ...Activity,
  args: {
    actionCounts: {
      '/workspaces/demo': { total: '5', approvals: '3', connections: '2' },
      '/workspaces/research': { total: '12', approvals: '12', connections: '0' },
    },
  },
}
export const LargeActionCount: Story = {
  ...Activity,
  args: {
    actionCounts: {
      '/workspaces/demo': { total: '1000', approvals: '1000', connections: '0' },
      '/workspaces/research': { total: '0', approvals: '0', connections: '0' },
    },
  },
}
export const CollapsedActionCount: Story = {
  ...ActionCount,
  args: { ...ActionCount.args, initialIsMinimized: true },
}
export const Collapsed: Story = { args: { initialIsMinimized: true } }
/** Opens the menu of the sidebar button named `button`, and fails if no menu opens. */
const openMenu =
  (button: RegExp): NonNullable<Story['play']> =>
  async ({ canvas, canvasElement }) => {
    await userEvent.click(canvas.getByRole('button', { name: button }))
    await within(canvasElement.ownerDocument.body).findByRole('menu')
  }
const openSwitcher = openMenu(/^Workspace: /)
/** Managed Cloud names the organization in place of Coral's brand. */
export const CloudOrganization: Story = { args: { organizationName: 'acme', cloudManaged: true } }
export const CollapsedCloudOrganization: Story = {
  args: { ...CloudOrganization.args, initialIsMinimized: true },
}
const openOrganizationMenu = openMenu(/^Organization: /)
/** An owner's organization menu opens its settings, members and billing, and other organizations. */
export const CloudOrganizationMenu: Story = {
  args: {
    ...CloudOrganization.args,
    organizationOwner: true,
    consoleUrl: 'https://console.withcoral.com',
  },
  play: openOrganizationMenu,
}
export const CollapsedCloudOrganizationMenu: Story = {
  args: { ...CloudOrganizationMenu.args, initialIsMinimized: true },
  play: openOrganizationMenu,
}
// A member may open none of the organization's pages, only another organization.
export const CloudMemberOrganizationMenu: Story = {
  args: { ...CloudOrganization.args, consoleUrl: 'https://console.withcoral.com' },
  play: openOrganizationMenu,
}
export const Switcher: Story = { play: openSwitcher }
// Each other Workspace shows its own count in the menu.
export const SwitcherActionCount: Story = { ...ActionCount, play: openSwitcher }
export const CollapsedSwitcher: Story = { ...Collapsed, play: openSwitcher }
export const CollapsedManyWorkspaces: Story = {
  args: {
    initialIsMinimized: true,
    workspaces: [
      'Operations team',
      'Research',
      'Growth experiments',
      'Customer support',
      'Finance',
      'Data platform',
      'Security review',
    ].map((displayName, i) => ({
      displayName,
      path: i === 0 ? '/workspaces/demo' : `/workspaces/w${i}`,
      effectiveRole: 'owner',
      mcpEndpoint: 'https://coral.example.com/mcp',
      etag: 'etag',
      state: 'active',
    })),
  },
  parameters: { initialEntry: '/workspaces/demo/tools' },
}
const manyWorkspaces = Array.from({ length: 24 }, (_, i) => ({
  displayName: i === 0 ? 'Operations team' : `Workspace ${i + 1}`,
  path: i === 0 ? '/workspaces/demo' : `/workspaces/w${i}`,
  effectiveRole: 'owner',
  mcpEndpoint: 'https://coral.example.com/mcp',
  etag: 'etag',
  state: 'active',
}))
// The menu lists five workspaces. The rest sit in a submenu.
export const ManyWorkspaces: Story = {
  play: openSwitcher,
  args: { workspaces: manyWorkspaces },
  parameters: { initialEntry: '/workspaces/demo/tools' },
}
// The submenu is no taller than its bound, and scrolls.
export const ManyWorkspacesMore: Story = {
  ...ManyWorkspaces,
  play: async (context) => {
    await openSwitcher(context)
    const body = within(context.canvasElement.ownerDocument.body)
    await userEvent.hover(await body.findByRole('menuitem', { name: /^And 19 more workspaces/ }))
    await body.findByRole('group', { name: 'More workspaces' })
  },
}
// A current workspace past the first five takes the fifth row. The submenu's
// trigger counts the pending actions of the workspaces it holds.
export const ManyWorkspacesCurrentLater: Story = {
  play: openSwitcher,
  args: {
    workspaces: manyWorkspaces,
    workspace: manyWorkspaces[12],
    actionCounts: {
      '/workspaces/w2': { total: '1', approvals: '1', connections: '0' },
      '/workspaces/w20': { total: '3', approvals: '2', connections: '1' },
    },
  },
  parameters: { initialEntry: '/workspaces/w12/tools' },
}
export const LocalUser: Story = {
  args: { auth: { mode: 'disabled' }, userName: undefined },
}
export const MissingProfile: Story = { args: { userName: undefined } }
export const EmailFallback: Story = { args: { userName: 'alex.morgan@example.com' } }
const openAccountMenu = openMenu(/^Open account menu/)
export const LongUserName: Story = {
  args: { userName: 'Alexandra Morgan with a name long enough to truncate' },
}
// An organization owner's menu holds Settings.
export const AccountMenu: Story = { args: { organizationOwner: true }, play: openAccountMenu }
export const CollapsedAccountMenu: Story = {
  args: { ...Collapsed.args, organizationOwner: true },
  play: openAccountMenu,
}
// The local user always owns the organization, and never sees an external console link.
export const LocalAccountMenu: Story = {
  args: {
    ...LocalUser.args,
    consoleUrl: 'https://console.withcoral.com',
    organizationOwner: true,
  },
  play: openAccountMenu,
}
// A member's menu has no Settings: Coral refuses them the organization's pages.
export const MemberAccountMenu: Story = { play: openAccountMenu }
// Built-in Sign-in adds Profile to every signed-in person's account menu.
export const BuiltInAccountMenu: Story = {
  args: { builtInSignIn: true, organizationOwner: true },
  play: openAccountMenu,
}
export const BuiltInMemberAccountMenu: Story = {
  args: { builtInSignIn: true },
  play: openAccountMenu,
}
export const ConsoleAccountMenu: Story = {
  args: { consoleUrl: 'https://console.withcoral.com', organizationOwner: true },
  play: openAccountMenu,
}
export const ConsoleMemberAccountMenu: Story = {
  args: { consoleUrl: 'https://console.withcoral.com' },
  play: openAccountMenu,
}
export const HelpMenu: Story = {
  play: async ({ canvas }) => {
    await userEvent.click(canvas.getByRole('button', { name: 'Help and feedback' }))
  },
}
export const Member: Story = {
  args: {
    workspace: {
      path: '/workspaces/demo',
      displayName: 'Operations team',
      effectiveRole: 'member',
      mcpEndpoint: 'https://coral.example.com/mcp',
      etag: 'etag',
      state: 'active',
    },
  },
}
export const LongWorkspaceName: Story = {
  args: {
    workspace: {
      path: '/workspaces/demo',
      displayName: 'A Workspace with a display name long enough to truncate',
      effectiveRole: 'owner',
      mcpEndpoint: 'https://coral.example.com/mcp',
      etag: 'etag',
      state: 'active',
    },
  },
}
export const NoWorkspace: Story = {
  args: { workspace: undefined },
  parameters: { initialEntry: '/' },
}
export const Agents: Story = { parameters: { initialEntry: '/workspaces/demo/agents' } }
// A provider's own pages keep its resource path, and still mark Tools.
export const ToolsOnProviderPage: Story = {
  parameters: { initialEntry: '/workspaces/demo/providers/github/settings' },
}
const archivedWorkspace = {
  path: '/workspaces/archived',
  displayName: 'Archived workspace',
  effectiveRole: 'owner',
  mcpEndpoint: '',
  etag: 'etag',
  state: 'archived',
}
// An open archived workspace shows the archive's icon and only its Activity.
// The switcher does not list it: it lists the workspaces you can work in.
export const ArchivedWorkspace: Story = {
  args: { workspace: archivedWorkspace },
  parameters: { initialEntry: '/workspaces/archived/activity' },
}
export const ArchivedWorkspaceSwitcher: Story = { ...ArchivedWorkspace, play: openSwitcher }
export const CollapsedArchivedWorkspace: Story = {
  ...ArchivedWorkspace,
  args: { ...ArchivedWorkspace.args, initialIsMinimized: true },
}
// In the organization's settings their nav takes the place of the switcher and the pages.
export const OrganizationSettings: Story = {
  args: { area: 'settings', organizationOwner: true, workspace: undefined },
  parameters: { initialEntry: '/organization/members' },
}
export const CollapsedOrganizationSettings: Story = {
  ...OrganizationSettings,
  args: { ...OrganizationSettings.args, initialIsMinimized: true },
}
export const CreateWorkspace: Story = {
  play: async (context) => {
    await openSwitcher(context)
    const body = within(context.canvasElement.ownerDocument.body)
    await userEvent.click(await body.findByRole('menuitem', { name: 'Create workspace' }))
    await body.findByRole('dialog', { name: 'Create workspace' })
  },
}
const newerRelease = {
  version: '1.3.0',
  notesUrl: 'https://github.com/withcoral/coral/releases/tag/v1.3.0',
}
export const NewerRelease: Story = { args: { newerRelease } }
export const CollapsedNewerRelease: Story = { args: { newerRelease, initialIsMinimized: true } }
export const Dark: Story = { globals: { backgrounds: { value: 'dark' } } }
export const Light: Story = { globals: { backgrounds: { value: 'light' } } }
export const Narrow: Story = {
  // Chromatic reads `viewports`; Storybook and its Vitest run read the `viewport` global.
  globals: { viewport: { value: 'mobile2' } },
  parameters: { chromatic: { viewports: [390] } },
}
export const Drawer: Story = {
  ...Narrow,
  play: async ({ canvas }) => {
    await userEvent.click(canvas.getByRole('button', { name: 'Open navigation' }))
  },
}

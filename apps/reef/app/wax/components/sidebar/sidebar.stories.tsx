import type { Meta, StoryObj } from '@storybook/react-vite'
import { useState, type ReactNode } from 'react'
import { createRoutesStub, Link } from 'react-router'
import { expect, userEvent, waitFor, within } from 'storybook/test'

import { resizeViewport } from '@/wax/storybook/browser'

import { AppFrame } from '@/wax/components/app-frame'
import * as Menu from '@/wax/components/menu'
import { PageLayout } from '@/wax/components/page-layout'
import { SidebarButton } from '@/wax/components/sidebar-button/sidebar-button'
import { Typography } from '@/wax/components/typography'

import { Sidebar } from './sidebar'

/** The sidebar with a person's choice, which a real app also saves. */
function Example({
  brandLabel,
  organizationName,
  organizationMenu,
  minimized,
}: {
  brandLabel?: string
  organizationName?: string
  organizationMenu?: ReactNode
  minimized: boolean
}) {
  const [isMinimized, setIsMinimized] = useState(minimized)
  return (
    <AppFrame
      navigation={
        <Sidebar
          brandLabel={brandLabel}
          organizationName={organizationName}
          organizationMenu={organizationMenu}
          home="/"
          isMinimized={isMinimized}
          onToggle={() => setIsMinimized(!isMinimized)}
        >
          {(rail) => (
            <SidebarButton
              as={Link}
              to="/"
              icon="LayoutGrid"
              isMinimized={rail}
              isActive
              aria-current="page"
              aria-label="Overview"
              title="Overview"
            >
              Overview
            </SidebarButton>
          )}
        </Sidebar>
      }
    >
      <PageLayout breadcrumbs={[{ id: 'overview', type: 'text', text: 'Overview' }]}>
        <Typography.Body as="p">Workspace overview</Typography.Body>
      </PageLayout>
    </AppFrame>
  )
}

const meta = {
  component: Example,
  title: 'Wax/Sidebar',
  parameters: { layout: 'fullscreen' },
  args: { minimized: false },
  decorators: [
    (Story) => {
      const Stub = createRoutesStub([{ path: '*', Component: Story }])
      return <Stub initialEntries={['/']} />
    },
  ],
} satisfies Meta<typeof Example>
export default meta
type Story = StoryObj<typeof meta>

const centre = (element: Element) => {
  const box = element.getBoundingClientRect()
  return box.top + box.height / 2
}

export const Expanded: Story = {
  // Catches: a brand that is off the centre line of the page's top bar, and a
  // toggle that leaves the sidebar at its width.
  play: async ({ canvasElement }) => {
    if (!(await resizeViewport(1280, 800))) return
    const canvas = within(canvasElement)
    const sidebar = canvas.getByRole('navigation', { name: 'Coral' })
    // The top bar is a `header` inside `main`, so it has no role to find it by.
    await expect(centre(within(sidebar).getByRole('link', { name: 'Coral' }))).toBe(
      centre(canvasElement.querySelector('main header')!),
    )
    await expect(sidebar.getBoundingClientRect().width).toBe(220)

    await userEvent.click(canvas.getByRole('button', { name: 'Collapse sidebar' }))
    await expect(canvas.getByRole('button', { name: 'Expand sidebar' })).toBeVisible()
    await waitFor(() => expect(sidebar.getBoundingClientRect().width).toBe(58))
  },
}

export const Collapsed: Story = { args: { minimized: true } }

/** An app that is not Coral itself names itself beside the brand. */
export const WithBrandLabel: Story = {
  args: { brandLabel: 'console' },
  // Catches: a landmark that does not say which app it navigates.
  play: async ({ canvas }) => {
    const sidebar = canvas.getByRole('navigation', { name: 'Coral console' })
    await expect(within(sidebar).getByRole('link', { name: 'Coral console' })).toBeVisible()
  },
}

/** An app that knows its organization's name shows it in place of the brand. */
export const WithOrganization: Story = {
  args: { organizationName: 'acme' },
  // Catches: a masthead that keeps Coral's brand, or a link that does not say where it goes.
  play: async ({ canvas }) => {
    const sidebar = canvas.getByRole('navigation', { name: 'Coral' })
    await expect(within(sidebar).getByRole('link', { name: 'acme' })).toBeVisible()
    await expect(within(sidebar).getByText('acme')).toBeVisible()
    await expect(within(sidebar).queryByRole('img', { name: 'Coral' })).not.toBeInTheDocument()
  },
}

/** The rail has no room for the name, so Coral's mark takes its place. */
export const CollapsedWithOrganization: Story = {
  args: { organizationName: 'acme', minimized: true },
  // Catches: a name that the rail cuts off, or a home link that loses its name.
  play: async ({ canvas }) => {
    const sidebar = canvas.getByRole('navigation', { name: 'Coral' })
    await expect(within(sidebar).getByRole('link', { name: 'acme' })).toBeInTheDocument()
    await waitFor(() => expect(within(sidebar).getByText('acme')).not.toBeVisible())
  },
}

export const LongOrganizationName: Story = {
  args: { organizationName: 'northwind-traders-international' },
}

const organizationMenuItems = (
  <>
    <Menu.Item to="/settings" icon="Settings">
      Organization settings
    </Menu.Item>
    <Menu.Separator />
    <Menu.Item href="https://example.com/organizations" icon="Building2">
      Switch organization
    </Menu.Item>
  </>
)

/** An app with the organization's menu shows the name as the row that opens it. */
export const WithOrganizationMenu: Story = {
  args: { organizationName: 'acme', organizationMenu: organizationMenuItems },
  // Catches: a menu row off the centre line of the page's top bar, a name that
  // still links home, or a menu that does not name its organization.
  play: async ({ canvasElement }) => {
    if (!(await resizeViewport(1280, 800))) return
    const canvas = within(canvasElement)
    const sidebar = canvas.getByRole('navigation', { name: 'Coral' })
    const trigger = within(sidebar).getByRole('button', { name: 'Organization: acme' })
    await expect(centre(trigger)).toBe(centre(canvasElement.querySelector('main header')!))
    await expect(within(sidebar).queryByRole('link', { name: 'acme' })).not.toBeInTheDocument()

    const menu = await openOrganizationMenu(trigger)
    await expect(within(menu).getByRole('menuitem', { name: 'Switch organization' })).toBeVisible()
  },
}

/** The rail keeps the organization's square, which still opens its menu. */
export const CollapsedWithOrganizationMenu: Story = {
  args: { ...WithOrganizationMenu.args, minimized: true },
  // Catches: a rail that drops the organization's menu, shows the name cut
  // down, or keeps a square that no longer opens the menu.
  play: async ({ canvas }) => {
    const trigger = canvas.getByRole('button', { name: 'Organization: acme' })
    await expect(trigger).toBeVisible()
    await waitFor(() => expect(within(trigger).getByText('acme')).not.toBeVisible())
    await openOrganizationMenu(trigger)
  },
}

/** Opens the organization's menu and waits until its header names acme. */
async function openOrganizationMenu(trigger: HTMLElement) {
  await userEvent.click(trigger)
  const menu = await within(trigger.ownerDocument.body).findByRole('menu')
  // The menu fades in, so wait for it rather than check once.
  await waitFor(() => expect(within(menu).getByText('acme')).toBeVisible())
  return menu
}

export const LongOrganizationNameMenu: Story = {
  args: { ...WithOrganizationMenu.args, organizationName: 'northwind-traders-international' },
  // Catches: a long name that runs under the collapse toggle, or a row that
  // leaves no gap before it.
  play: async ({ canvas }) => {
    if (!(await resizeViewport(1280, 800))) return
    const trigger = canvas.getByRole('button', { name: /^Organization: / })
    const toggle = canvas.getByRole('button', { name: 'Collapse sidebar' })
    await expect(trigger.getBoundingClientRect().right).toBeLessThan(
      toggle.getBoundingClientRect().left,
    )
  },
}

/** On a phone the sidebar is a drawer. It shows its labels, also for a person who collapsed it. */
export const Drawer: Story = {
  args: { minimized: true },
  // Chromatic reads `viewports`; Storybook and its Vitest run read the `viewport` global.
  globals: { viewport: { value: 'mobile2' } },
  parameters: { chromatic: { viewports: [390] } },
  // Catches: a drawer that keeps the collapsed rail, or that has no way to close.
  play: async ({ canvasElement }) => {
    const page = within(canvasElement.ownerDocument.body)
    await userEvent.click(page.getByRole('button', { name: 'Open navigation' }))
    const drawer = await page.findByRole('dialog', { name: 'Navigation' })
    await expect(within(drawer).getByText('Overview')).toBeVisible()
    await expect(within(drawer).queryByRole('button', { name: /sidebar/ })).not.toBeInTheDocument()
    await userEvent.click(within(drawer).getByRole('button', { name: 'Close navigation' }))
    await waitFor(() => expect(page.queryByRole('dialog')).not.toBeInTheDocument())
  },
}

/** In the drawer the name shows beside the close button, also for a person who collapsed the sidebar. */
export const DrawerWithOrganization: Story = {
  ...Drawer,
  args: { minimized: true, organizationName: 'northwind-traders-international' },
}

export const DrawerWithOrganizationMenu: Story = {
  ...Drawer,
  args: { ...LongOrganizationNameMenu.args, minimized: true },
}

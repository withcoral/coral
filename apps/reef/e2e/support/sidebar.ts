import type { Locator, Page } from 'playwright'

/** The sidebar button that names the current workspace and opens the menu of the others. */
export function workspaceSwitcher(scope: Page | Locator): Locator {
  return scope.getByRole('button', { name: /^(Workspace: |Workspaces)/ })
}

/**
 * A workspace in the open switcher menu. The menu sits outside the sidebar, so
 * this looks on the page. An item's name may also carry its pending actions.
 * Past the first five, a workspace is in the page only once
 * `showEveryWorkspace` opens the submenu that holds the rest.
 */
export function switcherWorkspace(page: Page, name: string): Locator {
  const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
  return page.getByRole('menuitemradio', { name: new RegExp(`^${escaped}(\\. \\d+ pending |$)`) })
}

/**
 * Opens the "And N more" submenu of the open switcher, when it has one, so
 * that every workspace is in the page. Says whether it opened one.
 */
export async function showEveryWorkspace(page: Page) {
  await page.getByRole('menu').first().waitFor()
  const more = page.getByRole('menuitem', { name: /^And \d+ more workspaces/ })
  if ((await more.count()) === 0) return false
  await more.click()
  await page.getByRole('group', { name: 'More workspaces', exact: true }).waitFor()
  return true
}

/** Opens a workspace from the switcher, from its submenu when the workspace is past the first five. */
export async function openSwitcherWorkspace(
  page: Page,
  name: string,
  scope: Page | Locator = page,
) {
  await workspaceSwitcher(scope).click()
  await showEveryWorkspace(page)
  await switcherWorkspace(page, name).click()
}

/** Opens the form that creates a workspace, from the switcher's menu. */
export async function openCreateWorkspace(page: Page) {
  await workspaceSwitcher(page).click()
  await page.getByRole('menuitem', { name: 'Create workspace', exact: true }).click()
}

/**
 * Whether the sidebar shows the pages only an owner has, such as Agents, for
 * the current workspace. It shows the role the navigation acts on.
 */
export async function showsOwnerPages(page: Page) {
  const nav = page.getByRole('navigation', { name: 'Coral', exact: true })
  // Every member has Overview, so its link shows that the workspace's pages are there to read.
  await nav.getByRole('link', { name: 'Overview', exact: true }).waitFor()
  return (await nav.getByRole('link', { name: 'Agents', exact: true }).count()) > 0
}

/** Opens the list of your workspaces in the settings, from the switcher's menu. */
export async function openYourWorkspaces(page: Page) {
  await workspaceSwitcher(page).click()
  await page.getByRole('menuitem', { name: 'Manage workspaces', exact: true }).click()
  await page.getByRole('table', { name: 'Your workspaces', exact: true }).waitFor()
}

/**
 * Copies a workspace's MCP URL from the quick start on its Overview, which the
 * switcher opens. The button is named copied only after the write succeeds, so
 * what the clipboard holds afterwards cannot be a URL copied earlier.
 */
export async function copyWorkspaceMcpUrl(
  page: Page,
  workspace: string,
  scope: Page | Locator = page,
) {
  await openSwitcherWorkspace(page, workspace, scope)
  const quickStart = page.getByRole('region', { name: 'Connect your MCP client', exact: true })
  await quickStart.getByRole('tab', { name: 'Other', exact: true }).click()
  await quickStart.getByRole('button', { name: 'Copy MCP URL', exact: true }).click()
  await quickStart.getByRole('button', { name: 'Copy MCP URL: copied', exact: true }).waitFor()
}

/**
 * Opens the switcher with every workspace in it, its submenu included, reads
 * it, and closes it again, so the open menu does not cover the page for the
 * next step.
 */
export async function readSwitcher<T>(page: Page, read: () => Promise<T>): Promise<T> {
  await workspaceSwitcher(page).click()
  const more = await showEveryWorkspace(page)
  const result = await read()
  // Escape closes one menu at a time: the submenu first, then the switcher.
  if (more) {
    await page.keyboard.press('Escape')
    await page
      .getByRole('group', { name: 'More workspaces', exact: true })
      .waitFor({ state: 'detached' })
  }
  await page.keyboard.press('Escape')
  await page.getByRole('menu').first().waitFor({ state: 'detached' })
  return result
}

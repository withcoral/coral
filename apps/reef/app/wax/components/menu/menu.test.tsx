/** @vitest-environment happy-dom */
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, it, vi } from 'vitest'

import * as Menu from './index'

// Catches: a same-tab `href` item opening a duplicate tab, or `newTab` omitting
// `_blank` / `noreferrer` on links that leave the app in a separate tab.
it.each([
  ['in the current tab by default', false, null, null],
  ['in a new tab when newTab is set', true, '_blank', 'noreferrer'],
] as const)('opens an href item %s', async (_, newTab, target, rel) => {
  render(
    <Menu.Container>
      <Menu.Trigger render={<button type="button" />}>Actions</Menu.Trigger>
      <Menu.Content>
        <Menu.Item href="https://console.example.com/organizations" newTab={newTab}>
          Switch organization
        </Menu.Item>
      </Menu.Content>
    </Menu.Container>,
  )
  await userEvent.click(screen.getByRole('button', { name: 'Actions' }))
  const item = await screen.findByRole('menuitem', { name: 'Switch organization' })
  expect(item).toHaveAttribute('href', 'https://console.example.com/organizations')
  expect(item.getAttribute('target')).toBe(target)
  expect(item.getAttribute('rel')).toBe(rel)
})

// Catches: a disabled menu item hiding its explanation from screen readers or
// visual/touch readers, folding the description into the accessible name, or
// still invoking onClick.
it('keeps a disabled item label as its accessible name and links its description', async () => {
  const onClick = vi.fn()
  const reason = 'To remove this member, suspend them in your directory first.'
  render(
    <Menu.Container>
      <Menu.Trigger render={<button type="button" />}>Actions</Menu.Trigger>
      <Menu.Content>
        <Menu.Item disabled description={reason} onClick={onClick}>
          Remove from organization
        </Menu.Item>
      </Menu.Content>
    </Menu.Container>,
  )
  await userEvent.click(screen.getByRole('button', { name: 'Actions' }))
  const item = await screen.findByRole('menuitem', { name: 'Remove from organization' })
  expect(item).toHaveAttribute('aria-disabled', 'true')
  expect(item).toHaveAccessibleDescription(reason)
  expect(screen.getByText(reason)).toBeVisible()

  await userEvent.click(item)
  expect(onClick).not.toHaveBeenCalled()
})

// Catches: a menu item tooltip staying invisible to screen readers because Base
// UI does not wire aria-describedby between Tooltip and its trigger.
it('links a menu item tooltip as its accessible description', async () => {
  render(
    <Menu.Container>
      <Menu.Trigger render={<button type="button" />}>Actions</Menu.Trigger>
      <Menu.Content>
        <Menu.Item tooltip="Copies the link to your clipboard.">Copy link</Menu.Item>
      </Menu.Content>
    </Menu.Container>,
  )
  await userEvent.click(screen.getByRole('button', { name: 'Actions' }))
  const item = await screen.findByRole('menuitem', { name: 'Copy link' })
  expect(item).toHaveAccessibleDescription('Copies the link to your clipboard.')
})

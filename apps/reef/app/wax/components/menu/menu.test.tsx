/** @vitest-environment happy-dom */
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, it } from 'vitest'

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

// Catches: emitting a dangling aria-describedby on an icon-only Menu.Item when
// description is passed without children.
it('ignores description without emitting a dangling aria-describedby on icon-only items', async () => {
  render(
    <Menu.Container>
      <Menu.Trigger render={<button type="button" />}>Actions</Menu.Trigger>
      <Menu.Content>
        <Menu.Item ariaLabel="Delete" icon="Trash" description="Locked" />
      </Menu.Content>
    </Menu.Container>,
  )
  await userEvent.click(screen.getByRole('button', { name: 'Actions' }))
  const item = await screen.findByRole('menuitem', { name: 'Delete' })
  expect(item).not.toHaveAttribute('aria-describedby')
})

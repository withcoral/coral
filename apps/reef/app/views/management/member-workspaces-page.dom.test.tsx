/** @vitest-environment happy-dom */

import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, test } from 'vitest'
import { renderRoute } from '@/test-support/route'
import { MemberWorkspacesPage } from './member-workspaces-page'
import type { MemberWorkspaceView } from './types'

const workspaces: MemberWorkspaceView[] = [
  view('ops', 'Operations', 'owner', 'active'),
  view('research', 'Research', 'member', 'active'),
  view('old', 'Old ops', 'owner', 'archived'),
]

function view(
  id: string,
  displayName: string,
  role: MemberWorkspaceView['role'],
  state: MemberWorkspaceView['state'],
): MemberWorkspaceView {
  const path = `/workspaces/${id}`
  return {
    name: `workspaces/${id}`,
    displayName,
    path: state === 'archived' ? `${path}/activity` : path,
    state,
    role,
    etag: `${id}-etag`,
  }
}

function render() {
  const posted: Record<string, FormDataEntryValue>[] = []
  const result = renderRoute(
    <MemberWorkspacesPage
      workspaces={workspaces}
      form={{ csrf: 'test-csrf', requestId: 'test-request' }}
    />,
    {
      entry: '/settings/workspaces',
      action: async ({ request }) => {
        posted.push(Object.fromEntries(await request.formData()))
        return { error: null, message: 'Done.' }
      },
    },
  )
  return { ...result, posted }
}

function row(name: string) {
  return screen.getByRole('row', { name: new RegExp(`^${name}`) })
}

// Catches: a member offered a change Coral refuses, or an owner offered the
// wrong one for the workspace's state.
test.each([
  ['an active workspace you own', 'Operations', ['Archive workspace']],
  ['an archived workspace you own', 'Old ops', ['Restore workspace']],
  ['a workspace you are a member of', 'Research', null],
])('the row of %s offers only the change you can make', async (_, name, commands) => {
  render()
  const actions = within(row(name)).queryByRole('button', { name: `Actions for ${name}` })
  if (!commands) return expect(actions).toBeNull()
  await userEvent.click(actions!)
  expect((await screen.findAllByRole('menuitem')).map((item) => item.textContent)).toEqual(commands)
})

// Catches: an archive sent for another row's workspace, or without the etag you read.
test('archiving from a row asks first, then archives that workspace', async () => {
  const { posted } = render()
  await userEvent.click(screen.getByRole('button', { name: 'Actions for Operations' }))
  await userEvent.click(await screen.findByRole('menuitem', { name: 'Archive workspace' }))
  const dialog = await screen.findByRole('dialog', { name: 'Archive workspace' })
  expect(dialog).toHaveTextContent('Archiving Operations blocks new runs')
  expect(posted).toEqual([])
  await userEvent.click(within(dialog).getByRole('button', { name: 'Archive workspace' }))
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  expect(posted).toEqual([
    expect.objectContaining({ intent: 'archive', name: 'workspaces/ops', etag: 'ops-etag' }),
  ])
})

// Catches: an archived workspace's row opening a page it no longer has.
test('each row opens its workspace, and an archived one on its activity', () => {
  render()
  expect(within(row('Operations')).getByRole('link', { name: 'Operations' })).toHaveAttribute(
    'href',
    '/workspaces/ops',
  )
  expect(within(row('Old ops')).getByRole('link', { name: 'Old ops' })).toHaveAttribute(
    'href',
    '/workspaces/old/activity',
  )
})

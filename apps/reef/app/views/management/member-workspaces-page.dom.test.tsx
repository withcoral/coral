/** @vitest-environment happy-dom */

import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, test } from 'vitest'
import { renderRoute } from '@/test-support/route'
import { MemberWorkspacesPage } from './member-workspaces-page'
import type { MemberWorkspaceView, OwnerView } from './types'

const owner = (id: string, name: string): OwnerView => ({
  user: `users/${id}`,
  profile: { user: `users/${id}`, name, email: `${id}@example.com`, local: false },
  enabled: true,
})
const you = owner('ada', 'Ada Lovelace')
const grace = owner('grace', 'Grace Hopper')

const workspaces: MemberWorkspaceView[] = [
  view('ops', 'Operations', 'owner', 'active', [you]),
  view('research', 'Research', 'member', 'active', [grace]),
  view('old', 'Old ops', 'owner', 'archived', [you]),
  view('pilot', 'Pilot', 'member', 'archived', [grace]),
]

function view(
  id: string,
  displayName: string,
  role: MemberWorkspaceView['role'],
  state: MemberWorkspaceView['state'],
  owners: OwnerView[],
): MemberWorkspaceView {
  const path = `/workspaces/${id}`
  return {
    name: `workspaces/${id}`,
    displayName,
    path: state === 'archived' ? `${path}/activity` : path,
    state,
    role,
    etag: `${id}-etag`,
    owners,
  }
}

function render({ people = true, shown = workspaces, organizationOwner = false } = {}) {
  const posted: Record<string, FormDataEntryValue>[] = []
  const result = renderRoute(
    <MemberWorkspacesPage
      workspaces={shown}
      currentUser={you.user}
      people={people}
      organizationOwner={organizationOwner}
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
  ['an active workspace you are a member of', 'Research', null],
  ['an archived workspace you are a member of', 'Pilot', null],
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
  expect(dialog).toHaveTextContent('After you archive Operations, it takes no new runs')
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

// Catches: a member left with no way to learn who can make a change, such as
// restoring an archived workspace, or a local deployment naming its one person
// as the owner of everything.
test.each([
  [
    'with people',
    true,
    [['Ada Lovelace (You)'], ['Grace Hopper'], ['Ada Lovelace (You)'], ['Grace Hopper']],
  ],
  ['in a local deployment', false, null],
])('each row names its owners %s', (_, people, owners) => {
  render({ people })
  const heading = screen.queryByRole('columnheader', { name: 'Owners' })
  if (!owners) return expect(heading).toBeNull()
  expect(heading).not.toBeNull()
  expect(
    ['Operations', 'Research', 'Old ops', 'Pilot'].map((name) =>
      within(row(name))
        .getAllByText(/Lovelace|Hopper/)
        .map((pill) => pill.textContent),
    ),
  ).toEqual(owners)
})

// Catches: someone with no workspace left on a page with nothing to do, or
// given a filter and a table over nothing.
test('with no workspace, the page offers to create one', async () => {
  render({ shown: [] })
  expect(screen.queryByRole('table')).toBeNull()
  expect(screen.queryByLabelText('Filter workspaces')).toBeNull()
  await userEvent.click(screen.getByRole('button', { name: 'Create workspace' }))
  expect(await screen.findByRole('dialog', { name: 'Create workspace' })).toBeInTheDocument()
})

// Catches: an organization owner who cannot tell this page from
// Organization > Workspaces, or a member sent to a page Coral refuses them.
test.each([
  ['an organization owner', true, true],
  ['an organization member', false, false],
])('%s is told where every workspace is: %s', (_, organizationOwner, told) => {
  render({ organizationOwner })
  expect(screen.getByLabelText('Filter workspaces')).toBeInTheDocument()
  expect(screen.queryByText(/go to Organization > Workspaces/) !== null).toBe(told)
})

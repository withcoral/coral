/** @vitest-environment happy-dom */

import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { data, redirect } from 'react-router'
import { expect, test, vi } from 'vitest'
import { renderRoute } from '@/test-support/route'

import { PublishDialog, type PublishDialogProps } from './publish-dialog'
import type { PublishReviewResult, PublishReviewView } from './types'

// The bytes keep their exact spelling: the line breaks, and the spaces that end a line.
const SOURCE = 'export default async function remind(name: string) {\n  return name  \n}\n'
const DECLARATION = 'export default function remind(name: string): Promise<string>;\n'

const review = (more: Partial<PublishReviewView> = {}): PublishReviewResult => ({
  refusal: null,
  review: {
    origin: { kind: 'private', path: 'people.remind', agent: null },
    path: 'people.remind',
    description: 'Remind someone',
    source: SOURCE,
    declaration: DECLARATION,
    diagnostics: [],
    diagnosticsTruncated: false,
    previous: null,
    calledTools: ['coral.providers.mailer.send', 'coral.shared.mail.send'],
    sharedTools: [{ path: 'mail.send', revision: 4 }],
    runtimeBuiltPaths: [],
    defaultPolicy: null,
    ...more,
  },
})
const published = (revision: number) => ({
  revision,
  description: 'Remind someone',
  source: 'export default async () => "published"\n',
  declaration: 'export default function (): Promise<string>;\n',
  publisher: { user: 'users/ada', name: 'Ada', email: 'ada@example.test', local: false },
  publishedAt: '2026-11-09T14:27:00.000Z',
})

const user = userEvent.setup()

/** Opens the dialog over a publish route that answers with `reviews` in turn, then the last. */
function open({
  reviews,
  publish = async () => redirect('/workspaces/demo/tools/shared/people.remind'),
  props = {},
}: {
  reviews: PublishReviewResult[]
  publish?: (form: FormData) => Promise<unknown>
  props?: Partial<PublishDialogProps>
}) {
  const reviewed: URLSearchParams[] = []
  const posted: FormData[] = []
  const onOpenChange = vi.fn()
  renderRoute(
    <PublishDialog
      open
      onOpenChange={onOpenChange}
      workspacePath="/workspaces/demo"
      form={{ csrf: 'test-csrf', requestId: 'test-request' }}
      origin={{ kind: 'private', path: 'people.remind', agent: null }}
      path="people.remind"
      policy="enabled"
      currentUser="users/me"
      {...props}
    />,
    {
      entry: '/workspaces/demo/tools/private/people.remind',
      routes: [
        {
          path: '/workspaces/demo/shared-tools/publish',
          // As the publish route: a review runs only when the dialog asks.
          shouldRevalidate: () => false,
          loader: ({ request }) => {
            reviewed.push(new URL(request.url).searchParams)
            return reviews[Math.min(reviewed.length, reviews.length) - 1]!
          },
          action: async ({ request }) => {
            const form = await request.formData()
            posted.push(form)
            return publish(form)
          },
        },
      ],
    },
  )
  return { reviewed, posted, onOpenChange }
}

const publishButton = () => screen.findByRole('button', { name: 'Publish' })
/** The publish button once a review of the path in the field allows it. */
const publishable = async () => {
  const button = await publishButton()
  await waitFor(() => expect(button).toBeEnabled())
  return button
}

// Catches: a publish of anything but the reviewed bytes, a policy other than
// the one the owner chose, a publish against a revision the owner did not
// see, or a dialog that stays open over the shared tool it published.
test('publishes the reviewed content with the chosen policy, then closes', async () => {
  const { reviewed, posted, onOpenChange } = open({
    reviews: [review({ previous: published(2), path: 'mail.remind' })],
    props: { path: 'mail.remind' },
  })
  // The review is of the private tool at the path the dialog opened on.
  await publishable()
  expect(Object.fromEntries(reviewed[0]!)).toEqual({ path: 'mail.remind', tool: 'people.remind' })
  expect(screen.getByText(/Remove tokens and IDs that only you should see\./)).toBeVisible()
  // The shared tool it calls shows with the revision it has now.
  const called = within(screen.getByRole('list', { name: 'Tools it calls' })).getAllByRole(
    'listitem',
  )
  expect(called.map((item) => item.textContent)).toEqual([
    'coral.providers.mailer.send',
    'coral.shared.mail.sendRevision 4',
  ])

  // The private tool's own policy is the first choice; the owner makes another.
  const policy = screen.getByRole('radiogroup', { name: 'Default policy' })
  expect(within(policy).getByRole('radio', { name: 'Allow' })).toBeChecked()
  await user.click(within(policy).getByRole('radio', { name: 'Block' }))
  await user.click(await publishable())

  await waitFor(() => expect(onOpenChange).toHaveBeenCalledWith(false))
  expect(posted).toHaveLength(1)
  const form = posted[0]!
  expect(JSON.parse(form.get('reviewed') as string)).toEqual({
    description: 'Remind someone',
    source: SOURCE,
    declaration: DECLARATION,
  })
  expect({
    tool: form.get('tool'),
    agent: form.get('agent'),
    restore: form.get('restore'),
    path: form.get('path'),
    expectedRevision: form.get('expectedRevision'),
    access: form.get('access'),
    csrf: form.get('csrf'),
  }).toEqual({
    tool: 'people.remind',
    agent: null,
    restore: null,
    path: 'mail.remind',
    expectedRevision: '2',
    access: 'disabled',
    csrf: 'test-csrf',
  })
})

/** The formatted-view button once Prettier has answered and enabled it. */
const formattedButton = async () => {
  const button = await screen.findByRole('button', { name: 'Show formatted view' })
  await waitFor(() => expect(button).toBeEnabled())
  return button
}
const sourcePanel = () => screen.getByRole('tabpanel', { name: 'Source' })
const changes = () => within(sourcePanel()).getByRole('group', { name: 'Source changes' })
const ONE_LINE = 'const t=1;export default async function f(){return t}'

// Catches: a review that opens on code the owner does not publish, a formatted
// view that goes unlabelled, a claim that only formatting changed, or a publish
// of the formatted text instead of the exact reviewed source.
test('opens on the original source, shows a labelled formatted view, and publishes the original', async () => {
  const { posted } = open({ reviews: [review({ source: ONE_LINE })] })
  await publishable()
  expect(sourcePanel()).toHaveTextContent(ONE_LINE)
  expect(screen.queryByText(/^Formatted view/)).toBeNull()
  await user.click(await formattedButton())
  expect(
    within(sourcePanel()).getByText('Formatted view. Publishing sends the original source.'),
  ).toBeVisible()
  expect(sourcePanel()).toHaveTextContent('const t = 1;')
  await user.click(await publishable())
  await waitFor(() => expect(posted).toHaveLength(1))
  expect(JSON.parse(posted[0]!.get('reviewed') as string).source).toBe(ONE_LINE)
})

// Catches: a restore that cannot show formatted changes when only the revision it replaces
// needs formatting, or that says only formatting changed.
test('a restore formats the changes when only the replaced revision needs it, and posts the exact source', async () => {
  const previous = { ...published(2), source: 'const t=1;export default t' }
  const source = 'const t = 1;\nexport default t;\n'
  const { posted } = open({
    reviews: [
      review({ origin: { kind: 'restore', revision: 1 }, path: 'mail.remind', source, previous }),
    ],
    props: { origin: { kind: 'restore', revision: 1 }, path: 'mail.remind' },
  })
  await publishable()
  await user.click(await formattedButton())
  expect(
    within(sourcePanel()).getByText(
      'The formatted code is the same. Show the original source to see the exact changes.',
    ),
  ).toBeVisible()
  expect(screen.queryByText(/only the formatting/i)).toBeNull()
  await user.click(await publishable())
  await waitFor(() => expect(posted).toHaveLength(1))
  expect(JSON.parse(posted[0]!.get('reviewed') as string).source).toBe(source)
})

// Catches: a formatted-view button for source Prettier cannot parse or leaves as written.
test.each([
  ['cannot parse', 'const x = {{{'],
  ['already formats', 'export default 1;\n'],
])('offers no formatted view for a source Prettier %s', async (_, source) => {
  open({ reviews: [review({ source })] })
  await publishable()
  // The button waits disabled while Prettier works, then goes.
  await waitFor(() =>
    expect(screen.queryByRole('button', { name: 'Show formatted view' })).toBeNull(),
  )
  expect(sourcePanel()).toHaveTextContent(source.trim())
})

// Catches: a formatted choice or a Full view that outlives the revision it was made on, so a
// retry after another owner's publish opens formatted, or not on Changes, though only the revision moved.
test('a review of another revision with the same text opens on the exact Changes again', async () => {
  const refusal = 'Another owner published this shared tool first. Review the changes again.'
  const first = { ...published(1), source: 'const u=2' }
  const { reviewed } = open({
    reviews: [
      review({ source: ONE_LINE, previous: first }),
      review({ source: ONE_LINE, previous: { ...first, revision: 2 } }),
    ],
    publish: async () => data({ error: refusal }, { status: 409 }),
  })
  await user.click(await formattedButton())
  await user.click(screen.getByRole('radio', { name: 'Full' }))
  await user.click(await publishable())
  await waitFor(() => expect(reviewed).toHaveLength(2))
  expect(await screen.findByText(refusal)).toBeVisible()
  expect(await screen.findByRole('radio', { name: 'Changes from revision 2' })).toBeChecked()
  expect(screen.queryByText(/^Formatted view/)).toBeNull()
  expect(await formattedButton()).toHaveAttribute('aria-pressed', 'false')
})

// Catches: Changes that compare the originals while the formatted view shows, so a formatted
// line never appears in the diff.
test('the formatted Changes show the formatted lines', async () => {
  const previous = { ...published(1), source: 'const t=1' }
  open({ reviews: [review({ source: ONE_LINE, previous })] })
  await publishable()
  expect(changes()).toHaveTextContent(ONE_LINE)
  await user.click(await formattedButton())
  expect(changes()).toHaveTextContent('const t = 1;')
  expect(changes()).not.toHaveTextContent(ONE_LINE)
})

// Catches: a refused publish that closes the dialog or hides the reason, or
// a dialog that still offers the stale review, so the next publish would be
// refused again or would replace a revision the owner never saw.
// Catches: a review that does not warn when the source calls private tools,
// which each caller must have at those paths, or that warns about a review
// that calls none.
test('warns that each caller needs the private tools the source calls', async () => {
  open({
    reviews: [
      review({
        calledTools: [
          'coral.private.contacts.find',
          'coral.private.contacts.list',
          'coral.providers.mailer.send',
        ],
      }),
    ],
  })
  await publishable()
  expect(
    screen.getByText(
      'Each caller runs their own coral.private.contacts.find, coral.private.contacts.list. A program that calls this shared tool fails for a caller who has none.',
    ),
  ).toBeVisible()
})

test('says nothing of private tools when the source calls none', async () => {
  open({ reviews: [review()] })
  await publishable()
  expect(screen.queryByText(/Each caller runs their own/)).toBeNull()
})

test('after a refused publish, says why and reviews again', async () => {
  const refusal = 'Another owner published this shared tool first. Review the changes again.'
  const { reviewed, posted, onOpenChange } = open({
    reviews: [review(), review({ previous: published(1) })],
    publish: async () => data({ error: refusal }, { status: 409 }),
  })
  await user.click(await publishable())

  expect(await screen.findByText(refusal)).toBeVisible()
  // The second review shows the other owner's revision as the one to replace.
  expect(await screen.findByText(/replaces revision 1, published by Ada on/)).toBeVisible()
  expect(reviewed).toHaveLength(2)
  expect(posted[0]!.get('expectedRevision')).toBe('0')
  expect(onOpenChange).not.toHaveBeenCalled()

  // The next publish expects the revision the second review showed.
  await user.click(await publishable())
  await waitFor(() => expect(posted).toHaveLength(2))
  expect(posted[1]!.get('expectedRevision')).toBe('1')
})

// Catches: a publish at a path the owner typed but Coral never reviewed; a
// refused path that leaves the owner no way to enter another; a review per
// keystroke; or a pasted call path reviewed with its root as part of the path.
test('reviews the path the owner enters before it publishes there', async () => {
  const taken = 'Another shared tool uses this path, or a part of it. Enter another path.'
  const { reviewed, posted } = open({
    reviews: [
      review(),
      { review: null, path: 'mail', refusal: taken },
      review({ path: 'mail.remind', previous: published(2) }),
    ],
  })
  const path = await screen.findByRole('textbox', { name: 'Shared tool path' })
  expect(path).toHaveValue('people.remind')
  await publishable()
  // A new shared tool needs no word on what is at its path.
  expect(screen.queryByText(/This publish/)).toBeNull()

  // Enter reviews the path at once. The field drops the root a pasted call path starts with.
  await user.clear(path)
  await user.type(path, 'coral.shared.mail')
  expect(path).toHaveValue('mail')
  // The review on screen is of the first path, so it cannot publish at this one.
  expect(await publishButton()).toBeDisabled()
  await user.keyboard('{Enter}')
  expect(await screen.findByText(taken)).toBeVisible()
  expect(path).toHaveAttribute('aria-invalid', 'true')
  expect(await publishButton()).toBeDisabled()

  // A pause in typing reviews the path, once for all the keys typed before it.
  await user.type(path, '.remind')
  expect(await screen.findByText(/replaces revision 2, published by Ada on/)).toBeVisible()
  await user.click(await publishable())
  await waitFor(() => expect(posted).toHaveLength(1))
  expect(reviewed.map((query) => query.get('path'))).toEqual([
    'people.remind',
    'mail',
    'mail.remind',
  ])
  expect(posted[0]!.get('path')).toBe('mail.remind')
})

// Catches: a restore that asks for a private tool's review, that lets the
// owner retarget it to another path, or that publishes as a copy of a
// private tool.
test('restores a revision at the path of its shared tool', async () => {
  const origin = { kind: 'restore', revision: 1 } as const
  const { reviewed, posted } = open({
    reviews: [
      review({
        origin,
        path: 'mail.remind',
        previous: published(2),
        defaultPolicy: 'approval_required',
      }),
    ],
    props: { origin, path: 'mail.remind' },
  })
  expect(await screen.findByRole('heading', { name: 'Restore revision 1' })).toBeVisible()
  expect(screen.queryByRole('textbox', { name: 'Shared tool path' })).toBeNull()
  // The policy the shared tool has now comes before the fallback.
  expect(
    within(await screen.findByRole('radiogroup', { name: 'Default policy' })).getByRole('radio', {
      name: 'Ask',
    }),
  ).toBeChecked()
  await user.click(await publishable())
  await waitFor(() => expect(posted).toHaveLength(1))
  expect(Object.fromEntries(reviewed[0]!)).toEqual({ path: 'mail.remind', restore: '1' })
  expect({ restore: posted[0]!.get('restore'), tool: posted[0]!.get('tool') }).toEqual({
    restore: '1',
    tool: null,
  })
})

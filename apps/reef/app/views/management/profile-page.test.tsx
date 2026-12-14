/** @vitest-environment happy-dom */
import { screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import type { ReactNode } from 'react'
import { useLoaderData } from 'react-router'
import { afterEach, expect, it } from 'vitest'
import { renderRoute } from '@/test-support/route'
import { dismissAllToasts, ToastContainer } from '@/wax/components/toast'
import { ProfilePage } from './profile-page'
import type { ActionResult } from './types'

afterEach(() => {
  dismissAllToasts()
})

function WithToasts({ children }: { children: ReactNode }) {
  return (
    <>
      {children}
      <ToastContainer />
    </>
  )
}

const form = { csrf: 'test-csrf', requestId: '00000000-0000-4000-8000-0000000000aa' }

function LoadedProfile() {
  const data = useLoaderData<{ displayName: string; email: string }>()
  return <ProfilePage displayName={data.displayName} email={data.email} form={form} />
}

// Catches: showing an editable email input, omitting the owner explanation copy,
// rendering a last sign-in time, or exposing a session handle / pre-rendered ticket
// instead of posting to mint a password-change ticket on demand.
it('shows the editable name, read-only email with owner guidance, and password-change form', () => {
  const { container } = renderRoute(
    <ProfilePage displayName="Ada Lovelace" email="ada@example.test" form={form} />,
    { entry: '/profile', wrapper: WithToasts },
  )

  expect(screen.getByRole('heading', { level: 1, name: 'Profile' })).toBeTruthy()
  const nameInput = screen.getByRole('textbox', { name: 'Name' }) as HTMLInputElement
  expect(nameInput.value).toBe('Ada Lovelace')
  expect(screen.getByRole('button', { name: 'Save' })).toBeDisabled()

  // Email is read-only text (not an input) and explains that an organization owner can change it.
  expect(screen.getByText('ada@example.test')).toBeTruthy()
  expect(screen.getByText(/organization owner can change/i)).toBeTruthy()
  expect(screen.queryByRole('textbox', { name: /email/i })).toBeNull()
  expect(container.textContent).not.toMatch(/last sign[- ]in/i)

  // Password change is a POST form carrying csrf + intent=changePassword, with no raw secret or ticket.
  const changePasswordButton = screen.getByRole('button', { name: 'Change password' })
  const passwordForm = changePasswordButton.closest('form')
  expect(passwordForm).toBeTruthy()
  expect(passwordForm?.getAttribute('method')).toBe('post')
  expect(passwordForm?.querySelector('input[name="csrf"]')?.getAttribute('value')).toBe('test-csrf')
  expect(passwordForm?.querySelector('input[name="intent"]')?.getAttribute('value')).toBe(
    'changePassword',
  )
  expect(container.innerHTML).not.toContain('coral_ws_')
  expect(container.innerHTML).not.toContain('/change-password?ticket=')
})

// Catches: saving unchanged/blank names, dropping the typed draft on a refusal,
// failing to clear a stale error when editing, failing to confirm a save, or
// not syncing the field to the trimmed revalidated display name.
it('saves a changed name, handles refusals without wiping input, and syncs to the saved name', async () => {
  let savedName = 'Ada Lovelace'
  const submitted: {
    csrf: FormDataEntryValue | null
    intent: FormDataEntryValue | null
    displayName: FormDataEntryValue | null
  }[] = []
  let nextResult: ActionResult = {
    error: 'Remove control characters from your name.',
    credential: null,
  }

  renderRoute(<LoadedProfile />, {
    entry: '/profile',
    wrapper: WithToasts,
    loader: () => ({ displayName: savedName, email: 'ada@example.test' }),
    action: async ({ request }) => {
      const data = await request.formData()
      submitted.push({
        csrf: data.get('csrf'),
        intent: data.get('intent'),
        displayName: data.get('displayName'),
      })
      if (!nextResult.error) {
        savedName = String(data.get('displayName') ?? '').trim()
      }
      return nextResult
    },
  })

  const user = userEvent.setup()
  const input = (await screen.findByRole('textbox', { name: 'Name' })) as HTMLInputElement
  const save = screen.getByRole('button', { name: 'Save' })

  // Blank or whitespace-only keeps Save disabled.
  await user.clear(input)
  expect(save).toBeDisabled()
  await user.type(input, '   ')
  expect(save).toBeDisabled()

  // Same name with surrounding spaces keeps Save disabled.
  await user.clear(input)
  await user.type(input, '  Ada Lovelace  ')
  expect(save).toBeDisabled()

  // Refusal keeps the user's draft intact beside the alert.
  await user.clear(input)
  await user.type(input, 'Grace')
  expect(save).toBeEnabled()
  await user.click(save)

  expect(await screen.findByRole('alert')).toHaveTextContent(
    'Remove control characters from your name.',
  )
  expect(input.value).toBe('Grace')

  // Editing clears the stale refusal; submitting a valid name saves, shows confirmation,
  // and syncs to the server-trimmed name.
  nextResult = { error: null, credential: null, message: 'Name saved.' }
  await user.clear(input)
  expect(screen.queryByRole('alert')).toBeNull()
  await user.type(input, '  Grace Hopper  ')
  await user.click(save)

  expect(await screen.findByText('Name saved.')).toBeTruthy()
  await waitFor(() => expect(input.value).toBe('Grace Hopper'))
  expect(save).toBeDisabled()
  expect(submitted).toEqual([
    { csrf: 'test-csrf', intent: 'setProfileName', displayName: 'Grace' },
    { csrf: 'test-csrf', intent: 'setProfileName', displayName: '  Grace Hopper  ' },
  ])
})

// Catches: password-change document-POST failures not surfacing on the Profile page.
it('surfaces a page-level error notice when a password-ticket action fails', () => {
  renderRoute(
    <ProfilePage
      displayName="Ada Lovelace"
      email="ada@example.test"
      form={form}
      result={{ error: 'Coral could not open the password page. Try again.', credential: null }}
    />,
    { entry: '/profile', wrapper: WithToasts },
  )

  expect(screen.getByRole('alert')).toHaveTextContent(
    'Coral could not open the password page. Try again.',
  )
})

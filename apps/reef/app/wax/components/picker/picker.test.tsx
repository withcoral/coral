/** @vitest-environment happy-dom */

import { useState } from 'react'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, it } from 'vitest'

import { Picker } from './picker'

// Catches: a trigger showing an empty or raw value while no option matches, or
// failing to update when an option is chosen from the menu.
it('reads the placeholder until an option is chosen', async () => {
  const user = userEvent.setup()
  const options = [
    { value: 'bearer', label: 'Bearer token' },
    { value: 'none', label: 'No authentication' },
  ] as const

  function Harness() {
    const [method, setMethod] = useState<string>('')
    return (
      <Picker placeholder="Choose a method" value={method} options={options} onChange={setMethod} />
    )
  }

  render(<Harness />)
  await user.click(screen.getByRole('button', { name: 'Choose a method' }))
  await user.click(await screen.findByRole('menuitemradio', { name: 'Bearer token' }))

  expect(screen.getByRole('button', { name: 'Bearer token' })).toBeInTheDocument()
  expect(screen.queryByRole('button', { name: 'Choose a method' })).toBeNull()
})

// Catches: announceValue omitting the chosen option from aria-label (violating
// WCAG 2.5.3 label-in-name) or appending an empty suffix before a choice, or
// form submission missing the Picker's hidden field value.
it('announces the chosen option in aria-label when announceValue is set and posts a hidden field', async () => {
  const user = userEvent.setup()
  const options = [
    { value: 'member', label: 'Member' },
    { value: 'owner', label: 'Owner' },
  ] as const

  function Harness() {
    const [transferTo, setTransferTo] = useState<string>('')
    return (
      <>
        <form id="remove-form" aria-label="Remove member" />
        <Picker
          ariaLabel="New owner"
          announceValue
          name="transferTo"
          form="remove-form"
          placeholder="Choose a person"
          value={transferTo}
          options={options}
          onChange={setTransferTo}
        />
        <form aria-label="Change role">
          <Picker ariaLabel="Role" announceValue name="role" value="owner" options={options} />
        </form>
      </>
    )
  }

  render(<Harness />)

  const removeForm = screen.getByRole('form', { name: 'Remove member' }) as HTMLFormElement
  const roleForm = screen.getByRole('form', { name: 'Change role' }) as HTMLFormElement

  expect(screen.getByRole('button', { name: 'New owner' })).toHaveTextContent('Choose a person')
  expect(new FormData(removeForm).get('transferTo')).toBe('')
  expect(screen.getByRole('button', { name: 'Role: Owner' })).toBeInTheDocument()
  expect(new FormData(roleForm).get('role')).toBe('owner')

  await user.click(screen.getByRole('button', { name: 'New owner' }))
  await user.click(await screen.findByRole('menuitemradio', { name: 'Owner' }))

  expect(screen.getByRole('button', { name: 'New owner: Owner' })).toBeInTheDocument()
  expect(new FormData(removeForm).get('transferTo')).toBe('owner')
})

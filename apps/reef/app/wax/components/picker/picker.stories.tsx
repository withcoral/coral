import type { Meta, StoryObj } from '@storybook/react-vite'

import { useState } from 'react'
import { expect, userEvent, within } from 'storybook/test'

import { Picker, type PickerOption } from './picker'

const meta: Meta<typeof Picker> = {
  component: Picker,
  title: 'Wax/Picker',
}

export default meta
type Story = StoryObj<typeof Picker>

const STATUS_OPTIONS: readonly PickerOption[] = [
  { icon: 'ListFilter', label: 'All statuses', value: 'all' },
  { icon: { color: 'success', name: 'CircleCheck' }, label: 'Connected', value: 'connected' },
  {
    icon: { color: 'tertiary', name: 'CircleDashed' },
    label: 'Not connected',
    value: 'not_connected',
  },
  {
    icon: { color: 'error', name: 'CircleAlert' },
    label: 'Needs reconnect',
    value: 'needs_reconnect',
  },
]

const METHOD_OPTIONS: readonly PickerOption[] = [
  { group: 'Suggested', label: 'OAuth authorization code', value: 'oauth' },
  { group: 'Other', label: 'Bearer token', value: 'bearer' },
  { group: 'Other', label: 'No authentication', value: 'none' },
]

export const Default: Story = {
  render: function Render() {
    const [status, setStatus] = useState('all')
    const [method, setMethod] = useState('oauth')

    return (
      <div style={{ display: 'flex', gap: '24px' }}>
        <Picker
          ariaLabel="Filter by status"
          announceValue
          onChange={setStatus}
          options={STATUS_OPTIONS}
          value={status}
        />
        <Picker
          ariaLabel="Sign-in method"
          onChange={setMethod}
          options={METHOD_OPTIONS}
          value={method}
        />
      </div>
    )
  },
}

export const WithLabel: Story = {
  render: function Render() {
    const [status, setStatus] = useState('connected')
    const [method, setMethod] = useState('oauth')

    return (
      <div style={{ display: 'flex', gap: '24px' }}>
        <Picker label="Status" onChange={setStatus} options={STATUS_OPTIONS} value={status} />
        <Picker label="Sign-in" onChange={setMethod} options={METHOD_OPTIONS} value={method} />
      </div>
    )
  },
}

export const Invalid: Story = {
  render: function Render() {
    const [method, setMethod] = useState('')
    return (
      <Picker
        ariaLabel="Sign-in method"
        invalid
        onChange={setMethod}
        options={METHOD_OPTIONS}
        placeholder="Choose a method"
        value={method}
      />
    )
  },
}

// Catches: a fill trigger that takes the width of its current choice, so a new
// choice moves the column beside it.
export const FillKeepsItsWidth: Story = {
  render: function Render() {
    const [source, setSource] = useState('value')
    return (
      <div style={{ display: 'inline-grid', gridTemplateColumns: 'max-content 160px', gap: 8 }}>
        <Picker
          ariaLabel="Source"
          fill
          value={source}
          options={[
            { value: 'value', label: 'Value' },
            { value: 'research', label: 'research (Needs Enterprise)', group: 'Secret store' },
          ]}
          onChange={setSource}
        />
        <span>Beside</span>
      </div>
    )
  },
  play: async ({ canvas }) => {
    const trigger = canvas.getByRole('button', { name: 'Source' })
    const before = trigger.getBoundingClientRect().width
    await userEvent.click(trigger)
    await userEvent.click(
      await within(document.body).findByRole('menuitemradio', { name: /^research/ }),
    )
    await expect(trigger).toHaveTextContent(/^research \(Needs Enterprise\)$/)
    await expect(trigger.getBoundingClientRect().width).toBe(before)
  },
}

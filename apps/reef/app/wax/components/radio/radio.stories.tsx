import type { Meta, StoryObj } from '@storybook/react-vite'
import { useState } from 'react'
import { expect, waitFor } from 'storybook/test'

import { Button, Radio, Typography } from '@/wax/components'

const meta = {
  parameters: {
    layout: 'centered',
  },
  title: 'Wax/Radio',
} satisfies Meta

export default meta
type Story = StoryObj<typeof meta>

export const Default: Story = {
  render: () => {
    const [value, setValue] = useState('openapi')
    return (
      <Radio.Group aria-label="Source type" value={value} onValueChange={setValue}>
        <Radio.Item value="openapi">REST API (OpenAPI)</Radio.Item>
        <Radio.Item value="mcp">MCP server</Radio.Item>
      </Radio.Group>
    )
  },
  play: async ({ canvas, userEvent }) => {
    await expect(canvas.getByRole('radiogroup', { name: 'Source type' })).toBeInTheDocument()

    const openapi = canvas.getByRole('radio', { name: 'REST API (OpenAPI)' })
    const mcp = canvas.getByRole('radio', { name: 'MCP server' })
    await expect(openapi).toBeChecked()
    await expect(openapi.getBoundingClientRect().width).toBe(18)

    openapi.focus()
    await expect(getComputedStyle(openapi.closest('label')!).outlineStyle).toBe('solid')
    await userEvent.keyboard('{ArrowRight}')
    await expect(mcp).toBeChecked()
  },
}

export const DisabledItem: Story = {
  render: () => (
    <Radio.Group aria-label="Authentication" defaultValue="none">
      <Radio.Item value="none">None</Radio.Item>
      <Radio.Item value="bearer">Bearer token</Radio.Item>
      <Radio.Item disabled value="header">
        Custom header
      </Radio.Item>
    </Radio.Group>
  ),
  play: async ({ canvas, userEvent }) => {
    const none = canvas.getByRole('radio', { name: 'None' })
    const bearer = canvas.getByRole('radio', { name: 'Bearer token' })
    const header = canvas.getByRole('radio', { name: 'Custom header' })

    await expect(none).toBeChecked()
    await userEvent.click(header)
    await expect(none).toBeChecked()
    await expect(header).not.toBeChecked()

    await userEvent.click(bearer)
    await expect(bearer).toBeChecked()
  },
}

export const Cards: Story = {
  render: () => (
    <div style={{ width: 360 }}>
      <Radio.Group layout="stack" aria-label="Account" defaultValue="shared">
        <Radio.Item
          variant="card"
          value="shared"
          description="People and agents use this shared account for calls."
        >
          One shared account
        </Radio.Item>
        <Radio.Item
          variant="card"
          value="caller"
          description="Connect your account when you first use this provider."
        >
          Individual accounts
        </Radio.Item>
        <Radio.Item
          variant="card"
          value="disabled"
          disabled
          description="This option is not available."
        >
          Unavailable account
        </Radio.Item>
      </Radio.Group>
    </div>
  ),
  play: async ({ canvas, userEvent }) => {
    const shared = canvas.getByRole('radio', { name: 'One shared account' })
    await expect(shared).toHaveAccessibleDescription(
      'People and agents use this shared account for calls.',
    )
    shared.focus()
    await userEvent.keyboard('{ArrowDown}')
    await expect(canvas.getByRole('radio', { name: 'Individual accounts' })).toBeChecked()
    await expect(canvas.getByRole('radio', { name: 'Unavailable account' })).toHaveAttribute(
      'aria-disabled',
      'true',
    )
  },
}

export const CardWithAction: Story = {
  render: () => (
    <div style={{ width: 320 }}>
      <Radio.Group layout="stack" aria-label="Account" defaultValue="shared">
        <Radio.Item
          variant="card"
          value="shared"
          description="People and agents use this shared account for calls."
          action={<Button.TextButton size="32">Continue sign-in</Button.TextButton>}
          fields="Complete sign-in in your browser. Coral checks its status automatically."
        >
          One shared account
        </Radio.Item>
      </Radio.Group>
    </div>
  ),
}

/**
 * A click anywhere on the card chooses it, such as on a plan's price or its
 * features. The price stays level with the name.
 */
export const ClickableCards: Story = {
  render: () => (
    <div style={{ width: 560 }}>
      <Radio.Group layout="grid" aria-label="Plan" defaultValue="small">
        {[
          { value: 'small', name: 'Small', price: '$10/month', feature: '5 seats' },
          { value: 'large', name: 'Large', price: '$50/month', feature: '50 seats' },
        ].map((plan) => (
          <Radio.Item
            key={plan.value}
            variant="card"
            value={plan.value}
            clickableCard
            action={<Typography.BodyStrong as="span">{plan.price}</Typography.BodyStrong>}
            fields={<Typography.Body as="span">{plan.feature}</Typography.Body>}
          >
            {plan.name}
          </Radio.Item>
        ))}
      </Radio.Group>
    </div>
  ),
  play: async ({ canvas, userEvent }) => {
    const large = canvas.getByRole('radio', { name: 'Large' })
    await userEvent.click(canvas.getByText('50 seats'))
    await expect(large).toBeChecked()
    await userEvent.click(canvas.getByText('$10/month'))
    await expect(canvas.getByRole('radio', { name: 'Small' })).toBeChecked()
    // The price stays on the name's row.
    const name = canvas.getByText('Large').getBoundingClientRect()
    const price = canvas.getByText('$50/month').getBoundingClientRect()
    await expect(Math.abs(price.top - name.top)).toBeLessThan(4)
  },
}

const authenticationOptions = [
  'None',
  'API key',
  'Bearer token',
  'Basic auth',
  'OAuth 2.0',
  'Custom header',
  'AWS SigV4',
]

export const ManyOptions: Story = {
  render: () => (
    <div style={{ width: 320 }}>
      <ManyOptionsExample />
    </div>
  ),
  play: async ({ canvas, userEvent }) => {
    const group = canvas.getByRole('radiogroup', { name: 'Authentication type' })
    const viewport = group.closest<HTMLElement>('[data-id$="-viewport"]')

    await expect(viewport).toBeDefined()
    await expect(viewport?.scrollWidth).toBeGreaterThan(viewport?.clientWidth ?? 0)
    await expect(getComputedStyle(viewport!).overflowY).toBe('hidden')
    await expect(getComputedStyle(viewport!).maskImage).toContain('linear-gradient')

    const none = canvas.getByRole('radio', { name: 'None' })
    const sigV4 = canvas.getByRole('radio', { name: 'AWS SigV4' })
    none.focus()
    await userEvent.keyboard(
      '{ArrowRight}{ArrowRight}{ArrowRight}{ArrowRight}{ArrowRight}{ArrowRight}',
    )
    await expect(sigV4).toBeChecked()
    await waitFor(() => expect(viewport?.scrollLeft).toBeGreaterThan(0))
  },
}

function ManyOptionsExample() {
  const [value, setValue] = useState(authenticationOptions[0])
  return (
    <Radio.Group aria-label="Authentication type" onValueChange={setValue} value={value}>
      {authenticationOptions.map((option) => (
        <Radio.Item key={option} value={option}>
          {option}
        </Radio.Item>
      ))}
    </Radio.Group>
  )
}

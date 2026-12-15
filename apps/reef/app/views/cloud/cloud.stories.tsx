import type { Meta, StoryObj } from '@storybook/react-vite'
import { createRoutesStub } from 'react-router'
import { expect, screen, userEvent, waitFor, within } from 'storybook/test'
import { BillingPage } from './billing-page'
import { OrganizationGeneralPage } from './organization-general-page'
import { PausedExecutionsBanner } from './paused-executions-banner'
import type { CloudBillingView } from './types'

const FORM = { csrf: 'storybook-csrf', requestId: '00000000-0000-4000-8000-000000000001' }

const teamTrialFixture: CloudBillingView = {
  plan: 'team',
  scheduledPlan: null,
  state: 'trialing',
  trialEndsAt: '2026-12-24T12:00:00Z',
  trialDaysLeft: 14,
  currentPeriodStart: '2026-12-10T00:00:00Z',
  currentPeriodEnd: '2027-01-10T00:00:00Z',
  selfServe: true,
  collectionMethod: 'charge_automatically',
  executions: {
    used: 1200,
    included: 25000,
    estimatedOverageCents: 0,
  },
  monthlySpendLimitCents: null,
  executionsPausedReason: null,
}

const meta = {
  title: 'Views/CloudBillingAndLifecycle',
  component: BillingPage,
  decorators: [
    (Story) => {
      const Stub = createRoutesStub([
        {
          path: '*',
          Component: Story,
          action: async () => ({ error: null, message: 'Saved.' }),
        },
      ])
      return <Stub initialEntries={['/organization/billing']} />
    },
  ],
  parameters: { layout: 'fullscreen' },
  args: {
    view: teamTrialFixture,
    form: FORM,
  },
} satisfies Meta<typeof BillingPage>

export default meta
type Story = StoryObj<typeof meta>

export const TeamFreeTrialSelfServe: Story = {
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByText('Team ($99/month)')).toBeVisible()
    await expect(canvas.getByText('Free trial (14 days left)')).toBeVisible()
    await expect(canvas.getByText('Card')).toBeVisible()
    await expect(canvas.getByText('1,200 of 25,000 included executions used')).toBeVisible()
    await expect(canvas.getByText('No overage limit')).toBeVisible()
    await expect(canvas.getByLabelText('Monthly overage limit (USD)')).toHaveAttribute(
      'placeholder',
      '0',
    )
    await expect(canvas.getByRole('button', { name: 'Save overage limit' })).toBeVisible()
    await expect(
      canvas.getByRole('progressbar', { name: 'Included executions used' }),
    ).toHaveAttribute('aria-valuenow', '1200')
    await expect(canvas.getByRole('button', { name: 'Manage card & invoices' })).toBeVisible()

    await userEvent.click(
      canvas.getByRole('button', { name: 'Upgrade to Enterprise ($499/month)' }),
    )
    const dialog = await screen.findByRole('dialog', {
      name: 'Upgrade to Enterprise ($499/month)',
    })
    await waitFor(() =>
      expect(within(dialog).getByRole('button', { name: 'Upgrade to Enterprise' })).toBeVisible(),
    )
  },
}

export const EnterpriseActiveWithSpendLimit: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plan: 'enterprise',
      state: 'active',
      trialEndsAt: null,
      trialDaysLeft: null,
      executions: {
        used: 108500,
        included: 100000,
        estimatedOverageCents: 3400,
      },
      monthlySpendLimitCents: 60000,
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByText('Enterprise ($499/month)')).toBeVisible()
    await expect(canvas.getByText('Active')).toBeVisible()
    await expect(canvas.getByText('Overage limit: $600 / month')).toBeVisible()
    await expect(canvas.getByText('Estimated overage: $34')).toBeVisible()
    await expect(canvas.getByRole('button', { name: 'Remove overage limit' })).toBeVisible()
    await expect(canvas.getByRole('button', { name: 'Switch to Team ($99/month)' })).toBeVisible()
  },
}

export const EnterpriseScheduledDowngrade: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plan: 'enterprise',
      scheduledPlan: 'team',
      state: 'active',
      trialEndsAt: null,
      trialDaysLeft: null,
      monthlySpendLimitCents: 0,
      executionsPausedReason: 'spend_limit_reached',
      executions: {
        used: 100000,
        included: 100000,
        estimatedOverageCents: 0,
      },
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByText('Switches to Team ($99/month) on Jan 10, 2027.')).toBeVisible()
    await expect(canvas.getByText('Overage limit reached: $0 / month')).toBeVisible()
    await expect(canvas.getByLabelText('Monthly overage limit (USD)')).toHaveValue('0')
    await expect(canvas.getByRole('button', { name: 'Remove overage limit' })).toBeVisible()
    await expect(canvas.getByRole('button', { name: 'Keep Enterprise ($499/month)' })).toBeVisible()
  },
}

export const EnterpriseTrialImmediateDowngrade: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plan: 'enterprise',
      executions: {
        used: 2000,
        included: 100000,
        estimatedOverageCents: 0,
      },
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await userEvent.click(canvas.getByRole('button', { name: 'Switch to Team ($99/month)' }))
    const dialog = await screen.findByRole('dialog', { name: 'Switch to Team ($99/month)' })
    await waitFor(() =>
      expect(
        within(dialog).getByText(
          'Switch immediately to Team ($99/month) with 25,000 included monthly executions. Enterprise features turn off immediately.',
        ),
      ).toBeVisible(),
    )
  },
}

export const EnterpriseInvoiced: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plan: 'enterprise',
      state: 'active',
      trialEndsAt: null,
      trialDaysLeft: null,
      selfServe: false,
      collectionMethod: 'send_invoice',
      executions: {
        used: 15000,
        included: 100000,
        estimatedOverageCents: 0,
      },
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByText('Invoice')).toBeVisible()
    await expect(canvas.getByRole('button', { name: 'View invoices' })).toBeVisible()
    await expect(canvas.getByRole('link', { name: 'Contact us' })).toBeVisible()
    expect(
      canvas.queryByRole('button', { name: /Switch to Team|Upgrade to Enterprise/ }),
    ).toBeNull()
  },
}

export const PausedBannerOwnerPaymentRequired: Story = {
  render: () => (
    <PausedExecutionsBanner form={FORM} organizationOwner={true} reason="payment_required" />
  ),
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByRole('alert')).toHaveTextContent(
      'Program executions are paused: payment required',
    )
    await expect(canvas.getByRole('button', { name: 'Update payment in Stripe' })).toBeVisible()
  },
}

export const PausedBannerOwnerSpendLimitReached: Story = {
  render: () => (
    <PausedExecutionsBanner form={FORM} organizationOwner={true} reason="spend_limit_reached" />
  ),
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(
      canvas.getByText('Program executions are paused: monthly overage limit reached'),
    ).toBeVisible()
    await expect(
      canvas.getByText(
        'Increase or remove your monthly overage limit to resume program executions.',
      ),
    ).toBeVisible()
    const link = canvas.getByRole('link', { name: 'Adjust overage limit' })
    await expect(link).toHaveAttribute('href', '/organization/billing#spend-limit')
  },
}

export const PausedBannerMemberReadOnly: Story = {
  render: () => (
    <PausedExecutionsBanner form={FORM} organizationOwner={false} reason="payment_required" />
  ),
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(
      canvas.getByText(
        'Ask an organization owner to update the payment method in Billing & Usage.',
      ),
    ).toBeVisible()
    expect(canvas.queryByRole('button', { name: 'Update payment in Stripe' })).toBeNull()
    expect(canvas.queryByRole('link', { name: 'Adjust overage limit' })).toBeNull()
  },
}

export const DeleteOrganizationConfirmationGate: Story = {
  render: () => <OrganizationGeneralPage form={FORM} organizationName="acme" />,
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await userEvent.click(canvas.getByRole('button', { name: 'Delete organization' }))
    const dialog = await screen.findByRole('dialog', { name: 'Delete organization' })
    const confirmInput = within(dialog).getByLabelText('Type acme to confirm')
    const deleteButton = within(dialog).getByRole('button', { name: 'Delete organization' })

    await waitFor(() => expect(deleteButton).toBeDisabled())
    await userEvent.type(confirmInput, 'wrong')
    await expect(deleteButton).toBeDisabled()

    await userEvent.clear(confirmInput)
    await userEvent.type(confirmInput, 'acme')
    await expect(deleteButton).toBeEnabled()
  },
}

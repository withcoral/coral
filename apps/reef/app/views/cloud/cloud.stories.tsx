import type { Meta, StoryObj } from '@storybook/react-vite'
import { useRef, useState } from 'react'
import { createRoutesStub, useActionData, useLoaderData, useNavigation } from 'react-router'
import { expect, screen, userEvent, waitFor, within } from 'storybook/test'
import { BillingPage, type BillingPageProps } from './billing-page'
import { OrganizationGeneralPage } from './organization-general-page'
import { Sidebar } from '@/components/sidebar/sidebar'
import { AppFrame } from '@/wax/components/app-frame'
import { PageLayout } from '@/wax/components/page-layout'
import { ToastContainer } from '@/wax/components/toast'
import { Typography } from '@/wax/components/typography'
import { PausedExecutionsBanner } from './paused-executions-banner'
import { type BillingOption, type CloudBillingView, parseSpendLimitCents } from './types'

const FORM = { csrf: 'storybook-csrf', requestId: '00000000-0000-4000-8000-000000000001' }

const team: BillingOption = {
  name: 'Team',
  price: '$99',
  cadence: '/ month',
  allowance: '25,000 runs a month',
  lead: '',
  highlights: ['Unlimited users and workspaces', 'Approvals, roles and groups'],
  current: true,
  contactSales: false,
  change: null,
}

const business: BillingOption = {
  ...team,
  name: 'Business',
  price: '$499',
  allowance: '100,000 runs a month',
  lead: '',
  highlights: ['Everything in Team', 'Support via Dedicated Slack / MS Teams Channel'],
}

const enterprise: BillingOption = {
  ...team,
  name: 'Enterprise',
  price: 'Custom',
  cadence: '',
  allowance: 'Annual contract',
  lead: 'From 800,000 runs a month',
  highlights: ['Everything in Business, plus volume pricing', 'Run Coral in your own cloud (BYOC)'],
  current: false,
  contactSales: true,
}

const upgrade = {
  id: 'offer_a',
  label: 'Upgrade to Business',
  confirmation: 'Switch to Business ($499/month) immediately. Your trial end date stays the same.',
  primary: true,
}

const switchAtPeriodEnd = {
  id: 'offer_b',
  label: 'Switch to Team',
  confirmation: 'Switch to Team ($99/month) on Jan 10, 2027.',
  primary: false,
}

const keep = {
  id: 'offer_c',
  label: 'Keep Business',
  confirmation: 'Cancel the scheduled change and keep Business ($499/month).',
  primary: false,
}

const businessPlans = [{ ...team, current: false, change: switchAtPeriodEnd }, business, enterprise]
const scheduledChange = 'Switches to Team ($99/month) on Jan 10, 2027.'
const scheduledPlans = [{ ...team, current: false }, { ...business, change: keep }, enterprise]

const teamTrialFixture: CloudBillingView = {
  plans: [monthly(team), { ...monthly(business), current: false, change: upgrade }, enterprise],
  scheduledChange: null,
  overageRate: '$4.00 per 1,000 runs',
  portalLabel: 'Manage card & invoices',
  canSetSpendLimit: true,
  state: 'trialing',
  trialEndsAt: '2026-12-24T12:00:00Z',
  trialDaysLeft: 14,
  currentPeriodStart: '2026-12-10T00:00:00Z',
  currentPeriodEnd: '2027-01-10T00:00:00Z',
  collectionMethod: 'charge_automatically',
  executions: {
    used: 1200,
    included: 25000,
    estimatedOverageCents: 0,
  },
  monthlySpendLimitCents: null,
  executionsPausedReason: null,
}

interface StubResult {
  error: string | null
  message?: string
}

/**
 * Stands in for `routes/organization-billing.tsx`'s action: the same messages
 * and validation. It changes the view the loader serves, as the real action
 * changes Coral, so a story's forms and dialogs act as they do in the app.
 */
async function stubAction(
  store: { view: CloudBillingView },
  request: Request,
): Promise<StubResult> {
  const form = await request.formData()
  const intent = form.get('intent')
  if (intent === 'setSpendLimit') {
    const mode = form.get('limitMode')
    if (mode !== 'set' && mode !== 'clear') throw new Response('Invalid form', { status: 400 })
    if (mode === 'clear') {
      store.view = { ...store.view, monthlySpendLimitCents: null, executionsPausedReason: null }
      return { error: null }
    }
    const cents = parseSpendLimitCents(String(form.get('dollars') ?? ''))
    if (cents === null) {
      return { error: 'Enter a monthly overage limit of $0 or more.' }
    }
    const limit = Number(cents)
    const estimate = store.view.executions.estimatedOverageCents
    if (estimate === null) throw new Response('Overage unavailable', { status: 409 })
    const reached = estimate >= limit
    store.view = {
      ...store.view,
      monthlySpendLimitCents: limit,
      executionsPausedReason: reached ? 'spend_limit_reached' : null,
    }
    return { error: null }
  }
  if (intent === 'switchPlan') {
    const id = form.get('changeId')
    const selected = store.view.plans.find((plan) => plan.change?.id === id)
    if (!selected || form.has('plan')) throw new Response('Invalid form', { status: 400 })
    if (id === 'expired') {
      // Another owner changed the plan but kept the same billing period.
      store.view = {
        ...teamTrialFixture,
        plans: [...teamTrialFixture.plans, { ...annual(team, '$948', '$79'), current: false }],
      }
      return { error: 'Reload the page to get the latest billing settings.' }
    }
    store.view =
      id === switchAtPeriodEnd.id
        ? { ...store.view, plans: scheduledPlans, scheduledChange }
        : {
            ...store.view,
            plans: store.view.plans.map((plan) => ({
              ...plan,
              current: plan === selected,
              change: null,
            })),
            scheduledChange: null,
          }
    return { error: null, message: 'Updated subscription.' }
  }
  return { error: 'Storybook does not open Stripe.' }
}

/** Renders the page from the stub's loader, as the route does after each action. */
function LiveBillingPage(args: BillingPageProps) {
  const view = useLoaderData<CloudBillingView>()
  const result = useActionData<StubResult>()
  const navigation = useNavigation()
  return <BillingPage {...args} view={view} pending={navigation.state !== 'idle'} result={result} />
}

const meta = {
  title: 'Views/CloudBillingAndLifecycle',
  component: BillingPage,
  decorators: [
    (Story, { args }) => {
      const store = useRef({ view: args.view })
      const [Stub] = useState(() =>
        createRoutesStub([
          {
            path: '*',
            Component: Story,
            loader: () => store.current.view,
            action: ({ request }) => stubAction(store.current, request),
          },
        ]),
      )
      return (
        <div style={{ height: '100vh' }}>
          <Stub initialEntries={['/organization/billing']} />
          <ToastContainer />
        </div>
      )
    },
  ],
  render: (args) => <LiveBillingPage {...args} />,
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
    await expect(canvas.getByRole('heading', { name: 'Team', level: 2 })).toBeVisible()
    expect(canvas.queryByRole('radiogroup', { name: 'Billing period' })).toBeNull()
    await expect(canvas.getByText('Free trial (14 days left)')).toBeVisible()
    await expect(canvas.getByText('Payment: Card')).toBeVisible()
    await expect(canvas.getByText('1,200 of 25,000 included runs used')).toBeVisible()
    await expect(
      canvas.getByText('No overage limit. To cap your monthly bill, set a limit.'),
    ).toBeVisible()
    await expect(canvas.getByRole('button', { name: 'Set overage limit' })).toBeVisible()
    await expect(canvas.getByRole('progressbar', { name: 'Included runs used' })).toHaveAttribute(
      'aria-valuenow',
      '1200',
    )
    await expect(canvas.getByRole('button', { name: 'Manage card & invoices' })).toBeVisible()

    await userEvent.click(canvas.getByRole('button', { name: 'Upgrade to Business' }))
    const dialog = await screen.findByRole('dialog', {
      name: 'Upgrade to Business',
    })
    await waitFor(() =>
      expect(within(dialog).getByRole('button', { name: 'Upgrade to Business' })).toBeVisible(),
    )
  },
}

export const AnnualOffer: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plans: [
        team,
        {
          ...business,
          name: 'Research',
          price: '£270',
          cadence: '/ year',
          current: false,
          change: {
            id: 'opaque_411',
            label: 'Choose Research',
            confirmation: 'Pay £270 for the next year.',
            primary: true,
          },
        },
      ],
      portalLabel: null,
      canSetSpendLimit: false,
      overageRate: null,
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    expect(canvas.queryByRole('radiogroup', { name: 'Billing period' })).toBeNull()
    expect(canvas.queryByRole('button', { name: 'Manage card & invoices' })).toBeNull()
    await userEvent.click(canvas.getByRole('button', { name: 'Choose Research' }))
    const dialog = within(await screen.findByRole('dialog', { name: 'Choose Research' }))
    await waitFor(() => expect(dialog.getByText('Pay £270 for the next year.')).toBeVisible())
    await userEvent.click(dialog.getByRole('button', { name: 'Choose Research' }))
    await expect(await canvas.findByRole('heading', { name: 'Research', level: 2 })).toBeVisible()
    await expect(canvas.getByText('£270 / year')).toBeVisible()
    await waitFor(() => expect(screen.getByText('Updated subscription.')).toBeVisible())
  },
}

function monthly(plan: BillingOption) {
  return {
    ...plan,
    comparison: {
      period: 'Monthly',
      savings: '',
      name: plan.name,
      price: plan.price,
      unit: '/ month',
      billing: 'Billed monthly',
    },
  }
}

function annual(plan: BillingOption, price: string, equivalent: string) {
  return {
    ...plan,
    price,
    cadence: '/ year',
    comparison: {
      period: 'Annual',
      savings: 'Save 20%',
      name: plan.name,
      price: equivalent,
      unit: '/ month',
      billing: `${price} billed annually`,
    },
  }
}

export const SameNameTrialChange: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plans: [
        monthly(team),
        {
          ...annual(team, '$948', '$79'),
          current: false,
          change: {
            id: 'opaque_trial_year',
            label: 'Choose annual billing',
            confirmation: 'Switch to Team ($948/year) today. Your trial end date stays the same.',
            primary: false,
          },
        },
      ],
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const current = within(canvas.getByRole('region', { name: 'Current plan' }))
    await expect(current.getByText('$99 / month')).toBeVisible()
    await expect(canvas.getByRole('radio', { name: 'Monthly' })).toBeChecked()
    expect(canvas.queryByRole('button', { name: 'Choose annual billing' })).toBeNull()
    await userEvent.click(canvas.getByRole('radio', { name: 'Annual Save 20%' }))
    await expect(current.getByText('$99 / month')).toBeVisible()
    await userEvent.click(canvas.getByRole('button', { name: 'Choose annual billing' }))
    const dialog = within(await screen.findByRole('dialog', { name: 'Choose annual billing' }))
    await waitFor(() => expect(dialog.getByText(/Switch to Team \(\$948\/year\)/)).toBeVisible())
    await userEvent.click(dialog.getByRole('button', { name: 'Choose annual billing' }))
    await expect(await current.findByText('$948 / year')).toBeVisible()
    // The new price shows before the dialog closes. Until it closes, the page is aria-hidden and
    // role queries find none of its headings.
    await waitFor(() =>
      expect(screen.queryByRole('dialog', { name: 'Choose annual billing' })).toBeNull(),
    )
    await expect(current.getByRole('heading', { name: 'Team' })).toBeVisible()
  },
}

export const SeparateRenewalAndUsage: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      state: 'active',
      trialEndsAt: null,
      trialDaysLeft: null,
      plans: [
        {
          ...monthly(team),
          current: false,
          change: {
            ...switchAtPeriodEnd,
            id: 'opaque_month',
            label: 'Choose monthly billing',
            confirmation: 'Switch to Team ($99/month) on Dec 10, 2027.',
          },
        },
        {
          ...monthly(business),
          current: false,
          change: {
            ...switchAtPeriodEnd,
            id: 'opaque_next',
            label: 'Switch at renewal',
            confirmation: 'Switch to Business ($499/month) on Dec 10, 2027.',
          },
        },
        {
          ...annual(team, '$948', '$79'),
          name: 'Team Annual',
          cadence: '/ year · Renews Dec 10, 2027',
        },
        {
          ...annual(business, '$4,788', '$399'),
          name: 'Business Annual',
          current: false,
          change: {
            ...upgrade,
            id: 'opaque_now',
            label: 'Upgrade today',
            confirmation: 'Pay the difference today.',
          },
        },
        enterprise,
      ],
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    const current = within(canvas.getByRole('region', { name: 'Current plan' }))
    await expect(current.getByText('$948 / year · Renews Dec 10, 2027')).toBeVisible()
    await expect(current.getByText(/Usage resets Jan 10, 2027/)).toBeVisible()
    const plans = within(canvas.getByRole('region', { name: 'Plans' }))
    await expect(plans.getByRole('radio', { name: 'Annual Save 20%' })).toBeChecked()
    await expect(plans.getByText('$399')).toBeVisible()
    await expect(plans.getByText('$4,788 billed annually')).toBeVisible()
    await expect(plans.getByText('Current plan')).toBeVisible()
    expect(plans.queryByRole('button', { name: 'Switch at renewal' })).toBeNull()
    await userEvent.click(plans.getByRole('radio', { name: 'Monthly' }))
    await expect(plans.getByRole('button', { name: 'Switch at renewal' })).toBeVisible()
    await expect(plans.getByRole('link', { name: 'Contact us' })).toBeVisible()
    expect(plans.queryByText('Current plan')).toBeNull()
    expect(plans.queryByRole('button', { name: 'Upgrade today' })).toBeNull()
    await expect(current.getByText('$948 / year · Renews Dec 10, 2027')).toBeVisible()
    await userEvent.click(plans.getByRole('radio', { name: 'Annual Save 20%' }))
    await userEvent.click(plans.getByRole('button', { name: 'Upgrade today' }))
    const dialog = within(await screen.findByRole('dialog', { name: 'Upgrade today' }))
    await waitFor(() => expect(dialog.getByText('Pay the difference today.')).toBeVisible())
    await userEvent.click(dialog.getByRole('button', { name: 'Upgrade today' }))
    await expect(await current.findByRole('heading', { name: 'Business Annual' })).toBeVisible()
    await expect(current.getByText('$4,788 / year')).toBeVisible()
  },
}

export const SinglePeriodSavings: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plans: [
        annual(team, '$948', '$79'),
        { ...annual(business, '$4,788', '$399'), current: false },
        enterprise,
      ],
    },
  },
  play: async ({ canvasElement }) => {
    const plans = within(within(canvasElement).getByRole('region', { name: 'Plans' }))
    expect(plans.queryByRole('radiogroup')).toBeNull()
    await expect(plans.getByText('Annual')).toBeVisible()
    await expect(plans.getByText('Save 20%')).toBeVisible()
  },
}

export const StaleOffer: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plans: [
        monthly(business),
        {
          ...annual(business, '$4,788', '$399'),
          current: false,
          change: {
            ...upgrade,
            id: 'expired',
            label: 'Accept old terms',
            confirmation: 'Switch to Business Annual.',
          },
        },
      ],
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await userEvent.click(canvas.getByRole('radio', { name: 'Annual Save 20%' }))
    await userEvent.click(canvas.getByRole('button', { name: 'Accept old terms' }))
    const dialog = within(await screen.findByRole('dialog', { name: 'Accept old terms' }))
    await waitFor(() =>
      expect(dialog.getByRole('button', { name: 'Accept old terms' })).toBeVisible(),
    )
    await userEvent.click(dialog.getByRole('button', { name: 'Accept old terms' }))
    await expect(await canvas.findByRole('button', { name: 'Upgrade to Business' })).toBeVisible()
    await expect(canvas.getByRole('radio', { name: 'Monthly' })).toBeChecked()
    await waitFor(() =>
      expect(screen.getByText('Reload the page to get the latest billing settings.')).toBeVisible(),
    )
  },
}

export const EnterpriseActiveWithSpendLimit: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plans: businessPlans,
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
    await expect(canvas.getByRole('heading', { name: 'Business', level: 2 })).toBeVisible()
    await expect(canvas.getByText('Active')).toBeVisible()
    await expect(canvas.getByText('$34 of $600 overage limit used')).toBeVisible()
    await expect(canvas.getByText('Estimated overage: $34')).toBeVisible()
    await expect(canvas.getByRole('button', { name: 'Remove limit' })).toBeVisible()
    await expect(canvas.getByRole('button', { name: 'Switch to Team' })).toBeVisible()
  },
}

export const EnterpriseScheduledDowngrade: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plans: scheduledPlans,
      scheduledChange,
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
    await expect(canvas.getByText('$0 limit')).toBeVisible()
    await expect(
      canvas.getByText(
        'Monthly overage limit reached. To resume new runs, raise or remove the limit.',
      ),
    ).toBeVisible()
    await expect(canvas.getByRole('button', { name: 'Remove limit' })).toBeVisible()
    await expect(canvas.getByRole('button', { name: 'Keep Business' })).toBeVisible()

    await userEvent.click(canvas.getByRole('button', { name: 'Set overage limit' }))
    const dialog = await screen.findByRole('dialog', { name: 'Set overage limit' })
    await waitFor(() =>
      expect(within(dialog).getByLabelText('Monthly overage limit (USD)')).toHaveValue('0'),
    )
    await waitFor(() => expect(within(dialog).getByRole('button', { name: 'Save' })).toBeVisible())
  },
}

export const EnterpriseTrialImmediateDowngrade: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plans: [
        {
          ...team,
          current: false,
          change: {
            ...switchAtPeriodEnd,
            id: 'offer_d',
            confirmation:
              'Switch immediately to Team ($99/month). Your trial end date stays the same.',
          },
        },
        business,
        enterprise,
      ],
      executions: {
        used: 2000,
        included: 100000,
        estimatedOverageCents: 0,
      },
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await userEvent.click(canvas.getByRole('button', { name: 'Switch to Team' }))
    const dialog = await screen.findByRole('dialog', { name: 'Switch to Team' })
    await waitFor(() =>
      expect(
        within(dialog).getByText(
          'Switch immediately to Team ($99/month). Your trial end date stays the same.',
        ),
      ).toBeVisible(),
    )
  },
}

export const EnterpriseInvoiced: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plans: [{ ...enterprise, current: true }],
      state: 'active',
      trialEndsAt: null,
      trialDaysLeft: null,
      portalLabel: 'View invoices',
      overageRate: null,
      canSetSpendLimit: false,
      collectionMethod: 'send_invoice',
      monthlySpendLimitCents: 0,
      executions: {
        used: 15000,
        included: null,
        estimatedOverageCents: null,
      },
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByText('Payment: Invoice')).toBeVisible()
    expect(canvas.queryByRole('button', { name: 'Set overage limit' })).toBeNull()
    await expect(canvas.getByText('15,000 runs used')).toBeVisible()
    await expect(
      canvas.getByText('Your saved $0 overage limit does not apply to this plan.'),
    ).toBeVisible()
    expect(canvas.queryByRole('progressbar', { name: 'Included runs used' })).toBeNull()
    expect(canvas.queryByText(/Estimated overage/)).toBeNull()
    expect(canvas.queryByText(/Extra runs above/)).toBeNull()
    await expect(canvas.getByRole('button', { name: 'View invoices' })).toBeVisible()
    await expect(canvas.getByRole('link', { name: 'Contact us' })).toBeVisible()
    expect(canvas.queryByRole('button', { name: /Switch to Team|Upgrade to Business/ })).toBeNull()
  },
}

export const BusinessOverageLimitReached: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      plans: businessPlans,
      state: 'active',
      trialEndsAt: null,
      trialDaysLeft: null,
      monthlySpendLimitCents: 10000,
      executionsPausedReason: 'spend_limit_reached',
      executions: { used: 125000, included: 100000, estimatedOverageCents: 10000 },
    },
  },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByText('$100 of $100 overage limit used')).toBeVisible()
    await expect(canvas.getByRole('progressbar', { name: 'Overage limit used' })).toHaveAttribute(
      'aria-valuenow',
      '10000',
    )
    await expect(
      canvas.getByText(
        'Monthly overage limit reached. To resume new runs, raise or remove the limit.',
      ),
    ).toBeVisible()
  },
}

export const SetOverageLimit: Story = {
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await userEvent.click(canvas.getByRole('button', { name: 'Set overage limit' }))
    const dialog = await screen.findByRole('dialog', { name: 'Set overage limit' })
    const field = within(dialog).getByLabelText('Monthly overage limit (USD)')
    await userEvent.type(field, '100')
    await userEvent.click(within(dialog).getByRole('button', { name: 'Save' }))
    await waitFor(() => expect(canvas.getByText('$0 of $100 overage limit used')).toBeVisible())
    // The new limit shows before the dialog closes. Until it closes, the page is aria-hidden and
    // role queries find none of its buttons.
    await waitFor(() =>
      expect(screen.queryByRole('dialog', { name: 'Set overage limit' })).toBeNull(),
    )
    // The row shows the new limit, so no toast confirms it.
    expect(screen.queryByText(/overage limit\./)).toBeNull()
    await expect(canvas.getByRole('button', { name: 'Remove limit' })).toBeVisible()
  },
}

export const PausedBannerOwnerPaymentRequired: Story = {
  render: () => (
    <PausedExecutionsBanner form={FORM} organizationOwner={true} reason="payment_required" />
  ),
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement)
    await expect(canvas.getByRole('alert')).toHaveTextContent(
      'Runs are paused until you update your payment method',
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
      canvas.getByText('Runs are paused because you reached your monthly overage limit'),
    ).toBeVisible()
    await expect(
      canvas.getByText('To resume runs, raise or remove your monthly overage limit.'),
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
        'To resume runs, ask an organization owner to update the payment method in Billing & usage.',
      ),
    ).toBeVisible()
    expect(canvas.queryByRole('button', { name: 'Update payment in Stripe' })).toBeNull()
    expect(canvas.queryByRole('link', { name: 'Adjust overage limit' })).toBeNull()
  },
}

const SIDEBAR_WORKSPACE = {
  path: '/workspaces/demo',
  displayName: 'Operations team',
  effectiveRole: 'owner' as const,
  mcpEndpoint: 'https://coral.example.com/mcp',
  etag: 'etag',
  state: 'active' as const,
}

/** The paused banner where the app shell puts it: above the page, beside the sidebar. */
function InApp({
  reason,
  owner,
  area,
  children,
}: {
  reason: 'payment_required' | 'spend_limit_reached'
  owner: boolean
  area: 'work' | 'settings'
  children: React.ReactNode
}) {
  return (
    <AppFrame
      navigation={
        <Sidebar
          area={area}
          auth={{ mode: 'required', csrfToken: 'storybook' }}
          cloudManaged
          form={FORM}
          initialIsMinimized={false}
          organizationOwner={owner}
          userName="Alex Morgan"
          workspace={SIDEBAR_WORKSPACE}
          workspaces={[SIDEBAR_WORKSPACE]}
        />
      }
    >
      <PausedExecutionsBanner form={FORM} organizationOwner={owner} reason={reason} />
      {children}
    </AppFrame>
  )
}

const limitReachedView: CloudBillingView = {
  ...teamTrialFixture,
  plans: businessPlans,
  state: 'active',
  trialEndsAt: null,
  trialDaysLeft: null,
  monthlySpendLimitCents: 10000,
  executionsPausedReason: 'spend_limit_reached',
  executions: { used: 125000, included: 100000, estimatedOverageCents: 10000 },
}

export const InAppLimitReachedOnBilling: Story = {
  args: { view: limitReachedView },
  render: (args) => (
    <InApp area="settings" owner reason="spend_limit_reached">
      <LiveBillingPage {...args} />
    </InApp>
  ),
  play: async ({ canvasElement }) => {
    // The banner takes its own height, so the page below it ends where the frame ends
    // and its own scroller reaches the bottom, rather than being cut off.
    const frame = canvasElement.querySelector('main')?.firstElementChild
    const page = frame?.lastElementChild
    await expect(page).toBeTruthy()
    await expect(page!.getBoundingClientRect().bottom).toBeLessThanOrEqual(
      frame!.getBoundingClientRect().bottom + 1,
    )
  },
}

export const InAppPaymentRequiredOnBilling: Story = {
  args: {
    view: {
      ...teamTrialFixture,
      state: 'past_due',
      trialEndsAt: null,
      trialDaysLeft: null,
      executionsPausedReason: 'payment_required',
    },
  },
  render: (args) => (
    <InApp area="settings" owner reason="payment_required">
      <LiveBillingPage {...args} />
    </InApp>
  ),
}

export const InAppLimitReachedOnWorkspacePage: Story = {
  render: () => (
    <InApp area="work" owner={false} reason="spend_limit_reached">
      <PageLayout breadcrumbs={[{ id: 'overview', type: 'text', text: 'Overview' }]}>
        <Typography.Body>Workspace overview</Typography.Body>
      </PageLayout>
    </InApp>
  ),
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

import { useCallback, useEffect, useId, useRef } from 'react'
import { Form } from 'react-router'
import { CatalogToolbar } from '@/components/catalog'
import { ActionDialog, Fields } from '@/views/management/forms'
import type { ActionResult, FormContext } from '@/views/management/types'
import { Button, Card, Inputs, ProgressBar, Typography } from '@/wax/components'
import { addToast } from '@/wax/components/toast'
import { InfoTip } from '@/wax/components/tooltip'
import { Icon, type IconName } from '@/wax/components/icon'
import { PageLayout } from '@/wax/components/page-layout'
import { Pill, type PillColor } from '@/wax/components/pill'
import { BillingPortalForm } from './billing-portal-form'
import * as styles from './cloud.css'
import {
  type CloudBillingView,
  type CloudPlanId,
  type CloudSubscriptionStateId,
  formatDollarsInputFromCents,
  formatUsdFromCents,
  formatUtcDate,
} from './types'

const CONTACT_BILLING_URL = 'mailto:support@withcoral.com'

interface StatusMeta {
  label: string
  color: PillColor
  icon: IconName
}

function statusMeta(state: CloudSubscriptionStateId, trialDaysLeft: number | null): StatusMeta {
  switch (state) {
    case 'trialing': {
      const suffix =
        trialDaysLeft === null
          ? ''
          : trialDaysLeft === 1
            ? ' (1 day left)'
            : ` (${trialDaysLeft} days left)`
      return { label: `Free trial${suffix}`, color: 'blue', icon: 'Clock' }
    }
    case 'active':
      return { label: 'Active', color: 'green', icon: 'CircleCheck' }
    case 'past_due':
      return { label: 'Past due', color: 'amber', icon: 'TriangleAlert' }
    case 'unpaid':
      return { label: 'Unpaid', color: 'red', icon: 'CircleAlert' }
    case 'canceled':
      return { label: 'Canceled', color: 'red', icon: 'Ban' }
    case 'exempt':
      return { label: 'Exempt', color: 'gray', icon: 'CircleCheck' }
    default:
      return { label: 'Unknown', color: 'gray', icon: 'CircleAlert' }
  }
}

interface PlanCopy {
  name: string
  price: string
  runs: string
  lead: string
  highlights: string[]
}

const PLANS: Record<CloudPlanId, PlanCopy> = {
  team: {
    name: 'Team',
    price: '$99',
    runs: '25,000 runs a month',
    lead: 'Includes:',
    highlights: [
      'Unlimited users, workspaces, agents and tools',
      'Approvals, roles and groups',
      '15 concurrent runs',
    ],
  },
  enterprise: {
    name: 'Business',
    price: '$499',
    runs: '100,000 runs a month',
    lead: 'Everything in Team, and:',
    highlights: [
      'SAML sign-in',
      'External secret stores, such as HashiCorp Vault',
      'Priority email support',
      '30 concurrent runs',
    ],
  },
}

const ENTERPRISE_HIGHLIGHTS = [
  'SCIM directory sync',
  'SIEM audit streaming',
  '99.9% uptime SLA and an account manager',
  'Run Coral in your own cloud (BYOC)',
]

function Highlights({ lead, items }: { lead: string; items: string[] }) {
  return (
    <div className={styles.highlights}>
      <Typography.BodySmall as="p" variant="tertiary">
        {lead}
      </Typography.BodySmall>
      <ul className={styles.highlightList}>
        {items.map((item) => (
          <li className={styles.highlightItem} key={item}>
            <Icon color="inherit" name="Check" size="14" />
            <Typography.BodySmall as="span">{item}</Typography.BodySmall>
          </li>
        ))}
      </ul>
    </div>
  )
}

interface LimitState {
  /** The line beside the row's title. */
  summary: string
  /** The pause rule, in the info tip. */
  rule: string
  bar: { max: number; value: number; valueText: string; warning: boolean }
}

/** How the overage-limit row shows each kind of limit: none, $0, or an amount. */
function limitState(limitCents: number | null, overageCents: number, reached: boolean): LimitState {
  if (limitCents === null) {
    return {
      summary: 'Overage has no limit. Set a limit to cap your monthly bill.',
      rule: 'Set a limit to pause new runs when overage reaches it.',
      bar: { max: 1, value: 0, valueText: 'No limit', warning: false },
    }
  }
  if (limitCents === 0) {
    return {
      summary: '$0 limit',
      rule: 'New runs pause at your plan allowance.',
      bar: {
        max: 1,
        value: reached ? 1 : 0,
        valueText: reached ? 'Limit reached' : '$0 limit',
        warning: reached,
      },
    }
  }
  const used = `${formatUsdFromCents(overageCents)} of ${formatUsdFromCents(limitCents)}`
  return {
    summary: `${used} overage limit used`,
    rule: 'New runs pause when overage reaches the limit.',
    bar: {
      max: limitCents,
      value: overageCents,
      valueText: used,
      warning: reached || overageCents >= limitCents * 0.8,
    },
  }
}

interface PlanActionProps {
  id: CloudPlanId
  view: CloudBillingView
  form: FormContext
  pending: boolean
  periodEnd: string
  onSuccess: (result: ActionResult) => void
}

/** The one plan change each column offers, or a note when it offers none. */
function PlanAction({ id, view: v, form, pending, periodEnd, onSuccess }: PlanActionProps) {
  if (!v.selfServe) {
    return null
  }
  if (id === 'enterprise' && v.plan === 'team') {
    return (
      <ActionDialog
        title="Upgrade to Business"
        submit="Upgrade to Business"
        form={form}
        intent="switchPlan"
        primary
        disabled={pending}
        onSuccess={onSuccess}
        description="Upgrade immediately to Business ($499/month) with 100,000 runs a month and Enterprise features."
      >
        <input type="hidden" name="plan" value="enterprise" />
      </ActionDialog>
    )
  }
  if (id === 'enterprise' && v.scheduledPlan === 'team') {
    return (
      <Form method="post">
        <Fields form={form} intent="switchPlan" />
        <input type="hidden" name="plan" value="enterprise" />
        <Button.TextButton disabled={pending} type="submit" variant="primary">
          Keep Business
        </Button.TextButton>
      </Form>
    )
  }
  if (id === 'team' && v.plan === 'enterprise' && v.scheduledPlan !== 'team') {
    return (
      <ActionDialog
        title="Switch to Team"
        submit="Switch to Team"
        form={form}
        intent="switchPlan"
        disabled={pending}
        onSuccess={onSuccess}
        description={
          v.state === 'trialing'
            ? 'Switch immediately to Team ($99/month) with 25,000 runs a month. Enterprise features turn off immediately.'
            : `Switch to Team ($99/month) on ${periodEnd}. Enterprise features turn off when the current billing period ends.`
        }
      >
        <input type="hidden" name="plan" value="team" />
      </ActionDialog>
    )
  }
  return null
}

export interface BillingPageProps {
  view: CloudBillingView
  form: FormContext
  result?: ActionResult
  pending?: boolean
}

/**
 * Managed Cloud Billing & Usage settings (`/organization/billing`).
 * Visible only to organization owners when `[cloud]` is configured.
 */
export function BillingPage({ view: v, form, result, pending = false }: BillingPageProps) {
  const spendInputId = useId()
  const usageHeadingId = useId()
  // Each result answers a click, so it shows once as a toast, not as a banner on the page.
  const reported = useRef<ActionResult | undefined>(undefined)
  const report = useCallback((outcome: ActionResult | undefined) => {
    if (!outcome || reported.current === outcome) return
    reported.current = outcome
    if (outcome.error) addToast('error', { title: outcome.error })
    else if (outcome.message) addToast('success', { title: outcome.message })
  }, [])
  useEffect(() => report(result), [result, report])

  const status = statusMeta(v.state, v.trialDaysLeft)
  const paymentMethod = v.collectionMethod === 'send_invoice' ? 'Invoice' : 'Card'
  const periodEndFormatted = formatUtcDate(v.currentPeriodEnd)
  const billingWindow = `${formatUtcDate(v.currentPeriodStart)} – ${periodEndFormatted}`

  const overIncluded = v.executions.used > v.executions.included
  const currentLimitDollars =
    v.monthlySpendLimitCents !== null ? formatDollarsInputFromCents(v.monthlySpendLimitCents) : ''
  const limitReached = v.executionsPausedReason === 'spend_limit_reached'
  const limitCents = v.monthlySpendLimitCents
  const overageCents = v.executions.estimatedOverageCents
  const limit = limitState(limitCents, overageCents, limitReached)
  const plansHeadingId = useId()

  return (
    <PageLayout
      breadcrumbs={[{ id: 'current', type: 'text', text: 'Billing & Usage' }]}
      titled
      compact
    >
      <CatalogToolbar title="Billing & Usage" />

      <Card.Container as="section" aria-label="Current plan">
        <div className={styles.currentPlan}>
          <div className={styles.currentPlanSummary}>
            <div className={styles.planNameRow}>
              <Typography.HeadingSmall as="h2">{PLANS[v.plan].name}</Typography.HeadingSmall>
              <Pill as="span" color={status.color}>
                <Icon color="inherit" name={status.icon} size="14" />
                {status.label}
              </Pill>
            </div>
            <div className={styles.metaRow}>
              <Typography.BodySmall as="span" variant="tertiary">
                {PLANS[v.plan].price} / month
              </Typography.BodySmall>
              <Typography.BodySmall as="span" variant="tertiary">
                Payment: {paymentMethod}
              </Typography.BodySmall>
              <Typography.BodySmall as="span" variant="tertiary">
                Current billing period: {billingWindow}
              </Typography.BodySmall>
            </div>
            {v.scheduledPlan === 'team' && (
              <Typography.BodySmall as="p" variant="secondary">
                Switches to Team ($99/month) on {periodEndFormatted}.
              </Typography.BodySmall>
            )}
          </div>
          <div className={styles.currentPlanActions}>
            {v.selfServe ? (
              <BillingPortalForm csrf={form.csrf} disabled={pending}>
                Manage card & invoices
              </BillingPortalForm>
            ) : (
              v.collectionMethod === 'send_invoice' &&
              v.state !== 'exempt' && (
                <BillingPortalForm csrf={form.csrf} disabled={pending}>
                  View invoices
                </BillingPortalForm>
              )
            )}
            {!v.selfServe && (
              <Button.ExternalLink href={CONTACT_BILLING_URL} size="large" variant="secondary">
                Contact us
              </Button.ExternalLink>
            )}
          </div>
        </div>
      </Card.Container>

      <section aria-labelledby={plansHeadingId} className={styles.section}>
        <Typography.HeadingXSmall as="h2" id={plansHeadingId}>
          Plans
        </Typography.HeadingXSmall>
        <Card.Container flush>
          <div className={styles.plans}>
            {(['team', 'enterprise'] as const).map((id) => {
              const plan = PLANS[id]
              const current = v.plan === id
              return (
                <div className={styles.planColumn} key={id}>
                  <div className={styles.planHead}>
                    <Typography.BodyLargeStrong as="h3">{plan.name}</Typography.BodyLargeStrong>
                    {current && (
                      <Pill as="span" color="gray" variant="outline">
                        Current
                      </Pill>
                    )}
                  </div>
                  <div className={styles.price}>
                    <Typography.HeadingMedium as="span">{plan.price}</Typography.HeadingMedium>
                    <Typography.Body as="span" variant="tertiary">
                      {' '}
                      / month
                    </Typography.Body>
                  </div>
                  <Typography.Body as="p" variant="tertiary">
                    {plan.runs}
                  </Typography.Body>
                  <div className={styles.planAction}>
                    <PlanAction
                      id={id}
                      view={v}
                      form={form}
                      pending={pending}
                      periodEnd={periodEndFormatted}
                      onSuccess={report}
                    />
                  </div>
                  <Highlights lead={plan.lead} items={plan.highlights} />
                </div>
              )
            })}
            <div className={styles.planColumn}>
              <div className={styles.planHead}>
                <Typography.BodyLargeStrong as="h3">Enterprise</Typography.BodyLargeStrong>
              </div>
              <div className={styles.price}>
                <Typography.HeadingMedium as="span">Custom</Typography.HeadingMedium>
              </div>
              <Typography.Body as="p" variant="tertiary">
                Annual contract
              </Typography.Body>
              <div className={styles.planAction}>
                {/* An organization that is not self-serve has Contact us beside its plan. */}
                {v.selfServe && (
                  <Button.ExternalLink href={CONTACT_BILLING_URL} size="large" variant="secondary">
                    Contact us
                  </Button.ExternalLink>
                )}
              </div>
              <Highlights lead="Everything in Business, and:" items={ENTERPRISE_HIGHLIGHTS} />
            </div>
          </div>
        </Card.Container>
      </section>

      <section aria-labelledby={usageHeadingId} className={styles.section}>
        <Typography.HeadingXSmall as="h2" id={usageHeadingId}>
          Usage
        </Typography.HeadingXSmall>
        <Card.Container flush>
          <div className={styles.usageRow}>
            <div className={styles.usageRowHead}>
              <Typography.BodyStrong as="span" className={styles.usageLabel}>
                <Icon color="inherit" name="Play" size="16" />
                Runs
              </Typography.BodyStrong>
              <Typography.BodySmall as="span" variant="tertiary">
                {v.executions.used.toLocaleString('en-US')} of{' '}
                {v.executions.included.toLocaleString('en-US')} included runs used
              </Typography.BodySmall>
            </div>
            <ProgressBar
              label="Included runs used"
              max={v.executions.included}
              valueText={`${v.executions.used.toLocaleString('en-US')} of ${v.executions.included.toLocaleString('en-US')} runs`}
              tone={overIncluded ? 'warning' : 'accent'}
              value={v.executions.used}
            />
            <div className={styles.usageRowHead}>
              <Typography.BodySmall as="span" variant="tertiary">
                Extra runs above your plan allowance cost $4.00 per 1,000.
              </Typography.BodySmall>
              <Typography.BodySmall as="span" variant="tertiary">
                Estimated overage: {formatUsdFromCents(v.executions.estimatedOverageCents)}
              </Typography.BodySmall>
            </div>
          </div>

          <div className={styles.usageRow} id="spend-limit">
            <div className={styles.usageRowHead}>
              <span className={styles.usageLabelGroup}>
                <Typography.BodyStrong as="span" className={styles.usageLabel}>
                  <Icon color="inherit" name="CreditCard" size="16" />
                  Monthly overage limit
                </Typography.BodyStrong>
                <InfoTip ariaLabel="About the overage limit">{limit.rule}</InfoTip>
              </span>
              <Typography.BodySmall as="span" variant="tertiary">
                {limit.summary}
              </Typography.BodySmall>
            </div>
            <ProgressBar
              label="Overage limit used"
              max={limit.bar.max}
              tone={limit.bar.warning ? 'warning' : 'accent'}
              value={limit.bar.value}
              valueText={limit.bar.valueText}
            />
            <div className={styles.usageRowHead}>
              {limitReached && (
                <div className={styles.pausedNote}>
                  <Icon color="inherit" name="TriangleAlert" size="16" />
                  <Typography.BodySmallStrong as="span">
                    The limit pauses new runs. Raise or remove the limit to resume.
                  </Typography.BodySmallStrong>
                </div>
              )}
              <div className={styles.limitValue}>
                {limitCents !== null && (
                  <Form method="post">
                    <Fields form={form} intent="setSpendLimit" />
                    <input type="hidden" name="limitMode" value="clear" />
                    <Button.TextButton
                      disabled={pending}
                      size="32"
                      type="submit"
                      variant="secondary"
                    >
                      Remove limit
                    </Button.TextButton>
                  </Form>
                )}
                <ActionDialog
                  title="Set overage limit"
                  submit="Save"
                  form={form}
                  intent="setSpendLimit"
                  disabled={pending}
                  triggerSize="32"
                  onSuccess={report}
                  description="Set a monthly limit for runs above your plan allowance. Enter 0 to pause new runs at your plan allowance."
                >
                  <input type="hidden" name="limitMode" value="set" />
                  <div className={styles.dialogField}>
                    <Typography.BodySmallStrong as="label" htmlFor={spendInputId}>
                      Monthly overage limit (USD)
                    </Typography.BodySmallStrong>
                    <Inputs.TextInput
                      defaultValue={currentLimitDollars}
                      id={spendInputId}
                      maxLength={32}
                      name="dollars"
                      placeholder="0"
                      required
                    />
                  </div>
                </ActionDialog>
              </div>
            </div>
          </div>
        </Card.Container>
      </section>
    </PageLayout>
  )
}

import { useCallback, useEffect, useId, useRef, useState } from 'react'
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
  type BillingOption,
  type CloudBillingView,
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
  // Keep the offer the owner saw until its result arrives. A refresh can replace
  // the card while the confirmation is still submitting.
  const [change, setChange] = useState<BillingOption['change']>(null)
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

  // The loader requires exactly one current plan.
  const current = v.plans.find((plan) => plan.current)!
  const status = statusMeta(v.state, v.trialDaysLeft)
  const paymentMethod = v.collectionMethod === 'send_invoice' ? 'Invoice' : 'Card'
  const periodEndFormatted = formatUtcDate(v.currentPeriodEnd)
  const billingWindow = `${formatUtcDate(v.currentPeriodStart)} – ${periodEndFormatted}`

  const { used, included, estimatedOverageCents } = v.executions
  const usedRuns = used.toLocaleString('en-US')
  const currentLimitDollars =
    v.monthlySpendLimitCents !== null ? formatDollarsInputFromCents(v.monthlySpendLimitCents) : ''
  const limitReached = v.executionsPausedReason === 'spend_limit_reached'
  const limitCents = v.monthlySpendLimitCents
  const limit =
    v.canSetSpendLimit && estimatedOverageCents !== null
      ? limitState(limitCents, estimatedOverageCents, limitReached)
      : null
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
              <Typography.HeadingSmall as="h2">{current.name}</Typography.HeadingSmall>
              <Pill as="span" color={status.color}>
                <Icon color="inherit" name={status.icon} size="14" />
                {status.label}
              </Pill>
            </div>
            <div className={styles.metaRow}>
              <Typography.BodySmall as="span" variant="tertiary">
                {current.price} {current.cadence}
              </Typography.BodySmall>
              <Typography.BodySmall as="span" variant="tertiary">
                Payment: {paymentMethod}
              </Typography.BodySmall>
              <Typography.BodySmall as="span" variant="tertiary">
                Current billing period: {billingWindow}
              </Typography.BodySmall>
            </div>
            {v.scheduledChange && (
              <Typography.BodySmall as="p" variant="secondary">
                {v.scheduledChange}
              </Typography.BodySmall>
            )}
          </div>
          <div className={styles.currentPlanActions}>
            {v.portalLabel && (
              <BillingPortalForm csrf={form.csrf} disabled={pending}>
                {v.portalLabel}
              </BillingPortalForm>
            )}
            {current.contactSales && (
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
            {v.plans.map((plan) => (
              <div className={styles.planColumn} key={plan.name}>
                <div className={styles.planHead}>
                  <Typography.BodyLargeStrong as="h3">{plan.name}</Typography.BodyLargeStrong>
                  {plan.current && (
                    <Pill as="span" color="gray" variant="outline">
                      Current
                    </Pill>
                  )}
                </div>
                <div className={styles.price}>
                  <Typography.HeadingMedium as="span">{plan.price}</Typography.HeadingMedium>
                  {plan.cadence && (
                    <Typography.Body as="span" variant="tertiary">
                      {' '}
                      {plan.cadence}
                    </Typography.Body>
                  )}
                </div>
                <Typography.Body as="p" variant="tertiary">
                  {plan.allowance}
                </Typography.Body>
                <div className={styles.planAction}>
                  {plan.change && (
                    <Button.TextButton
                      type="button"
                      variant={plan.change.primary ? 'primary' : 'secondary'}
                      disabled={pending}
                      onClick={() => setChange(plan.change)}
                    >
                      {plan.change.label}
                    </Button.TextButton>
                  )}
                  {plan.contactSales && !plan.current && (
                    <Button.ExternalLink
                      href={CONTACT_BILLING_URL}
                      size="large"
                      variant="secondary"
                    >
                      Contact us
                    </Button.ExternalLink>
                  )}
                </div>
                <Highlights lead={plan.lead} items={plan.highlights} />
              </div>
            ))}
          </div>
        </Card.Container>
      </section>

      {change && (
        <ActionDialog
          open
          onOpenChange={(open) => {
            if (!open) setChange(null)
          }}
          title={change.label}
          submit={change.label}
          description={change.confirmation}
          form={form}
          intent="switchPlan"
          onSuccess={report}
          onError={(failure) => {
            setChange(null)
            report(failure)
          }}
        >
          <input type="hidden" name="changeId" value={change.id} />
        </ActionDialog>
      )}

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
                {included === null
                  ? `${usedRuns} runs used`
                  : `${usedRuns} of ${included.toLocaleString('en-US')} included runs used`}
              </Typography.BodySmall>
            </div>
            {included !== null && (
              <ProgressBar
                label="Included runs used"
                max={included}
                valueText={`${usedRuns} of ${included.toLocaleString('en-US')} runs`}
                tone={used > included ? 'warning' : 'accent'}
                value={used}
              />
            )}
            {(v.overageRate || estimatedOverageCents !== null) && (
              <div className={styles.usageRowHead}>
                {v.overageRate && (
                  <Typography.BodySmall as="span" variant="tertiary">
                    Extra runs above your plan allowance cost {v.overageRate}.
                  </Typography.BodySmall>
                )}
                {estimatedOverageCents !== null && (
                  <Typography.BodySmall as="span" variant="tertiary">
                    Estimated overage: {formatUsdFromCents(estimatedOverageCents)}
                  </Typography.BodySmall>
                )}
              </div>
            )}
            {estimatedOverageCents === null && limitCents !== null && (
              <Typography.BodySmall as="p" variant="tertiary">
                Your saved {formatUsdFromCents(limitCents)} overage limit does not apply to this
                plan.
              </Typography.BodySmall>
            )}
          </div>

          {limit && (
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
          )}
        </Card.Container>
      </section>
    </PageLayout>
  )
}

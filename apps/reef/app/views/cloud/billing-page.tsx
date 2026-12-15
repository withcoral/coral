import { useId, useState } from 'react'
import { Form } from 'react-router'
import { CatalogToolbar } from '@/components/catalog'
import { ActionDialog, Fields } from '@/views/management/forms'
import type { ActionResult, FormContext } from '@/views/management/types'
import { Banner, Button, Card, Inputs, ProgressBar, Typography } from '@/wax/components'
import { Icon, type IconName } from '@/wax/components/icon'
import { PageLayout } from '@/wax/components/page-layout'
import { Pill, type PillColor } from '@/wax/components/pill'
import { BillingPortalForm } from './billing-portal-form'
import * as styles from './cloud.css'
import {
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
  const [notice, setNotice] = useState(result)
  const [seenResult, setSeenResult] = useState(result)
  if (result !== seenResult) {
    setSeenResult(result)
    setNotice(result)
  }

  const status = statusMeta(v.state, v.trialDaysLeft)
  const paymentMethod = v.collectionMethod === 'send_invoice' ? 'Invoice' : 'Card'
  const periodEndFormatted = formatUtcDate(v.currentPeriodEnd)
  const billingWindow = `${formatUtcDate(v.currentPeriodStart)} – ${periodEndFormatted}`

  const overIncluded = v.executions.used > v.executions.included
  const currentLimitDollars =
    v.monthlySpendLimitCents !== null ? formatDollarsInputFromCents(v.monthlySpendLimitCents) : ''
  const limitReached = v.executionsPausedReason === 'spend_limit_reached'

  return (
    <PageLayout
      breadcrumbs={[{ id: 'current', type: 'text', text: 'Billing & Usage' }]}
      titled
      compact
    >
      <CatalogToolbar title="Billing & Usage" />
      {notice?.error && <Banner variant="error">{notice.error}</Banner>}
      {notice?.message && !notice.error && <Banner variant="success">{notice.message}</Banner>}

      <Card.Card
        title="Plan & subscription"
        description={`Current billing period: ${billingWindow}.`}
      >
        <div className={styles.cardBody}>
          <dl className={styles.factsGrid}>
            <div className={styles.factItem}>
              <Typography.BodySmallStrong as="dt">Plan</Typography.BodySmallStrong>
              <Typography.Body as="dd" className={styles.factValue}>
                {v.planLabel}
              </Typography.Body>
              {v.scheduledChange && (
                <Typography.BodySmall as="span" variant="tertiary">
                  {v.scheduledChange}
                </Typography.BodySmall>
              )}
            </div>

            <div className={styles.factItem}>
              <Typography.BodySmallStrong as="dt">Status</Typography.BodySmallStrong>
              <dd className={styles.factValue}>
                <Pill as="span" color={status.color}>
                  <Icon color="inherit" name={status.icon} size="14" />
                  {status.label}
                </Pill>
              </dd>
            </div>

            <div className={styles.factItem}>
              <Typography.BodySmallStrong as="dt">Payment</Typography.BodySmallStrong>
              <Typography.Body as="dd" className={styles.factValue}>
                {paymentMethod}
              </Typography.Body>
            </div>
          </dl>

          <div className={styles.actionsRow}>
            {v.availableChanges.map((change) => (
              <ActionDialog
                key={change.id}
                title={change.label}
                submit="Confirm change"
                form={form}
                intent="switchPlan"
                disabled={pending}
                onSuccess={setNotice}
                description={change.confirmation}
              >
                <input type="hidden" name="changeId" value={change.id} />
              </ActionDialog>
            ))}
            {v.portalLabel && (
              <BillingPortalForm csrf={form.csrf} disabled={pending}>
                {v.portalLabel}
              </BillingPortalForm>
            )}
            {!v.selfServe && (
              <Button.ExternalLink href={CONTACT_BILLING_URL} size="large" variant="secondary">
                Contact us
              </Button.ExternalLink>
            )}
          </div>
        </div>
      </Card.Card>

      <Card.Card
        id="spend-limit"
        title={v.canSetSpendLimit ? 'Executions & monthly overage limit' : 'Executions'}
        description={
          v.overageRate
            ? `Each program run counts as 1 execution. Extra runs cost ${v.overageRate}.`
            : 'Each program run counts as 1 execution.'
        }
        headerPill={
          v.monthlySpendLimitCents !== null
            ? {
                label: `${limitReached ? 'Overage limit reached' : 'Overage limit'}: ${formatUsdFromCents(v.monthlySpendLimitCents)} / month`,
                color: limitReached ? 'amber' : 'blue',
              }
            : v.canSetSpendLimit
              ? { label: 'No overage limit', color: 'gray' }
              : undefined
        }
      >
        <div className={styles.cardBody}>
          <div className={styles.usageSection}>
            <div className={styles.usageSummaryRow}>
              <Typography.BodyStrong as="span">
                {v.executions.used.toLocaleString('en-US')} of{' '}
                {v.executions.included.toLocaleString('en-US')} included executions used
              </Typography.BodyStrong>
              <Typography.BodySmall as="span" variant="tertiary">
                Estimated overage: {formatUsdFromCents(v.executions.estimatedOverageCents)}
              </Typography.BodySmall>
            </div>
            <ProgressBar
              label="Included executions used"
              max={v.executions.included}
              tone={overIncluded ? 'warning' : 'accent'}
              value={v.executions.used}
            />
          </div>

          {v.canSetSpendLimit && (
            <div className={styles.spendLimitSection}>
              <Typography.BodySmall as="p" variant="tertiary">
                Set an optional monthly overage limit ($0 or more). Enter 0 to pause new program
                runs at your plan allowance.
              </Typography.BodySmall>
              <div className={styles.spendLimitFormRow}>
                <Form className={styles.spendLimitFormRow} method="post">
                  <Fields form={form} intent="setSpendLimit" />
                  <input type="hidden" name="limitMode" value="set" />
                  <div className={styles.spendLimitField}>
                    <Typography.BodySmallStrong as="label" htmlFor={spendInputId}>
                      Monthly overage limit (USD)
                    </Typography.BodySmallStrong>
                    <Inputs.TextInput
                      key={currentLimitDollars}
                      defaultValue={currentLimitDollars}
                      id={spendInputId}
                      maxLength={32}
                      name="dollars"
                      placeholder="0"
                      required
                    />
                  </div>
                  <Button.TextButton disabled={pending} type="submit" variant="primary">
                    Save overage limit
                  </Button.TextButton>
                </Form>

                {v.monthlySpendLimitCents !== null && (
                  <Form method="post">
                    <Fields form={form} intent="setSpendLimit" />
                    <input type="hidden" name="limitMode" value="clear" />
                    <Button.TextButton disabled={pending} type="submit" variant="secondary">
                      Remove overage limit
                    </Button.TextButton>
                  </Form>
                )}
              </div>
            </div>
          )}
        </div>
      </Card.Card>
    </PageLayout>
  )
}

import { useId, useState } from 'react'
import { Button, Card, Typography } from '@/wax/components'
import { Icon } from '@/wax/components/icon'
import { Pill } from '@/wax/components/pill'
import { SegmentedControl } from '@/wax/components/segmented-control'
import { InfoTip } from '@/wax/components/tooltip'
import * as styles from './cloud.css'
import type { BillingOption } from './types'

interface BillingPlansProps {
  plans: BillingOption[]
  pending: boolean
  onChoose: (offer: NonNullable<BillingOption['change']>) => void
  contactUrl: string
}

function PlanCard({
  plan,
  pending,
  onChoose,
}: Pick<BillingPlansProps, 'pending' | 'onChoose'> & { plan: BillingOption }) {
  const { comparison, change } = plan
  return (
    <Card.Container className={styles.planCard}>
      <div className={styles.planHead}>
        <Typography.HeadingSmall as="h3">{comparison?.name ?? plan.name}</Typography.HeadingSmall>
        {plan.current && (
          <Pill as="span" color="gray" variant="outline">
            Current plan
          </Pill>
        )}
        {change && (
          <Button.TextButton
            type="button"
            variant={change.primary ? 'primary' : 'secondary'}
            disabled={pending}
            onClick={() => onChoose(change)}
          >
            {change.label}
          </Button.TextButton>
        )}
      </div>
      <div className={styles.price}>
        <span>
          <Typography.HeadingLarge>{comparison?.price ?? plan.price}</Typography.HeadingLarge>{' '}
          <Typography.Body>{comparison?.unit ?? plan.cadence}</Typography.Body>
        </span>
        {comparison && (
          <Typography.BodySmall variant="tertiary">{comparison.billing}</Typography.BodySmall>
        )}
      </div>
      <div className={styles.highlights}>
        {plan.lead && (
          <Typography.BodySmall as="p" variant="tertiary">
            {plan.lead}
          </Typography.BodySmall>
        )}
        <ul className={styles.highlightList}>
          {[plan.allowance, ...plan.highlights].filter(Boolean).map((text) => (
            <li className={styles.highlightItem} key={text}>
              <Icon className={styles.highlightCheck} color="inherit" name="Check" size="14" />
              <Typography.BodySmall>{text}</Typography.BodySmall>
            </li>
          ))}
        </ul>
      </div>
    </Card.Container>
  )
}

function ContactPlan({ plan, contactUrl }: { plan: BillingOption; contactUrl: string }) {
  return (
    <Card.Container flush>
      <div className={styles.contactRow}>
        <div className={styles.planNameRow}>
          <Typography.BodyLargeStrong as="h3">{plan.name}</Typography.BodyLargeStrong>
          {plan.highlights.length > 0 && (
            <InfoTip ariaLabel={`What's included in ${plan.name}`}>
              {plan.highlights.join('. ')}
            </InfoTip>
          )}
        </div>
        <Typography.Body className={styles.contactLead}>{plan.lead}</Typography.Body>
        <div className={styles.price}>
          <Typography.BodyLargeStrong>
            {plan.price} {plan.cadence}
          </Typography.BodyLargeStrong>
          <Typography.BodySmall variant="tertiary">{plan.allowance}</Typography.BodySmall>
        </div>
        <Button.ExternalLink href={contactUrl} size="large" variant="secondary">
          Contact us
        </Button.ExternalLink>
      </div>
    </Card.Container>
  )
}

// Periods only filter the comparison. The current summary and the opaque
// change on each card always come from the server, including "Keep" offers.
export function BillingPlans({ plans, pending, onChoose, contactUrl }: BillingPlansProps) {
  const headingId = useId()
  const [selection, setSelection] = useState<string>()
  const periods = new Map<string, string>()
  const cards: BillingOption[] = []
  const contacts: BillingOption[] = []
  for (const plan of plans) {
    if (plan.contactSales && !plan.current && !plan.change) {
      contacts.push(plan)
    } else {
      cards.push(plan)
      if (plan.comparison?.period) periods.set(plan.comparison.period, plan.comparison.savings)
    }
  }
  const current = cards.find((plan) => plan.current)?.comparison?.period
  const period =
    selection && periods.has(selection) ? selection : current || periods.keys().next().value
  const singlePeriodSavings = periods.size === 1 && period && periods.get(period)
  // Older servers omit comparison terms. Keep all their offers accessible.
  const visible = cards.filter(
    (plan) => !plan.comparison?.period || plan.comparison.period === period,
  )
  return (
    <section aria-labelledby={headingId} className={styles.planSection}>
      <div className={styles.planHead}>
        <Typography.HeadingXSmall as="h2" id={headingId}>
          Plans
        </Typography.HeadingXSmall>
        {singlePeriodSavings && (
          <Typography.BodySmall>
            {period}{' '}
            <Typography.BodySmallStrong variant="success">
              {singlePeriodSavings}
            </Typography.BodySmallStrong>
          </Typography.BodySmall>
        )}
        {period && periods.size > 1 && (
          <SegmentedControl
            label="Billing period"
            value={period}
            onChange={setSelection}
            options={Array.from(periods, ([label, savings]) => ({
              value: label,
              label,
              suffix: savings && (
                <Typography.BodySmallStrong variant="success">{savings}</Typography.BodySmallStrong>
              ),
            }))}
          />
        )}
      </div>
      <div className={styles.plans}>
        {visible.map((plan) => (
          <PlanCard
            key={JSON.stringify([plan.name, plan.price, plan.cadence])}
            plan={plan}
            pending={pending}
            onChoose={onChoose}
          />
        ))}
      </div>
      {contacts.map((plan) => (
        <ContactPlan key={plan.name} plan={plan} contactUrl={contactUrl} />
      ))}
    </section>
  )
}

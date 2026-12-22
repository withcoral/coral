import { settingsPath } from '@/components/settings/settings-nav'
import type { CloudPausedReason } from '@/lib/edition'
import type { FormContext } from '@/views/management/types'
import { Banner, Button } from '@/wax/components'
import { BillingPortalForm } from './billing-portal-form'
import * as styles from './cloud.css'

export interface PausedExecutionsBannerProps {
  reason: CloudPausedReason
  organizationOwner: boolean
  form: FormContext
  /** Omit the outer shell padding when rendered inside a page or story container. */
  framed?: boolean
}

/**
 * Global banner shown across Reef when managed Cloud program runs are
 * paused (`payment_required` or `spend_limit_reached`), while keeping Reef open.
 */
export function PausedExecutionsBanner({
  reason,
  organizationOwner,
  form,
  framed = true,
}: PausedExecutionsBannerProps) {
  const banner =
    reason === 'payment_required' ? (
      <Banner
        variant="error"
        title="Runs are paused until you update your payment method"
        action={
          organizationOwner ? (
            <BillingPortalForm action={settingsPath.organizationBilling} csrf={form.csrf} size="32">
              Update payment in Stripe
            </BillingPortalForm>
          ) : undefined
        }
      >
        {organizationOwner
          ? 'To resume runs, update your payment method in Stripe.'
          : 'To resume runs, ask an organization owner to update the payment method in Billing & usage.'}
      </Banner>
    ) : (
      <Banner
        variant="warning"
        title="Runs are paused because you reached your monthly overage limit"
        action={
          organizationOwner ? (
            <Button.InternalLink
              size="small"
              to={`${settingsPath.organizationBilling}#spend-limit`}
              variant="secondary"
            >
              Adjust overage limit
            </Button.InternalLink>
          ) : undefined
        }
      >
        {organizationOwner
          ? 'To resume runs, raise or remove your monthly overage limit.'
          : 'To resume runs, ask an organization owner to raise or remove the monthly overage limit.'}
      </Banner>
    )

  return framed ? <div className={styles.shellBanner}>{banner}</div> : banner
}

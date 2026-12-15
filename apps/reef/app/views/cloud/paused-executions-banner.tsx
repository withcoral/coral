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
 * Global banner shown across Reef when managed Cloud program executions are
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
        title="Program executions are paused: payment required"
        action={
          organizationOwner ? (
            <BillingPortalForm action={settingsPath.organizationBilling} csrf={form.csrf} size="32">
              Update payment in Stripe
            </BillingPortalForm>
          ) : undefined
        }
      >
        {organizationOwner
          ? 'Update your payment method in Stripe to resume program executions.'
          : 'Ask an organization owner to update the payment method in Billing & Usage.'}
      </Banner>
    ) : (
      <Banner
        variant="warning"
        title="Program executions are paused: monthly overage limit reached"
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
          ? 'Increase or remove your monthly overage limit to resume program executions.'
          : 'Ask an organization owner to increase or remove the monthly overage limit.'}
      </Banner>
    )

  return framed ? <div className={styles.shellBanner}>{banner}</div> : banner
}

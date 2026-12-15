import { Code, ConnectError } from '@connectrpc/connect'
import {
  type CloudBilling,
  CloudCollectionMethod,
  CloudPlan,
  CloudSubscriptionState,
} from '@/generated/coral/management/v1/cloud_pb'
import { cloudPausedReason } from '@/lib/edition.server'
import { actionFailure } from '@/lib/management.server'
import {
  type CloudBillingView,
  type CloudSubscriptionStateId,
  formatUtcDate,
  trialDaysRemaining,
} from '@/views/cloud/types'

// During a rolling upgrade the previous Coral has no display terms. Keep usage
// and the portal accessible, but never invent an offer or price (ADR 0046).
function legacyLabel(plan: CloudPlan) {
  switch (plan) {
    case CloudPlan.TEAM:
      return 'Team'
    case CloudPlan.ENTERPRISE:
      return 'Enterprise'
    default:
      return 'Unavailable'
  }
}

function subscriptionStateId(state: CloudSubscriptionState): CloudSubscriptionStateId {
  switch (state) {
    case CloudSubscriptionState.TRIALING:
      return 'trialing'
    case CloudSubscriptionState.ACTIVE:
      return 'active'
    case CloudSubscriptionState.PAST_DUE:
      return 'past_due'
    case CloudSubscriptionState.UNPAID:
      return 'unpaid'
    case CloudSubscriptionState.CANCELED:
      return 'canceled'
    case CloudSubscriptionState.EXEMPT:
      return 'exempt'
    default:
      return 'unknown'
  }
}

function safeUint64Number(value: bigint, fieldName: string): number {
  const converted = Number(value)
  if (!Number.isSafeInteger(converted) || converted < 0) {
    throw new Error(`CloudBilling.${fieldName} exceeds safe integer range`)
  }
  return converted
}

export function cloudBillingView(billing: CloudBilling, nowMs = Date.now()): CloudBillingView {
  const trialEndsAt = billing.trialEndsAt || null
  const display = billing.display
  const portalLabel = display
    ? display.portalLabel
    : billing.selfServe
      ? 'Manage card & invoices'
      : billing.collectionMethod === CloudCollectionMethod.SEND_INVOICE &&
          billing.state !== CloudSubscriptionState.EXEMPT
        ? 'View invoices'
        : null
  return {
    planLabel: display?.planLabel ?? legacyLabel(billing.plan),
    scheduledChange: display
      ? display.scheduledChange || null
      : billing.scheduledPlan === CloudPlan.TEAM || billing.scheduledPlan === CloudPlan.ENTERPRISE
        ? `Switches to ${legacyLabel(billing.scheduledPlan)} on ${formatUtcDate(billing.currentPeriodEnd)}.`
        : null,
    overageRate: display?.overageRate || null,
    availableChanges:
      display?.availableChanges.map(({ id, label, confirmation }) => ({
        id,
        label,
        confirmation,
      })) ?? [],
    portalLabel: portalLabel || null,
    canSetSpendLimit: display?.canSetSpendLimit ?? false,
    state: subscriptionStateId(billing.state),
    trialEndsAt,
    trialDaysLeft: trialDaysRemaining(trialEndsAt, nowMs),
    currentPeriodStart: billing.currentPeriodStart,
    currentPeriodEnd: billing.currentPeriodEnd,
    selfServe: billing.selfServe,
    collectionMethod:
      billing.collectionMethod === CloudCollectionMethod.SEND_INVOICE
        ? 'send_invoice'
        : 'charge_automatically',
    executions: {
      used: safeUint64Number(billing.executions?.used ?? 0n, 'executions.used'),
      included: safeUint64Number(billing.executions?.included ?? 0n, 'executions.included'),
      estimatedOverageCents: safeUint64Number(
        billing.executions?.estimatedOverageCents ?? 0n,
        'executions.estimatedOverageCents',
      ),
    },
    monthlySpendLimitCents:
      billing.monthlySpendLimitCents !== undefined
        ? safeUint64Number(billing.monthlySpendLimitCents, 'monthlySpendLimitCents')
        : null,
    executionsPausedReason: cloudPausedReason(billing.executionsPausedReason),
  }
}

/**
 * Every `cloud_managed` Coral Instance in v1.17.0+ serves `CloudService`
 * (ADR 0046), so `Code.Unimplemented` means `[cloud]` is unset on an unmanaged
 * instance where Cloud settings pages do not exist.
 */
export function cloudActionFailure(error: unknown, prefix: string) {
  if (error instanceof ConnectError && error.code === Code.Unimplemented) {
    throw new Response('Not found', { status: 404 })
  }
  return actionFailure(error, prefix)
}

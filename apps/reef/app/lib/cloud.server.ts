import { Code, ConnectError } from '@connectrpc/connect'
import {
  type CloudBilling,
  CloudCollectionMethod,
  CloudSubscriptionState,
} from '@/generated/coral/management/v1/cloud_pb'
import { cloudPausedReason } from '@/lib/edition.server'
import { actionFailure } from '@/lib/management.server'
import {
  type CloudBillingView,
  type CloudSubscriptionStateId,
  trialDaysRemaining,
} from '@/views/cloud/types'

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

function optionalUint64Number(value: bigint | undefined, fieldName: string): number | null {
  return value === undefined ? null : safeUint64Number(value, fieldName)
}

export function cloudBillingView(billing: CloudBilling, nowMs = Date.now()): CloudBillingView {
  const trialEndsAt = billing.trialEndsAt || null
  const display = billing.display
  if (!display || display.plans.filter((plan) => plan.current).length !== 1) {
    throw new ConnectError('Missing or ambiguous current plan', Code.Unavailable)
  }
  return {
    plans: display.plans.map((plan) => ({
      comparison: plan.comparison && {
        period: plan.comparison.period,
        savings: plan.comparison.savings,
        name: plan.comparison.name,
        price: plan.comparison.price,
        unit: plan.comparison.unit,
        billing: plan.comparison.billing,
      },
      name: plan.name,
      price: plan.price,
      cadence: plan.cadence,
      allowance: plan.allowance,
      lead: plan.lead,
      highlights: plan.highlights,
      current: plan.current,
      contactSales: plan.contactSales,
      change: plan.change
        ? {
            id: plan.change.id,
            label: plan.change.label,
            confirmation: plan.change.confirmation,
            primary: plan.change.primary,
          }
        : null,
    })),
    scheduledChange: display.scheduledChange || null,
    overageRate: display.overageRate || null,
    portalLabel: display.portalLabel || null,
    canSetSpendLimit: display.canSetSpendLimit,
    state: subscriptionStateId(billing.state),
    trialEndsAt,
    trialDaysLeft: trialDaysRemaining(trialEndsAt, nowMs),
    currentPeriodStart: billing.currentPeriodStart,
    currentPeriodEnd: billing.currentPeriodEnd,
    collectionMethod:
      billing.collectionMethod === CloudCollectionMethod.SEND_INVOICE
        ? 'send_invoice'
        : 'charge_automatically',
    executions: {
      used: safeUint64Number(billing.executions?.used ?? 0n, 'executions.used'),
      included: optionalUint64Number(billing.executions?.included, 'executions.included'),
      estimatedOverageCents: optionalUint64Number(
        billing.executions?.estimatedOverageCents,
        'executions.estimatedOverageCents',
      ),
    },
    monthlySpendLimitCents: optionalUint64Number(
      billing.monthlySpendLimitCents,
      'monthlySpendLimitCents',
    ),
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

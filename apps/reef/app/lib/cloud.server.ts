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
  type CloudPlanId,
  type CloudSubscriptionStateId,
  trialDaysRemaining,
} from '@/views/cloud/types'

function planId(plan: CloudPlan): CloudPlanId {
  return plan === CloudPlan.ENTERPRISE ? 'enterprise' : 'team'
}

function scheduledPlanId(plan: CloudPlan): CloudPlanId | null {
  switch (plan) {
    case CloudPlan.TEAM:
      return 'team'
    case CloudPlan.ENTERPRISE:
      return 'enterprise'
    default:
      return null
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
  return {
    plan: planId(billing.plan),
    scheduledPlan: scheduledPlanId(billing.scheduledPlan),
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

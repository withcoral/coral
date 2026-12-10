import {
  type CloudBilling,
  CloudCollectionMethod,
  CloudPlan,
  CloudSubscriptionState,
} from '@/generated/coral/management/v1/cloud_pb'
import { cloudPausedReason } from '@/lib/edition.server'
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
    case CloudSubscriptionState.EXEMPT:
      return 'exempt'
    default:
      return 'canceled'
  }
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
      used: Number(billing.executions?.used ?? 0n),
      included: Number(billing.executions?.included ?? 0n),
      estimatedOverageCents: Number(billing.executions?.estimatedOverageCents ?? 0n),
    },
    monthlySpendLimitCents:
      billing.monthlySpendLimitCents !== undefined ? Number(billing.monthlySpendLimitCents) : null,
    executionsPausedReason: cloudPausedReason(billing.executionsPausedReason),
  }
}

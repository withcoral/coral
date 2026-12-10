import type { CloudPausedReason } from '@/lib/edition'

export type CloudPlanId = 'team' | 'enterprise'

export type CloudSubscriptionStateId =
  | 'trialing'
  | 'active'
  | 'past_due'
  | 'unpaid'
  | 'canceled'
  | 'exempt'
  | 'unknown'

export type CloudCollectionMethodId = 'charge_automatically' | 'send_invoice'

export interface CloudBillingView {
  plan: CloudPlanId
  scheduledPlan: CloudPlanId | null
  state: CloudSubscriptionStateId
  trialEndsAt: string | null
  trialDaysLeft: number | null
  currentPeriodStart: string
  currentPeriodEnd: string
  selfServe: boolean
  collectionMethod: CloudCollectionMethodId
  executions: {
    used: number
    included: number
    estimatedOverageCents: number
  }
  monthlySpendLimitCents: number | null
  executionsPausedReason: CloudPausedReason | null
}

export function minSpendLimitDollars(plan: CloudPlanId): number {
  return plan === 'enterprise' ? 499 : 99
}

/**
 * Parses an owner-entered USD amount (for example `150` or `150.50`) into integer
 * cents, or returns `null` when malformed or below the plan's base fee (`$99` / `$499`).
 */
export function parseSpendLimitCents(raw: string, plan: CloudPlanId): bigint | null {
  const withoutSymbol = raw.trim().replace(/^\$/, '')
  if (!/^(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d{1,2})?$/.test(withoutSymbol)) return null
  const cleaned = withoutSymbol.replaceAll(',', '')
  const [wholePart, fractionPart = ''] = cleaned.split('.')
  const whole = Number(wholePart)
  const cents = whole * 100 + Number(fractionPart.padEnd(2, '0'))
  const minimumCents = minSpendLimitDollars(plan) * 100
  if (!Number.isSafeInteger(cents) || cents < minimumCents) return null
  return BigInt(cents)
}

export function formatUsdFromCents(cents: number): string {
  const dollars = cents / 100
  return Number.isInteger(dollars)
    ? `$${dollars.toLocaleString('en-US')}`
    : `$${dollars.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`
}

export function formatUtcDate(iso: string): string {
  const parsed = new Date(iso)
  if (Number.isNaN(parsed.getTime())) return iso
  return parsed.toLocaleDateString('en-US', {
    month: 'short',
    day: 'numeric',
    year: 'numeric',
    timeZone: 'UTC',
  })
}

export function trialDaysRemaining(trialEndsAt: string | null, nowMs: number): number | null {
  if (!trialEndsAt) return null
  const endMs = new Date(trialEndsAt).getTime()
  if (Number.isNaN(endMs)) return null
  return Math.max(0, Math.ceil((endMs - nowMs) / 86_400_000))
}

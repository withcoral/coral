import type { CloudPausedReason } from '@/lib/edition'

export type CloudSubscriptionStateId =
  | 'trialing'
  | 'active'
  | 'past_due'
  | 'unpaid'
  | 'canceled'
  | 'exempt'
  | 'unknown'

export type CloudCollectionMethodId = 'charge_automatically' | 'send_invoice'

export interface BillingOption {
  comparison?: {
    period: string
    savings: string
    name: string
    price: string
    unit: string
    billing: string
  }
  name: string
  price: string
  cadence: string
  allowance: string
  lead: string
  highlights: string[]
  current: boolean
  contactSales: boolean
  change: { id: string; label: string; confirmation: string; primary: boolean } | null
}

export interface CloudBillingView {
  plans: BillingOption[]
  scheduledChange: string | null
  overageRate: string | null
  portalLabel: string | null
  canSetSpendLimit: boolean
  state: CloudSubscriptionStateId
  trialEndsAt: string | null
  trialDaysLeft: number | null
  currentPeriodStart: string
  currentPeriodEnd: string
  collectionMethod: CloudCollectionMethodId
  executions: {
    used: number
    included: number | null
    estimatedOverageCents: number | null
  }
  monthlySpendLimitCents: number | null
  executionsPausedReason: CloudPausedReason | null
}

const MAX_SAFE_CENTS = BigInt(Number.MAX_SAFE_INTEGER)

/**
 * Parses an owner-entered USD overage limit (for example `0`, `25`, `1,000`, or `150.50`)
 * into non-negative integer cents, or returns `null` when malformed or out of safe-integer range.
 */
export function parseSpendLimitCents(raw: string): bigint | null {
  const withoutSymbol = raw.trim().replace(/^\$/, '')
  if (!/^(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d{1,2})?$/.test(withoutSymbol)) return null
  const cleaned = withoutSymbol.replaceAll(',', '')
  const [wholePart, fractionPart = ''] = cleaned.split('.')
  const cents = BigInt(wholePart) * 100n + BigInt(fractionPart.padEnd(2, '0'))
  if (cents < 0n || cents > MAX_SAFE_CENTS) {
    return null
  }
  return cents
}

export function formatDollarsInputFromCents(cents: number): string {
  const total = BigInt(cents)
  const whole = total / 100n
  const remainder = total % 100n
  return remainder === 0n
    ? whole.toString()
    : `${whole.toString()}.${remainder.toString().padStart(2, '0')}`
}

export function formatUsdFromCents(cents: number): string {
  const total = BigInt(cents)
  const whole = total / 100n
  const remainder = total % 100n
  return remainder === 0n
    ? `$${whole.toLocaleString('en-US')}`
    : `$${whole.toLocaleString('en-US')}.${remainder.toString().padStart(2, '0')}`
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

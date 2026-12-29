const settledApprovals = {
  approved: { label: 'Approved' },
  declined: { label: 'Declined' },
  expired: { label: 'Expired' },
  closed: { label: 'Closed' },
} as const satisfies Record<string, { label: string }>

export type SettledApprovalState = keyof typeof settledApprovals

/** How Activity names a settled approval, in review and after a decision. Coral sends the
 * state as a string, so pending and states this build does not know return undefined. */
export function settledApproval(state: string) {
  return Object.hasOwn(settledApprovals, state)
    ? settledApprovals[state as SettledApprovalState]
    : undefined
}

import { TruncatedList } from '@/components/truncated-list'
import { Pill } from '@/wax/components/pill'
import { personName } from './person'
import type { OwnerView } from './types'

/** A workspace's owners on one line. Owners that do not fit move to a "+N" tooltip. */
export function OwnerPills({ owners, currentUser }: { owners: OwnerView[]; currentUser: string }) {
  if (owners.length === 0) return 'No owner'
  const pill = (o: OwnerView) => {
    const label = personName(o.profile, currentUser)
    return (
      <Pill key={o.user} title={o.profile.email || undefined}>
        {o.enabled ? label : `${label} · Disabled`}
      </Pill>
    )
  }
  return (
    <TruncatedList
      items={owners}
      getKey={(o) => o.user}
      renderItem={pill}
      renderOverflowContent={(hidden) => hidden.map(pill)}
      renderOverflowTrigger={(count) => (
        <Pill as="button" aria-label={`Show ${count} more owners`}>
          +{count}
        </Pill>
      )}
    />
  )
}

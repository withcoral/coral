import type { ReactNode } from 'react'
import type { IconName, IconPlateTone } from '@/wax/components/icon'
import { Pill } from '@/wax/components/pill'
import { PanelHeader } from './panel'
import { CallTitle, type CallProvider } from './call-tool'

const tones: Record<string, IconPlateTone> = {
  success: 'green',
  succeeded: 'green',
  connected: 'green',
  failure: 'red',
  failed: 'red',
  rejected: 'red',
  coral_failure: 'red',
  declined: 'red',
  expired: 'red',
  timed_out: 'red',
  pending: 'amber',
  unknown: 'amber',
  indeterminate: 'amber',
  interrupted: 'amber',
}
const icons: Record<IconPlateTone, IconName> = {
  green: 'CircleCheck',
  red: 'CircleX',
  amber: 'CircleAlert',
  gray: 'Circle',
}

/** One retained state's label and colour, shared by detail panels and hover summaries. */
export function StatusPill({
  state,
  label = state.replaceAll('_', ' '),
  size = 'default',
}: {
  state: string
  label?: string
  size?: 'small' | 'default'
}) {
  return (
    <Pill color={tones[state] ?? 'gray'} size={size}>
      {label}
    </Pill>
  )
}

/** A retained record's header: its exact state picks the icon and tone, never colour alone. */
export function DetailHeader({
  title,
  status,
  label = status.replaceAll('_', ' '),
  sticky,
  heading,
  showStatus = true,
  statusOnIcon = false,
  meta,
  provider,
  actions,
}: {
  title: string
  /** The exact retained state; it selects the tone and icon. */
  status: string
  /** The pill's text, when it says more than the state. */
  label?: string
  sticky?: boolean
  heading?: 'h2' | 'h3'
  /** False when the title already says what the record is, so a badge would only repeat it. */
  showStatus?: boolean
  /** No badge: the icon alone shows the state, and carries its name. Only for states whose
   * icons differ in shape. */
  statusOnIcon?: boolean
  /** More about the record under its title, such as a live deadline. */
  meta?: ReactNode
  /** A call's provider. Its logo leads the title in place of the state icon. */
  provider?: CallProvider | null
  /** Controls for the record, after its state, such as following it live. */
  actions?: ReactNode
}) {
  const tone = tones[status] ?? 'gray'
  return (
    <PanelHeader
      icon={provider ? undefined : icons[tone]}
      iconLabel={statusOnIcon ? label : undefined}
      tone={tone}
      title={provider ? <CallTitle callPath={title} provider={provider} /> : title}
      heading={heading}
      sticky={sticky}
      details={meta}
      status={
        <>
          {showStatus && !statusOnIcon && <StatusPill state={status} label={label} />}
          {actions}
        </>
      }
    />
  )
}

/** Another record's state inside a panel, named for that record so it never reads as the
 * panel's own: "program run: failed". Text carries the meaning; the colour repeats it. */
export function StateBadge({ entity, state }: { entity: string; state: string }) {
  return (
    <StatusPill state={state} label={`${entity}: ${state.replaceAll('_', ' ')}`} size="small" />
  )
}

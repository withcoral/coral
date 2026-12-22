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

const stateLabels: Record<string, string> = {
  route_changed: 'settings changed',
  authorization_changed: 'sign-in changed',
  coral_failure: 'failed',
  upstream_outcome: 'completed',
  run_terminated: 'run ended',
  indeterminate: 'result unknown',
  dispatching: 'running',
}

export function stateLabel(state: string) {
  return stateLabels[state] ?? state.replaceAll('_', ' ')
}

/** One retained state's label and colour, shared by detail panels and hover summaries. */
export function StatusPill({
  state,
  label = stateLabel(state),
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

/** The icon and tone that stand for a retained state. The icons differ in shape. */
export function stateIcon(state: string) {
  const tone = tones[state] ?? 'gray'
  return { name: icons[tone], tone }
}

/** A retained record's header: its exact state picks the icon and tone, never colour alone. */
export function DetailHeader({
  title,
  status,
  label = stateLabel(status),
  sticky,
  heading,
  showStatus = true,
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
  /** More about the record under its title, such as a live deadline. */
  meta?: ReactNode
  /** A call's provider. Its logo leads the title in place of the state icon. */
  provider?: CallProvider | null
  /** Controls for the record, after its state, such as following it live. */
  actions?: ReactNode
}) {
  const { name, tone } = stateIcon(status)
  return (
    <PanelHeader
      icon={provider ? undefined : name}
      tone={tone}
      title={provider ? <CallTitle callPath={title} provider={provider} /> : title}
      heading={heading}
      sticky={sticky}
      details={meta}
      status={
        <>
          {showStatus && <StatusPill state={status} label={label} />}
          {actions}
        </>
      }
    />
  )
}

/** Another record's state inside a panel, named for that record so it never reads as the
 * panel's own: "program run: failed". Text carries the meaning; the colour repeats it. */
export function StateBadge({ entity, state }: { entity: string; state: string }) {
  return <StatusPill state={state} label={`${entity}: ${stateLabel(state)}`} size="small" />
}

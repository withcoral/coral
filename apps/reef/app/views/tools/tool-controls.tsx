import { memo, useRef } from 'react'
import { useNavigation, useRevalidator } from 'react-router'

import { PolicyToggle } from '@/components/policy-toggle'
import { Fields } from '@/views/management/forms'
import { usePolicyMutations } from '@/views/providers/policy-mutations'
import { encodeSelectedTool, SELECTED_TOOL_FIELD } from '@/views/providers/selection'
import type { FormContext, ProviderView, ToolHintsView, ToolView } from '@/views/providers/types'
import { Button } from '@/wax/components'
import { Pill, type PillColor } from '@/wax/components/pill'
import { Tooltip } from '@/wax/components/tooltip'

import { needsSubAgentConsent, useAskSubAgentConsent } from './sub-agent-consent'
import { toolLabel } from './tool-labels'
import * as styles from './tools.css'

// One label per declared hint. Coral never assumes a hint the provider did
// not declare, so a tool without hints shows no label.
const hintLabels: {
  hint: keyof ToolHintsView
  label: string
  color: PillColor
  tooltip: string
}[] = [
  {
    hint: 'readOnly',
    label: 'Read-only',
    color: 'graySubtle',
    tooltip: "The provider reports this tool doesn't modify its environment.",
  },
  {
    hint: 'destructive',
    label: 'Destructive',
    color: 'red',
    tooltip: 'The provider reports this tool can delete or overwrite data.',
  },
  {
    hint: 'idempotent',
    label: 'Idempotent',
    color: 'green',
    tooltip: 'The provider reports repeating this call has no additional effect.',
  },
  {
    hint: 'openWorld',
    label: 'Open world',
    color: 'graySubtle',
    tooltip: 'The provider reports this tool interacts with external systems.',
  },
]

/** The provider's declared hints as small labels, only those declared true. */
export function HintLabels({ hints, className }: { hints: ToolHintsView; className?: string }) {
  const shown = hintLabels.filter(({ hint }) => hints[hint] === true)
  if (shown.length === 0) return null
  const pills = shown.map(({ hint, label, color, tooltip }) => (
    <Tooltip key={hint} content={tooltip} maxWidth={320}>
      <span className={styles.inlineTooltipTarget} tabIndex={0}>
        <Pill size="small" variant="outline" color={color}>
          {label}
        </Pill>
      </span>
    </Tooltip>
  ))
  return className ? <div className={className}>{pills}</div> : pills
}

export const PolicySelect = memo(function PolicySelect({
  canChange,
  compact = false,
  form,
  provider,
  tool,
}: {
  canChange: boolean
  /** Sized for a compact table row. */
  compact?: boolean
  form: FormContext
  provider: ProviderView
  tool: ToolView
}) {
  const mutations = usePolicyMutations()
  const askSubAgentConsent = useAskSubAgentConsent()
  const mutation = mutations.state(provider.id, tool.key)
  const policy = mutation.policy ?? tool.policy
  const ref = useRef<HTMLFormElement>(null)
  return (
    <form
      method="post"
      action={provider.path}
      ref={ref}
      className={styles.policyCell}
      aria-busy={mutation.pending}
    >
      <Fields form={form} intent="policy" />
      <input type="hidden" name="provider" value={provider.id} />
      <input
        type="hidden"
        name={SELECTED_TOOL_FIELD}
        value={encodeSelectedTool({ provider: provider.id, tool: tool.key })}
      />
      <PolicyToggle
        size={compact ? 'small' : undefined}
        disabled={!canChange || mutation.pending}
        label={tool.agent ? `Policy for ${toolLabel(tool)}` : 'Policy'}
        value={policy}
        onChange={(value) => {
          if (needsSubAgentConsent(provider, tool, policy, value))
            return askSubAgentConsent({ provider, tool, access: value })
          const data = new FormData(ref.current!)
          data.set('access', value)
          mutations.submit(data, provider.path)
        }}
      />
      {mutation.failure && (
        <Tooltip content={mutation.failure.reason} maxWidth={420}>
          <span className={styles.inlineTooltipTarget} tabIndex={0}>
            <Pill color="red">
              {mutation.failure.status === 'failed' ? 'Not saved' : 'Not confirmed'}
            </Pill>
          </span>
        </Tooltip>
      )}
    </form>
  )
})

/** Reads the whole catalog again. A revalidation during a navigation reloads only
 * what that navigation reloads, and opening a tool reuses the catalog, so Retry
 * waits for the page to settle. */
export function RetryToolsButton() {
  const { revalidate, state } = useRevalidator()
  const navigating = useNavigation().state !== 'idle'
  return (
    <Button.Container
      type="button"
      variant="secondary"
      size="22"
      disabled={state !== 'idle' || navigating}
      onClick={() => void revalidate()}
    >
      <Button.Icon name="RefreshCw" />
      <Button.Text>Retry</Button.Text>
    </Button.Container>
  )
}

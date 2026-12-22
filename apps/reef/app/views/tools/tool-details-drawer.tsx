import { useCallback, useId, useRef, useState, type ReactNode } from 'react'
import { Link } from 'react-router'

import { toolCallPath } from '@/lib/call-root'
import { SavedAt } from '@/views/management/saved-at'
import { usePolicyMutations } from '@/views/providers/policy-mutations'
import type {
  FormContext,
  ProviderToolDetailView,
  ProviderView,
  ToolCallCounts,
  ToolUsage,
  ToolView,
} from '@/views/providers/types'
import { Banner, Dialog, Typography } from '@/wax/components'
import { Sparkline } from '@/wax/components/charts'
import { Markdown } from '@/wax/components/markdown'
import { Stat } from '@/wax/components/stat'
import { visuallyHidden } from '@/wax/components/visually-hidden.css'
import { countLabel } from '@/wax/utils/count-label'

import { holdsAuthoredTools } from './addresses'
import { PrivateToolActions, PrivateToolDetail } from './private-tool-detail'
import { SharedToolActions, SharedToolDetail, SharedToolProvenance } from './shared-tool-detail'
import { isSubAgent } from './sub-agent-consent'
import { HintLabels, PolicySelect, RetryToolsButton } from './tool-controls'
import { ToolDrawerHeader, ToolIdentity } from './tool-drawer'
import { LOADING_TOOLS, providerLabel, UNLISTED_TOOL, usageOf } from './tool-labels'
import * as styles from './tools.css'
import type { ToolDetailView, ToolsPageProps } from './types'

/** When a day of the window was, counted back from now. */
function dayAgo(day: number, days: number) {
  const ago = days - 1 - day
  return ago === 0 ? 'in the last 24 hours' : ago === 1 ? '1 day ago' : `${ago} days ago`
}

/** The hovered day's calls, then the window's total. */
function usageTip(usage: ToolUsage, day: number) {
  const days = usage.daily.length
  return (
    <>
      <span className={styles.usageTipDay}>
        {`${countLabel(usage.daily[day] ?? 0, 'call')} ${dayAgo(day, days)}`}
      </span>
      <span className={styles.usageTipTotal}>
        {`${countLabel(usage.calls, 'call')} in ${days} days`}
      </span>
    </>
  )
}

/** The drawer's policy control, headed as its Usage section is. */
function ToolPolicySection(props: {
  canChange: boolean
  form: FormContext
  provider: ProviderView
  tool: ToolView
}) {
  const headingId = useId()
  return (
    <section aria-labelledby={headingId} className={styles.drawerSection}>
      <Typography.BodyStrong as="h3" id={headingId}>
        Policy
      </Typography.BodyStrong>
      <PolicySelect {...props} />
    </section>
  )
}

/** One tool's calls over the window: the total, each day, and who called it. */
function ToolUsageSection({ usage }: { usage: ToolUsage }) {
  const headingId = useId()
  const days = usage.daily.length
  return (
    <section aria-labelledby={headingId} className={styles.usage}>
      <Typography.BodyStrong as="h3" id={headingId}>
        Usage
      </Typography.BodyStrong>
      <Stat
        size="small"
        icon="Activity"
        label={`Calls in ${days} days`}
        value={usage.calls.toLocaleString('en-US')}
      />
      <div className={styles.usageChart}>
        <Sparkline
          color="neutral"
          variant="bars"
          data={usage.daily}
          fill
          width={352}
          height={56}
          describe={(day) => usageTip(usage, day)}
        />
        <span className={styles.usageAxis} aria-hidden>
          <span>{`${days} days ago`}</span>
          <span>Last 24 hours</span>
        </span>
        {/* The bars are hidden from assistive technology and name a day only on
            hover, so each day with calls is also read out here. */}
        <ul aria-label="Calls by day" className={visuallyHidden}>
          {usage.daily.flatMap((calls, day) =>
            calls > 0
              ? [<li key={day}>{`${countLabel(calls, 'call')} ${dayAgo(day, days)}`}</li>]
              : [],
          )}
        </ul>
      </div>
      {usage.callers.length > 0 && (
        <ul aria-label="Callers" className={styles.usageCallers}>
          {usage.callers.map((caller) => (
            <li key={caller.key} className={styles.usageCaller}>
              {caller.agentPath ? (
                <Link to={caller.agentPath} className={styles.usageCallerName}>
                  {caller.label}
                </Link>
              ) : (
                <span className={styles.usageCallerName}>{caller.label}</span>
              )}
              <Typography.BodySmall
                as="span"
                variant="tertiary"
                className={styles.usageCallerCalls}
              >
                {countLabel(caller.calls, 'call')}
              </Typography.BodySmall>
            </li>
          ))}
        </ul>
      )}
    </section>
  )
}

/** Names the group of the tool the drawer shows, above its name. */
function drawerGroupLabel(provider: ProviderView, tool: ToolView) {
  if (provider.kind === 'shared') return 'Shared tool'
  if (provider.kind === 'private')
    return tool.agent ? `${tool.agent.label}'s private tool` : 'Your private tool'
  return `${providerLabel(provider)} tool`
}

/** Its children, unless the drawer docks beside the table, whose rows already show them. */
function UnlessDocked({ children }: { children: ReactNode }) {
  return Dialog.useRailMode() === 'docked' ? null : children
}

export function ToolDetailsDrawer({
  provider: routedProvider,
  canChange,
  canDelete,
  workspace,
  detail: routedDetail,
  form,
  tool: routed,
  unlisted,
  toolCalls,
  onClose,
  onKeyDown,
}: {
  provider: ProviderView | undefined
  canChange: boolean
  /** The reader may delete a private tool they can open: the workspace is active. */
  canDelete: boolean
  workspace: ToolsPageProps['workspace']
  /** What the table does not load of `tool`: its prose, or the source of a private or a shared tool. */
  detail: ToolDetailView | null
  /** Null shows no usage. */
  toolCalls: ToolCallCounts | null
  form: FormContext
  tool: ToolView | null
  /** The routed provider tool when its row is not listed yet: no policy to show. */
  unlisted: ProviderToolDetailView | null
  /** Runs as the close starts, so the URL and the keys follow it at once. */
  onClose: () => void
  onKeyDown: (event: KeyboardEvent) => void
}) {
  // The drawer lives on the page, so the URL can close it at once. Its exit
  // then plays with the tool it last showed.
  const [shown, setShown] = useState({
    tool: routed,
    provider: routedProvider,
    detail: routedDetail,
  })
  if (
    routed &&
    (routed !== shown.tool || routedProvider !== shown.provider || routedDetail !== shown.detail)
  ) {
    setShown({ tool: routed, provider: routedProvider, detail: routedDetail })
  }
  const { tool, provider, detail } = shown
  const saved = detail?.kind === 'private' ? detail : null
  const shared = detail?.kind === 'shared' ? detail : null
  const authored = saved ?? shared
  const prose = detail?.kind === 'provider' ? detail : null
  const summary = prose?.summary.trim() ?? ''
  const description = prose?.description.trim() ?? ''
  const callPath = tool && provider ? toolCallPath(provider.callRoot, tool.relativePath) : ''
  const usage = tool && provider ? usageOf(toolCalls, provider, tool) : null
  // A policy change saved here does not reload the catalog, so a publish
  // starts from the policy the reader now sees, not the loaded one.
  const mutations = usePolicyMutations()
  const policy =
    tool && provider ? (mutations.state(provider.id, tool.key).policy ?? tool.policy) : undefined
  // The drawer stays open from one tool to the next, so only its content
  // changes. The content mounts once per tool, which starts it at the top.
  const popup = useRef<HTMLDivElement>(null)
  const scrollToTop = useCallback((content: HTMLDivElement | null) => {
    if (content) popup.current?.scrollTo?.({ top: 0 })
  }, [])
  return (
    // The table stays usable beside the drawer: a press on another row opens that tool.
    // On a wide screen the drawer docks beside the table.
    <Dialog.Rail
      docked
      open={routed !== null || unlisted !== null}
      onOpenChange={(open) => {
        if (!open) onClose()
      }}
    >
      <Dialog.Portal>
        <Dialog.Backdrop />
        <Dialog.Popup
          ref={popup}
          // Floating beside the table, a private or a shared tool shows its source,
          // which needs the room. Docked, the drawer takes its share of the row.
          size={provider && holdsAuthoredTools(provider) ? 'xl' : 'm'}
          placement="right"
          fullWidthOnMobile
          onKeyDown={(event) => onKeyDown(event.nativeEvent)}
        >
          {!routed && unlisted && routedProvider ? (
            <div key={unlisted.relativePath} ref={scrollToTop} className={styles.stack}>
              <ToolDrawerHeader
                group={{
                  label: providerLabel(routedProvider),
                  logo: providerLabel(routedProvider),
                  icons: routedProvider.icons,
                }}
                title={unlisted.relativePath}
              />
              {routedProvider.toolsRead === 'loading' || routedProvider.rereading ? (
                <Typography.BodySmall as="p" variant="secondary">
                  {LOADING_TOOLS}
                </Typography.BodySmall>
              ) : (
                <span className={styles.noMatchStatus}>
                  <span>{UNLISTED_TOOL}</span>
                  <RetryToolsButton />
                </span>
              )}
              {unlisted.description.trim() &&
              unlisted.description.trim() !== unlisted.summary.trim() ? (
                <Markdown>{unlisted.description}</Markdown>
              ) : (
                unlisted.summary.trim() && (
                  <Typography.BodySmall as="p">{unlisted.summary}</Typography.BodySmall>
                )
              )}
            </div>
          ) : tool && provider ? (
            // Two private tools can have one call path: your own and an agent's.
            <div key={`${callPath}:${tool.key}`} ref={scrollToTop} className={styles.stack}>
              <ToolDrawerHeader
                group={{
                  label: drawerGroupLabel(provider, tool),
                  logo: providerLabel(provider),
                  icons: provider.icons,
                }}
                title={tool.relativePath}
                actions={
                  saved ? (
                    <PrivateToolActions
                      detail={saved}
                      callPath={callPath}
                      form={form}
                      canDelete={canDelete}
                      // An archived workspace accepts no publish, an owner's included.
                      publish={
                        canChange
                          ? {
                              workspacePath: workspace.path,
                              policy: policy ?? tool.policy,
                              currentUser: workspace.currentUser,
                            }
                          : canDelete && workspace.effectiveRole !== 'owner'
                            ? 'owner-only'
                            : null
                      }
                    />
                  ) : shared ? (
                    <SharedToolActions
                      detail={shared}
                      callPath={callPath}
                      form={form}
                      canChange={canChange}
                    />
                  ) : null
                }
              />
              <ToolIdentity
                callPath={callPath}
                provenance={
                  saved ? (
                    <>
                      {`Saved by ${tool.agent?.label ?? 'you'} · `}
                      <SavedAt at={saved.savedAt} />
                    </>
                  ) : shared ? (
                    <SharedToolProvenance detail={shared} currentUser={workspace.currentUser} />
                  ) : null
                }
              />
              {provider.searchIndex?.state === 'pending' && (
                <Banner variant="info" title="Indexing…">
                  Search cannot find this tool yet. Agents can still call it.
                </Banner>
              )}
              {provider.searchIndex?.state === 'failed' && (
                <Banner variant="info" title="Not in search">
                  Search cannot find this tool. Agents can still call it.
                </Banner>
              )}
              {isSubAgent(provider, tool) && (policy ?? tool.policy) === 'disabled' && (
                <Banner variant="info" title="Blocked">
                  {canChange
                    ? 'To turn on the sub-agent, set its policy to Allow or Ask.'
                    : 'Ask a workspace owner to turn on the sub-agent.'}
                </Banner>
              )}
              {!tool.available && (
                <Banner variant="warning" title="Unavailable">
                  {tool.reasons.join(' ') || 'This tool is currently unavailable.'}
                </Banner>
              )}
              {/* A tool with no description shows none, not a line that says so. */}
              {authored ? (
                <Markdown>{authored.description}</Markdown>
              ) : description && description !== summary ? (
                <Markdown>{prose!.description}</Markdown>
              ) : (
                summary && <Typography.BodySmall as="p">{summary}</Typography.BodySmall>
              )}
              <HintLabels hints={tool.hints} className={styles.pills} />
              {/* Docked, the drawer sits beside the tool's row, which shows and changes its
                  policy. Floating, the drawer covers that column, so it shows the policy. */}
              <UnlessDocked>
                <ToolPolicySection
                  canChange={canChange}
                  form={form}
                  provider={provider}
                  tool={tool}
                />
              </UnlessDocked>
              {usage ? (
                <ToolUsageSection usage={usage} />
              ) : (
                toolCalls && (
                  <Typography.BodySmall as="p" variant="secondary">
                    {`No calls in the last ${toolCalls.days} days.`}
                  </Typography.BodySmall>
                )
              )}
              {saved && <PrivateToolDetail detail={saved} />}
              {shared && (
                <SharedToolDetail
                  detail={shared}
                  form={form}
                  workspace={workspace}
                  canChange={canChange}
                  policy={policy ?? tool.policy}
                />
              )}
            </div>
          ) : (
            <>
              <Dialog.Title>Tool details</Dialog.Title>
              <Dialog.Close />
            </>
          )}
        </Dialog.Popup>
      </Dialog.Portal>
    </Dialog.Rail>
  )
}

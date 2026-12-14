import { Code, ConnectError } from '@connectrpc/connect'
import { data, Outlet, type ShouldRevalidateFunctionArgs } from 'react-router'
import { useState } from 'react'
import type { Route } from './+types/tools'
import {
  formContext,
  managementFailure,
  mutationForm,
  privateHeaders,
  type ManagementApi,
} from '@/lib/management.server'
import { deletePrivateTool, privateGroup } from '@/lib/private-tools.server'
import { removeSharedTool, sharedGroup } from '@/lib/shared-tools.server'
import {
  listAllProviders,
  providerHeader,
  providerName,
  providerTools,
  toolUsage,
  uuidOr404,
} from '@/lib/providers.server'
import type { SummaryDays } from '@/lib/activity-summary'
import { glimpseActivitySummary } from '@/lib/activity-summary.server'
import { personalAccountStates } from '@/lib/accounts.server'
import { applyProviderChange } from '@/lib/provider-changes.server'
import { authorizedWorkspace } from '@/lib/workspace-route.server'
import { RECIPE_CHOICES } from '@/lib/provider-recipes/library.server'
import { CORAL_CALL_TIMEOUT_MS } from '@/lib/coral-request.server'
import type { PolicyActionResult } from '@/views/providers/types'
import { startCatalogRead } from '@/lib/catalog-reads'
import { useArrivedCatalog } from '@/lib/use-arrived-catalog'
import type { ToolsPageProps } from '@/views/tools/types'
import { useSettled } from '@/lib/use-settled'
import {
  addressedTool,
  PRIVATE_GROUP,
  SHARED_GROUP,
  toolsPageWorkspace,
} from '@/views/tools/addresses'

export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

/** Whether a policy result carries all the tree needs, so the page patches itself. */
function patchesTree(formData: FormData | undefined, result: PolicyActionResult | undefined) {
  return (
    formData?.get('intent') === 'policy' &&
    result?.blockers !== undefined &&
    !result.error &&
    result.tools?.every((tool) => tool.status === 'updated') === true
  )
}

// Selection changes on the page (group, tool) reuse the
// tree: they are one table, and the address only names what is revealed. A
// child loader still checks Workspace authority on each. A saved policy change
// also reuses it, as the whole catalog is a costly read to repeat for one
// toggle; the page applies the action's result. Refreshes, other mutations,
// query changes, and leaving the page reload it.
export function shouldRevalidate({
  currentUrl,
  nextUrl,
  formMethod,
  formData,
  actionResult,
  actionStatus,
}: ShouldRevalidateFunctionArgs) {
  if (patchesTree(formData, actionResult as PolicyActionResult | undefined)) return false
  if ((formMethod && formMethod.toUpperCase() !== 'GET') || actionStatus !== undefined) return true
  if (currentUrl.search !== nextUrl.search || currentUrl.pathname === nextUrl.pathname) return true
  const current = toolsPageWorkspace(currentUrl.pathname)
  return !current || current !== toolsPageWorkspace(nextUrl.pathname)
}

/**
 * A Coral failure of a streamed read shows on the page, as an unavailable
 * summary or a provider's failed tools. A defect in Reef itself must not hide
 * behind it.
 */
function logUnexpected<T>(read: Promise<T>) {
  read.catch((error: unknown) => {
    if (!(error instanceof ConnectError))
      console.error('Unexpected failure in a Reef loader:', error)
  })
  return read
}

/**
 * Loads the Workspace tree independently of tool selection. Only the groups
 * are awaited: each provider's tools and the call counts stream, so the page
 * never waits for the slowest provider or a slow summary.
 */
export async function loader({ context, params, request }: Route.LoaderArgs) {
  // Ends a provider's read when the reader leaves, when the address is not
  // found, or at a deadline from the read's start. Every read starts before the
  // loader returns, and React Router's `streamTimeout` runs from then, so the
  // deadline comes first, and a read that runs late fails as its provider's own.
  const stop = new AbortController()
  const readTools = (api: Pick<ManagementApi, 'policies'>, provider: string) => {
    const signal = AbortSignal.any([
      request.signal,
      stop.signal,
      AbortSignal.timeout(CORAL_CALL_TIMEOUT_MS),
    ])
    // A call that starts under an ended signal still reaches Coral, so a reader
    // who left while the provider list loaded would cost one read per provider.
    return logUnexpected(
      signal.aborted
        ? Promise.reject(new ConnectError('The read ended before it started.', Code.Canceled))
        : providerTools(api, provider, signal),
    )
  }
  try {
    const { api, workspace: w } = await authorizedWorkspace(context, params.workspace)
    const days: SummaryDays = 30
    const toolCalls = logUnexpected(
      glimpseActivitySummary(api, w.name, days, request.signal).then(
        (summary) => summary && { days, tools: toolUsage(summary.tools) },
      ),
    )
    // The provider the address names is read first: its read starts before the list returns.
    const addressed = params.provider === undefined ? undefined : uuidOr404(params.provider)
    const early = addressed && readTools(api, providerName(w.name, addressed))
    const [listed, personalAccounts, sharedToolsGroup, privateToolsGroup] = await Promise.all([
      listAllProviders(api, w.name),
      personalAccountStates(api, w.name),
      sharedGroup(api, w),
      privateGroup(api, w),
    ])
    const headers = listed.map((provider) => providerHeader(provider, w.path, personalAccounts))
    // The page orders the groups; the shared and the private one are not in Coral's list.
    const providers = [...headers, sharedToolsGroup, privateToolsGroup]
    // An address that names a group the catalog does not hold is not found. A
    // provider's tools are not read yet, so the selection loader's own read of a
    // provider's tool answers for it.
    const namesGroup = params.group !== undefined || params.provider !== undefined
    const group =
      params.group === PRIVATE_GROUP
        ? privateToolsGroup
        : params.group === SHARED_GROUP
          ? sharedToolsGroup
          : addressed === undefined
            ? undefined
            : providers.find((i) => i.id === addressed)
    const { tool, agent } = params
    // Only the private group holds an agent's tools.
    if (
      (namesGroup && !group) ||
      (agent !== undefined && group !== privateToolsGroup) ||
      (tool !== undefined &&
        params.group !== undefined &&
        !(group && addressedTool(group, tool, agent ?? null)))
    )
      throw new Response('Not found', { status: 404, headers: privateHeaders })
    const toolReads = Object.fromEntries(
      headers.map(({ id }, i) => [
        id,
        id === addressed && early ? early : readTools(api, listed[i]!.name),
      ]),
    )
    return data(
      {
        workspace: w,
        providers,
        toolReads,
        toolCalls,
        recipes: RECIPE_CHOICES,
        form: formContext(context),
        // The browser's loader numbers each read as it starts it.
        readOrder: 0,
      },
      { headers: privateHeaders },
    )
  } catch (error) {
    stop.abort()
    managementFailure(error)
  }
}

/**
 * Numbers each catalog read as the browser starts it, which no response order
 * can: an older read's header can arrive after a newer read's. It adds no read.
 */
export async function clientLoader({ serverLoader }: Route.ClientLoaderArgs) {
  const readOrder = startCatalogRead()
  return { ...(await serverLoader()), readOrder }
}

/**
 * A change from the page. Every member deletes their own private tools; the
 * rest are an owner's changes to shared tools, providers and policy.
 */
export async function action({ request, context, params }: Route.ActionArgs) {
  const form = await mutationForm(request, context)
  if (form.get('intent') === 'deletePrivateTool')
    return deletePrivateTool(context, params.workspace, form)
  if (form.get('intent') === 'removeSharedTool')
    return removeSharedTool(context, params.workspace, form)
  return applyProviderChange(context, params, form)
}

/** The tree as each selection page renders it: the catalog and the call counts so far. */
export type ToolsData = Pick<
  ToolsPageProps,
  'workspace' | 'providers' | 'readOrder' | 'recipes' | 'form' | 'toolCalls' | 'toolCallsPending'
>

export default function ToolsRoute({ loaderData }: Route.ComponentProps) {
  // Keyed by workspace, as the Overview is: another workspace's tools and call
  // counts never stand in for this one's while its own load.
  return <ToolsTree key={loaderData.workspace.name} loaded={loaderData} />
}

function ToolsTree({ loaded }: { loaded: Route.ComponentProps['loaderData'] }) {
  // A read that started before the one on screen never replaces it, whenever
  // its header arrives.
  const [newest, setNewest] = useState(loaded)
  if (loaded !== newest && loaded.readOrder >= newest.readOrder) setNewest(loaded)
  const { providers, toolReads, toolCalls, ...tree } = newest
  const catalog = useArrivedCatalog(providers, toolReads)
  // A reload keeps the counts it replaces until its own arrive.
  const counts = useSettled(toolCalls)
  const context: ToolsData = {
    ...tree,
    providers: catalog,
    toolCalls: counts?.value ?? null,
    toolCallsPending: counts === undefined,
  }
  return <Outlet context={context} />
}

import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from 'react'
import type { ReactNode } from 'react'
import { useFetcher, useFetchers } from 'react-router'

import {
  decodeSelectedTools,
  parseSelectionKey,
  selectionKey,
  type SelectedTool,
  type SelectionKey,
} from './selection'
import type { ProviderView, ToolOutcome, ToolView, PolicyActionResult } from './types'

type Request = {
  id: string
  /** Later submissions have higher numbers. */
  sequence: number
  action: string
  data: FormData
  onConfirmed?: (confirmed: SelectionKey[]) => void
  targets: SelectedTool[]
}
const targetsOf = (data: FormData): SelectedTool[] => decodeSelectedTools(data) ?? []

type Mutations = {
  /** A bulk submission is in flight, so selection must hold still. An inline
   * row or drawer change locks only its own tool. */
  bulkPending: boolean
  submit: (
    data: FormData,
    action: string,
    /** Set by the bulk form: the confirmed keys leave the selection. */
    onConfirmed?: (confirmed: SelectionKey[]) => void,
  ) => void
  /** Forgets how the last request on this tool ended, for a change made another way. */
  supersede: (provider: string, tool: string) => void
  state: (
    provider: string,
    tool: string,
  ) => {
    pending: boolean
    policy?: ToolView['policy']
    /** The last request on this tool did not settle it. Cleared by the next. */
    failure?: ToolFailure
  }
  /** Every policy these requests changed or are changing. It keeps its identity until one moves. */
  policies: ReadonlyMap<SelectionKey, ToolView['policy']>
  /** A provider's blockers, after the policy changes saved here. */
  blockers: (provider: ProviderView) => string[]
}

export type ToolFailure = { status: 'failed' | 'unconfirmed'; reason: string }
const Context = createContext<Mutations | null>(null)

/** A saved change, and the count of loads it outlasts: their reads may have started before it. */
type Saved<V> = { value: V; outlasts: number }
type SavedPolicies = ReadonlyMap<SelectionKey, Saved<ToolView['policy']>>
const NOTHING_SAVED: SavedPolicies = new Map()
type SavedBlockers = ReadonlyMap<string, Saved<string[]> & { sequence: number }>
const NO_BLOCKERS: SavedBlockers = new Map()

/** The entries that pass, or the map itself when every one does. */
function keepWhere<V>(map: ReadonlyMap<string, V>, keep: (key: string, value: V) => boolean) {
  const next = new Map([...map].filter(([key, value]) => keep(key, value)))
  return next.size === map.size ? map : next
}

/** The entries saved for a load that ended before it published: they outlast only the loads they already did. */
function withoutUnpublishedLoad<V extends { outlasts: number }>(
  map: ReadonlyMap<string, V>,
  loads: number,
) {
  if (![...map.values()].some(({ outlasts }) => outlasts > loads)) return map
  return new Map(
    [...map].map(([key, value]) => [key, { ...value, outlasts: Math.min(value.outlasts, loads) }]),
  )
}

/** Own requests above filtered rows and the conditional bulk toolbar. Only active
 * requests mount a fetcher, rather than allocating one for every catalog row.
 *
 * A saved change does not reload the catalog, so it stays here until Coral's
 * own word replaces it: a provider's tools or blockers from a load that began
 * after the change. A load's tools can arrive long after it began, so tools
 * from the load on screen when the change was saved, or from one already
 * under way, are older than the change and do not replace it. */
export function PolicyMutations({
  catalog,
  load = catalog,
  reloading = false,
  children,
}: {
  /** The loaded providers. */
  catalog: readonly ProviderView[]
  /** The loader answer the catalog comes from, which each reload answers anew.
   * Without it, each catalog is a load of its own. */
  load?: object
  /** A load under way reads the catalog again: a change saved now outlasts it too. */
  reloading?: boolean
  children: ReactNode
}) {
  const [requests, setRequests] = useState<Request[]>([])
  const [failures, setFailures] = useState<ReadonlyMap<SelectionKey, ToolFailure>>(() => new Map())
  const [saved, setSaved] = useState(NOTHING_SAVED)
  const [savedBlockers, setSavedBlockers] = useState(NO_BLOCKERS)
  const [loaded, setLoaded] = useState({ catalog, load, loads: 0, reloading })
  if (loaded.catalog !== catalog || loaded.reloading !== reloading) {
    const loads = loaded.load === load ? loaded.loads : loaded.loads + 1
    setLoaded({ catalog, load, loads, reloading })
    // A reload that ends without a new load was canceled, as when another tool
    // opens: none of its reads lands, so a change saved during it outlasts none.
    if (loaded.reloading && !reloading && loaded.load === load) {
      setSaved((current) => withoutUnpublishedLoad(current, loads))
      setSavedBlockers((current) => withoutUnpublishedLoad(current, loads))
    }
    if (loaded.catalog !== catalog) {
      const before = new Map(loaded.catalog.map((provider) => [provider.id, provider]))
      const unchanged = (field: 'tools' | 'blockers') =>
        new Set(catalog.filter((p) => before.get(p.id)?.[field] === p[field]).map((p) => p.id))
      const sameTools = unchanged('tools')
      const sameBlockers = unchanged('blockers')
      setSaved((current) =>
        keepWhere(
          current,
          (key, { outlasts }) =>
            loads <= outlasts || sameTools.has(parseSelectionKey(key).provider),
        ),
      )
      setSavedBlockers((current) =>
        keepWhere(
          current,
          (provider, { outlasts }) => loads <= outlasts || sameBlockers.has(provider),
        ),
      )
    }
  }
  // A load under way when a change is saved may have read before it.
  const outlastsNow = loaded.loads + (reloading ? 1 : 0)
  // A request completes in a passive effect, which runs after every layout effect.
  const savedOutlasts = useRef(outlastsNow)
  useLayoutEffect(() => {
    savedOutlasts.current = outlastsNow
  })

  const fetchers = useFetchers()
  const submissions = useRef(0)
  const complete = useCallback((request: Request, result: PolicyActionResult | undefined) => {
    setRequests((current) => current.filter((item) => item.id !== request.id))

    const settled = settle(request.targets, result)
    const access = requestedPolicy(request.data.get('access'))
    const outlasts = savedOutlasts.current
    if (access && settled.confirmed.length > 0)
      setSaved((current) => {
        const next = new Map(current)
        for (const key of settled.confirmed) next.set(key, { value: access, outlasts })
        return next
      })
    const { blockers } = result ?? {}
    if (blockers)
      setSavedBlockers((current) => {
        const next = new Map(current)
        // Responses can arrive out of order, and the later submission read later.
        for (const [provider, labels] of Object.entries(blockers))
          if ((current.get(provider)?.sequence ?? -1) < request.sequence)
            next.set(provider, { sequence: request.sequence, value: labels, outlasts })
        return next
      })
    // Each row shows its own outcome.
    if (settled.failures.size > 0)
      setFailures((current) => new Map([...current, ...settled.failures]))
    if (settled.confirmed.length > 0) request.onConfirmed?.(settled.confirmed)
  }, [])
  const forget = (targets: readonly SelectedTool[]) =>
    setFailures((current) => {
      const next = new Map(current)
      for (const target of targets) next.delete(selectionKey(target.provider, target.tool))
      return next.size === current.size ? current : next
    })
  const submit: Mutations['submit'] = (data, action, onConfirmed) => {
    const targets = targetsOf(data)
    // Generated outside the updater, which StrictMode invokes twice.
    const id = crypto.randomUUID()
    const sequence = ++submissions.current
    // A new attempt supersedes the outcome of the last.
    forget(targets)
    setRequests((current) => {
      // Two events can arrive before React re-renders the disabled controls,
      // so the authoritative overlap check is against the live request list.
      const taken = new Set(
        current.flatMap((item) =>
          item.targets.map((target) => selectionKey(target.provider, target.tool)),
        ),
      )
      if (targets.some((target) => taken.has(selectionKey(target.provider, target.tool))))
        return current
      return [...current, { id, sequence, action, data, onConfirmed, targets }]
    })
  }
  const pending = useMemo(() => {
    const inFlight = new Map<string, { pending: boolean; policy?: ToolView['policy'] }>()
    const fetchersByKey = new Map(fetchers.map((fetcher) => [fetcher.key, fetcher]))
    for (const request of requests) {
      // A submitted request owns its tools immediately. Waiting for the
      // fetcher to report busy leaves a render where every overlap guard reads
      // "not pending", so a second change could target the same tool.
      const fetcher = fetchersByKey.get(request.id)
      const access = fetcher?.formData?.get('access') ?? request.data.get('access')
      const failed = (fetcher?.data as PolicyActionResult | undefined)?.error
      const policy = failed ? undefined : requestedPolicy(access)
      for (const target of request.targets)
        inFlight.set(selectionKey(target.provider, target.tool), { pending: true, policy })
    }
    return inFlight
  }, [fetchers, requests])
  // A pending change wins over a saved one, until it fails.
  const policies = useMemo(() => {
    const merged = new Map([...saved].map(([key, { value }]) => [key, value]))
    for (const [key, { policy }] of pending) if (policy) merged.set(key as SelectionKey, policy)
    return merged
  }, [pending, saved])
  const state: Mutations['state'] = (provider, tool) => {
    const key = selectionKey(provider, tool)
    const policy = policies.get(key)
    return pending.has(key)
      ? { pending: true, policy }
      : { pending: false, policy, failure: failures.get(key) }
  }
  return (
    <Context.Provider
      value={{
        bulkPending: requests.some((request) => request.onConfirmed !== undefined),
        submit,
        supersede: (provider, tool) => forget([{ provider, tool }]),
        state,
        policies,
        blockers: (provider) => savedBlockers.get(provider.id)?.value ?? provider.blockers,
      }}
    >
      {requests.map((request) => (
        <PolicyRequest key={request.id} request={request} complete={complete} />
      ))}
      {children}
    </Context.Provider>
  )
}

function PolicyRequest({
  request,
  complete,
}: {
  request: Request
  complete: (request: Request, result: PolicyActionResult | undefined) => void
}) {
  const fetcher = useFetcher<PolicyActionResult>({ key: request.id })
  const started = useRef(false)
  const observedBusy = useRef(false)
  const completed = useRef(false)
  useEffect(() => {
    if (started.current) return
    started.current = true
    fetcher.submit(request.data, { method: 'post', action: request.action })
  }, [fetcher, request])
  useEffect(() => {
    if (fetcher.state !== 'idle') {
      observedBusy.current = true
      return
    }
    if (!started.current || completed.current) return
    // React can batch submitting → idle away, so a busy render is not guaranteed.
    // A fresh fetcher key carries no earlier result, so any data is this request's
    // outcome and settles it. Without data, only an observed busy state proves the
    // request ran; a still-idle fetcher here has not started yet.
    if (fetcher.data === undefined && !observedBusy.current) return
    completed.current = true
    complete(request, fetcher.data)
  }, [fetcher.state, fetcher.data, request, complete])
  return null
}

function requestedPolicy(access: FormDataEntryValue | null | undefined) {
  return access === 'enabled' || access === 'approval_required' || access === 'disabled'
    ? access
    : undefined
}

const UNCONFIRMED = 'The response was lost. Verify the saved policy before you retry.'

/**
 * Which of a request's targets Coral confirmed, so the page can drop them from
 * the selection and keep the rest for a retry. A rejected request fails every
 * target. A lost response confirms nothing: it is not evidence that nothing
 * changed, so the targets stay selected and the reader is told to verify.
 */
export function settle(targets: SelectedTool[], result: PolicyActionResult | undefined) {
  const lost = result === undefined || (!result.error && !result.message)
  const outcomes: ToolOutcome[] =
    result?.tools ??
    targets.map((target) =>
      lost
        ? { ...target, status: 'unconfirmed' }
        : result.error
          ? { ...target, status: 'failed', reason: result.error }
          : { ...target, status: 'updated' },
    )
  const confirmed: SelectionKey[] = []
  const failures = new Map<SelectionKey, ToolFailure>()
  for (const outcome of outcomes) {
    const key = selectionKey(outcome.provider, outcome.tool)
    if (outcome.status === 'updated') confirmed.push(key)
    else if (outcome.status === 'failed') failures.set(key, outcome)
    else failures.set(key, { status: 'unconfirmed', reason: UNCONFIRMED })
  }
  return { confirmed, failures }
}

export function usePolicyMutations() {
  const mutations = useContext(Context)
  if (!mutations) throw new Error('Policy controls require PolicyMutations')
  return mutations
}

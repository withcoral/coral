import { toolOwner } from '@/lib/call-root'
import type { FilterQuery } from '@/wax/utils/filter-query'
import type { ProviderMark } from './call-tool'
import { rowLabel } from './record'
import { showsRecord, type SpanRow, type WaterfallRecord, type WaterfallRow } from './trace'

/**
 * `row`'s name as Find shows it, or null when `query` does not match the record. It is the
 * name the row shows anyway, unless only something that name leaves out matched, such as a
 * provider that a logo stands for: the row then spells it, so you see why it matched.
 */
export function foundLabel(
  query: FilterQuery,
  row: SpanRow,
  providers: readonly ProviderMark[],
): string | null {
  // The Task heads the waterfall: its name is not one of the records you search.
  if (row.kind === 'task') return null
  const name = rowLabel(row)
  const owner = row.kind === 'invocation' ? toolOwner(row.callPath, providers) : null
  const names = owner
    ? [
        owner.relativePath,
        // A root with no namespace, the Built-in Provider's, makes the full path here.
        ...(owner.provider.callRoot.includes('.')
          ? [`${owner.provider.callRoot.split('.').at(-1)}.${owner.relativePath}`]
          : []),
        `${owner.provider.displayName} · ${owner.relativePath}`,
        // Every provider call's path starts with "coral.", so "c" would match them all.
        ...(query.text.toLowerCase().includes('coral.') ? [name] : []),
      ]
    : row.kind === 'run'
      ? [name, row.submission?.intent, row.intent]
      : [name]
  return names.find((text) => text !== undefined && query.matches(text)) ?? null
}

/** The records `query` matches, in the order of the rows. No query matches none. */
export function findRecords(
  rows: readonly WaterfallRow[],
  query: FilterQuery,
  providers: readonly ProviderMark[],
): WaterfallRecord[] {
  if (!query.text) return []
  return rows.filter(
    (item): item is WaterfallRecord =>
      item.kind === 'record' && foundLabel(query, item.row, providers) !== null,
  )
}

/**
 * `findRecords` over one set of rows, which keeps its last answer: a keystroke asks before
 * the render it causes, and that render asks again.
 */
export function recordFinder(rows: readonly WaterfallRow[], providers: readonly ProviderMark[]) {
  let last: { text: string; found: WaterfallRecord[] } | undefined
  return (query: FilterQuery) => {
    if (last?.text !== query.text)
      last = { text: query.text, found: findRecords(rows, query, providers) }
    return last.found
  }
}

const place = (rows: readonly WaterfallRow[], at: string | undefined) =>
  at === undefined ? -1 : rows.findIndex(showsRecord(at))

// One pass over the rows: a broad query matches most of a long trace.
const among = (rows: readonly WaterfallRow[]) => {
  const held = new Set(rows)
  return (match: WaterfallRecord) => held.has(match)
}

/** The first match at or below `at`, else the first of all: where typing takes you. */
export function matchFrom(
  rows: readonly WaterfallRow[],
  matches: readonly WaterfallRecord[],
  at: string | undefined,
) {
  const from = Math.max(place(rows, at), 0)
  return matches.find(among(rows.slice(from))) ?? matches[0]
}

/** The match one step `by` from `at`, around both ends. `at` need not be a match itself. */
export function stepMatch(
  rows: readonly WaterfallRow[],
  matches: readonly WaterfallRecord[],
  at: string | undefined,
  by: 1 | -1,
) {
  const from = place(rows, at)
  if (from < 0) return by > 0 ? matches[0] : matches.at(-1)
  // The keys visit a record before its marks, so one step back from a mark reaches it.
  const onMark = rows[from]?.kind === 'record' && rows[from].row.name !== at
  const next =
    by > 0
      ? matches.find(among(rows.slice(from + 1)))
      : matches.findLast(among(rows.slice(0, onMark ? from + 1 : from)))
  return next ?? (by > 0 ? matches[0] : matches.at(-1))
}

/** What Find says of its matches. While records load, the count can still grow. */
export function findStatus(count: number, current: number, complete: boolean) {
  if (!count) return complete ? 'No matches' : 'No matches yet'
  const found =
    current < 0
      ? `${count.toLocaleString('en-US')} ${count === 1 ? 'match' : 'matches'}`
      : `${(current + 1).toLocaleString('en-US')} of ${count.toLocaleString('en-US')}`
  return complete ? found : `${found} so far`
}

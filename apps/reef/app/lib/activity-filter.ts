import type { ActivityPage, ActivityRow } from '@/views/activity/types'
import { filterQuery } from '@/wax/utils/filter-query'

/** The address key that holds the text typed in the task filter. */
export const activityFilterKey = 'q'
/** Fewest characters Coral filters by, as its `INTENT_QUERY_MIN_CHARS`. */
export const ACTIVITY_FILTER_MIN_CHARS = 3
/** Most characters Coral reads, as its `INTENT_QUERY_MAX_CHARS`. */
export const ACTIVITY_FILTER_MAX_CHARS = 1024

export function trimActivityFilter(typed: string): string {
  // Start the trailing match once per whitespace run, not at every character in it.
  return typed.replace(/^\p{White_Space}+|(?<!\p{White_Space})\p{White_Space}+$/gu, '')
}

/** The filter Coral reads for the typed text: trimmed, or empty while it is too short. */
export function activityFilter(typed: string | null): string {
  const text = trimActivityFilter(typed ?? '')
  return [...text].length >= ACTIVITY_FILTER_MIN_CHARS ? text : ''
}

/**
 * The top-level records of `rows` that the filter `query` lists. Coral says on each Task
 * it filtered what matched. A Coral one release older ignores the filter and says
 * nothing (ADR 0046), so a Task's own intent decides, and no standalone Run has one.
 */
export function listedRows({ query }: Pick<ActivityPage, 'query'>, rows: ActivityRow[]) {
  if (!query) return rows
  const filter = filterQuery(query, { unicode: true, trim: false })
  return rows.filter(
    (row) => row.kind === 'task' && (row.intentMatches !== undefined || filter.matches(row.intent)),
  )
}

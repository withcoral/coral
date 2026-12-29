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

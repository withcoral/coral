/**
 * The Tools catalog's reads in the order this browser starts them. A read that
 * started later is newer than every read that started before it, whichever
 * answers first, so a header that arrives late never replaces a newer one, and
 * a change saved here gives way only to a read that started after it.
 */
let started = 0

/** Marks the start of a catalog read and returns its place in that order. */
export function startCatalogRead() {
  return ++started
}

/** The place of the newest catalog read started so far; 0 before any. */
export function latestCatalogRead() {
  return started
}

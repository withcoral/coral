import type { SendBlock, UsageDataView } from './types'

/** What a report never holds. "Today so far" below shows the rest. */
export const contents =
  'Sends anonymous usage counts with your install ID, dates, and version. Never includes your programs, tool arguments, results, credentials, or resource names.'

/** What a report holds and how to turn sharing off. */
export const docsUrl = 'https://withcoral.com/docs/reference/configuration#usage-data'

export function place(kind: UsageDataView['kind']): string {
  return kind === 'desktop' ? 'your computer' : 'this server'
}

/** Why the switch shows off and takes no change. */
export function blockReason(block: SendBlock, kind: UsageDataView['kind']): string {
  switch (block.kind) {
    case 'build':
      return 'Sharing is disabled in custom builds.'
    case 'unknown':
      return `Sharing is disabled on ${place(kind)}.`
    case 'environment':
      return `Sharing is disabled because ${block.variable} is set on ${place(kind)}.`
  }
}

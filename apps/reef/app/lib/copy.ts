/** Shared user-facing copy and labels reused across Reef loaders, actions, and views. */

export const CORAL_UNAVAILABLE = 'Coral is temporarily unavailable. Try again in a moment.'
export const UNAVAILABLE_RELOAD = 'Coral is temporarily unavailable. Reload the page to try again.'
export const PERMISSION_DENIED = "You don't have permission for this action."
export const CSRF_FAILED = 'Your session check failed. Reload the page and try again.'

export const ALL_STATUSES_OPTION = {
  value: 'all',
  label: 'All statuses',
  icon: 'ListFilter',
} as const

export const NEXT_PAGE_LABEL = 'Next page'

export const ARCHIVED_READ_ONLY =
  'Settings are read-only while archived. To make changes, restore this workspace.'

export function conflictReload(subject = 'this'): string {
  return `Someone else updated ${subject}. Reload the page to see the latest changes before trying again.`
}

export function restoreWorkspaceTo(
  action: string,
  options?: { first?: boolean; canRestore?: boolean },
): string {
  if (options?.canRestore === false) {
    return `To ${action}, ask a workspace owner to restore this workspace.`
  }
  return options?.first
    ? `To ${action}, restore this workspace first.`
    : `To ${action}, restore this workspace.`
}

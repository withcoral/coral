import { WorkspaceState, type Workspace } from '@/generated/coral/management/v1/workspace_pb'
import type { RouterContextProvider } from 'react-router'
import { inviteModeView, workspaceView } from './management-views.server'
import { management, privateHeaders, workspaceName } from './management.server'

/**
 * Every Workspace page starts here: it authorizes the current User against the
 * Workspace and returns the view. Owner-only pages are never linked for a
 * Member, so reaching one directly is a permission error, not a redirect that
 * would also swallow a denied mutation's status.
 */
export async function authorizedWorkspace(
  context: Readonly<RouterContextProvider>,
  id: string,
  options: { ownerOnly?: boolean } = {},
) {
  const api = management(context)
  const raw = await api.workspaces.getWorkspace({ name: workspaceName(id) })
  const workspace = workspaceView(raw)
  if (options.ownerOnly && workspace.effectiveRole !== 'owner')
    throw new Response('Forbidden', { status: 403, headers: privateHeaders })
  // An older Coral Instance during a rolling upgrade leaves `canResendInvitation` unset
  // (`undefined`), which `AddMembersDialog` treats as the previous release's invite hint (ADR 0046).
  return {
    api,
    workspace,
    inviteMode: inviteModeView(raw.inviteMode),
    canResendInvitation: raw.canResendInvitation,
  }
}

/** Every Workspace the caller is a member of, active or archived, in listing order.
 * The sidebar and the landing page both need the whole list, so this reads every page. */
export async function memberWorkspaces(
  api: Pick<ReturnType<typeof management>, 'workspaces'>,
  signal?: AbortSignal,
) {
  const workspaces: Workspace[] = []
  let pageToken = ''
  do {
    const page = await api.workspaces.listWorkspaces({ pageSize: 100, pageToken }, { signal })
    workspaces.push(...page.workspaces)
    pageToken = page.nextPageToken
  } while (pageToken)
  return workspaces
}

/** Every active Workspace the caller can open, in listing order. */
export async function activeWorkspaces(
  api: Pick<ReturnType<typeof management>, 'workspaces'>,
  signal?: AbortSignal,
) {
  return (await memberWorkspaces(api, signal)).filter((w) => w.state === WorkspaceState.ACTIVE)
}

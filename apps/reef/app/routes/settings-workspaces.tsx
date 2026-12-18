import { Code, ConnectError } from '@connectrpc/connect'
import { data, useRouteLoaderData } from 'react-router'
import type { Route } from './+types/settings-workspaces'
import type { loader as shellLoader } from './app-shell'
import type { Workspace } from '@/generated/coral/management/v1/workspace_pb'
import type { WorkspaceOwner } from '@/generated/coral/management/v1/membership_pb'
import {
  actionFailure,
  collectPages,
  field,
  formContext,
  isLocalDeployment,
  management,
  managementFailure,
  mutationForm,
  type ManagementApi,
} from '@/lib/management.server'
import { memberWorkspaceView } from '@/lib/management-views.server'
import { memberWorkspaces } from '@/lib/workspace-route.server'
import { MemberWorkspacesPage } from '@/views/management/member-workspaces-page'

export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

/** This many owner reads run at once, so a person in many workspaces does not flood Coral. */
const OWNER_READS = 6

/**
 * Reads the owners of each Workspace, a few at a time. A Workspace whose
 * owners Coral no longer shows you, because you left it after the list, comes
 * back as null.
 */
async function ownersOf(api: ManagementApi, workspaces: Workspace[], signal: AbortSignal) {
  const owners: (WorkspaceOwner[] | null)[] = []
  let next = 0
  const worker = async () => {
    while (next < workspaces.length) {
      const at = next++
      const parent = workspaces[at]!.name
      try {
        owners[at] = await collectPages(
          (pageToken) =>
            api.memberships.listWorkspaceOwners({ parent, pageSize: 100, pageToken }, { signal }),
          (page) => page.owners,
        )
      } catch (error) {
        if (!(error instanceof ConnectError && error.code === Code.NotFound)) throw error
        owners[at] = null
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(OWNER_READS, workspaces.length) }, worker))
  return owners
}

/**
 * Every Workspace you are a member of, archived ones too: the switcher lists
 * only active ones. Each shows its owners, the people to ask for a change you
 * cannot make. A local deployment has no other people, so it reads none.
 */
export async function loader({ request, context }: Route.LoaderArgs) {
  try {
    const api = management(context)
    const signal = request.signal
    const people = !isLocalDeployment(context)
    const workspaces = await memberWorkspaces(api, signal)
    const owners = people ? await ownersOf(api, workspaces, signal) : workspaces.map(() => [])
    return data({
      workspaces: workspaces.flatMap((w, i) => {
        const listed = owners[i]
        return listed ? [memberWorkspaceView(w, listed)] : []
      }),
      currentUser: workspaces[0]?.currentUser ?? '',
      people,
      form: formContext(context),
    })
  } catch (error) {
    managementFailure(error)
  }
}

const done: Record<string, string> = {
  archive: 'Workspace archived.',
  restore: 'Workspace restored.',
}
const failed: Record<string, string> = {
  archive: 'Coral could not archive the workspace. ',
  restore: 'Coral could not restore the workspace. ',
}

/** Archives or restores one of your Workspaces. Coral refuses a member. */
export async function action({ request, context }: Route.ActionArgs) {
  const form = await mutationForm(request, context)
  const intent = field(form, 'intent')
  if (!Object.hasOwn(done, intent)) throw new Response('Invalid action', { status: 400 })
  const name = field(form, 'name')
  if (!/^workspaces\/[^/]+$/.test(name)) throw new Response('Invalid target', { status: 400 })
  const api = management(context).workspaces
  const etag = field(form, 'etag')
  try {
    if (intent === 'archive') await api.archiveWorkspace({ name, etag })
    else await api.restoreWorkspace({ name, etag })
    return data({ error: null, message: done[intent] })
  } catch (error) {
    return actionFailure(error, failed[intent])
  }
}

export default function SettingsWorkspacesRoute({ loaderData }: Route.ComponentProps) {
  const shell = useRouteLoaderData<typeof shellLoader>('routes/app-shell')
  return (
    <MemberWorkspacesPage {...loaderData} organizationOwner={shell?.organizationOwner ?? false} />
  )
}

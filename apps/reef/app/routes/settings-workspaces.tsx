import { data } from 'react-router'
import type { Route } from './+types/settings-workspaces'
import {
  actionFailure,
  field,
  formContext,
  isLocalDeployment,
  management,
  managementFailure,
  mutationForm,
} from '@/lib/management.server'
import { memberWorkspaceView } from '@/lib/management-views.server'
import { memberWorkspaces } from '@/lib/workspace-route.server'
import { MemberWorkspacesPage } from '@/views/management/member-workspaces-page'

export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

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
    const owners = await Promise.all(
      workspaces.map(async (w) =>
        people
          ? (await api.memberships.listWorkspaceOwners({ parent: w.name }, { signal })).owners
          : [],
      ),
    )
    return data({
      workspaces: workspaces.map((w, i) => memberWorkspaceView(w, owners[i])),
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
  return <MemberWorkspacesPage {...loaderData} />
}

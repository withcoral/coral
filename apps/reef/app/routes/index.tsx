import { redirect, useRouteLoaderData } from 'react-router'
import type { Route } from './+types/index'
import type { loader as shellLoader } from './app-shell'
import { EmptyPage } from '@/components/empty-page'
import { PageLayout } from '@/wax/components/page-layout'
import { management, managementFailure, resourcePath } from '@/lib/management.server'
import { activeWorkspaces } from '@/lib/workspace-route.server'
import { CreateWorkspaceDialog } from '@/views/management/create-workspace-dialog'
import { trail } from '@/views/management/layout'
export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

// Overview belongs to a Workspace, so home opens the first Workspace's Overview.
export async function loader({ request, context }: Route.LoaderArgs) {
  let workspaces
  try {
    workspaces = await activeWorkspaces(management(context), request.signal)
  } catch (error) {
    managementFailure(error)
  }
  if (!workspaces.length) return null
  return redirect(resourcePath(workspaces[0].name))
}
// Home renders only for someone with no active Workspace: nothing else in
// Coral works until they create one.
export default function Home() {
  const shell = useRouteLoaderData<typeof shellLoader>('routes/app-shell')
  return (
    <PageLayout breadcrumbs={trail([], 'Home')}>
      <EmptyPage
        iconName="PanelsTopLeft"
        title="No workspaces yet"
        description="Create a workspace to add providers and run programs."
        action={shell && <CreateWorkspaceDialog primary form={shell.form} />}
      />
    </PageLayout>
  )
}

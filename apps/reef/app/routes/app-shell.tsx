import { OrganizationRole } from '@/generated/coral/management/v1/organization_membership_pb'
import { useEffect, useRef } from 'react'
import {
  data,
  Outlet,
  useFetcher,
  useLocation,
  useMatches,
  useRouteLoaderData,
  type ShouldRevalidateFunctionArgs,
} from 'react-router'
import type { Route } from './+types/app-shell'
import { requestAuthContext } from '@/auth/server-context'
import type { BrowserAuth, RequestAuth } from '@/auth/types'
import { Sidebar } from '@/components/sidebar'
import { loadActionCounts } from '@/lib/action-count.server'
import { LocalDeploymentContext } from '@/lib/deployment'
import { EditionContext } from '@/lib/edition'
import { editionView } from '@/lib/edition.server'
import { loadWebPushSettings } from '@/lib/notifications.server'
import { runtimeConfigContext } from '@/lib/runtime-config.server'
import { WEB_PUSH_RESOURCE_PATH, syncWebPushOnSignedInLoad } from '@/lib/web-push'
import { ActionSignalContext, useActionSignal } from '@/lib/use-action-signal'
import { memberWorkspaces } from '@/lib/workspace-route.server'
import { WorkspaceState } from '@/generated/coral/management/v1/workspace_pb'
import { ShellFormContext } from '@/views/management/forms'
import { ToastContainer } from '@/wax/components/toast'
import { BreadcrumbRoot } from '@/wax/components/breadcrumbs/breadcrumbs'
import { AppFrame } from '@/wax/components/app-frame'
import { formContext, management, managementFailure, privateHeaders } from '@/lib/management.server'
import { sidebarWorkspaceView } from '@/lib/management-views.server'
import { toolGroupAddress } from '@/views/tools/addresses'
import type { SidebarWorkspace } from '@/components/sidebar/sidebar'
import type { handle as settingsHandle } from './settings'

export async function loader({ request, context }: Route.LoaderArgs) {
  try {
    const api = management(context)
    const requestAuth = context.get(requestAuthContext)
    const [all, membership, release, edition, webPush] = await Promise.all([
      memberWorkspaces(api).catch(() => []),
      api.organizationMemberships.getCurrentOrganizationMembership({}).catch(() => null),
      api.releases.getNewerRelease({}).catch(() => null),
      api.editions.getEdition({}).then(editionView, () => null),
      requestAuth.mode === 'required'
        ? loadWebPushSettings(api).catch(() => ({ available: false, vapidPublicKey: null }))
        : { available: false, vapidPublicKey: null },
    ])
    const organizationOwner = membership?.role === OrganizationRole.OWNER
    const workspaces = all.filter((w) => w.state === WorkspaceState.ACTIVE)
    const profile = membership?.profile
    const [actionCounts, secretStoresEnabled] = await Promise.all([
      loadActionCounts(api, workspaces, request.signal).catch(() => null),
      // Only an owner can list them. The page reports a failure, so the nav keeps the section.
      organizationOwner
        ? api.secretStores.listSecretStores({}).then(
            ({ disabled }) => !disabled,
            () => true,
          )
        : false,
    ])
    return data(
      {
        actionCounts,
        edition,
        organizationOwner,
        secretStoresEnabled,
        consoleUrl: context.get(runtimeConfigContext).consoleUrl,
        newerRelease:
          organizationOwner && release?.release
            ? { version: release.release.version, notesUrl: release.release.notesUrl }
            : undefined,
        auth: browserAuth(requestAuth),
        webPush,
        userName: profile?.displayName.trim() || profile?.email.trim() || undefined,
        workspaces: workspaces.map(sidebarWorkspaceView),
        form: formContext(context),
      },
      { headers: privateHeaders },
    )
  } catch (error) {
    managementFailure(error)
  }
}
// A tool's drawer is URL state inside one group of the Tools page: a provider,
// the shared tools, or the private tools. It must not reload the sidebar/workspace discovery; the
// nested route still checks Workspace access.
export function shouldRevalidate({
  currentUrl,
  nextUrl,
  formAction,
  formMethod,
  actionStatus,
  defaultShouldRevalidate,
}: ShouldRevalidateFunctionArgs) {
  if (formAction === WEB_PUSH_RESOURCE_PATH) return false
  if ((formMethod && formMethod.toUpperCase() !== 'GET') || actionStatus !== undefined) return true
  const group = toolGroupAddress(currentUrl.pathname)
  if (group && group === toolGroupAddress(nextUrl.pathname) && currentUrl.search === nextUrl.search)
    return false
  // The Approvals page's selection is URL state too; its own loader reads the review.
  if (
    currentUrl.pathname === nextUrl.pathname &&
    currentUrl.search !== nextUrl.search &&
    /^\/workspaces\/[^/]+\/approvals$/.test(nextUrl.pathname)
  )
    return false
  return defaultShouldRevalidate
}
function browserAuth(auth: RequestAuth): BrowserAuth {
  return auth.mode === 'required'
    ? { csrfToken: auth.csrfToken, mode: 'required' }
    : { mode: 'disabled' }
}
export default function AppShell({ loaderData }: Route.ComponentProps) {
  const actionSignal = useActionSignal(loaderData.actionCounts)
  const pushSync = useFetcher()
  const syncedKey = useRef<string | null>(null)
  const authMode = loaderData.auth.mode
  const csrfToken = loaderData.auth.mode === 'required' ? loaderData.auth.csrfToken : ''
  const webPushAvailable = Boolean(loaderData.webPush?.available)
  const vapidPublicKey = loaderData.webPush?.vapidPublicKey ?? null
  const submitPushSync = pushSync.submit
  useEffect(() => {
    if (authMode !== 'required' || !webPushAvailable || !vapidPublicKey) return
    const key = `${csrfToken}:${vapidPublicKey}`
    if (syncedKey.current === key) return
    syncedKey.current = key
    void syncWebPushOnSignedInLoad({
      available: webPushAvailable,
      vapidPublicKey,
      save: (payload) =>
        submitPushSync(
          {
            csrf: csrfToken,
            intent: 'save',
            endpoint: payload.endpoint,
            p256dh: payload.p256dh,
            auth: payload.auth,
          },
          { method: 'post', action: WEB_PUSH_RESOURCE_PATH },
        ),
    })
  }, [authMode, csrfToken, webPushAvailable, vapidPublicKey, submitPushSync])
  const rootData = useRouteLoaderData('root') as { sidebarIsMinimized: boolean } | undefined
  const location = useLocation()
  const matches = useMatches()
  // The settings layout marks its pages, whatever their path.
  const inSettings = matches.some(
    (match) => (match.handle as typeof settingsHandle | undefined)?.area === 'settings',
  )
  const workspace = matches
    .map((match) => (match.loaderData as { workspace?: SidebarWorkspace } | undefined)?.workspace)
    .find((w) => w && (location.pathname === w.path || location.pathname.startsWith(`${w.path}/`)))
  return (
    <LocalDeploymentContext value={loaderData.auth.mode === 'disabled'}>
      <EditionContext value={loaderData.edition}>
        <ShellFormContext value={loaderData.form}>
          <AppFrame
            navigation={
              <Sidebar
                actionCounts={actionSignal.counts}
                auth={loaderData.auth}
                area={inSettings ? 'settings' : 'work'}
                organizationOwner={loaderData.organizationOwner}
                secretStoresEnabled={loaderData.secretStoresEnabled}
                consoleUrl={loaderData.consoleUrl}
                newerRelease={loaderData.newerRelease}
                userName={loaderData.userName}
                initialIsMinimized={rootData?.sidebarIsMinimized ?? false}
                workspaces={loaderData.workspaces}
                workspace={workspace}
                form={loaderData.form}
              />
            }
          >
            <ToastContainer />
            {/* Every page in a workspace names it first in its breadcrumb. */}
            <BreadcrumbRoot
              value={
                workspace
                  ? {
                      id: 'workspace',
                      type: 'link',
                      text: workspace.displayName,
                      to: workspace.path,
                    }
                  : null
              }
            >
              <ActionSignalContext value={actionSignal}>
                <Outlet />
              </ActionSignalContext>
            </BreadcrumbRoot>
          </AppFrame>
        </ShellFormContext>
      </EditionContext>
    </LocalDeploymentContext>
  )
}

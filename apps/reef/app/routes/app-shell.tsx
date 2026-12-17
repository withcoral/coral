import { useEffect, useEffectEvent, useState, useSyncExternalStore } from 'react'
import { OrganizationRole } from '@/generated/coral/management/v1/organization_membership_pb'
import {
  data,
  Outlet,
  useLocation,
  useMatches,
  useRouteLoaderData,
  type ShouldRevalidateFunctionArgs,
} from 'react-router'
import type { Route } from './+types/app-shell'
import { requestAuthContext } from '@/auth/server-context'
import type { BrowserAuth, RequestAuth } from '@/auth/types'
import { Sidebar } from '@/components/sidebar'
import {
  answerOffer,
  closeStaleNotifications,
  enableNotifications,
  offersNotifications,
  onBrowserChange,
  onPush,
  publicKey,
  PushRefusal,
  renewNotifications,
} from '@/lib/web-push'
import { loadActionCounts } from '@/lib/action-count.server'
import { LocalDeploymentContext } from '@/lib/deployment'
import { EditionContext } from '@/lib/edition'
import { editionView } from '@/lib/edition.server'
import { runtimeConfigContext } from '@/lib/runtime-config.server'
import { ActionSignalContext, useActionSignal } from '@/lib/use-action-signal'
import { memberWorkspaces } from '@/lib/workspace-route.server'
import { InviteMode, WorkspaceState } from '@/generated/coral/management/v1/workspace_pb'
import { ShellFormContext } from '@/views/management/forms'
import { NotificationOfferBar } from '@/views/notifications/notification-offer'
import { PausedExecutionsBanner } from '@/views/cloud/paused-executions-banner'
import { addToast, ToastContainer } from '@/wax/components/toast'
import { BreadcrumbRoot } from '@/wax/components/breadcrumbs/breadcrumbs'
import { AppFrame } from '@/wax/components/app-frame'
import { formContext, management, managementFailure } from '@/lib/management.server'
import { sidebarWorkspaceView } from '@/lib/management-views.server'
import { toolGroupAddress } from '@/views/tools/addresses'
import type { SidebarWorkspace } from '@/components/sidebar/sidebar'
import type { handle as settingsHandle } from './settings'

export async function loader({ request, context }: Route.LoaderArgs) {
  try {
    const api = management(context)
    const [all, membership, release, edition] = await Promise.all([
      memberWorkspaces(api).catch(() => []),
      api.organizationMemberships.getCurrentOrganizationMembership({}).catch(() => null),
      api.releases.getNewerRelease({}).catch(() => null),
      api.editions.getEdition({}).then(editionView, () => null),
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
    const auth = browserAuth(context.get(requestAuthContext))
    const builtInSignIn =
      auth.mode === 'required' && membership?.inviteMode === InviteMode.CREDENTIAL_LINK
    return data({
      actionCounts,
      builtInSignIn,
      edition,
      organizationOwner,
      secretStoresEnabled,
      consoleUrl: context.get(runtimeConfigContext).consoleUrl,
      newerRelease:
        organizationOwner && release?.release
          ? { version: release.release.version, notesUrl: release.release.notesUrl }
          : undefined,
      auth,
      currentUser: profile?.user,
      userName: profile?.displayName.trim() || profile?.email.trim() || undefined,
      workspaces: workspaces.map(sidebarWorkspaceView),
      form: formContext(context),
    })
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
  formMethod,
  actionStatus,
  defaultShouldRevalidate,
}: ShouldRevalidateFunctionArgs) {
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
/** Asks `user` once in this browser to turn notifications on. */
function NotificationOffer({ user, csrf }: { user: string; csrf: string }) {
  const open = useSyncExternalStore(
    onBrowserChange,
    () => offersNotifications(user),
    () => false,
  )
  // An operator can turn Web Push off. Only Coral's key says that it is on.
  const [available, setAvailable] = useState(false)
  const readKey = useEffectEvent(() => publicKey(csrf))
  useEffect(() => {
    if (!open || available) return
    let active = true
    void readKey().then(
      () => active && setAvailable(true),
      () => {},
    )
    return () => {
      active = false
    }
  }, [open, available])

  async function turnOn() {
    try {
      // The answer counts even if the person then dismisses the browser's prompt.
      answerOffer()
      await enableNotifications(user, csrf)
    } catch (failure) {
      addToast('error', {
        title:
          failure instanceof PushRefusal
            ? failure.message
            : 'Cannot turn on notifications. Try again in Settings.',
      })
    }
  }

  if (!open || !available) return null
  return <NotificationOfferBar onTurnOn={turnOn} onDismiss={answerOffer} />
}

export default function AppShell({ loaderData }: Route.ComponentProps) {
  // CSRF masks change on every loader revalidation. Renew once per signed-in
  // document, without making notification availability a condition of opening it.
  const renew = useEffectEvent((currentUser: string) => {
    const { auth } = loaderData
    if (auth.mode === 'required')
      void renewNotifications(currentUser, auth.csrfToken).catch(() => {})
  })
  useEffect(() => {
    if (loaderData.currentUser) renew(loaderData.currentUser)
  }, [loaderData.currentUser])

  const actionSignal = useActionSignal(loaderData.actionCounts)
  // The signal only says when to look. The read of the current requests decides
  // what is stale, so a count that is missing or behind closes nothing.
  const closeStale = useEffectEvent((currentUser: string) => {
    const { auth } = loaderData
    if (auth.mode === 'required')
      void closeStaleNotifications(currentUser, auth.csrfToken).catch(() => {})
  })
  const queueRevision = JSON.stringify(
    Object.entries(actionSignal.counts ?? {}).map(([path, count]) => [path, count?.revisions]),
  )
  useEffect(() => {
    if (loaderData.currentUser) closeStale(loaderData.currentUser)
    // oxlint-disable-next-line react/exhaustive-effect-dependencies -- A queue change says when to look again. The effect reads nothing from it.
  }, [loaderData.currentUser, queueRevision])
  // A late push shows after the queue change that would have closed it.
  useEffect(() => {
    const user = loaderData.currentUser
    return user ? onPush(() => closeStale(user)) : undefined
  }, [loaderData.currentUser])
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
                builtInSignIn={loaderData.builtInSignIn}
                organizationOwner={loaderData.organizationOwner}
                secretStoresEnabled={loaderData.secretStoresEnabled}
                cloudManaged={Boolean(loaderData.edition?.cloudManaged)}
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
            {loaderData.edition?.cloudManaged && loaderData.edition.executionsPausedReason && (
              <PausedExecutionsBanner
                reason={loaderData.edition.executionsPausedReason}
                organizationOwner={loaderData.organizationOwner}
                form={loaderData.form}
              />
            )}
            {loaderData.currentUser && loaderData.auth.mode === 'required' && (
              <NotificationOffer user={loaderData.currentUser} csrf={loaderData.auth.csrfToken} />
            )}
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

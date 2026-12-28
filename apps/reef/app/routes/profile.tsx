import { Code, ConnectError } from '@connectrpc/connect'
import { data, redirect } from 'react-router'
import type { Route } from './+types/profile'
import { markAuthResponsePrivate } from '@/auth/response.server'
import { requestCoralPasswordChangeUrl } from '@/auth/session.server'
import type { OrganizationMembership } from '@/generated/coral/management/v1/organization_membership_pb'
import { InviteMode } from '@/generated/coral/management/v1/workspace_pb'
import {
  actionFailure,
  assertPeopleManagement,
  coralErrorStatus,
  field,
  formContext,
  management,
  managementFailure,
  mutationForm,
} from '@/lib/management.server'
import { profileView } from '@/lib/management-views.server'
import { runtimeConfigContext } from '@/lib/runtime-config.server'
import { ProfilePage } from '@/views/management/profile-page'

export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

const MAX_PROFILE_NAME_CHARS = 256
// Matches Rust `char::is_control`: Unicode General Category Cc (C0, DEL, C1).
const CONTROL_CHAR = /\p{Cc}/u
const NAME_SAVE_FAILURE_PREFIX = "Couldn't save your name. "
const PASSWORD_PAGE_UNAVAILABLE =
  "Couldn't open the password page right now. Try again in a moment."

// Fall back to inviteMode when talking to a previous-release Coral Instance (ADR 0046).
function canChangePassword(membership: OrganizationMembership): boolean {
  return membership.canChangePassword ?? membership.inviteMode === InviteMode.CREDENTIAL_LINK
}

async function assertBuiltInSignIn(context: Route.LoaderArgs['context']) {
  const membership = await management(
    context,
  ).organizationMemberships.getCurrentOrganizationMembership({})
  if (!canChangePassword(membership)) {
    throw new Response('Not found', { status: 404 })
  }
  return membership
}

export async function loader({ context }: Route.LoaderArgs) {
  assertPeopleManagement(context)
  try {
    const membership = await assertBuiltInSignIn(context)
    const profile = membership.profile
    if (!profile?.user) {
      throw new Response('Missing user profile', { status: 503 })
    }
    const view = profileView(profile, profile.user)
    return data({
      canChangeProfileName: membership.canChangeProfileName ?? canChangePassword(membership),
      displayName: view.name,
      email: view.email,
      form: formContext(context),
    })
  } catch (error) {
    managementFailure(error)
  }
}

export async function action({ request, context }: Route.ActionArgs) {
  assertPeopleManagement(context)
  const form = await mutationForm(request, context)
  const intent = field(form, 'intent')
  try {
    await assertBuiltInSignIn(context)
  } catch (error) {
    if (error instanceof Response) throw error
    if (intent !== 'setProfileName' && intent !== 'changePassword') managementFailure(error)
    if (intent === 'setProfileName') {
      return actionFailure(error, NAME_SAVE_FAILURE_PREFIX)
    }
    const status = coralErrorStatus(error, { logDefect: 'Unexpected failure in a Reef action:' })
    if (status === 401) {
      return data({ error: 'Sign in again to continue.' }, { status: 401 })
    }
    return data({ error: PASSWORD_PAGE_UNAVAILABLE }, { status: 503 })
  }

  if (intent === 'setProfileName') {
    const raw = form.get('displayName')
    if (typeof raw !== 'string') {
      throw new Response('Invalid form', { status: 400 })
    }
    const trimmed = raw.trim()
    if (!trimmed) {
      return data({ error: 'Enter your name.' }, { status: 400 })
    }
    if (raw.length > 4096 || [...trimmed].length > MAX_PROFILE_NAME_CHARS) {
      return data({ error: 'Use at most 256 characters.' }, { status: 400 })
    }
    if (CONTROL_CHAR.test(trimmed)) {
      return data({ error: 'Remove unsupported characters from your name.' }, { status: 400 })
    }
    try {
      await management(context).organizationMemberships.setCurrentUserProfileName({
        displayName: trimmed,
      })
      return data({ error: null, message: 'Name saved.' })
    } catch (error) {
      // During a rolling upgrade, an older Coral Instance does not serve this RPC yet (ADR 0046).
      if (error instanceof ConnectError && error.code === Code.Unimplemented) {
        return data(
          { error: 'An update is in progress. Try again in a few moments.' },
          { status: 501 },
        )
      }
      return actionFailure(error, NAME_SAVE_FAILURE_PREFIX)
    }
  }

  if (intent === 'changePassword') {
    const config = context.get(runtimeConfigContext).auth
    if (config.mode !== 'required') {
      throw new Response('Not found', { status: 404 })
    }
    const ticket = await requestCoralPasswordChangeUrl(request, config)
    if (ticket.ok) {
      return markAuthResponsePrivate(
        redirect(ticket.url, {
          status: 303,
          headers: { 'Referrer-Policy': 'no-referrer' },
        }),
      )
    }
    if (ticket.reason === 'invalid_grant') {
      return data({ error: 'Sign in again to continue.' }, { status: 401 })
    }
    if (ticket.reason === 'not_allowed') {
      return data(
        { error: "Password changes aren't available with your sign-in method. Reload the page." },
        { status: 409 },
      )
    }
    return data({ error: PASSWORD_PAGE_UNAVAILABLE }, { status: 503 })
  }

  throw new Response('Invalid action', { status: 400 })
}

export default function ProfileRoute({ loaderData, actionData }: Route.ComponentProps) {
  return (
    <ProfilePage
      canChangeProfileName={loaderData.canChangeProfileName}
      displayName={loaderData.displayName}
      email={loaderData.email}
      form={loaderData.form}
      result={actionData ?? undefined}
    />
  )
}

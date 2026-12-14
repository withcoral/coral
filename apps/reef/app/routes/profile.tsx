import { Code, ConnectError } from '@connectrpc/connect'
import { data, redirect } from 'react-router'
import type { Route } from './+types/profile'
import { requestCoralPasswordChangeUrl } from '@/auth/session.server'
import { InviteMode } from '@/generated/coral/management/v1/workspace_pb'
import {
  actionFailure,
  assertPeopleManagement,
  field,
  formContext,
  management,
  managementFailure,
  mutationForm,
  privateHeaders,
} from '@/lib/management.server'
import { profileView } from '@/lib/management-views.server'
import { runtimeConfigContext } from '@/lib/runtime-config.server'
import { ProfilePage } from '@/views/management/profile-page'

export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

const MAX_PROFILE_NAME_CHARS = 256
// Matches Rust `char::is_control`: Unicode General Category Cc (C0, DEL, C1).
const CONTROL_CHAR = /\p{Cc}/u
const NAME_SAVE_FAILURE_PREFIX = 'Coral cannot save your name. '
const PASSWORD_PAGE_UNAVAILABLE = 'You cannot open the password page right now. Try again.'

async function assertBuiltInSignIn(context: Route.LoaderArgs['context']) {
  const membership = await management(
    context,
  ).organizationMemberships.getCurrentOrganizationMembership({})
  if (membership.inviteMode !== InviteMode.CREDENTIAL_LINK) {
    throw new Response('Not found', { status: 404, headers: privateHeaders })
  }
  return membership
}

export async function loader({ context }: Route.LoaderArgs) {
  assertPeopleManagement(context)
  try {
    const membership = await assertBuiltInSignIn(context)
    const profile = membership.profile
    if (!profile?.user) {
      throw new Response('Missing user profile', { status: 503, headers: privateHeaders })
    }
    const view = profileView(profile, profile.user)
    return data(
      {
        displayName: view.name,
        email: view.email,
        form: formContext(context),
      },
      { headers: privateHeaders },
    )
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
    if (!(error instanceof ConnectError)) {
      console.error('Unexpected failure in a Reef action:', error)
    }
    if (intent === 'setProfileName') {
      return actionFailure(error, NAME_SAVE_FAILURE_PREFIX)
    }
    if (error instanceof ConnectError && error.code === Code.Unauthenticated) {
      return data(
        { error: 'Sign in again to continue.', credential: null },
        { status: 401, headers: privateHeaders },
      )
    }
    return data(
      { error: PASSWORD_PAGE_UNAVAILABLE, credential: null },
      { status: 503, headers: privateHeaders },
    )
  }

  if (intent === 'setProfileName') {
    const raw = form.get('displayName')
    if (typeof raw !== 'string') {
      throw new Response('Invalid form', { status: 400, headers: privateHeaders })
    }
    const trimmed = raw.trim()
    if (!trimmed) {
      return data(
        { error: 'Enter your name.', credential: null },
        { status: 400, headers: privateHeaders },
      )
    }
    if (raw.length > 4096 || [...trimmed].length > MAX_PROFILE_NAME_CHARS) {
      return data(
        { error: 'Use at most 256 characters.', credential: null },
        { status: 400, headers: privateHeaders },
      )
    }
    if (CONTROL_CHAR.test(trimmed)) {
      return data(
        { error: 'Remove control characters from your name.', credential: null },
        { status: 400, headers: privateHeaders },
      )
    }
    try {
      await management(context).organizationMemberships.setCurrentUserProfileName({
        displayName: trimmed,
      })
      return data(
        { error: null, credential: null, message: 'Name saved.' },
        { headers: privateHeaders },
      )
    } catch (error) {
      // During a rolling upgrade, an older Coral Instance does not serve this RPC yet (ADR 0046).
      if (error instanceof ConnectError && error.code === Code.Unimplemented) {
        return data(
          { error: 'Wait for the Coral upgrade to finish. Then try again.', credential: null },
          { status: 501, headers: privateHeaders },
        )
      }
      if (!(error instanceof ConnectError) && !(error instanceof Response)) {
        console.error('Unexpected failure in a Reef action:', error)
      }
      return actionFailure(error, NAME_SAVE_FAILURE_PREFIX)
    }
  }

  if (intent === 'changePassword') {
    const config = context.get(runtimeConfigContext).auth
    if (config.mode !== 'required') {
      throw new Response('Not found', { status: 404, headers: privateHeaders })
    }
    const ticket = await requestCoralPasswordChangeUrl(request, config)
    if (ticket.ok) {
      return redirect(ticket.url, {
        status: 303,
        headers: { ...privateHeaders, 'Referrer-Policy': 'no-referrer' },
      })
    }
    if (ticket.reason === 'invalid_grant') {
      return data(
        { error: 'Sign in again to continue.', credential: null },
        { status: 401, headers: privateHeaders },
      )
    }
    if (ticket.reason === 'not_allowed') {
      return data(
        {
          error: 'Your sign-in settings do not allow this action. Reload the page.',
          credential: null,
        },
        { status: 409, headers: privateHeaders },
      )
    }
    return data(
      { error: PASSWORD_PAGE_UNAVAILABLE, credential: null },
      { status: 503, headers: privateHeaders },
    )
  }

  throw new Response('Invalid action', { status: 400, headers: privateHeaders })
}

export default function ProfileRoute({ loaderData, actionData }: Route.ComponentProps) {
  return (
    <ProfilePage
      displayName={loaderData.displayName}
      email={loaderData.email}
      form={loaderData.form}
      result={actionData ?? undefined}
    />
  )
}

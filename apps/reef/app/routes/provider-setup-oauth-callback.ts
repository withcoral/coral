import { redirect } from 'react-router'
import { Code, ConnectError } from '@connectrpc/connect'
import type { Route } from './+types/provider-setup-oauth-callback'
import { management } from '@/lib/management.server'
import { authorizationPath } from '@/lib/accounts.server'
import {
  clearCallbackReturn,
  readCallbackReturn,
  resolveSetupCallback,
  type CallbackReturn,
} from '@/lib/provider-publication-attempt/setup.server'

/** Coral completes the callback. Reef uses the safe workflow reference to return to its page. */
export async function loader({ request, context }: Route.LoaderArgs) {
  const headers = { 'Referrer-Policy': 'no-referrer' }
  if (request.method !== 'GET')
    throw new Response("This sign-in link isn't valid. Start signing in again.", {
      status: 400,
      headers,
    })
  const api = management(context)
  let workflow: { case: 'accountAuthorization' | 'providerSetup'; value: string } | null = null
  let pending: CallbackReturn | null = null
  let returnTo: string | null = null
  try {
    const completion = await api.accounts.completeProviderSetupAuthorization({
      query: new URL(request.url).search.slice(1),
    })
    if (
      completion.workflow.case === 'accountAuthorization' ||
      completion.workflow.case === 'providerSetup'
    ) {
      workflow = completion.workflow
      pending = await readCallbackReturn(request, workflow.value, context)
      if (workflow.case === 'providerSetup') {
        returnTo = await resolveSetupCallback(api, workflow.value, pending)
      }
    }
  } catch (error) {
    if (error instanceof Response)
      throw new Response(await error.text(), { status: error.status, headers })
    const status =
      error instanceof ConnectError
        ? error.code === Code.NotFound
          ? 404
          : error.code === Code.PermissionDenied
            ? 403
            : error.code === Code.Unauthenticated
              ? 401
              : error.code === Code.Unavailable
                ? 503
                : 400
        : 503
    throw new Response(
      status === 400
        ? "This sign-in link isn't valid. Start signing in again."
        : "Couldn't finish signing in. Try again.",
      {
        status,
        headers,
      },
    )
  }
  if (!workflow)
    throw new Response("Couldn't finish signing in. Try again.", { status: 503, headers })
  // Account callbacks always reopen Coral's exact workflow. The cookie carries
  // only a nested, revalidated navigation choice, never outer path/URL authority.
  const destination =
    returnTo ??
    authorizationPath(
      workflow.value,
      new URL(pending?.returnTo ?? '/', 'https://coral.invalid').searchParams.get('returnTo'),
    )
  return redirect(destination, {
    headers: { ...headers, 'Set-Cookie': await clearCallbackReturn(workflow.value, context) },
  })
}

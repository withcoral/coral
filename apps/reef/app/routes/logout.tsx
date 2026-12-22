import { redirect } from 'react-router'

import type { Route } from './+types/logout'

import { readCsrfValidatedForm } from '@/auth/csrf.server'
import { markAuthResponsePrivate } from '@/auth/response.server'
import { coralWebSessionHandle } from '@/auth/session.server'
import { appendSignOutCookies } from '@/auth/sign-out.server'
import { assertManagementOrigin } from '@/lib/management.server'
import { runtimeConfigContext } from '@/lib/runtime-config.server'
import { signOutNotifications } from '@/lib/web-push'

export async function loader() {
  return markAuthResponsePrivate(redirect('/'))
}

// Explicit sign-out alone clears this browser's preference. Session expiry
// goes directly to the sign-in screen and leaves its subscription in place.
export async function clientAction({ request, serverAction }: Route.ClientActionArgs) {
  const csrf = (await request.clone().formData()).get('csrf')
  if (typeof csrf === 'string') {
    await signOutNotifications(csrf).catch(() => {})
  }
  return serverAction()
}

export async function action({ context, request }: Route.ActionArgs) {
  if (request.method !== 'POST') {
    throw markAuthResponsePrivate(new Response('Method Not Allowed', { status: 405 }))
  }
  try {
    assertManagementOrigin(request, context)
  } catch (error) {
    if (error instanceof Response) throw markAuthResponsePrivate(error)
    throw error
  }

  const config = context.get(runtimeConfigContext).auth
  if (config.mode === 'disabled') return markAuthResponsePrivate(redirect('/'))
  // CSRF evidence binds to the session handle, so sign-out needs no answer
  // from Coral to check it.
  const handle = await coralWebSessionHandle(request, config)
  if (!handle || !(await readCsrfValidatedForm(request, config, { handle }))) {
    throw markAuthResponsePrivate(
      new Response('Your session check failed. Reload the page and try again.', { status: 403 }),
    )
  }

  const headers = new Headers()
  // Ending the session at Coral ends its grant, so it cannot refresh again.
  // When Coral does not answer, the browser still loses the session, and a
  // pending sign-out cookie lets the next visit finish ending it.
  await appendSignOutCookies(headers, request, config)

  // Land on the signed-out screen so sign-in does not start again by itself.
  return markAuthResponsePrivate(redirect('/login?signedOut=1', { headers }))
}

export default function Logout() {
  return null
}

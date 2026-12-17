import { createHash } from 'node:crypto'
import { Code, ConnectError } from '@connectrpc/connect'
import type { Route } from './+types/web-push'
import { requestAuthContext } from '@/auth/server-context'
import { failureReason, field, management, mutationForm } from '@/lib/management.server'
import { readSnapshot } from '@/lib/notifications.server'

function refused(status: number, error: string) {
  return Response.json({ error }, { status })
}

/** Names the signed-in person's current requests for the Service Worker. A
 * worker holds no CSRF token, and this read changes nothing. Only a complete
 * snapshot answers: the worker calls a request stale when this list lacks it. */
export async function loader({ request, context }: Route.LoaderArgs) {
  const auth = context.get(requestAuthContext)
  if (auth.mode === 'disabled') throw new Response('Not found', { status: 404 })
  const headers = { 'cache-control': 'no-store' }
  try {
    const notifications = await readSnapshot(management(context).activity, request.signal)
    return Response.json({ ids: notifications.map(({ id }) => id) }, { headers })
  } catch (error) {
    const [status, message] = failureReason(error, '')
    return Response.json({ error: message }, { status, headers })
  }
}

/** The first key request may create a signing key, so all other operations use POST. */
export async function action({ request, context }: Route.ActionArgs) {
  const auth = context.get(requestAuthContext)
  if (auth.mode === 'disabled') throw new Response('Not found', { status: 404 })
  const form = await mutationForm(request, context)
  const { activity } = management(context)
  try {
    const intent = field(form, 'intent')
    switch (intent) {
      case 'key': {
        const { publicKey } = await activity.getWebPushKey({})
        return Response.json({ publicKey })
      }
      case 'register':
      case 'renew': {
        const subscription = {
          endpoint: field(form, 'endpoint'),
          p256dh: field(form, 'p256dh'),
          auth: field(form, 'auth'),
        }
        const webSessionDigest = createHash('sha256')
          .update(auth.session.handle)
          .digest('base64url')
        if (intent === 'renew') {
          await activity.renewWebPush({ subscription, webSessionDigest })
        } else {
          await activity.registerWebPush({ subscription, webSessionDigest })
        }
        break
      }
      case 'test':
        // Leave time for Coral's ten-second push timeout to return a result.
        await activity.sendWebPushTest({ endpoint: field(form, 'endpoint') }, { timeoutMs: 15_000 })
        break
      case 'current': {
        // Only a complete snapshot answers. The page closes what this list lacks.
        const notifications = await readSnapshot(activity, request.signal)
        return Response.json({ ids: notifications.map(({ id }) => id) })
      }
      case 'remove':
        await activity.removeWebPush({ endpoint: field(form, 'endpoint') })
        break
      default:
        return refused(400, 'Invalid notification request.')
    }
    return new Response(null, { status: 204 })
  } catch (error) {
    if (error instanceof ConnectError) {
      if (error.code === Code.Unimplemented || error.rawMessage === 'WEB_PUSH_DISABLED')
        return refused(503, 'Browser notifications are unavailable.')
      switch (error.rawMessage) {
        case 'WEB_PUSH_GONE':
          return refused(410, 'This subscription has expired. Reload the page.')
        case 'WEB_PUSH_NOT_REGISTERED':
          return refused(409, 'Turn notifications off. Then turn them on again.')
        case 'WEB_PUSH_REFUSED':
          return refused(502, 'The push service cannot accept the test notification.')
        case 'WEB_PUSH_UNCONFIRMED':
          return refused(502, 'No confirmation from the push service.')
        case 'WEB_PUSH_HOST_NOT_ALLOWED':
          return refused(400, 'Your organization does not allow this push service.')
        case 'INVALID_WEB_PUSH_ENDPOINT':
          return refused(400, 'The push service needs a valid HTTPS address.')
        case 'INVALID_WEB_PUSH_KEYS':
          return refused(400, 'The browser notification keys are invalid.')
      }
    }
    const [status, message] = failureReason(error, '')
    return refused(status, message)
  }
}

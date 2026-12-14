import { createHash } from 'node:crypto'
import { Code, ConnectError } from '@connectrpc/connect'
import type { Route } from './+types/web-push'
import { requestAuthContext } from '@/auth/server-context'
import {
  failureReason,
  field,
  management,
  mutationForm,
  privateHeaders,
} from '@/lib/management.server'

function refused(status: number, error: string) {
  return Response.json({ error }, { status, headers: privateHeaders })
}

/** The first key request may create a signing key, so all operations use POST. */
export async function action({ request, context }: Route.ActionArgs) {
  const auth = context.get(requestAuthContext)
  if (auth.mode === 'disabled')
    throw new Response('Not found', { status: 404, headers: privateHeaders })
  const form = await mutationForm(request, context)
  const { activity } = management(context)
  try {
    const intent = field(form, 'intent')
    switch (intent) {
      case 'key': {
        const { publicKey } = await activity.getWebPushKey({})
        return Response.json({ publicKey }, { headers: privateHeaders })
      }
      case 'register':
      case 'renew': {
        const subscription = {
          endpoint: field(form, 'endpoint'),
          p256dh: field(form, 'p256dh'),
          auth: field(form, 'auth'),
        }
        if (intent === 'renew') {
          await activity.renewWebPush({ subscription })
        } else {
          await activity.registerWebPush({
            subscription,
            webSessionDigest: createHash('sha256').update(auth.session.handle).digest('base64url'),
          })
        }
        break
      }
      case 'remove':
        await activity.removeWebPush({ endpoint: field(form, 'endpoint') })
        break
      default:
        return refused(400, 'Invalid notification request.')
    }
    return new Response(null, { status: 204, headers: privateHeaders })
  } catch (error) {
    if (error instanceof ConnectError) {
      if (error.code === Code.Unimplemented || error.rawMessage === 'WEB_PUSH_DISABLED')
        return refused(503, 'Browser notifications are unavailable.')
      switch (error.rawMessage) {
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

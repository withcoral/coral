import { Code, ConnectError } from '@connectrpc/connect'
import type { Route } from './+types/notifications-web-push'
import {
  failureReason,
  field,
  management,
  mutationForm,
  privateHeaders,
} from '@/lib/management.server'
import {
  isBrowserNotificationsEnabled,
  setBrowserNotificationsEnabled,
  unsubscribeBrowserPush,
} from '@/lib/web-push'

const WEB_PUSH_TIMEOUT_MS = 15_000

export type WebPushActionResult =
  | { ok: true; intent: 'save' | 'remove' | 'test' }
  | { ok: false; error: string }

function jsonAnswer(body: WebPushActionResult, status = 200) {
  return Response.json(body, { status, headers: privateHeaders })
}

function unsupportedToPrecondition(error: unknown): unknown {
  if (error instanceof ConnectError && error.code === Code.Unimplemented) {
    return new ConnectError('WEB_PUSH_UNAVAILABLE', Code.FailedPrecondition)
  }
  return error
}

/**
 * Resource route for browser Web Push subscription lifecycle and test sends.
 * Browser code submits here through React Router fetchers with the session CSRF
 * token; Coral remains behind Reef's server boundary.
 */
export async function action({ request, context }: Route.ActionArgs) {
  const form = await mutationForm(request, context)
  const intent = field(form, 'intent')
  const api = management(context)

  try {
    if (intent === 'save') {
      const endpoint = field(form, 'endpoint')
      const p256dh = field(form, 'p256dh')
      const auth = field(form, 'auth')
      await api.notifications.saveWebPushSubscription(
        { endpoint, p256dh, auth },
        { signal: request.signal },
      )
      return jsonAnswer({ ok: true, intent: 'save' })
    }
    if (intent === 'remove') {
      const endpoint = field(form, 'endpoint')
      await api.notifications.removeWebPushSubscription({ endpoint }, { signal: request.signal })
      return jsonAnswer({ ok: true, intent: 'remove' })
    }
    if (intent === 'test') {
      const endpoint = field(form, 'endpoint')
      const p256dh = form.get('p256dh')
      const auth = form.get('auth')
      if (typeof p256dh === 'string' && typeof auth === 'string' && p256dh && auth) {
        await api.notifications.saveWebPushSubscription(
          { endpoint, p256dh, auth },
          { signal: request.signal },
        )
      }
      await api.notifications.sendTestWebPushNotification(
        { endpoint },
        { timeoutMs: WEB_PUSH_TIMEOUT_MS, signal: request.signal },
      )
      return jsonAnswer({ ok: true, intent: 'test' })
    }
    throw new Response('Invalid form', { status: 400, headers: privateHeaders })
  } catch (error) {
    if (error instanceof Response) throw error
    const mapped = unsupportedToPrecondition(error)
    const [status, message] = failureReason(
      mapped,
      intent === 'test'
        ? 'Coral could not send the test notification. '
        : 'Coral could not update notifications for this browser. ',
      intent === 'test'
        ? 'This browser subscription is not registered with Coral. Turn notifications off. Then turn them on again.'
        : undefined,
    )
    return jsonAnswer({ ok: false, error: message }, status)
  }
}

/**
 * Updates browser switch state once Coral accepts a save or remove mutation,
 * unsubscribing PushManager on removal or on a refused initial save.
 */
export async function clientAction({ request, serverAction }: Route.ClientActionArgs) {
  const form = await request.clone().formData()
  const intent = form.get('intent')
  const result = (await serverAction()) as WebPushActionResult
  if (result?.ok) {
    if (intent === 'save') {
      setBrowserNotificationsEnabled(true)
    } else if (intent === 'remove') {
      await unsubscribeBrowserPush()
      setBrowserNotificationsEnabled(false)
    }
  } else if (intent === 'save' && !isBrowserNotificationsEnabled()) {
    await unsubscribeBrowserPush()
  }
  return result
}

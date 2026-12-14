import type { Route } from './+types/activity-notifications'
import {
  assertManagementOrigin,
  isLocalDeployment,
  management,
  privateHeaders,
} from '@/lib/management.server'
import { activityStream } from '@/lib/activity-stream.server'
import { currentNotifications } from '@/lib/notifications.server'

export function action({ request, context }: Route.ActionArgs) {
  if (!isLocalDeployment(context))
    throw new Response('Not found', { status: 404, headers: privateHeaders })
  if (request.method !== 'POST')
    throw new Response('Method Not Allowed', { status: 405, headers: privateHeaders })
  assertManagementOrigin(request, context)
  const api = management(context)
  return activityStream(request, api, async (signal) => ({
    kind: 'notifications',
    notifications: await currentNotifications(api.activity, signal),
  }))
}

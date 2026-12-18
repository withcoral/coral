import type { Route } from './+types/notification-decision'
import {
  assertManagementOrigin,
  isLocalDeployment,
  management,
  managementFailure,
} from '@/lib/management.server'
import { sendWithOneRetry } from '@/lib/run-request.server'

export async function action({ request, context }: Route.ActionArgs) {
  if (isLocalDeployment(context)) throw new Response('Not found', { status: 404 })
  if (request.method !== 'POST') throw new Response('Method Not Allowed', { status: 405 })
  assertManagementOrigin(request, context)
  if (request.headers.get('sec-fetch-site') !== 'same-origin')
    throw new Response('Invalid request site', { status: 403 })

  const body = await request.json().catch(() => null)
  if (
    typeof body?.name !== 'string' ||
    (body.decision !== 'approve' && body.decision !== 'decline')
  )
    throw new Response('Invalid approval decision', { status: 400 })
  const { name, decision } = body
  try {
    const { activity } = management(context)
    const result = await sendWithOneRetry(() => activity.decideApproval({ name, decision }))
    if (!result) return Response.json({ recording: true }, { status: 202 })
    return Response.json({ state: result.state })
  } catch (error) {
    return managementFailure(error)
  }
}

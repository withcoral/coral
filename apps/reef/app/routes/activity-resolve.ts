import { Code, ConnectError } from '@connectrpc/connect'
import { data, redirect } from 'react-router'
import type { Route } from './+types/activity-resolve'
import { ActivityRunState } from '@/generated/coral/management/v1/activity_pb'
import { connectionState } from '@/lib/accounts.server'
import { actionFailure, field, management, mutationForm } from '@/lib/management.server'

/**
 * Sends a cancellation or a decision, and sends it once more if Coral has not recorded it yet.
 * Coral waits for the record before it answers, so the second send follows at once. Coral keys
 * the request by its Run or Approval Request, and the first one wins, so the second send is
 * safe. Undefined means Coral still holds it: the live read shows the outcome.
 */
async function sendWithOneRetry<Result>(send: () => Promise<Result>) {
  const attempt = () =>
    send().catch((error: unknown) => {
      if (
        error instanceof ConnectError &&
        error.code === Code.Unavailable &&
        error.rawMessage === 'RUN_REQUEST_NOT_YET_RECORDED'
      )
        return undefined
      throw error
    })
  return (await attempt()) ?? (await attempt())
}
const recording = () => data({ recording: true as const }, { status: 202 })

/**
 * The page that posted the form, as a path in Reef. A person can press a button before the page
 * hydrates. The browser then posts the form as a page navigation and shows whatever this route
 * answers, so the answer sends it back to that page, which shows the outcome.
 */
function postingPage(request: Request) {
  if (request.headers.get('sec-fetch-mode') !== 'navigate') return undefined
  const referer = request.headers.get('referer')
  if (!referer || !URL.canParse(referer)) return '/'
  const { origin, pathname, search } = new URL(referer)
  // A path that starts with two slashes names another host.
  if (origin !== request.headers.get('origin') || pathname.startsWith('//')) return '/'
  return pathname + search
}

export async function action({ request, context }: Route.ActionArgs) {
  const form = await mutationForm(request, context)
  const result = await resolve(form, context)
  const page = postingPage(request)
  // Thrown, so that a fetcher still reads this action's data alone.
  if (page) throw redirect(page, 303)
  return result
}

async function resolve(form: FormData, context: Route.ActionArgs['context']) {
  try {
    const api = management(context).activity
    const name = field(form, 'name')
    const intent = field(form, 'intent')
    if (intent === 'cancel') {
      const result = await sendWithOneRetry(() => api.cancelActivityRun({ name }))
      if (!result) return recording()
      const messages: Partial<Record<ActivityRunState, string>> = {
        [ActivityRunState.RUNNING]: 'Cancellation requested. Check the current run state.',
        [ActivityRunState.CANCELED]: 'The run is canceled.',
        [ActivityRunState.SUCCEEDED]: 'The run already succeeded.',
        [ActivityRunState.FAILED]: 'The run already failed.',
        [ActivityRunState.TIMED_OUT]: 'The run timed out.',
        [ActivityRunState.INTERRUPTED]: 'The run was interrupted.',
      }
      return data({ message: messages[result.state] ?? 'Check the current run state.' })
    }
    if (intent === 'decline_connection') {
      // Only the invoking User can decline; Coral conceals anyone else's request.
      const result = await management(context).accounts.resolveAccountConnectionRequest({
        name,
        decision: { case: 'decline', value: {} },
      })
      return data({ connection: connectionState(result.state) })
    }
    if (intent !== 'approve' && intent !== 'decline')
      throw new Response('Invalid action', { status: 400 })
    // The comment is optional: a review form sends one, and a card sends the open review's draft.
    const comment = (form.has('comment') && field(form, 'comment')) || undefined
    const result = await sendWithOneRetry(() =>
      api.decideApproval({ name, decision: intent, comment }),
    )
    if (!result) return recording()
    // The view words the state. Another decision may have won, so this is not the request echoed.
    return data({ state: result.state })
  } catch (error) {
    return actionFailure(error)
  }
}

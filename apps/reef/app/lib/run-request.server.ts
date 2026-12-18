import { Code, ConnectError } from '@connectrpc/connect'

/**
 * Sends a cancellation or a decision, and sends it once more if Coral has not recorded it yet.
 * Coral waits for the record before it answers, so the second send follows at once. Coral keys
 * the request by its Run or Approval Request, and the first one wins, so the second send is
 * safe. Undefined means Coral still holds it. The caller can read the outcome on the activity page.
 */
export async function sendWithOneRetry<Result>(send: () => Promise<Result>) {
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

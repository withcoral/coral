import { describe, expect, it } from 'vitest'

import { oauthFailureMessage } from './oauth-failure'

const unexplained = "Sign-in didn't complete. Try again."

describe('oauthFailureMessage', () => {
  // Every code the database accepts on a failed sign-in, with the cause its message names.
  // `insufficient_scope` is not here: the provider setup page explains it with the server's name.
  it.for([
    ['oauth_client_configuration', 'The provider rejected the client ID or secret.'],
    ['access_denied', 'Access was not granted.'],
    ['oauth_access_denied', 'Access was not granted.'],
    ['oauth_device_expired', 'The sign-in code expired.'],
    ['oauth_code_rejected', 'The sign-in code was not accepted.'],
    ['oauth_redirect_mismatch', "The callback URL doesn't match the provider's settings."],
    ['oauth_scope_rejected', 'The provider rejected the requested permissions.'],
    ['oauth_request_rejected', 'The provider rejected the sign-in request.'],
    ['oauth_token_response_invalid', "The provider's token URL returned an invalid response."],
    ['oauth_token_unavailable', "Couldn't reach the provider to finish sign-in."],
    ['oauth_token_timeout', 'The provider took too long to respond.'],
    ['outbound_destination_rejected', "Network settings block this provider's sign-in address."],
    ['configuration_changed', 'This provider changed during sign-in.'],
  ])('names the cause of %s', ([code, cause]) => {
    expect(oauthFailureMessage(code, true)).toContain(cause)
    // A person who cannot configure the provider also gets more than the fallback.
    expect(oauthFailureMessage(code)).not.toBe(unexplained)
  })

  it.for([
    // Coral's own faults share one code. The person who signs in cannot act on them.
    ['authorization_failed'],
    // A code that Coral did not issue can hold an upstream description.
    ['private-upstream-description-canary'],
    [undefined],
  ])('does not explain or repeat %s', ([code]) => {
    for (const canConfigure of [true, false])
      expect(oauthFailureMessage(code, canConfigure)).toBe(unexplained)
  })
})

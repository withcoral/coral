/** Translate host-issued codes only; upstream descriptions can contain credentials. */
export function oauthFailureMessage(code: string | undefined, canConfigure = false): string {
  switch (code) {
    case 'oauth_client_configuration':
      return canConfigure
        ? 'The provider rejected the client ID or secret. Check the client ID, secret, and authentication method in provider settings.'
        : 'Sign-in failed because this provider is misconfigured. Ask the provider owner to check its sign-in settings.'
    // The service reports a denial in two places, and Coral stores a code for each:
    // `access_denied` from the browser's return, `oauth_access_denied` from the token endpoint.
    case 'access_denied':
    case 'oauth_access_denied':
      return 'Access was not granted. To approve access, sign in again.'
    case 'oauth_device_expired':
      return 'The sign-in code expired. To get a new code, sign in again.'
    case 'oauth_token_response_invalid':
      return canConfigure
        ? "The provider's token URL returned an invalid response. Check the token URL in provider settings."
        : 'The provider returned an unexpected response during sign-in. Ask the provider owner to check provider settings.'
    case 'oauth_token_unavailable':
      return canConfigure
        ? "Couldn't reach the provider to finish sign-in. Try again later or check the token URL in provider settings."
        : "Couldn't reach the provider to finish sign-in. Try again later."
    case 'oauth_token_timeout':
      return 'The provider took too long to respond. Try again later.'
    case 'oauth_code_rejected':
      return 'The sign-in code was not accepted. To get a new code, sign in again.'
    case 'oauth_redirect_mismatch':
      return canConfigure
        ? "The callback URL doesn't match the provider's settings. Check the registered callback URL."
        : 'Sign-in failed because this provider is misconfigured. Ask the provider owner to check the callback URL.'
    case 'oauth_scope_rejected':
      return canConfigure
        ? 'The provider rejected the requested permissions. Check the configured permissions.'
        : "The provider rejected the requested permissions. Ask the provider owner to check the provider's permissions."
    case 'oauth_request_rejected':
      return canConfigure
        ? "The provider rejected the sign-in request. Check the provider's sign-in settings."
        : "The provider rejected the sign-in request. Ask the provider owner to check the provider's sign-in settings."
    // The copy names no address: the refusal does not say which one, or why.
    case 'outbound_destination_rejected':
      return canConfigure
        ? "Network settings block this provider's sign-in address. Allow it in your outbound settings before trying again."
        : "Network settings block this provider's sign-in address. Ask your administrator to allow it."
    case 'configuration_changed':
      return 'This provider changed during sign-in. Sign in again.'
    // `authorization_failed` is Coral's own fault, and any other code is not one Coral issued.
    default:
      return "Sign-in didn't complete. Try again."
  }
}

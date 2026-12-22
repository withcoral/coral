// Why Coral could not learn how to sign in to an MCP server, keyed by the
// discovery code Coral reports. A failed add carries the code as
// AUTHORIZATION_DISCOVERY_<CODE>; a setup that read the catalog stores it as
// its configuration diagnostic. Only codes that discovery alone reports belong
// here: a stored diagnostic carries no provenance, and other steps also report
// outbound_destination_rejected.
const messages: Record<string, string> = {
  resource_metadata_unavailable:
    "Couldn't read this server's sign-in settings. Check the server URL or contact the server owner.",
  resource_mismatch:
    "This server's sign-in settings point to a different URL. Check the server URL or contact the server owner.",
  authorization_server_unavailable:
    "Couldn't reach this server's sign-in service. Try again later, or contact the server owner.",
  issuer_mismatch:
    "This server's sign-in configuration doesn't match its address. Contact the server owner.",
  pkce_unsupported:
    "This server doesn't support the security method required to sign in. Contact the server owner.",
  insecure_endpoint: 'This server lists an unsupported sign-in address. Contact the server owner.',
  client_bootstrap_failed:
    "This server doesn't support automatic app setup. Enter a client ID from the server owner.",
  challenge_unsupported:
    "This server's sign-in method isn't supported. Use an API key if available.",
}

/** One sentence for a discovery code, or undefined when the code is not a discovery failure Reef knows. */
export function authorizationDiscoveryMessage(code: string): string | undefined {
  return Object.hasOwn(messages, code) ? messages[code] : undefined
}

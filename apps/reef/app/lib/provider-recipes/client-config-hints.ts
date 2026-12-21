// The helpers a recipe's client_config_hint_generator names. Each writes the
// Markdown hint below the client ID field during OAuth setup.

import type { ClientConfigHintGenerator } from './recipe-format'
import { slackAppCreateLink } from './slack-app-manifest'

export interface ClientConfigHintContext {
  /** Where the OAuth server sends the person back after sign-in. */
  callbackUrl: string
  /** The authorization endpoint Coral discovered; empty before discovery. */
  signInUrl?: string
}

/**
 * Datadog rejects a callback URL that its organization has not allowed, with
 * "Mismatching redirect URI". The MCP settings page sits on the host the person
 * signs in at, so the link follows their site.
 */
function datadogMcpSettingsLink(signInUrl: string | undefined) {
  try {
    return `[MCP settings](${new URL('/organization-settings/mcp', signInUrl).href})`
  } catch {
    return '[Datadog MCP setup guide](https://docs.datadoghq.com/mcp_server/setup/)'
  }
}

const GOOGLE_WORKSPACE_MCP_AGENT_HINT =
  'Open your OAuth client in [Google Auth Platform](https://console.cloud.google.com/auth/clients). Select **Use this client for an AI-powered agent**. See the [Google Workspace MCP setup guide](https://developers.google.com/workspace/guides/configure-mcp-servers) for the required APIs.'

export const CLIENT_CONFIG_HINT_GENERATORS: Record<
  ClientConfigHintGenerator,
  (context: ClientConfigHintContext) => string
> = {
  slack_app_create_link: ({ callbackUrl }) =>
    `[Create a Slack app](${slackAppCreateLink(callbackUrl)}), then copy its client ID and client secret here. For help, read the [Slack setup guide](https://withcoral.com/docs/guides/providers/slack).`,
  datadog_mcp_redirect_allowlist: ({ signInUrl }) =>
    `Before you sign in, ask a Datadog admin to add the callback URL in ${datadogMcpSettingsLink(signInUrl)}.`,
  github_app_install_link: () =>
    "[Install Coral's GitHub App](https://github.com/apps/coral) on your GitHub account or organization to grant repository access. Or enter your own GitHub App client ID.",
  google_workspace_mcp_agent: () => GOOGLE_WORKSPACE_MCP_AGENT_HINT,
  google_chat_mcp_agent: () =>
    `${GOOGLE_WORKSPACE_MCP_AGENT_HINT} To send messages or make other changes, configure a Chat app in the Chat API's settings.`,
}

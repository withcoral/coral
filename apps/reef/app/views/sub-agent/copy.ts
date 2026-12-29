import type { ModelTestResult, Protocol, Service } from './types'

export const serviceLabels: Record<Service, string> = {
  anthropic: 'Anthropic',
  openai: 'OpenAI',
  other: 'Other',
}

/** Where each known service serves its models, and how. */
export const servicePresets: Record<
  Exclude<Service, 'other'>,
  { protocol: Protocol; baseUrl: string }
> = {
  anthropic: { protocol: 'anthropic', baseUrl: 'https://api.anthropic.com/v1' },
  openai: { protocol: 'openai_responses', baseUrl: 'https://api.openai.com/v1' },
}

export const protocolLabels: Record<Protocol, string> = {
  chat_completions: 'Chat Completions (OpenAI-compatible)',
  openai_responses: 'Responses (OpenAI)',
  anthropic: 'Messages (Anthropic)',
}

/** What to enter as the base URL. Coral adds the protocol's path to it. */
export const baseUrlHints: Record<Protocol, string> = {
  chat_completions:
    'Enter the URL before /chat/completions, such as https://models.example.com/v1.',
  openai_responses: 'Enter the URL before /responses, such as https://api.openai.com/v1.',
  anthropic: 'Enter the URL before /messages, such as https://api.anthropic.com/v1.',
}

/**
 * The arguments Coral sends, as `REQUEST_ARG_NAMES` in the `coral-agent-model` crate lists
 * them. Coral decides; this list only tells the person which names to use.
 */
export const requestArgNames = [
  'chat_template_kwargs',
  'max_completion_tokens',
  'max_output_tokens',
  'max_tokens',
  'output_config',
  'reasoning',
  'reasoning_effort',
  'service_tier',
  'speed',
  'temperature',
  'thinking',
  'top_k',
  'top_p',
]

/** What a test's outcome tells the person to do. A newer Coral can send one this Reef lacks. */
export function testOutcomeMessage(result: Exclude<ModelTestResult, { outcome: 'invalid' }>) {
  switch (result.outcome) {
    case 'answered':
      return 'Connection succeeded. Ready to save.'
    case 'unreachable':
      return "Couldn't reach the server. Check the base URL and try again."
    case 'forbidden':
      return "This server isn't allowed by your organization's network settings. Enter a different base URL."
    case 'unreadable':
      return "Couldn't read the server response. Check the selected protocol."
    case 'refused':
      return refusedMessage(result.status)
    case 'failed':
      return result.message
    default:
      return "Couldn't complete the test. Try again."
  }
}

function refusedMessage(status: number) {
  if (status === 429 || status >= 500)
    return `Server returned an error (${status}). Try again later.`
  const check =
    status === 401 || status === 403
      ? 'the API key'
      : status === 404
        ? 'the base URL and model name'
        : 'the model name and arguments'
  return `Server rejected the request (${status}). Check ${check}.`
}

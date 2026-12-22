import { useId, useState } from 'react'
import { Button, Inputs, Typography } from '@/wax/components'
import { Disclosure } from '@/wax/components/disclosure'
import type { ConfigurationReviewView, CredentialMethod, SetupView } from './types'
import * as styles from './providers.css'
import { countLabel } from '@/wax/utils/count-label'
import { filterQuery } from '@/wax/utils/filter-query'

/** The one label each credential method has, wherever a method is named. */
export const authenticationLabels: Record<CredentialMethod | '', string> = {
  '': 'Choose authentication',
  none: 'No authentication',
  bearer: 'Bearer token',
  header: 'API keys in headers',
  basic: 'Username and password',
  query: 'API keys in URL query',
  device: 'OAuth device code',
  oauth: 'OAuth authorization code',
}

export interface AuthenticationOption {
  value: CredentialMethod
  label: string
  description: string
}

/**
 * The choices offered for authentication. Today one per supported method; a
 * recipe would supply named options that resolve to these same methods.
 */
export function authenticationOptions(review: ConfigurationReviewView): AuthenticationOption[] {
  const descriptions: Record<CredentialMethod, string> = {
    none: 'No credentials. Only public tools work.',
    bearer: 'A bearer token, sent in the Authorization header.',
    header: 'API keys, each sent in a named header.',
    basic: 'A username and password, sent as HTTP Basic.',
    query: 'API keys, each sent as a query parameter.',
    device: 'Enter a code to sign in with the service.',
    oauth: 'Sign in with the service.',
  }
  return review.authenticationMethods.map((value) => ({
    value,
    label: authenticationLabels[value],
    description: descriptions[value],
  }))
}

/** Presentation only: preserve the domain's complete resolved URL, including its base path. */
export function destinationGroups(setup: SetupView) {
  const groups = new Map<string, string[]>()
  for (const [tool, url] of Object.entries(setup.configuration?.destinations ?? {})) {
    const tools = groups.get(url) ?? []
    tools.push(tool)
    groups.set(url, tools)
  }
  return groups
}

/** Coral is still to read the tools, so no count can be trusted yet. */
export function awaitingDiscovery(setup: SetupView) {
  const review = setup.configuration
  return Boolean(
    review &&
    setup.kind === 'mcp' &&
    review.discoveryAuthorizationRequired &&
    (setup.state === 'awaiting_configuration' ||
      setup.state === 'awaiting_authorization' ||
      setup.state === 'awaiting_discovery'),
  )
}

/**
 * Prefer the exact catalog count. Before a preview is available, OpenAPI
 * declarations can still describe tools; absent MCP keys prove no count.
 */
export function toolCount(setup: SetupView) {
  const review = setup.configuration
  if (!review) return null
  if (review.toolCount !== null) return review.toolCount
  const counted = new Set([
    ...review.tools.map(({ key }) => key),
    ...Object.keys(review.destinations),
    ...review.unavailableTools.map(({ key }) => key),
    ...review.servers.flatMap((server) => server.tools),
  ]).size
  return setup.kind === 'mcp' && counted === 0 ? null : counted
}

/** A bounded, searchable list shared by declaration, destination, and unavailable previews. */
export function ToolDetails({
  tools,
  title = 'View tools',
  inline = false,
}: {
  tools: { key: string; reasons?: string[] }[]
  title?: string
  /** Under one line of text, without a rule of its own. */
  inline?: boolean
}) {
  const [query, setQuery] = useState('')
  const [page, setPage] = useState(0)
  const id = useId()
  const search = filterQuery(query)
  const matches = tools.filter((tool) => search.matches(tool.key, ...(tool.reasons ?? [])))
  const pageSize = 50
  const currentPage = Math.min(page, Math.max(0, Math.ceil(matches.length / pageSize) - 1))
  const start = currentPage * pageSize
  const shown = matches.slice(start, start + pageSize)
  return (
    <Disclosure title={title} variant={inline ? 'inline' : 'default'}>
      <div className={styles.field}>
        <Typography.BodySmallStrong as="label" htmlFor={id}>
          Find a tool
        </Typography.BodySmallStrong>
        <Inputs.TextInput
          id={id}
          type="search"
          value={query}
          onChange={(value) => {
            setQuery(value)
            setPage(0)
          }}
          onKeyDown={(event) => {
            // These details can be inside the configuration or publication form.
            if (event.key === 'Enter') event.preventDefault()
          }}
        />
      </div>
      <Typography.BodySmall as="p" role="status">
        {matches.length
          ? `Showing ${start + 1}–${start + shown.length} of ${countLabel(matches.length, 'tool')}.`
          : 'No tools match your search.'}
      </Typography.BodySmall>
      <ul className={styles.list}>
        {shown.map(({ key, reasons }) => (
          <Typography.BodySmall as="li" key={key} className={styles.longValue}>
            {key}
            {reasons?.length ? `: ${reasons.join(' ')}` : ''}
          </Typography.BodySmall>
        ))}
      </ul>
      {matches.length > pageSize && (
        <div className={styles.rowActions}>
          <Button.TextButton
            type="button"
            variant="secondary"
            disabled={currentPage === 0}
            onClick={() => setPage(currentPage - 1)}
          >
            Previous tools
          </Button.TextButton>
          <Button.TextButton
            type="button"
            variant="secondary"
            disabled={start + pageSize >= matches.length}
            onClick={() => setPage(currentPage + 1)}
          >
            Next tools
          </Button.TextButton>
        </div>
      )}
    </Disclosure>
  )
}

export function serverLabel(declaration: string) {
  if (declaration === '#/servers') return 'Main server'
  const parts = declaration.split('/').map((part) => part.replace(/~1/g, '/').replace(/~0/g, '~'))
  if (parts[1] === 'paths' && parts[2]) {
    const method = parts.length === 5 ? `${parts[3].toUpperCase()} ` : ''
    return `Server for ${method}${parts[2]}`
  }
  return 'Tool-specific server'
}

/** Every resolved destination with the tools that use it. */
export function DestinationList({
  setup,
  size = 'small',
}: {
  setup: SetupView
  /** Body matches a Review value; small suits a preview under a heading. */
  size?: 'body' | 'small'
}) {
  const groups = destinationGroups(setup)
  if (groups.size === 0) return null
  const Line = size === 'body' ? Typography.Body : Typography.BodySmall
  return (
    <div className={styles.destinationList}>
      {Array.from(groups, ([url, tools]) => (
        <section key={url} className={styles.destination} aria-label={url}>
          <Line as="p" className={styles.destinationLine}>
            <span className={styles.longValue}>{url}</span>
            <span>Used by {countLabel(tools.length, 'tool')}.</span>
          </Line>
          <ToolDetails tools={tools.map((key) => ({ key }))} inline />
        </section>
      ))}
    </div>
  )
}

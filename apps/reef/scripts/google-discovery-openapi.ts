// Convert an official Google Discovery document to OpenAPI 3.1.
// Run: node scripts/google-discovery-openapi.ts <discovery-url> <recipe-id> [api-key-header]
// Carry every method, schema and documented JSON parameter into the snapshot.
// flatPath replaces reserved resource expansions with documented path segments;
// original paths and parameters remain in x-google-discovery-* annotations.
// Discovery has no status codes: successful responses use 2XX. Media transports
// are alternative upload/download protocols, not additional JSON API methods.
// Credential/format parameters are omitted because Coral owns these concerns.
// Google OAuth endpoints come from its public OpenID configuration.
// Fail on unknown Discovery constructs instead of silently dropping them.

import { writeFile } from 'node:fs/promises'
import { pathToFileURL } from 'node:url'

const OPENID_CONFIGURATION_URL = 'https://accounts.google.com/.well-known/openid-configuration'
const OMITTED_PARAMETERS = new Set([
  // Credentials
  'access_token',
  'oauth_token',
  'key',
  // Protobuf and JSONP responses
  'alt',
  'callback',
  // Media upload
  'uploadType',
  'upload_protocol',
])
// Any other key means Discovery grew a construct this conversion does not handle yet.
const SCHEMA_KEYS = new Set([
  'id',
  'type',
  'format',
  'description',
  'properties',
  'items',
  'additionalProperties',
  '$ref',
  'enum',
  'enumDescriptions',
  'enumDeprecated',
  'readOnly',
  'deprecated',
  'annotations',
  'required',
  'minimum',
  'maximum',
  'pattern',
  'default',
])
const PARAMETER_KEYS = new Set([
  'location',
  'type',
  'format',
  'description',
  'default',
  'required',
  'repeated',
  'enum',
  'enumDescriptions',
  'enumDeprecated',
  'minimum',
  'maximum',
  'pattern',
])
const METHOD_KEYS = new Set([
  'id',
  'path',
  'flatPath',
  'httpMethod',
  'description',
  'parameters',
  'parameterOrder',
  'request',
  'response',
  'scopes',
  'supportsMediaUpload',
  'mediaUpload',
  'supportsMediaDownload',
  'useMediaDownloadService',
  'mediaDownload',
  'deprecated',
  'annotations',
])

type Schema = { [key: string]: unknown }

interface Parameter {
  location: string
  type: string
  format?: string
  description?: string
  default?: string
  required?: boolean
  repeated?: boolean
  enum?: string[]
  enumDescriptions?: string[]
  enumDeprecated?: boolean[]
  minimum?: string | number
  maximum?: string | number
  pattern?: string
}

interface Method {
  id: string
  path: string
  flatPath?: string
  httpMethod: string
  description: string
  parameters?: Record<string, Parameter>
  parameterOrder?: string[]
  request?: { $ref: string }
  response?: { $ref: string }
  scopes?: string[]
  deprecated?: boolean
}

interface Resource {
  methods?: Record<string, Method>
  resources?: Record<string, Resource>
}

export interface Discovery {
  title: string
  version: string
  description: string
  revision: string
  documentationLink: string
  rootUrl: string
  servicePath: string
  parameters: Record<string, Parameter>
  resources?: Record<string, Resource>
  schemas: Record<string, Schema>
  auth?: { oauth2: { scopes: Record<string, { description: string }> } }
  methods?: Record<string, Method>
}

export interface OpenIdEndpoints {
  authorization_endpoint: string
  token_endpoint: string
}

/**
 * How Discovery's per-method OAuth scopes map to OpenAPI security:
 * - `per-method`: preserve every advertised scope on each operation as an alternative grant.
 * - `minimal-cover`: fold per-method scopes into the unique smallest root scope set that
 *   satisfies every method (used by Gmail, where every tool shares one credential).
 */
type ScopeMode = 'per-method' | 'minimal-cover'

interface ConvertDiscoveryOptions {
  discoveryUrl: string
  recipeId: string
  apiKeyHeader?: string
  scopeMode?: ScopeMode
  /** Emit `x-google-discovery-*` source annotations alongside `x-google-discovery-revision`. */
  includeDiscoveryMetadata?: boolean
  /** Mark every `requestBody` as `required: true`. */
  requireRequestBody?: boolean
}

const byName = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0)

/** Rewrites every object with sorted keys; arrays keep their order. */
function stable(_key: string, value: unknown) {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return value
  return Object.fromEntries(Object.entries(value).toSorted(([a], [b]) => byName(a, b)))
}

async function fetchJson<T>(url: string): Promise<T> {
  const response = await fetch(url, { redirect: 'error', signal: AbortSignal.timeout(30_000) })
  if (!response.ok) throw new Error(`${url} answered ${response.status}`)
  return (await response.json()) as T
}

function* methods(resources: Record<string, Resource>): Generator<Method> {
  for (const resource of Object.values(resources)) {
    yield* Object.values(resource.methods ?? {})
    yield* methods(resource.resources ?? {})
  }
}

function* combinations<T>(items: readonly T[], size: number, start = 0): Generator<T[]> {
  if (size === 0) {
    yield []
    return
  }
  for (let index = start; index <= items.length - size; index++)
    for (const rest of combinations(items, size - 1, index + 1)) yield [items[index], ...rest]
}

function smallestScopeCover(
  declaredScopes: Record<string, { description: string }>,
  everyMethod: readonly Method[],
): string[] {
  const accepted = everyMethod.map((method) => new Set(method.scopes))
  const candidates = Object.keys(declaredScopes).toSorted(byName)
  let covers: string[][] = []
  if (accepted.length > 0) {
    for (let size = 1; size <= candidates.length && covers.length === 0; size++) {
      covers = [...combinations(candidates, size)].filter((combination) =>
        accepted.every((scopes) => combination.some((scope) => scopes.has(scope))),
      )
    }
  }
  if (covers.length !== 1)
    throw new Error(
      `No unique smallest scope set satisfies every method: ${JSON.stringify(covers)}`,
    )
  return covers[0]
}

function unexpected(kind: string, node: object, allowed: Set<string>) {
  const keys = Object.keys(node).filter((key) => !allowed.has(key))
  if (keys.length > 0) throw new Error(`Unhandled Discovery ${kind} keys: ${keys.toSorted()}`)
}

// Discovery schemas are already JSON Schema apart from bare-name references and
// `id`, which the component name replaces.
function schema(node: Schema): Schema {
  unexpected('schema', node, SCHEMA_KEYS)
  const converted: Schema = {}
  for (const [key, value] of Object.entries(node)) {
    if (key === 'type' && value === 'any') continue
    if (key === '$ref') converted[key] = `#/components/schemas/${String(value)}`
    else if (key === 'properties')
      converted[key] = Object.fromEntries(
        Object.entries(value as Record<string, Schema>).map(([name, child]) => [
          name,
          schema(child),
        ]),
      )
    else if ((key === 'items' || key === 'additionalProperties') && typeof value === 'object')
      converted[key] = schema(value as Schema)
    else if (key !== 'id') converted[key] = value
  }
  return converted
}

function parameter(name: string, spec: Parameter) {
  unexpected('parameter', spec, PARAMETER_KEYS)
  let value: Schema = {}
  for (const key of [
    'type',
    'format',
    'enum',
    'enumDescriptions',
    'enumDeprecated',
    'pattern',
  ] as const)
    if (spec[key] !== undefined) value[key] = spec[key]
  for (const key of ['minimum', 'maximum'] as const) {
    if (spec[key] === undefined) continue
    const constraint = Number(spec[key])
    if (!Number.isFinite(constraint)) throw new Error(`Invalid Discovery ${key} for ${name}`)
    value[key] = constraint
  }
  // Discovery writes every default as a string; JSON Schema wants it in the parameter's type.
  if (spec.default !== undefined)
    value.default =
      spec.type === 'boolean'
        ? spec.default === 'true'
        : spec.type === 'integer'
          ? Number.parseInt(spec.default, 10)
          : spec.default
  if (spec.repeated) value = { type: 'array', items: value }
  return {
    name,
    in: spec.location,
    ...(spec.description === undefined ? {} : { description: spec.description }),
    ...(spec.required ? { required: true } : {}),
    schema: value,
  }
}

function validateOptions({ discoveryUrl, recipeId, apiKeyHeader }: ConvertDiscoveryOptions) {
  if (!discoveryUrl || !recipeId || !/^[a-z][a-z0-9_]*$/.test(recipeId))
    throw new Error(
      'Usage: node scripts/google-discovery-openapi.ts <discovery-url> <recipe-id> [api-key-header]',
    )
  if (apiKeyHeader && !/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/.test(apiKeyHeader))
    throw new Error('API key header must be a valid HTTP header name')
}

export function convertGoogleDiscovery(
  discovery: Discovery,
  openid: OpenIdEndpoints,
  options: ConvertDiscoveryOptions,
) {
  validateOptions(options)
  const {
    discoveryUrl,
    recipeId,
    apiKeyHeader,
    scopeMode = 'per-method',
    includeDiscoveryMetadata = false,
    requireRequestBody = false,
  } = options
  if (apiKeyHeader && !discovery.parameters.key)
    throw new Error('API key header requires a Discovery key credential parameter')

  const everyMethod = [
    ...Object.values(discovery.methods ?? {}),
    ...methods(discovery.resources ?? {}),
  ]

  // OpenAPI component names allow only [A-Za-z0-9._-], which `$.xgafv` is not.
  const globalParameters = new Map(
    Object.entries(discovery.parameters)
      .filter(([name]) => !OMITTED_PARAMETERS.has(name))
      .toSorted(([a], [b]) => byName(a, b))
      .map(([name, spec]) => [name.replaceAll(/[^A-Za-z0-9._-]/g, '_'), { name, spec }]),
  )
  const globalNames = new Set([...globalParameters.values()].map(({ name }) => name))

  const paths: Record<string, Record<string, unknown>> = {}
  for (const method of everyMethod) {
    unexpected('method', method, METHOD_KEYS)
    const path = method.flatPath ?? method.path
    if (path.includes('{+')) throw new Error(`${method.id} has no segment-expanded flatPath`)
    const segments = [...path.matchAll(/\{([^}]+)\}/g)].map((match) => match[1])
    const parameters = Object.fromEntries(
      Object.entries(method.parameters ?? {}).filter(([, spec]) => spec.location !== 'path'),
    )
    for (const name of segments) {
      const original = method.parameters?.[name]
      parameters[name] = original ?? {
        location: 'path',
        type: 'string',
        required: true,
        description: `Resource path segment ${name}. See the original resource pattern in the tool description.`,
      }
    }
    const ordered = (method.parameterOrder ?? []).filter((name) => Object.hasOwn(parameters, name))
    const names = [
      ...ordered,
      ...Object.keys(parameters)
        .filter((name) => !ordered.includes(name))
        .toSorted(byName),
    ]
    if (names.some((name) => globalNames.has(name) || name === 'body'))
      throw new Error(`${method.id} has a parameter that collides with another input`)
    const response = {
      description: 'Successful response',
      ...(method.response && {
        content: {
          'application/json': { schema: { $ref: `#/components/schemas/${method.response.$ref}` } },
        },
      }),
    }
    paths[`/${path}`] ??= {}
    paths[`/${path}`][method.httpMethod.toLowerCase()] = {
      operationId: method.id,
      ...(Object.hasOwn(method, 'deprecated') && { deprecated: method.deprecated }),
      description: method.description,
      ...(includeDiscoveryMetadata && {
        'x-google-discovery-path': method.path,
        ...(method.scopes && { 'x-google-discovery-scopes': method.scopes }),
        ...(method.path !== path && { 'x-google-discovery-parameters': method.parameters }),
      }),
      parameters: [
        ...names.map((name) => parameter(name, parameters[name])),
        ...[...globalParameters.keys()].map((key) => ({ $ref: `#/components/parameters/${key}` })),
      ],
      ...(method.request && {
        requestBody: {
          ...(requireRequestBody && { required: true }),
          content: {
            'application/json': { schema: { $ref: `#/components/schemas/${method.request.$ref}` } },
          },
        },
      }),
      ...(scopeMode === 'per-method' &&
        method.scopes && {
          security: [
            // Discovery lists alternative grants. Each one can authorize this method.
            ...method.scopes.map((scope) => ({ oauth2: [scope] })),
            ...(apiKeyHeader ? [{ apiKey: [] }] : []),
          ],
        }),
      responses: { '2XX': response },
    }
  }

  // Preserve every advertised scope as a choice, not a combined required grant.
  // Some Business Profile Discovery documents omit OAuth metadata; their official
  // auth guide defines business.manage. Keep that documented addition explicit.
  const declaredScopes =
    discovery.auth?.oauth2.scopes ??
    (recipeId.startsWith('google_business_')
      ? {
          'https://www.googleapis.com/auth/business.manage': {
            description: 'Manage business accounts and locations.',
          },
        }
      : {})

  const rootScopes =
    scopeMode === 'minimal-cover'
      ? smallestScopeCover(declaredScopes, everyMethod)
      : recipeId.startsWith('google_business_')
        ? Object.keys(declaredScopes).toSorted(byName)
        : []

  const document = {
    openapi: '3.1.0',
    info: {
      title: discovery.title,
      version: discovery.version,
      description: discovery.description,
      'x-google-discovery-revision': discovery.revision,
      ...(includeDiscoveryMetadata && { 'x-google-discovery-url': discoveryUrl }),
    },
    externalDocs: { url: discovery.documentationLink },
    servers: [{ url: (discovery.rootUrl + discovery.servicePath).replace(/\/+$/, '') }],
    security: [{ oauth2: rootScopes }, ...(apiKeyHeader ? [{ apiKey: [] }] : [])],
    paths,
    components: {
      schemas: Object.fromEntries(
        Object.entries(discovery.schemas).map(([name, node]) => [name, schema(node)]),
      ),
      parameters: Object.fromEntries(
        [...globalParameters].map(([key, { name, spec }]) => [key, parameter(name, spec)]),
      ),
      securitySchemes: {
        // Discovery's global key parameter identifies the API-key credential.
        // The optional header spelling must come from the API's official docs.
        ...(apiKeyHeader && {
          apiKey: { type: 'apiKey', in: 'header', name: apiKeyHeader },
        }),
        oauth2: {
          type: 'oauth2',
          flows: {
            authorizationCode: {
              authorizationUrl: openid.authorization_endpoint,
              tokenUrl: openid.token_endpoint,
              scopes: Object.fromEntries(
                Object.entries(declaredScopes).map(([scope, { description }]) => [
                  scope,
                  description,
                ]),
              ),
            },
          },
        },
      },
    },
  }

  return { document, methodCount: everyMethod.length }
}

export async function writeGoogleDiscoveryOpenApi(options: ConvertDiscoveryOptions) {
  validateOptions(options)
  const discovery = await fetchJson<Discovery>(options.discoveryUrl)
  const openid = await fetchJson<OpenIdEndpoints>(OPENID_CONFIGURATION_URL)
  const { document, methodCount } = convertGoogleDiscovery(discovery, openid, options)
  const target = new URL(`../recipes/${options.recipeId}/openapi.json`, import.meta.url)
  await writeFile(target, `${JSON.stringify(document, stable, 2)}\n`)
  console.log(
    `Wrote ${methodCount} tools from Discovery revision ${discovery.revision} to ${target.pathname}`,
  )
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  const [discoveryUrl, recipeId, apiKeyHeader] = process.argv.slice(2)
  await writeGoogleDiscoveryOpenApi({
    discoveryUrl,
    recipeId,
    apiKeyHeader,
    includeDiscoveryMetadata: true,
    requireRequestBody: true,
  })
}

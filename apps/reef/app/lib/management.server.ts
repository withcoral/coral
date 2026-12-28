import { createHash, randomUUID } from 'node:crypto'
import { createClient, Code, ConnectError } from '@connectrpc/connect'
import { createContext, data, type RouterContextProvider } from 'react-router'
import { readCsrfValidatedForm } from '@/auth/csrf.server'
import { requestAuthContext } from '@/auth/server-context'
import type { RequestAuth } from '@/auth/types'
import {
  AgentService,
  AgentRegistrationService,
  AgentState,
} from '@/generated/coral/management/v1/agent_pb'
import { WorkspaceService, WorkspaceRole } from '@/generated/coral/management/v1/workspace_pb'
import { OrganizationMembershipService } from '@/generated/coral/management/v1/organization_membership_pb'
import { OrganizationWorkspaceService } from '@/generated/coral/management/v1/organization_workspace_pb'
import { WorkspaceMembershipService } from '@/generated/coral/management/v1/membership_pb'
import { ProviderService, ProviderSetupService } from '@/generated/coral/management/v1/provider_pb'
import { ProviderAccountService } from '@/generated/coral/management/v1/account_pb'
import { ActivityService } from '@/generated/coral/management/v1/activity_pb'
import { ToolPolicyService } from '@/generated/coral/management/v1/policy_pb'
import { PrivateToolService } from '@/generated/coral/management/v1/private_tool_pb'
import { CloudService } from '@/generated/coral/management/v1/cloud_pb'
import { EditionService } from '@/generated/coral/management/v1/edition_pb'
import { ReleaseService } from '@/generated/coral/management/v1/release_pb'
import { SharedToolService } from '@/generated/coral/management/v1/shared_tool_pb'
import { UsageDataService } from '@/generated/coral/management/v1/usage_data_pb'
import { SecretStoreService } from '@/generated/coral/management/v1/secret_store_pb'
import { SubAgentModelService } from '@/generated/coral/management/v1/sub_agent_model_pb'
import type { CoralEndpointPolicy } from './coral-endpoint.server'
import { managementTransportForRequest } from './coral-request.server'
import { refusalMetadata } from './error-info.server'
import { runtimeConfigContext } from './runtime-config.server'

function createManagementApi(auth: RequestAuth, endpoint: CoralEndpointPolicy) {
  const transport = managementTransportForRequest(auth, endpoint)
  // Provider requests include a bounded 30-second source fetch and synchronous catalog work.
  // Keep ordinary management requests short without cutting off supported Provider imports.
  const providerTransport = managementTransportForRequest(auth, endpoint, 60_000)
  return {
    workspaces: createClient(WorkspaceService, transport),
    activity: createClient(ActivityService, transport),
    organizationMemberships: createClient(OrganizationMembershipService, transport),
    organizationWorkspaces: createClient(OrganizationWorkspaceService, transport),
    memberships: createClient(WorkspaceMembershipService, transport),
    agents: createClient(AgentService, transport),
    registrations: createClient(AgentRegistrationService, transport),
    providers: createClient(ProviderService, providerTransport),
    setups: createClient(ProviderSetupService, providerTransport),
    accounts: createClient(ProviderAccountService, providerTransport),
    policies: createClient(ToolPolicyService, transport),
    privateTools: createClient(PrivateToolService, transport),
    sharedTools: createClient(SharedToolService, transport),
    cloud: createClient(CloudService, transport),
    editions: createClient(EditionService, transport),
    releases: createClient(ReleaseService, transport),
    usageData: createClient(UsageDataService, transport),
    secretStores: createClient(SecretStoreService, transport),
    subAgentModel: createClient(SubAgentModelService, transport),
  }
}
export type ManagementApi = ReturnType<typeof createManagementApi>

const managementApiContext = createContext<{
  api: ManagementApi
  auth: RequestAuth
  endpoint: CoralEndpointPolicy
} | null>(null)

export function management(context: Readonly<RouterContextProvider>): ManagementApi {
  const auth = context.get(requestAuthContext)
  const { endpoint } = context.get(runtimeConfigContext)
  const cached = context.get(managementApiContext)
  if (cached && cached.auth === auth && cached.endpoint === endpoint) return cached.api
  const api = createManagementApi(auth, endpoint)
  context.set(managementApiContext, { api, auth, endpoint })
  return api
}

/** Yields each page of a paginated Coral list in order by following `nextPageToken`. */
export async function* pages<Page extends { nextPageToken: string }>(
  fetchPage: (pageToken: string) => Promise<Page>,
): AsyncGenerator<Page, void, undefined> {
  let pageToken = ''
  do {
    const page = await fetchPage(pageToken)
    yield page
    pageToken = page.nextPageToken
  } while (pageToken)
}

/** Reads every item across all pages of a paginated Coral list. */
export async function collectPages<Page extends { nextPageToken: string }, Item>(
  fetchPage: (pageToken: string) => Promise<Page>,
  items: (page: Page) => readonly Item[],
): Promise<Item[]> {
  const collected: Item[] = []
  for await (const page of pages(fetchPage)) collected.push(...items(page))
  return collected
}

export function formContext(context: Readonly<RouterContextProvider>) {
  const auth = context.get(requestAuthContext)
  return { csrf: auth.mode === 'required' ? auth.csrfToken : '', requestId: randomUUID() }
}
/**
 * A local deployment has one person: the implicit local User, who owns the
 * organization. Nobody else can sign in, so it has no people to manage.
 */
export function isLocalDeployment(context: Readonly<RouterContextProvider>) {
  return context.get(requestAuthContext).mode === 'disabled'
}
/** People pages do not exist in a local deployment. */
export function assertPeopleManagement(context: Readonly<RouterContextProvider>) {
  if (isLocalDeployment(context)) throw new Response('Not found', { status: 404 })
}
export function assertManagementOrigin(request: Request, context: Readonly<RouterContextProvider>) {
  const config = context.get(runtimeConfigContext).auth
  const origin = new URL(config.mode === 'required' ? config.publicUrl : request.url).origin
  if (request.headers.get('origin') !== origin)
    throw new Response('Invalid request origin', { status: 403 })
}
export async function mutationForm(request: Request, context: Readonly<RouterContextProvider>) {
  if (request.method !== 'POST') throw new Response('Method Not Allowed', { status: 405 })
  assertManagementOrigin(request, context)
  const config = context.get(runtimeConfigContext).auth
  if (config.mode === 'disabled') return request.formData()
  const auth = context.get(requestAuthContext)
  const form =
    auth.mode === 'required' ? await readCsrfValidatedForm(request, config, auth.session) : null
  if (!form)
    throw new Response('Your session check failed. Reload the page and try again.', { status: 403 })
  return form
}
/** One text field of a form, of at most `max` characters. */
export function field(form: FormData, name: string, max = 4096) {
  const value = form.get(name)
  if (typeof value !== 'string' || value.length > max)
    throw new Response('Invalid form', { status: 400 })
  return value
}
export function membershipRole(value: string): WorkspaceRole {
  switch (value) {
    case 'owner':
      return WorkspaceRole.OWNER
    case 'member':
      return WorkspaceRole.MEMBER
    default:
      throw new Response('Choose a valid workspace role.', { status: 400 })
  }
}
export function agentState(value: string): AgentState {
  switch (value) {
    case 'enabled':
      return AgentState.ENABLED
    case 'disabled':
      return AgentState.DISABLED
    default:
      throw new Response('Choose a valid agent status.', { status: 400 })
  }
}
// A malformed identifier in the URL names nothing, so it reads as not found
// rather than as a bad form submission or an outage.
const WORKSPACE_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i
const AGENT_ID = /^[A-Za-z0-9][A-Za-z0-9:._-]{0,127}$/
export function workspaceName(id: string) {
  if (!WORKSPACE_ID.test(id)) throw new Response('Not found', { status: 404 })
  return `workspaces/${id}`
}
export function agentName(workspace: string, agent: string) {
  if (!AGENT_ID.test(agent)) throw new Response('Not found', { status: 404 })
  return `${workspaceName(workspace)}/agents/${agent}`
}
/** An agent's one Registration, which holds its API key, access and expiration. */
export function registrationName(agent: string) {
  return `${agent}/registration`
}
export function resourcePath(name: string) {
  return `/${name.split('/').map(encodeURIComponent).join('/')}`
}

const coralStatuses: Partial<Record<Code, number>> = {
  [Code.InvalidArgument]: 400,
  [Code.Unauthenticated]: 401,
  [Code.PermissionDenied]: 403,
  [Code.NotFound]: 404,
  [Code.AlreadyExists]: 409,
  [Code.FailedPrecondition]: 409,
  [Code.Aborted]: 409,
  [Code.ResourceExhausted]: 429,
}

const errorMessages: Partial<Record<Code, string>> = {
  [Code.NotFound]: "Couldn't find what you're looking for.",
  [Code.AlreadyExists]:
    'This person is already a member. To change their role, use their actions menu.',
  [Code.PermissionDenied]: "You don't have permission for this action.",
  [Code.Unauthenticated]: 'Sign in again to continue.',
  [Code.Aborted]:
    'Someone else updated this. Reload the page to see the latest changes before trying again.',
  [Code.InvalidArgument]: 'Check the highlighted fields and try again.',
  [Code.ResourceExhausted]: 'Too many requests. Wait a moment and try again.',
  [Code.FailedPrecondition]:
    "Current settings don't allow this change. Reload the page to review them before trying again.",
}

/**
 * Rethrows a route `Response`, logs unexpected Reef defects when `logDefect`
 * names a prefix, and maps Coral `ConnectError` codes to HTTP statuses.
 */
export function coralErrorStatus(error: unknown, options: { logDefect?: string } = {}): number {
  if (error instanceof Response) throw error
  if (!(error instanceof ConnectError)) {
    if (options.logDefect) console.error(options.logDefect, error)
    return 503
  }
  return coralStatuses[error.code] ?? 503
}

function coralErrorMessage(error: unknown): string {
  return (
    (error instanceof ConnectError && errorMessages[error.code]) ||
    'Coral is temporarily unavailable. Try again in a moment.'
  )
}

export function managementFailure(error: unknown): never {
  // A defect in Reef itself must not hide behind an outage message.
  const status = coralErrorStatus(error, { logDefect: 'Unexpected failure in a Reef loader:' })
  throw new Response(coralErrorMessage(error), { status })
}
/**
 * Why Coral refused a change. A specific reason stands alone; a generic one
 * follows the tool that failed.
 */
export function failureReason(
  error: unknown,
  tool = "Couldn't complete this action. ",
  notFoundMessage?: string,
): [status: number, message: string] {
  const status = coralErrorStatus(error, { logDefect: 'Unexpected failure in a Reef action:' })
  const message = coralErrorMessage(error)
  if (error instanceof ConnectError && error.rawMessage === 'EXECUTIONS_PAUSED') {
    const { reason, billing_url: billingUrl } = refusalMetadata(error)
    const destination = billingUrl || '/organization/billing'
    return [
      409,
      reason === 'payment_required'
        ? `To resume runs, ask an organization owner to update payment details in Billing (${destination}).`
        : `To resume runs, ask an organization owner to raise or remove the monthly overage limit in Billing (${destination}).`,
    ]
  }
  const reasons: Record<string, string> = {
    AMBIGUOUS_EMAIL:
      'Multiple people share this email, so no access was granted. Contact your administrator.',
    WORKSPACE_ARCHIVED: 'This workspace is archived. To make changes, restore it first.',
    LAST_WORKSPACE_OWNER: 'This workspace needs at least one owner. Assign another owner first.',
    LAST_ORGANIZATION_OWNER:
      'This organization needs at least one active owner. Assign another owner first.',
    OWNER_TRANSFER_REQUIRED:
      'This person is the sole owner of at least one workspace. Choose a new owner first.',
    OWNER_TARGET_NOT_ENABLED:
      "This person's organization membership isn't active. Choose someone else.",
    MEMBER_TARGET_NOT_ENABLED:
      "This person's organization membership isn't active. Choose someone else.",
    SECRET_STORE_NOT_DEFINED:
      'This secret store is no longer configured. Reload the page to see current stores.',
    NOT_ALLOWED_BY_SIGN_IN:
      "This action isn't available with your current sign-in settings. Reload the page.",
    PROFILE_MANAGED_BY_DIRECTORY:
      "Your organization's directory manages this profile. To see the latest settings, reload the page.",
    DIRECTORY_MANAGED_USER_ACTIVE: 'To remove this member, suspend them in your directory first.',
    DIRECTORY_RATE_LIMITED: 'Your directory is busy right now. Wait a moment and try again.',
    REQUEST_ALREADY_APPLIED: 'This change was already applied. Check the list before trying again.',
    CLOUD_BILLING_CONFLICT: 'Billing settings changed. Reload the page to see the latest details.',
    CLOUD_RATE_LIMITED: 'Too many billing requests. Wait a moment and try again.',
  }
  return [
    status,
    error instanceof ConnectError && reasons[error.rawMessage]
      ? reasons[error.rawMessage]
      : `${tool}${error instanceof ConnectError && error.code === Code.NotFound && notFoundMessage ? notFoundMessage : message}`,
  ]
}
export function actionFailure(
  error: unknown,
  tool = "Couldn't complete this action. ",
  notFoundMessage?: string,
) {
  const [status, message] = failureReason(error, tool, notFoundMessage)
  return data({ error: message }, { status })
}

/**
 * One request per person in a batch form, each with its own idempotency key.
 * Deriving it from the form's key keeps a resubmitted form from applying
 * anything twice.
 */
export function requestIdFor(requestId: string, key: string) {
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(requestId))
    throw new Response('Invalid form', { status: 400 })
  const hex = createHash('sha256').update(`${requestId}\0${key}`).digest('hex')
  // UUIDv8: custom bits, with the version and RFC 9562 variant set.
  const variant = ((parseInt(hex[16], 16) & 0x3) | 0x8).toString(16)
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-8${hex.slice(13, 16)}-${variant}${hex.slice(17, 20)}-${hex.slice(20, 32)}`
}

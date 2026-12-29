export type InviteModeView = 'none' | 'credential_link' | 'identity_provider'
export type MemberState = 'Enabled' | 'Invited' | 'Not joined' | 'Disabled'
export type WorkspaceState = 'active' | 'archived'
export type WorkspaceRole = 'owner' | 'member'
export type MemberRole = 'Owner' | 'Member' | 'Unknown'
/**
 * Whether adding an organization member sends an invitation or issues a one-time link.
 * Plain identity-provider pre-addition creates the membership without sending anything.
 */
export function sendsOrganizationInvitation(
  inviteMode: InviteModeView,
  canResendInvitation = false,
): boolean {
  return (
    inviteMode === 'credential_link' || (inviteMode === 'identity_provider' && canResendInvitation)
  )
}
export interface PersonView {
  user: string
  name: string
  email: string
  local: boolean
}
/** A parent page in a breadcrumb trail. */
export interface Crumb {
  label: string
  to: string
}
export interface FormContext {
  csrf: string
  requestId: string
}
export interface ActionResult {
  error: string | null
  credential?: string | null
  message?: string
  /** The people a batch refused, so the dialog keeps only them for a retry. */
  refused?: string[]
  /** The refused people whom Coral cannot find in the organization, so the dialog marks them. */
  notFound?: string[]
  /** Shows `error` as a warning: nothing failed, but the dialog needs you to act. */
  warning?: boolean
  agentDisplayName?: string
  mcpEndpoint?: string
}
export interface WorkspaceView {
  name: string
  displayName: string
  state: string
  etag: string
  effectiveRole: string
  currentUser: string
  profile: PersonView
  /** This workspace's own MCP URL. */
  mcpEndpoint: string
  /** The MCP URL a client connects at: `/mcp`, or the workspace URL in local mode. */
  connectEndpoint: string
  path: string
}
export interface MembershipView {
  name: string
  user: string
  profile: PersonView
  role: string
  /** False when the person's organization membership is disabled. */
  enabled: boolean
  etag: string
}
/** A designated owner of a workspace. */
export type OwnerView = Pick<MembershipView, 'user' | 'profile' | 'enabled'>
/** An enabled organization member, by organization membership name. */
export interface OrganizationPersonView {
  name: string
  profile: PersonView
}
/** A workspace as an organization owner sees it. */
export interface OrganizationWorkspaceView {
  name: string
  displayName: string
  state: WorkspaceState
  etag: string
  owners: OwnerView[]
}
/**
 * A workspace you are a member of, as your settings list it.
 * `owners` are who to ask for a change you cannot make (empty in a local deployment, which has no other people).
 */
export interface MemberWorkspaceView extends OrganizationWorkspaceView {
  /** Where the workspace opens. An archived one opens on its activity, the one page it keeps. */
  path: string
  /** Only an owner archives or restores the workspace. */
  role: WorkspaceRole
}
export interface AgentView {
  name: string
  displayName: string
  state: string
  etag: string
  createdBy: string
  creator: PersonView
  accessBlockers: string[]
  path: string
  settingsPath: string
}
export interface RegistrationView {
  name: string
  uid: string
  enabled: boolean
  etag: string
  expiration: string
}

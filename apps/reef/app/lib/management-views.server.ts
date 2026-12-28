import {
  AgentAccessBlocker,
  AgentState,
  type Agent,
  type AgentRegistration,
} from '@/generated/coral/management/v1/agent_pb'
import type { OrganizationMembership } from '@/generated/coral/management/v1/organization_membership_pb'
import {
  InviteMode,
  WorkspaceState,
  WorkspaceRole,
  type Workspace,
  type UserProfile,
} from '@/generated/coral/management/v1/workspace_pb'
import type {
  WorkspaceMembership,
  WorkspaceOwner,
} from '@/generated/coral/management/v1/membership_pb'
import {
  AuthoredToolDiagnosticCategory,
  type AuthoredToolDiagnostic,
} from '@/generated/coral/management/v1/authored_tool_pb'
import type { PrivateTool } from '@/generated/coral/management/v1/private_tool_pb'
import { timestampDate, type Timestamp } from '@bufbuild/protobuf/wkt'
import type { InviteModeView, MemberWorkspaceView } from '@/views/management/types'
import type { PrivateToolDetailView, ToolDiagnosticView } from '@/views/tools/types'
import { resourcePath } from './management.server'

export function inviteModeView(mode: InviteMode): InviteModeView {
  if (mode === InviteMode.CREDENTIAL_LINK) return 'credential_link'
  if (mode === InviteMode.IDENTITY_PROVIDER) return 'identity_provider'
  // InviteMode.NONE and any unspecified or newer invite mode offer no invitation action.
  return 'none'
}

/**
 * Whether Built-in Sign-in password changes are available for `membership`,
 * falling back to `inviteMode` when talking to a previous-release Coral
 * Instance that omits `canChangePassword` (ADR 0046).
 */
export function canChangePassword(
  membership: Pick<OrganizationMembership, 'canChangePassword' | 'inviteMode'> | null | undefined,
  fallbackInviteMode?: InviteMode,
): boolean {
  if (!membership) return false
  return (
    membership.canChangePassword ??
    (fallbackInviteMode ?? membership.inviteMode) === InviteMode.CREDENTIAL_LINK
  )
}

export function workspaceView(w: Workspace) {
  return {
    name: w.name,
    displayName: w.displayName,
    state: stateLabel(w.state),
    etag: w.etag,
    effectiveRole: roleLabel(w.effectiveRole),
    currentUser: w.currentUser,
    profile: profileView(w.currentUserProfile, w.currentUser),
    mcpEndpoint: w.mcpEndpoint,
    // Connect a client at `/mcp` where sign-in can pick the workspace; local
    // mode has no sign-in there, so it keeps the workspace URL.
    connectEndpoint: w.organizationMcpEndpoint || w.mcpEndpoint,
    path: resourcePath(w.name),
  }
}
/** A Workspace in the list of yours in the settings. */
export function memberWorkspaceView(w: Workspace, owners: WorkspaceOwner[]): MemberWorkspaceView {
  const state = stateLabel(w.state)
  const path = resourcePath(w.name)
  return {
    name: w.name,
    displayName: w.displayName,
    path: state === 'archived' ? `${path}/activity` : path,
    state,
    role: roleLabel(w.effectiveRole),
    etag: w.etag,
    owners: owners.map(ownerView),
  }
}
/** The fields the sidebar's Workspace tree needs. */
export function sidebarWorkspaceView(w: Workspace) {
  return {
    displayName: w.displayName,
    path: resourcePath(w.name),
    effectiveRole: roleLabel(w.effectiveRole),
    mcpEndpoint: w.mcpEndpoint,
    etag: w.etag,
    state: workspaceView(w).state,
  }
}
/** An agent's settings page; its own path is its activity. */
export function agentSettingsPath(name: string) {
  return `${resourcePath(name)}/settings`
}
export function agentView(a: Agent) {
  return {
    name: a.name,
    displayName: a.displayName,
    state: enumLabel(a.state, {
      [AgentState.ENABLED]: 'enabled',
      [AgentState.DISABLED]: 'disabled',
    }),
    etag: a.etag,
    createdBy: a.createdBy,
    creator: profileView(a.creatorProfile, a.createdBy),
    accessBlockers: a.accessBlockers.map((blocker) =>
      enumLabel(blocker, {
        [AgentAccessBlocker.WORKSPACE_ARCHIVED]: 'Workspace archived',
        [AgentAccessBlocker.AGENT_DISABLED]: 'Agent disabled',
        [AgentAccessBlocker.API_SUSPENDED]: 'API access suspended',
        [AgentAccessBlocker.EXPIRED]: 'Access expired',
      }),
    ),
    path: resourcePath(a.name),
    settingsPath: agentSettingsPath(a.name),
  }
}
export function membershipView(m: WorkspaceMembership) {
  return {
    name: m.name,
    user: m.user,
    profile: profileView(m.profile, m.user),
    role: roleLabel(m.role),
    enabled: m.enabled,
    etag: m.etag,
  }
}
export function ownerView(owner: WorkspaceOwner) {
  return {
    user: owner.user,
    profile: profileView(owner.profile, owner.user),
    enabled: owner.enabled,
  }
}

export function profileView(profile: UserProfile | undefined, user: string) {
  return {
    user,
    name: profile?.displayName ?? '',
    email: profile?.email ?? '',
    local: profile?.local ?? false,
  }
}

function roleLabel(role: WorkspaceRole) {
  return enumLabel(role, { [WorkspaceRole.OWNER]: 'owner', [WorkspaceRole.MEMBER]: 'member' })
}
function stateLabel(state: WorkspaceState) {
  return enumLabel(state, {
    [WorkspaceState.ACTIVE]: 'active',
    [WorkspaceState.ARCHIVED]: 'archived',
  })
}
// Keep wire enums server-only. A newer or unspecified classification must not
// fall through to an enabled state or an actionable role in browser view models.
function enumLabel<Label extends string>(
  value: number,
  labels: Partial<Record<number, Label>>,
): Label {
  const label = labels[value]
  if (label === undefined)
    throw new Response('Unrecognized management classification', { status: 503 })
  return label
}

export function registrationView(r: AgentRegistration) {
  return {
    name: r.name,
    uid: r.uid,
    enabled: r.enabled,
    etag: r.etag,
    expiration: isoTime(r.expireTime),
  }
}

/**
 * One Private Tool with its source and saved diagnostics: the current User's
 * own, or that of `agent`, an Agent's identifier.
 */
export function privateToolView(
  saved: PrivateTool,
  agent: string | null = null,
): PrivateToolDetailView {
  return {
    kind: 'private',
    agent,
    relativePath: saved.path,
    description: saved.description,
    declaration: saved.declaration,
    source: saved.source,
    diagnostics: saved.diagnostics.map(diagnosticView),
    diagnosticsTruncated: saved.diagnosticsTruncated,
    savedAt: isoTime(saved.updateTime),
  }
}
export function diagnosticView(d: AuthoredToolDiagnostic): ToolDiagnosticView {
  return {
    category: enumLabel(d.category, {
      [AuthoredToolDiagnosticCategory.ERROR]: 'error',
      [AuthoredToolDiagnosticCategory.WARNING]: 'warning',
      [AuthoredToolDiagnosticCategory.SUGGESTION]: 'suggestion',
      [AuthoredToolDiagnosticCategory.MESSAGE]: 'message',
    }) as ToolDiagnosticView['category'],
    code: Number(d.code),
    message: d.message,
    line: d.line === undefined ? null : Number(d.line),
    column: d.column === undefined ? null : Number(d.column),
  }
}
export function isoTime(time: Timestamp | undefined) {
  return time ? timestampDate(time).toISOString() : ''
}

import { Code, ConnectError } from '@connectrpc/connect'
import { data, redirect } from 'react-router'
import type { Route } from './+types/organization-members'
import {
  actionFailure,
  assertPeopleManagement,
  field,
  formContext,
  management,
  managementFailure,
  mutationForm,
  requestIdFor,
} from '@/lib/management.server'
import {
  type OrganizationMembership,
  OrganizationMembershipOrder,
  OrganizationRole,
} from '@/generated/coral/management/v1/organization_membership_pb'
import type { InviteMode } from '@/generated/coral/management/v1/workspace_pb'
import { OrganizationMembersPage } from '@/views/management/organization-members-page'
import type { InviteModeView, MemberState } from '@/views/management/types'
import { refusalMetadata } from '@/lib/error-info.server'
import { parseOrganizationMembersListParams } from '@/lib/management-list.server'
import { canChangePassword, inviteModeView, profileView } from '@/lib/management-views.server'
import {
  enabledPeople,
  organizationMember,
  organizationMemberships,
  organizationWorkspaces,
  soleOwnerWorkspaces,
} from '@/lib/organization.server'

export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

export async function loader({ request, context }: Route.LoaderArgs) {
  assertPeopleManagement(context)
  try {
    const all = management(context)
    const api = all.organizationMemberships
    const listParams = parseOrganizationMembersListParams(new URL(request.url))
    const [result, current, workspaces, allMemberships] = await Promise.all([
      api.listOrganizationMemberships({
        includeDirectoryStatus: true,
        pageToken: listParams.pageToken,
        orderBy: listParams.orderBy,
        role: listParams.role,
        state: listParams.state,
        query: listParams.query,
      }),
      api.getCurrentOrganizationMembership({}),
      organizationWorkspaces(all),
      organizationMemberships(all),
    ])
    const candidates = enabledPeople(allMemberships)
    const enabledOwners = allMemberships.filter(
      (m) => m.enabled && m.role === OrganizationRole.OWNER,
    )
    const soleEnabledOwner = enabledOwners.length === 1 ? enabledOwners[0]!.name : null
    const soleOwner = soleOwnerWorkspaces(workspaces)
    const inviteMode = inviteModeView(result.inviteMode)
    return data({
      inviteMode,
      canChangeEmail: result.canChangeEmail,
      canResendInvitation: result.canResendInvitation,
      memberships: result.memberships.map((m) => {
        const profile = memberProfile(m)
        const isLastEnabledOwner = soleEnabledOwner === m.name
        return {
          name: m.name,
          etag: m.etag,
          profile,
          role: organizationRoleLabel(m.role),
          state: organizationMemberState(
            m,
            inviteMode,
            result.inviteMode,
            result.canResendInvitation,
          ),
          upstreamDisabled: m.upstreamDisabled ?? false,
          canMakeCredentialLink: canMakeCredentialLink(m, inviteMode),
          // Fall back to response-level canChangeEmail / last-enabled-Owner logic for
          // a previous-release Coral Instance that omits per-membership flags (ADR 0046).
          canChangeEmail: m.canChangeEmail ?? result.canChangeEmail,
          canRemove: m.canRemove ?? !isLastEnabledOwner,
          isLastEnabledOwner,
          hasSignInCredential: m.hasSignInCredential,
          soleOwnerOf: soleOwner.get(profile.user) ?? [],
        }
      }),
      candidates,
      currentUser: memberProfile(current).user,
      nextPage: result.nextPageToken,
      list: {
        ...listParams.view,
        // Unset when talking to a previous-release Coral Instance during a rolling upgrade (ADR 0046).
        serverApplied: result.appliedOrder !== OrganizationMembershipOrder.UNSPECIFIED,
      },
      form: formContext(context),
    })
  } catch (error) {
    managementFailure(error)
  }
}

function organizationRoleLabel(role: OrganizationRole): 'Owner' | 'Member' | 'Unknown' {
  if (role === OrganizationRole.OWNER) return 'Owner'
  if (role === OrganizationRole.MEMBER) return 'Member'
  return 'Unknown'
}

function organizationMemberState(
  membership: OrganizationMembership,
  inviteMode: InviteModeView,
  rawInviteMode: InviteMode,
  canResendInvitation: boolean,
): MemberState {
  if (!membership.enabled) return 'Disabled'
  if (canChangePassword(membership, rawInviteMode) || inviteMode === 'credential_link') {
    if (membership.hasSignInCredential === false) {
      return inviteMode === 'credential_link' ? 'Invited' : 'Not joined'
    }
    return 'Enabled'
  }
  if (
    inviteMode === 'identity_provider' &&
    membership.hasUserIdentifier === false &&
    !membership.activeInDirectory
  )
    return canResendInvitation ? 'Invited' : 'Not joined'
  if (inviteMode === 'none' && membership.hasUserIdentifier === false) return 'Not joined'
  return 'Enabled'
}

function canMakeCredentialLink(
  membership: OrganizationMembership,
  inviteMode: InviteModeView,
): boolean {
  // Fall back to the legacy inviteMode heuristic for a previous-release Coral Instance (ADR 0046).
  if (membership.canMakeCredentialLink !== undefined) return membership.canMakeCredentialLink
  if (inviteMode === 'credential_link') return membership.hasUserIdentifier !== true
  return membership.hasSignInCredential === true && membership.hasUserIdentifier === false
}

function memberProfile(membership: OrganizationMembership) {
  const profile = membership.profile
  if (!profile?.user) throw new Response('Missing organization member profile', { status: 503 })
  return profileView(profile, profile.user)
}

const MEMBERSHIP_NAME = /^organizationMemberships\/[^/]+$/

const failurePrefix: Record<string, string> = {
  inviteOrganizationMember: "Couldn't invite this person. ",
  resendOrganizationMemberInvitation: "Couldn't resend this invitation. ",
  makeCredentialLink: "Couldn't create a new sign-in link. ",
  changeOrganizationMemberEmail: "Couldn't change this person's email. ",
  setOrganizationMemberRole: "Couldn't change this person's role. ",
  removeOrganizationMember: "Couldn't remove this member. ",
}

function organizationMembershipRole(value: string): OrganizationRole {
  switch (value) {
    case 'owner':
      return OrganizationRole.OWNER
    case 'member':
      return OrganizationRole.MEMBER
    default:
      throw new Response('Choose a valid organization role.', { status: 400 })
  }
}

export async function action({ request, context }: Route.ActionArgs) {
  assertPeopleManagement(context)
  const form = await mutationForm(request, context)
  const intent = field(form, 'intent')
  if (!Object.hasOwn(failurePrefix, intent)) throw new Response('Invalid action', { status: 400 })
  const addMember = intent === 'inviteOrganizationMember' && form.get('mode') === 'add'
  const all = management(context)
  const api = all.organizationMemberships
  try {
    if (intent === 'inviteOrganizationMember') {
      const email = field(form, 'email', 320).trim()
      if (!email) throw new Response('Invalid form', { status: 400 })
      const requestId = requestIdFor(field(form, 'requestId'), email.toLowerCase())
      const created = await api.inviteOrganizationMember({ email, requestId })
      return data({
        error: null,
        credential: created.credentialLink ?? null,
        message: addMember ? 'Member added.' : 'Member invited.',
      })
    }
    const name = field(form, 'name')
    if (!MEMBERSHIP_NAME.test(name)) throw new Response('Invalid target', { status: 400 })
    if (intent === 'resendOrganizationMemberInvitation') {
      const requestId = field(form, 'requestId')
      if (!requestId) throw new Response('Invalid form', { status: 400 })
      await api.resendOrganizationMemberInvitation({ name, requestId })
      return data({ error: null, message: 'Invitation resent.' })
    }
    if (intent === 'makeCredentialLink') {
      const requestId = field(form, 'requestId')
      if (!requestId) throw new Response('Invalid form', { status: 400 })
      const issued = await api.makeCredentialLink({ name, requestId })
      return data({ error: null, credential: issued.credentialLink || null })
    }
    const etag = field(form, 'etag')
    if (intent === 'changeOrganizationMemberEmail') {
      const email = field(form, 'email', 320).trim()
      if (!etag || !email) throw new Response('Invalid form', { status: 400 })
      await api.changeEmail({ name, etag, email })
      return data({ error: null, message: 'Email changed.' })
    }
    if (intent === 'setOrganizationMemberRole') {
      const role = organizationMembershipRole(field(form, 'role'))
      const current =
        role === OrganizationRole.MEMBER ? await api.getCurrentOrganizationMembership({}) : null
      await api.setOrganizationMembershipRole({ name, etag, role })
      if (current?.name === name) return redirect('/')
      return data({ error: null, message: 'Organization role changed.' })
    }
    // The person who takes over the workspaces this member alone owns, if any.
    const transferTo = form.has('transferTo') ? field(form, 'transferTo') : ''
    if (transferTo && !MEMBERSHIP_NAME.test(transferTo))
      throw new Response('Invalid target', { status: 400 })
    await api.deleteOrganizationMembership({ name, etag, transferTo })
    return data({
      error: null,
      message: 'This person no longer has access to your organization.',
    })
  } catch (error) {
    // During a rolling upgrade from v1.17, an older Coral Instance does not
    // serve MakeCredentialLink or ChangeEmail yet (#3803, ADR 0046).
    if (
      error instanceof ConnectError &&
      error.code === Code.Unimplemented &&
      (intent === 'makeCredentialLink' || intent === 'changeOrganizationMemberEmail')
    )
      return data(
        { error: 'An update is in progress. Try again in a few moments.' },
        { status: 501 },
      )
    if (error instanceof ConnectError && error.rawMessage === 'EMAIL_HELD') {
      const { membership } = refusalMetadata(error)
      const holder =
        membership && MEMBERSHIP_NAME.test(membership)
          ? await organizationMember(all, membership).catch(() => null)
          : null
      return data(
        {
          error: holder?.name
            ? `${holder.name} already uses this email. Enter a different one.`
            : 'Another member already uses this email. Enter a different one.',
        },
        { status: 409 },
      )
    }
    return actionFailure(error, addMember ? "Couldn't add this person. " : failurePrefix[intent])
  }
}

export default function OrganizationMembersRoute({ loaderData }: Route.ComponentProps) {
  return <OrganizationMembersPage {...loaderData} />
}

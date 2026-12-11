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
  privateHeaders,
  requestIdFor,
} from '@/lib/management.server'
import {
  type OrganizationMembership,
  OrganizationRole,
} from '@/generated/coral/management/v1/organization_membership_pb'
import { OrganizationMembersPage } from '@/views/management/organization-members-page'
import type { InviteModeView, MemberState } from '@/views/management/types'
import { refusalMetadata } from '@/lib/error-info.server'
import { inviteModeView, profileView } from '@/lib/management-views.server'
import {
  enabledOrganizationPeople,
  organizationMember,
  organizationWorkspaces,
  soleOwnerWorkspaces,
} from '@/lib/organization.server'

export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

export async function loader({ request, context }: Route.LoaderArgs) {
  assertPeopleManagement(context)
  try {
    const all = management(context)
    const api = all.organizationMemberships
    const [result, current, workspaces, candidates] = await Promise.all([
      api.listOrganizationMemberships({
        pageToken: new URL(request.url).searchParams.get('page') ?? '',
      }),
      api.getCurrentOrganizationMembership({}),
      organizationWorkspaces(all),
      enabledOrganizationPeople(all),
    ])
    const soleOwner = soleOwnerWorkspaces(workspaces)
    const inviteMode = inviteModeView(result.inviteMode)
    return data(
      {
        inviteMode,
        canChangeEmail: result.canChangeEmail,
        canResendInvitation: result.canResendInvitation,
        memberships: result.memberships.map((m) => {
          const profile = memberProfile(m)
          return {
            name: m.name,
            etag: m.etag,
            profile,
            role: organizationRoleLabel(m.role),
            state: organizationMemberState(m, inviteMode),
            upstreamDisabled: m.upstreamDisabled ?? false,
            canMakeCredentialLink: canMakeCredentialLink(m, inviteMode),
            hasSignInCredential: m.hasSignInCredential === true,
            soleOwnerOf: soleOwner.get(profile.user) ?? [],
          }
        }),
        candidates,
        currentUser: memberProfile(current).user,
        nextPage: result.nextPageToken,
        form: formContext(context),
      },
      { headers: privateHeaders },
    )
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
): MemberState {
  if (!membership.enabled) return 'Disabled'
  if (inviteMode === 'credential_link' && membership.hasSignInCredential === false) return 'Invited'
  if (inviteMode === 'identity_provider' && membership.hasUserIdentifier === false) return 'Invited'
  if (inviteMode === 'none' && membership.hasUserIdentifier === false) return 'Not joined'
  return 'Enabled'
}

function canMakeCredentialLink(
  membership: OrganizationMembership,
  inviteMode: InviteModeView,
): boolean {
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
  inviteOrganizationMember: 'Coral could not invite this person. ',
  resendOrganizationMemberInvitation: 'Coral could not resend this invitation. ',
  makeCredentialLink: 'Coral could not make a new link. ',
  changeOrganizationMemberEmail: "Coral could not change this person's email. ",
  setOrganizationMemberRole: "Coral could not change this person's role. ",
  removeOrganizationMember: 'Coral cannot remove this organization membership. ',
}

function organizationMembershipRole(value: string): OrganizationRole {
  switch (value) {
    case 'owner':
      return OrganizationRole.OWNER
    case 'member':
      return OrganizationRole.MEMBER
    default:
      throw new Response('Invalid Organization Membership role', {
        status: 400,
        headers: privateHeaders,
      })
  }
}

export async function action({ request, context }: Route.ActionArgs) {
  assertPeopleManagement(context)
  const form = await mutationForm(request, context)
  const intent = field(form, 'intent')
  if (!Object.hasOwn(failurePrefix, intent))
    throw new Response('Invalid action', { status: 400, headers: privateHeaders })
  const all = management(context)
  const api = all.organizationMemberships
  try {
    if (intent === 'inviteOrganizationMember') {
      const email = field(form, 'email', 320).trim()
      if (!email) throw new Response('Invalid form', { status: 400, headers: privateHeaders })
      const requestId = requestIdFor(field(form, 'requestId'), email.toLowerCase())
      const created = await api.inviteOrganizationMember({ email, requestId })
      return data(
        {
          error: null,
          credential: created.credentialLink ?? null,
          message: 'Member invited.',
        },
        { headers: privateHeaders },
      )
    }
    const name = field(form, 'name')
    if (!MEMBERSHIP_NAME.test(name))
      throw new Response('Invalid target', { status: 400, headers: privateHeaders })
    if (intent === 'resendOrganizationMemberInvitation') {
      const requestId = field(form, 'requestId')
      if (!requestId) throw new Response('Invalid form', { status: 400, headers: privateHeaders })
      await api.resendOrganizationMemberInvitation({ name, requestId })
      return data(
        { error: null, credential: null, message: 'Invitation resent.' },
        { headers: privateHeaders },
      )
    }
    if (intent === 'makeCredentialLink') {
      const requestId = field(form, 'requestId')
      if (!requestId) throw new Response('Invalid form', { status: 400, headers: privateHeaders })
      const issued = await api.makeCredentialLink({ name, requestId })
      return data(
        {
          error: null,
          credential: issued.credentialLink || null,
          message: 'New link created.',
        },
        { headers: privateHeaders },
      )
    }
    const etag = field(form, 'etag')
    if (intent === 'changeOrganizationMemberEmail') {
      const email = field(form, 'email', 320).trim()
      if (!etag || !email)
        throw new Response('Invalid form', { status: 400, headers: privateHeaders })
      await api.changeEmail({ name, etag, email })
      return data(
        { error: null, credential: null, message: 'Email changed.' },
        { headers: privateHeaders },
      )
    }
    if (intent === 'setOrganizationMemberRole') {
      const role = organizationMembershipRole(field(form, 'role'))
      const current =
        role === OrganizationRole.MEMBER ? await api.getCurrentOrganizationMembership({}) : null
      await api.setOrganizationMembershipRole({ name, etag, role })
      if (current?.name === name) return redirect('/', { headers: privateHeaders })
      return data(
        { error: null, credential: null, message: 'Organization role changed.' },
        { headers: privateHeaders },
      )
    }
    // The person who takes over the workspaces this member alone owns, if any.
    const transferTo = form.has('transferTo') ? field(form, 'transferTo') : ''
    if (transferTo && !MEMBERSHIP_NAME.test(transferTo))
      throw new Response('Invalid target', { status: 400, headers: privateHeaders })
    await api.deleteOrganizationMembership({ name, etag, transferTo })
    return data(
      {
        error: null,
        credential: null,
        message: 'This person no longer has access to your organization.',
      },
      { headers: privateHeaders },
    )
  } catch (error) {
    // During a rolling upgrade, an older Coral Instance does not serve the new
    // people management methods yet (ADR 0046).
    if (error instanceof ConnectError && error.code === Code.Unimplemented)
      return data(
        {
          error: 'Wait for the Coral upgrade to finish. Then try again.',
          credential: null,
        },
        { status: 501, headers: privateHeaders },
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
            ? `${holder.name} already uses this email address. Enter a different email address.`
            : 'Another member already uses this email address. Enter a different email address.',
          credential: null,
        },
        { status: 409, headers: privateHeaders },
      )
    }
    return actionFailure(error, failurePrefix[intent])
  }
}

export default function OrganizationMembersRoute({ loaderData }: Route.ComponentProps) {
  return <OrganizationMembersPage {...loaderData} />
}

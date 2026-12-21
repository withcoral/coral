import { Code, ConnectError } from '@connectrpc/connect'
import { data, redirect, useLocation, useNavigation } from 'react-router'
import type { Route } from './+types/workspace-members'
import {
  actionFailure,
  assertPeopleManagement,
  collectPages,
  coralErrorStatus,
  failureReason,
  field,
  formContext,
  management,
  type ManagementApi,
  managementFailure,
  membershipRole,
  mutationForm,
  workspaceName,
  requestIdFor,
} from '@/lib/management.server'
import { WorkspaceMembershipOrder } from '@/generated/coral/management/v1/membership_pb'
import {
  type OrganizationMembership,
  OrganizationRole,
} from '@/generated/coral/management/v1/organization_membership_pb'
import { parseWorkspaceMembersListParams } from '@/lib/management-list.server'
import { inviteModeView, membershipView, ownerView } from '@/lib/management-views.server'
import { enabledPeople, organizationMemberships } from '@/lib/organization.server'
import { authorizedWorkspace } from '@/lib/workspace-route.server'
import { WorkspaceMembersPage } from '@/views/management/workspace-members-page'
import { sendsOrganizationInvitation } from '@/views/management/types'

export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

export function shouldRevalidate() {
  return true
}

export async function loader({ request, context, params }: Route.LoaderArgs) {
  assertPeopleManagement(context)
  try {
    const {
      api,
      workspace: w,
      inviteMode,
      canResendInvitation,
    } = await authorizedWorkspace(context, params.workspace)
    const owner = w.effectiveRole === 'owner'
    const listParams = parseWorkspaceMembersListParams(new URL(request.url))
    const [members, owners, own, directory] = await Promise.all([
      owner
        ? api.memberships.listWorkspaceMemberships({
            parent: w.name,
            pageToken: listParams.membersToken,
            orderBy: listParams.orderBy,
            role: listParams.role,
            query: listParams.query,
          })
        : null,
      api.memberships.listWorkspaceOwners({
        parent: w.name,
        pageToken: listParams.ownersToken,
        orderBy: listParams.orderBy,
        query: listParams.query,
      }),
      owner
        ? null
        : api.memberships.getWorkspaceMembership({
            name: `${w.name}/memberships/${w.currentUser.slice('users/'.length)}`,
          }),
      owner ? directoryFor(api, w.name) : null,
    ])
    const appliedOrder = owner ? members?.appliedOrder : owners.appliedOrder
    return data({
      workspace: w,
      inviteMode,
      canResendInvitation,
      memberships: members?.memberships.map(membershipView) ?? [],
      owners: owners.owners.map(ownerView),
      ownMembership: own ? membershipView(own) : null,
      nextMembers: members?.nextPageToken ?? '',
      nextOwners: owners.nextPageToken,
      candidates: directory?.candidates ?? null,
      // Only an organization that invites through its identity provider offers
      // to invite someone from outside it.
      organizationEmails: inviteMode === 'identity_provider' ? (directory?.emails ?? null) : null,
      disabledEmails: directory?.disabled ?? null,
      list: {
        ...listParams.view,
        serverApplied:
          appliedOrder !== undefined && appliedOrder !== WorkspaceMembershipOrder.UNSPECIFIED,
      },
      form: formContext(context),
    })
  } catch (error) {
    managementFailure(error)
  }
}

export async function action({ request, context, params }: Route.ActionArgs) {
  assertPeopleManagement(context)
  const form = await mutationForm(request, context)
  const api = management(context)
  const name = workspaceName(params.workspace)
  const intent = field(form, 'intent')
  try {
    switch (intent) {
      case 'addMember': {
        const role = membershipRole(field(form, 'role'))
        const requestId = field(form, 'requestId')
        const fields = form.getAll('email')
        const inviteFields = form.getAll('invite')
        if (
          fields.length === 0 ||
          [...fields, ...inviteFields].some((e) => typeof e !== 'string' || e.length > 320)
        )
          throw new Response('Invalid form', { status: 400 })
        // One person per email, whatever its case, as Coral matches emails.
        const emails = (fields as string[]).filter(
          (e, i, all) => all.findIndex((f) => sameEmail(f, e)) === i,
        )
        // The people to invite to the organization first. Each is also someone to add.
        const invites = new Set((inviteFields as string[]).map((e) => e.toLowerCase()))
        if ([...invites].some((i) => !emails.some((e) => sameEmail(e, i))))
          throw new Response('Invalid form', { status: 400 })
        const addMember = form.get('mode') === 'add'
        const added: string[] = []
        const refused: { email: string; status: number; message: string; notFound: boolean }[] = []
        for (const email of emails) {
          if (invites.has(email.toLowerCase())) {
            try {
              await api.organizationMemberships.inviteOrganizationMember({
                email,
                // Apart from the add's key, so the invite and the add each run once.
                requestId: requestIdFor(requestId, `invite\0${email.toLowerCase()}`),
              })
            } catch (error) {
              // Someone else invited them meanwhile, or this invite already ran: add them.
              if (!alreadyInvited(error)) {
                const [status, message] = failureReason(
                  error,
                  addMember ? ADD_FAILED : INVITE_FAILED,
                )
                refused.push({ email, status, message, notFound: false })
                continue
              }
            }
          }
          try {
            const person = await api.memberships.createWorkspaceMembership({
              parent: name,
              email,
              role,
              requestId: emails.length === 1 ? requestId : requestIdFor(requestId, email),
            })
            added.push(person.profile?.displayName || person.profile?.email || 'Person')
          } catch (error) {
            const [status, message] = failureReason(error, ADD_FAILED, ADD_NOT_FOUND)
            const notFound = error instanceof ConnectError && error.code === Code.NotFound
            refused.push({ email, status, message, notFound })
          }
        }
        // Coral says NotFound both for a person it cannot find and for a
        // workspace you can no longer reach, so only a workspace you still
        // reach makes NotFound a missing person.
        const currentWorkspace = refused.some((r) => r.notFound)
          ? await reachableWorkspace(api, name)
          : null
        const missing = currentWorkspace
          ? refused.filter((r) => r.notFound).map((r) => r.email)
          : []
        // People Coral cannot find are a warning: nothing failed, and the dialog
        // marks them for you to fix or remove.
        if (refused.length > 0 && missing.length === refused.length)
          return data({
            error: await notFoundWarning(
              api,
              added,
              missing,
              currentWorkspace?.canResendInvitation,
            ),
            warning: true,
            refused: missing,
            notFound: missing,
          })
        if (refused.length === 0)
          return data({
            error: null,
            message:
              added.length === 1
                ? `${added[0]} added to the workspace.`
                : `${added.length} people added to the workspace.`,
          })
        return data(
          {
            error:
              emails.length === 1
                ? refused[0].message
                : [
                    added.length > 0 && `Coral added ${added.join(', ')}.`,
                    ...refused.map((r) => `${r.email}: ${r.message}`),
                  ]
                    .filter(Boolean)
                    .join(' '),
            refused: refused.map((r) => r.email),
            notFound: missing,
          },
          { status: refused[0].status },
        )
      }
      case 'membership':
      case 'leave': {
        const target = field(form, 'name')
        if (
          !target.startsWith(`${name}/memberships/`) ||
          target.slice(`${name}/memberships/`.length).includes('/')
        )
          throw new Response('Invalid target', { status: 400 })
        if (intent === 'leave' || field(form, 'operation') === 'remove') {
          await api.memberships.deleteWorkspaceMembership({
            name: target,
            etag: field(form, 'etag'),
          })
          try {
            await api.workspaces.getWorkspace({ name })
          } catch (error) {
            if (error instanceof ConnectError && error.code === Code.NotFound) return redirect('/')
            throw error
          }
          return data({
            error: null,
            message: 'Removed from the workspace.',
          })
        }
        await api.memberships.updateWorkspaceMembership({
          membership: {
            name: target,
            role: membershipRole(field(form, 'role')),
            etag: field(form, 'etag'),
          },
          updateMask: { paths: ['role'] },
        })
        return data({
          error: null,
          message: 'Workspace role changed.',
        })
      }
      default:
        throw new Response('Invalid action', { status: 400 })
    }
  } catch (error) {
    const failures: Record<string, string> = {
      addMember: ADD_FAILED,
      membership: "Coral could not change this person's access. ",
      leave: 'Coral could not remove you from the workspace. ',
    }
    return actionFailure(
      error,
      failures[intent],
      intent === 'addMember' ? ADD_NOT_FOUND : undefined,
    )
  }
}

const ADD_FAILED = 'Coral could not add this person. '
const INVITE_FAILED = 'Coral could not invite this person. '
const ADD_NOT_FOUND =
  'Coral cannot find this person or workspace. Check the email address. Check that you can access the workspace.'

/**
 * What an organization owner adds people from: the people they can pick,
 * enabled organization members with an email who are not designated members
 * on any page of the workspace, the email of every organization member, so
 * that any other email is someone to invite, and the email of every disabled
 * member, whom Coral cannot add. Only organization owners can
 * list the organization, so other workspace owners get null and type an email
 * instead.
 */
async function directoryFor(api: ManagementApi, workspace: string) {
  let memberships
  try {
    memberships = await organizationMemberships(api)
  } catch (error) {
    if (error instanceof ConnectError && error.code === Code.PermissionDenied) return null
    throw error
  }
  const members = await memberUsers(api, workspace)
  return {
    candidates: enabledPeople(memberships)
      .map((p) => p.profile)
      .filter((p) => p.email && !members.has(p.user)),
    emails: memberships.map((m) => m.profile?.email ?? '').filter(Boolean),
    disabled: memberships
      .filter((m) => !m.enabled)
      .map((m) => m.profile?.email ?? '')
      .filter(Boolean),
  }
}

/** An invite that Coral refuses because the person is already invited, or because it already ran. */
function alreadyInvited(error: unknown) {
  return (
    error instanceof ConnectError &&
    ((error.code === Code.AlreadyExists && error.rawMessage === 'EMAIL_HELD') ||
      (error.code === Code.FailedPrecondition && error.rawMessage === 'REQUEST_ALREADY_APPLIED'))
  )
}

/**
 * Returns the workspace while you can still reach it, or null. When Coral cannot
 * say, the refusals stay errors, which keep the people for a retry.
 */
async function reachableWorkspace(api: ManagementApi, workspace: string) {
  try {
    return await api.workspaces.getWorkspace({ name: workspace })
  } catch (error) {
    if (error instanceof ConnectError) return null
    throw error
  }
}

/**
 * Says which people Coral cannot find in the organization, and how to add
 * someone new, which depends on your organization role and how the
 * organization invites people. An organization owner also learns which of
 * them an external directory disabled, as inviting them does not help.
 */
async function notFoundWarning(
  api: ManagementApi,
  added: string[],
  missing: string[],
  canResendInvitation: boolean | undefined,
) {
  const current = await optionalRead(() =>
    api.organizationMemberships.getCurrentOrganizationMembership({}),
  )
  // Null when Reef cannot tell who is disabled, so no one is told to invite them.
  const disabled =
    current?.role === OrganizationRole.OWNER
      ? await optionalRead(() => disabledAmong(api, missing))
      : []
  const outside = missing.filter((e) => !disabled?.some((d) => sameEmail(d.email, e)))
  return [
    added.length > 0 && `Coral added ${added.join(', ')}.`,
    disabled &&
      disabled.length > 0 &&
      (disabled.length === 1
        ? `An external directory lists ${disabled[0].name} as disabled. You cannot add them.`
        : `An external directory lists ${disabled.length} people as disabled. You cannot add them.`),
    outside.length > 0 &&
      (outside.length === 1
        ? `${outside[0]} is not in your organization. Check the email.`
        : `${outside.length} people are not in your organization. Check their emails.`),
    outside.length > 0 && current && disabled && addSomeoneNew(current, canResendInvitation),
  ]
    .filter(Boolean)
    .join(' ')
}

/**
 * Reads what only refines the warning, which stands without it: null when the
 * read fails. A defect in Reef is logged.
 */
async function optionalRead<T>(read: () => Promise<T>): Promise<T | null> {
  try {
    return await read()
  } catch (error) {
    coralErrorStatus(error, { logDefect: 'Unexpected failure in a Reef action:' })
    return null
  }
}

/** The disabled organization members among these emails, by name. */
async function disabledAmong(api: ManagementApi, emails: string[]) {
  return (await organizationMemberships(api)).flatMap(({ enabled, profile }) =>
    !enabled && profile?.email && emails.some((e) => sameEmail(e, profile.email))
      ? [{ email: profile.email, name: profile.displayName || profile.email }]
      : [],
  )
}

function addSomeoneNew(current: OrganizationMembership, canResendInvitation: boolean | undefined) {
  const inviteMode = inviteModeView(current.inviteMode)
  if (inviteMode === 'none') return 'To add someone new, ask them to sign in to Coral first.'
  // An older Coral Instance leaves `canResendInvitation` unset (`undefined`), keeping
  // the previous release's invite wording during a rolling upgrade (ADR 0046).
  const verb = sendsOrganizationInvitation(inviteMode, canResendInvitation ?? true)
    ? 'invite'
    : 'add'
  if (current.role === OrganizationRole.OWNER)
    return `To add someone new, ${verb} them to your organization first.`
  return `To add someone new, ask an organization owner to ${verb} them.`
}

const sameEmail = (a: string, b: string) => a.toLowerCase() === b.toLowerCase()

async function memberUsers(api: ManagementApi, workspace: string) {
  const memberships = await collectPages(
    (pageToken) => api.memberships.listWorkspaceMemberships({ parent: workspace, pageToken }),
    (page) => page.memberships,
  )
  return new Set(memberships.map((m) => m.user))
}

export default function WorkspaceMembersRoute({ loaderData, actionData }: Route.ComponentProps) {
  return (
    <WorkspaceMembersPage
      key={useLocation().key}
      {...loaderData}
      result={actionData}
      pending={useNavigation().state !== 'idle'}
    />
  )
}

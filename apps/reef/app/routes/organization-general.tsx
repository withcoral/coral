import { Code, ConnectError } from '@connectrpc/connect'
import { data, redirect } from 'react-router'
import type { Route } from './+types/organization-general'
import { markAuthResponsePrivate } from '@/auth/response.server'
import { appendSignOutCookies } from '@/auth/sign-out.server'
import { OrganizationRole } from '@/generated/coral/management/v1/organization_membership_pb'
import {
  actionFailure,
  field,
  formContext,
  management,
  managementFailure,
  mutationForm,
  privateHeaders,
} from '@/lib/management.server'
import { runtimeConfigContext } from '@/lib/runtime-config.server'
import { routePath } from '@/routing/routemap'
import { OrganizationGeneralPage } from '@/views/cloud/organization-general-page'

export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

export async function loader({ context }: Route.LoaderArgs) {
  try {
    const api = management(context)
    const [edition, membership] = await Promise.all([
      api.editions.getEdition({}),
      api.organizationMemberships.getCurrentOrganizationMembership({}),
    ])
    if (!edition.cloudManaged) {
      throw new Response('Not found', { status: 404, headers: privateHeaders })
    }
    if (membership.role !== OrganizationRole.OWNER) {
      throw new Response('You do not have permission for this action.', {
        status: 403,
        headers: privateHeaders,
      })
    }
    return data(
      {
        organizationName: edition.organizationName,
        form: formContext(context),
      },
      { headers: privateHeaders },
    )
  } catch (error) {
    managementFailure(error)
  }
}

export async function action({ request, context }: Route.ActionArgs) {
  const form = await mutationForm(request, context)
  if (field(form, 'intent', 64) !== 'deleteOrganization') {
    throw new Response('Invalid action', { status: 400, headers: privateHeaders })
  }
  const confirmName = field(form, 'confirmName', 256).trim()
  if (!confirmName) {
    return data(
      { error: 'Enter the exact organization name to confirm deletion.', credential: null },
      { status: 400, headers: privateHeaders },
    )
  }

  try {
    await management(context).cloud.deleteCloudOrganization({ confirmName })
  } catch (error) {
    if (error instanceof ConnectError && error.code === Code.Unimplemented) {
      return data(
        { error: 'Wait for the Coral upgrade to finish. Then try again.', credential: null },
        { status: 501, headers: privateHeaders },
      )
    }
    return actionFailure(error, 'Coral could not delete this organization. ')
  }

  const runtimeConfig = context.get(runtimeConfigContext)
  const headers = new Headers(privateHeaders)
  headers.set('Referrer-Policy', 'no-referrer')

  if (runtimeConfig.auth.mode === 'required') {
    await appendSignOutCookies(headers, request, runtimeConfig.auth)
  }

  const destination = runtimeConfig.consoleUrl
    ? `${runtimeConfig.consoleUrl}/organizations`
    : `${routePath('login')}?signedOut=1`
  return markAuthResponsePrivate(redirect(destination, { headers }))
}

export default function OrganizationGeneralRoute({ loaderData, actionData }: Route.ComponentProps) {
  return (
    <OrganizationGeneralPage
      organizationName={loaderData.organizationName}
      form={loaderData.form}
      error={actionData?.error ?? undefined}
    />
  )
}

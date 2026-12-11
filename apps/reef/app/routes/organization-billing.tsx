import { Code, ConnectError } from '@connectrpc/connect'
import { data, redirect, useNavigation } from 'react-router'
import type { Route } from './+types/organization-billing'
import { settingsPath } from '@/components/settings/settings-nav'
import { CloudPlan } from '@/generated/coral/management/v1/cloud_pb'
import {
  actionFailure,
  field,
  formContext,
  management,
  managementFailure,
  mutationForm,
  privateHeaders,
} from '@/lib/management.server'
import { cloudBillingView } from '@/lib/cloud.server'
import { runtimeConfigContext } from '@/lib/runtime-config.server'
import { BillingPage } from '@/views/cloud/billing-page'
import { type CloudPlanId, minSpendLimitDollars, parseSpendLimitCents } from '@/views/cloud/types'

export { ManagementErrorBoundary as ErrorBoundary } from '@/views/management/management-error'

export function shouldRevalidate() {
  return true
}

function cloudActionFailure(error: unknown, prefix: string) {
  if (error instanceof ConnectError && error.code === Code.Unimplemented) {
    return data(
      { error: 'Wait for the Coral upgrade to finish. Then try again.', credential: null },
      { status: 501, headers: privateHeaders },
    )
  }
  return actionFailure(error, prefix)
}

export async function loader({ context }: Route.LoaderArgs) {
  const api = management(context)
  try {
    const billing = await api.cloud.getCloudBilling({})
    return data(
      {
        view: cloudBillingView(billing),
        form: formContext(context),
      },
      { headers: privateHeaders },
    )
  } catch (error) {
    if (error instanceof ConnectError && error.code === Code.Unimplemented) {
      const edition = await api.editions.getEdition({}).catch(() => null)
      if (edition?.cloudManaged) {
        throw new Response('Wait for the Coral upgrade to finish. Then try again.', {
          status: 503,
          headers: privateHeaders,
        })
      }
      throw new Response('This item does not exist.', { status: 404, headers: privateHeaders })
    }
    managementFailure(error)
  }
}

export async function action({ request, context }: Route.ActionArgs) {
  const form = await mutationForm(request, context)
  const intent = field(form, 'intent', 64)
  const api = management(context).cloud

  if (intent === 'switchPlan') {
    const target = field(form, 'plan', 32)
    if (target !== 'team' && target !== 'enterprise') {
      throw new Response('Invalid form', { status: 400, headers: privateHeaders })
    }
    try {
      const updated = await api.switchCloudPlan({
        plan: target === 'enterprise' ? CloudPlan.ENTERPRISE : CloudPlan.TEAM,
      })
      const view = cloudBillingView(updated)
      const message =
        target === 'enterprise'
          ? 'Updated plan to Enterprise.'
          : view.scheduledPlan === 'team'
            ? 'Scheduled switch to Team at the end of this billing period.'
            : 'Updated plan to Team.'
      return data({ error: null, credential: null, message }, { headers: privateHeaders })
    } catch (error) {
      return cloudActionFailure(error, 'Coral could not change your plan. ')
    }
  }

  if (intent === 'setSpendLimit') {
    const mode = field(form, 'limitMode', 16)
    if (mode !== 'set' && mode !== 'clear') {
      throw new Response('Invalid form', { status: 400, headers: privateHeaders })
    }
    try {
      if (mode === 'clear') {
        await api.setCloudSpendLimit({})
        return data(
          { error: null, credential: null, message: 'Removed monthly spend limit.' },
          { headers: privateHeaders },
        )
      }
      const rawPlan = form.get('plan')
      const plan: CloudPlanId = rawPlan === 'enterprise' ? 'enterprise' : 'team'
      const cents = parseSpendLimitCents(field(form, 'dollars', 32), plan)
      if (cents === null) {
        return data(
          {
            error: `Enter a monthly spend limit of at least $${minSpendLimitDollars(plan)}.`,
            credential: null,
          },
          { status: 400, headers: privateHeaders },
        )
      }
      await api.setCloudSpendLimit({ monthlySpendLimitCents: cents })
      return data(
        { error: null, credential: null, message: 'Saved monthly spend limit.' },
        { headers: privateHeaders },
      )
    } catch (error) {
      return cloudActionFailure(error, 'Coral could not save your monthly spend limit. ')
    }
  }

  if (intent === 'openPortal') {
    const authConfig = context.get(runtimeConfigContext).auth
    const origin = new URL(authConfig.mode === 'required' ? authConfig.publicUrl : request.url)
      .origin
    const returnUrl = `${origin}${settingsPath.organizationBilling}`
    try {
      const { url } = await api.createCloudBillingPortalSession({ returnUrl })
      if (!url.startsWith('https://')) {
        throw new Response('Coral is not available.', { status: 503, headers: privateHeaders })
      }
      return redirect(url, {
        headers: { ...privateHeaders, 'Referrer-Policy': 'no-referrer' },
      })
    } catch (error) {
      return cloudActionFailure(error, 'Coral could not open Stripe billing. ')
    }
  }

  throw new Response('Invalid action', { status: 400, headers: privateHeaders })
}

export default function OrganizationBillingRoute({ loaderData, actionData }: Route.ComponentProps) {
  const navigation = useNavigation()
  return (
    <BillingPage
      view={loaderData.view}
      form={loaderData.form}
      result={actionData ?? undefined}
      pending={navigation.state !== 'idle'}
    />
  )
}

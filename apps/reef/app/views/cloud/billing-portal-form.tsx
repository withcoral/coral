import type { ComponentProps, ReactNode } from 'react'
import { Form } from 'react-router'
import { DocumentSubmitButton } from '@/components/document-submit-button'

export interface BillingPortalFormProps {
  csrf: string
  action?: string
  disabled?: boolean
  size?: ComponentProps<typeof DocumentSubmitButton>['size']
  children: ReactNode
}

export function BillingPortalForm({
  csrf,
  action,
  disabled,
  size,
  children,
}: BillingPortalFormProps) {
  return (
    <Form action={action} method="post" reloadDocument>
      <input name="csrf" type="hidden" value={csrf} />
      <input name="intent" type="hidden" value="openPortal" />
      <DocumentSubmitButton disabled={disabled} icon="ExternalLink" size={size} variant="secondary">
        {children}
      </DocumentSubmitButton>
    </Form>
  )
}

import { useId, useState } from 'react'
import { Form } from 'react-router'
import { CatalogToolbar } from '@/components/catalog'
import { DocumentSubmitButton } from '@/components/document-submit-button'
import type { FormContext } from '@/views/management/types'
import { Banner, Button, Card, Dialog, Inputs, Typography } from '@/wax/components'
import { PageLayout } from '@/wax/components/page-layout'
import { SettingsRemoval } from '@/wax/components/settings-layout'
import * as styles from './cloud.css'

export interface OrganizationGeneralPageProps {
  organizationName: string
  form: FormContext
  error?: string
}

/**
 * Managed Cloud Organization General settings (`/organization/general`).
 * Displays the Organization Name and the confirmation-gated Delete organization control.
 */
export function OrganizationGeneralPage({
  organizationName,
  form,
  error,
}: OrganizationGeneralPageProps) {
  const [dialogOpen, setDialogOpen] = useState(false)
  const [typedName, setTypedName] = useState('')
  const confirmId = useId()
  const confirmed = organizationName.length > 0 && typedName.trim() === organizationName

  return (
    <PageLayout breadcrumbs={[{ id: 'current', type: 'text', text: 'General' }]} titled compact>
      <CatalogToolbar title="General" />
      {error && <Banner variant="error">{error}</Banner>}

      <Card.Card
        title="Organization"
        description={`Your organization address identifier is ${organizationName}.`}
      />

      <SettingsRemoval
        title="Delete organization"
        description="Delete this organization, all workspaces, agents, credentials, and execution history. This cancels your subscription."
        action={
          <Dialog.Root
            open={dialogOpen}
            onOpenChange={(open) => {
              setDialogOpen(open)
              if (!open) setTypedName('')
            }}
          >
            <Dialog.Trigger render={<Button.Container variant="destructive" />}>
              <Button.Text>Delete organization</Button.Text>
            </Dialog.Trigger>
            {dialogOpen && (
              <Dialog.Portal>
                <Dialog.Backdrop />
                <Dialog.Popup>
                  <Dialog.Title>Delete organization</Dialog.Title>
                  <Dialog.Description>
                    Delete {organizationName} and all workspaces, agents, credentials, and execution
                    history. You cannot undo this.
                  </Dialog.Description>
                  <Form
                    method="post"
                    reloadDocument
                    onSubmit={(event) => {
                      if (!confirmed) event.preventDefault()
                    }}
                  >
                    <input type="hidden" name="csrf" value={form.csrf} />
                    <input type="hidden" name="intent" value="deleteOrganization" />
                    <div className={styles.dialogField}>
                      <Typography.BodySmallStrong as="label" htmlFor={confirmId}>
                        Type {organizationName} to confirm
                      </Typography.BodySmallStrong>
                      <Inputs.TextInput
                        autoComplete="off"
                        id={confirmId}
                        maxLength={256}
                        name="confirmName"
                        onChange={setTypedName}
                        required
                        value={typedName}
                      />
                    </div>
                    <div className={styles.dialogActions}>
                      <Button.TextButton
                        onClick={() => {
                          setDialogOpen(false)
                          setTypedName('')
                        }}
                        type="button"
                        variant="secondary"
                      >
                        Cancel
                      </Button.TextButton>
                      <DocumentSubmitButton disabled={!confirmed} variant="destructive">
                        Delete organization
                      </DocumentSubmitButton>
                    </div>
                  </Form>
                </Dialog.Popup>
              </Dialog.Portal>
            )}
          </Dialog.Root>
        }
      />
    </PageLayout>
  )
}

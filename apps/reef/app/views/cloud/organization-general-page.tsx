import { useId, useState } from 'react'
import { Form } from 'react-router'
import { DocumentSubmitButton } from '@/components/document-submit-button'
import { SettingsPage } from '@/components/settings/settings-page'
import type { FormContext } from '@/views/management/types'
import { Banner, Button, Dialog, Inputs, Typography } from '@/wax/components'
import { SettingsRemoval } from '@/wax/components/settings-layout'
import * as styles from './cloud.css'

export interface OrganizationGeneralPageProps {
  organizationName: string
  form: FormContext
  error?: string
}

/**
 * Managed Cloud Organization General settings (`/organization/general`).
 * Displays the confirmation-gated Delete organization control.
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
    <SettingsPage title="General" description="Manage your Coral Cloud organization.">
      {error && <Banner variant="error">{error}</Banner>}

      <SettingsRemoval
        title="Delete organization"
        description="Delete this organization, all workspaces, agents, credentials, and run history. This cancels your subscription."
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
                    Deleting {organizationName} permanently removes all workspaces, agents,
                    credentials, and run history, and cancels your subscription. You can't undo
                    this.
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
    </SettingsPage>
  )
}

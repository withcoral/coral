import { useEffect, useId, useRef, useState } from 'react'
import { Form, useFetcher } from 'react-router'
import { CatalogToolbar } from '@/components/catalog'
import { DocumentSubmitButton } from '@/components/document-submit-button'
import { Banner, Button, Card, Inputs, Typography } from '@/wax/components'
import { PageLayout } from '@/wax/components/page-layout'
import { addToast } from '@/wax/components/toast'
import { ActionNotice } from './forms'
import * as styles from './management.css'
import type { ActionResult, FormContext } from './types'

export interface ProfilePageProps {
  /** Whether the user can change their own name. False when managed by a directory. */
  canChangeProfileName?: boolean
  displayName: string
  email: string
  form: FormContext
  /** Outcome of a full-document POST, such as a failed password-ticket request. */
  result?: ActionResult
}

/**
 * Built-in Sign-in profile page (`/profile`) for every signed-in person.
 * Lets the person edit their name when not directory-managed, read their email,
 * and open Coral's authorization-server password-change page via a fresh
 * server-minted ticket.
 */
export function ProfilePage({
  canChangeProfileName = true,
  displayName,
  email,
  form,
  result,
}: ProfilePageProps) {
  const nameFetcher = useFetcher<ActionResult>()
  const nameErrorId = useId()
  const [draft, setDraft] = useState(displayName)
  const [seenDisplayName, setSeenDisplayName] = useState(displayName)
  if (displayName !== seenDisplayName) {
    setSeenDisplayName(displayName)
    setDraft(displayName)
  }
  const [dismissedError, setDismissedError] = useState<ActionResult | undefined>(undefined)
  const saving = nameFetcher.state !== 'idle'
  const nameError =
    !saving && nameFetcher.data?.error && nameFetcher.data !== dismissedError
      ? nameFetcher.data.error
      : null
  const trimmedDraft = draft.trim()
  const canSave = trimmedDraft.length > 0 && trimmedDraft !== displayName.trim()

  const handled = useRef<ActionResult | undefined>(undefined)
  useEffect(() => {
    if (!nameFetcher.data || handled.current === nameFetcher.data) return
    if (nameFetcher.state !== 'idle') return
    handled.current = nameFetcher.data
    if (!nameFetcher.data.error) {
      addToast('success', { title: nameFetcher.data.message ?? 'Name saved.' })
    }
  }, [nameFetcher.data, nameFetcher.state])

  const trimmedDisplayName = displayName.trim()
  return (
    <PageLayout breadcrumbs={[{ id: 'current', type: 'text', text: 'Profile' }]} titled compact>
      <CatalogToolbar title="Profile" />
      <ActionNotice result={result} />
      {!canChangeProfileName && (
        <Banner variant="info">
          Your organization&apos;s directory manages your name and email.
        </Banner>
      )}

      <Card.Card title="Name" description="Other members see this name in Coral.">
        {canChangeProfileName ? (
          <nameFetcher.Form
            method="post"
            className={styles.stack}
            aria-busy={saving}
            onSubmit={(event) => {
              if (saving || !canSave) event.preventDefault()
            }}
          >
            <input type="hidden" name="csrf" value={form.csrf} />
            <input type="hidden" name="intent" value="setProfileName" />
            <div className={styles.formRow}>
              <div className={styles.field}>
                <Inputs.TextInput
                  ariaLabel="Name"
                  ariaDescribedBy={nameError ? nameErrorId : undefined}
                  autoComplete="name"
                  invalid={Boolean(nameError)}
                  name="displayName"
                  onChange={(next) => {
                    setDraft(next)
                    if (nameFetcher.data?.error) setDismissedError(nameFetcher.data)
                  }}
                  readOnly={saving}
                  required
                  value={draft}
                />
              </div>
              <Button.TextButton type="submit" disabled={saving || !canSave} busy={saving}>
                Save
              </Button.TextButton>
            </div>
            {nameError && (
              <Banner id={nameErrorId} variant="error">
                {nameError}
              </Banner>
            )}
          </nameFetcher.Form>
        ) : (
          <Typography.Body
            as="p"
            className={styles.identity}
            variant={trimmedDisplayName ? undefined : 'tertiary'}
          >
            {trimmedDisplayName || 'No name'}
          </Typography.Body>
        )}
      </Card.Card>

      <Card.Card
        title="Email"
        description={
          canChangeProfileName
            ? 'To change your email, ask an organization owner.'
            : 'You use this email to sign in.'
        }
      >
        <Typography.Body as="p" className={styles.identity}>
          {email}
        </Typography.Body>
      </Card.Card>

      <Card.Card
        title="Password"
        description="Change your sign-in password. Your other devices and clients will need to sign in again."
        action={
          <Form method="post" reloadDocument>
            <input name="csrf" type="hidden" value={form.csrf} />
            <input name="intent" type="hidden" value="changePassword" />
            <DocumentSubmitButton icon="ExternalLink" variant="secondary">
              Change password
            </DocumentSubmitButton>
          </Form>
        }
      />
    </PageLayout>
  )
}

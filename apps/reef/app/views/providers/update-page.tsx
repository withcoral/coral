import { Form } from 'react-router'
import { Banner, Inputs, Typography } from '@/wax/components'
import { PageLayout } from '@/wax/components/page-layout'
import { trail } from '@/views/management/layout'
import { Fields } from '@/views/management/forms'
import { Disclosure } from '@/wax/components/disclosure'
import { useArrivalToast } from '@/lib/use-arrival-toast'
import { UpdateSource } from './update-source'
import type { UpdatePageProps } from './types'
import { StepPage } from './step-frame'
import { DocumentSubmitButton } from '@/components/document-submit-button'
import * as styles from './providers.css'

/**
 * Check for updates before the source is read, or Replace source. Once the
 * source is read, the edit page takes over.
 */
export function UpdatePage({
  application,
  applicationProblem,
  displayName,
  basePath,
  cancelPath,
  settingsPath = `${cancelPath}/settings`,
  toolsPath,
  attempt,
  form,
  result,
  source,
  replacingSource = false,
  pending = false,
}: Omit<UpdatePageProps, 'setup'>) {
  // Replacing the client secret reloads this page with `secretRotated` in the query.
  useArrivalToast(SECRET_ROTATED, () => ({
    title: 'Application secret updated',
    description: 'Connected accounts remain signed in.',
  }))
  return (
    <PageLayout
      variant="wide"
      pinnedTop
      breadcrumbs={trail(
        [
          { label: 'Tools', to: toolsPath },
          { label: displayName, to: cancelPath },
          { label: 'Settings', to: settingsPath },
        ],
        replacingSource ? 'Replace source' : 'Refresh tools',
      )}
    >
      <div className={styles.setupPage}>
        <StepPage.Provider value>
          <UpdateSource
            source={source}
            replacingSource={replacingSource}
            basePath={basePath}
            cancelPath={settingsPath}
            attempt={attempt}
            form={form}
            pending={pending}
            result={result}
          >
            {applicationProblem && (
              <Banner variant="error">
                The service rejected this app configuration. Update the sign-in settings before
                reconnecting accounts.
              </Banner>
            )}
            {application?.secretConfigured && (
              <Disclosure title="Application secret">
                {application.problem && (
                  <Banner variant="error">
                    The service rejected the app credentials. To restore access, replace the client
                    secret.
                  </Banner>
                )}
                <Form method="post" reloadDocument className={styles.stack}>
                  <Fields form={form} intent="rotate-client-secret" />
                  <input type="hidden" name="clientId" value={application.clientId} />
                  <Typography.BodySmall as="p">
                    Client ID: {application.clientId}
                  </Typography.BodySmall>
                  <Typography.BodySmallStrong as="label" htmlFor="replacement-client-secret">
                    Replacement client secret
                  </Typography.BodySmallStrong>
                  <Inputs.CredentialInput id="replacement-client-secret" name="clientSecret" />
                  <DocumentSubmitButton>Replace secret</DocumentSubmitButton>
                </Form>
              </Disclosure>
            )}
          </UpdateSource>
        </StepPage.Provider>
      </div>
    </PageLayout>
  )
}

const SECRET_ROTATED = ['secretRotated'] as const

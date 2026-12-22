import { Form } from 'react-router'
import { Banner, Button, Typography } from '@/wax/components'
import { Pill } from '@/wax/components/pill'
import { ActionDialog, ActionNotice, Fields } from '@/views/management/forms'
import { ManagementLayout, Section, trail } from '@/views/management/layout'
import { useAccountAudience } from '@/views/providers/account-labels'
import type { AccountView, AccountsView, ActionResult } from './types'
import * as styles from './accounts.css'
import { referenceDescription } from '@/lib/reference-form'

export function AccountsPage({
  view: v,
  result,
  pending = false,
}: {
  view: AccountsView
  result?: ActionResult
  pending?: boolean
}) {
  const audience = useAccountAudience()
  const account = v.account
  return (
    <ManagementLayout breadcrumbs={trail(v.parents, v.title)}>
      <ActionNotice result={result} />
      {!v.active && (
        <Banner variant="warning">
          This workspace is archived. To change account settings, restore it first.
        </Banner>
      )}
      <Section
        title={v.scope === 'agent' ? 'Agent account' : 'Shared account'}
        description={
          v.scope === 'agent' ? 'Connect an account for this agent to use.' : audience.sharedAccount
        }
      >
        <Typography.BodySmall as="p">
          The provider doesn't share the account name or email.
        </Typography.BodySmall>
        {v.scopes.length > 0 && (
          <Typography.BodySmall as="p">
            Requested permissions: {v.scopes.join(', ')}
          </Typography.BodySmall>
        )}
        {!v.needsCredential && (
          <Typography.BodySmall as="p">
            This provider doesn't require an account.
          </Typography.BodySmall>
        )}
        {v.needsCredential && !v.usesScope && (
          <Banner variant="info">
            {v.scope === 'agent'
              ? "This provider doesn't use an agent account."
              : "This provider doesn't use a shared account."}
          </Banner>
        )}
        {(!account || account.state === 'disconnected') && (
          <Typography.BodySmall as="p">No connected account.</Typography.BodySmall>
        )}
        {v.canConnect && (
          <Form method="post" action={v.path}>
            <Fields form={v.form} intent="start" />
            <Button.TextButton type="submit" disabled={pending}>
              Connect account
            </Button.TextButton>
          </Form>
        )}
        {account && (
          <div role="group" aria-label={`Account ${account.id}`} className={styles.account}>
            <AccountSummary account={account} />
            {v.credentialSources.map(({ name, label, reference, form }) => (
              <Typography.BodySmall as="p" key={name} className={styles.reference}>
                {label}: {reference ? referenceDescription(reference, form) : 'entered value'}
              </Typography.BodySmall>
            ))}
            {!account.canManage && (
              <Typography.BodySmall as="p">
                You don't have permission to change this account.
              </Typography.BodySmall>
            )}
            {account.canManage && account.state !== 'disconnected' && (
              <div className={styles.actions}>
                {v.canReconnect && (
                  <ActionDialog
                    title="Reconnect"
                    form={v.form}
                    intent="reconnect"
                    action={v.path}
                    description="Your current credentials stay active until sign-in succeeds. Reconnecting replaces them, and waiting calls use the new credentials."
                  >
                    <input type="hidden" name="account" value={account.id} />
                  </ActionDialog>
                )}
                <ActionDialog
                  title="Disconnect"
                  form={v.form}
                  intent="disconnect"
                  action={v.path}
                  destructive
                  description="Disconnecting removes saved credentials immediately and cancels waiting calls using this account."
                >
                  <input type="hidden" name="account" value={account.id} />
                </ActionDialog>
              </div>
            )}
          </div>
        )}
      </Section>
    </ManagementLayout>
  )
}

export function AccountSummary({
  account,
  personal = false,
}: {
  account: AccountView
  /** Your own account: you configured it, so the page does not say who did. */
  personal?: boolean
}) {
  return (
    <>
      <Typography.BodySmallStrong as="p" className={styles.reference}>
        Account {account.id}
      </Typography.BodySmallStrong>
      <Pill color={account.state === 'ready' ? 'green' : 'amber'}>
        {
          { ready: 'Connected', reconnect: 'Needs reconnect', disconnected: 'Disconnected' }[
            account.state
          ]
        }
      </Pill>
      {account.connectedAt && (
        <Typography.BodySmall as="p">
          Last connected: <time dateTime={account.connectedAt}>{account.connectedAt}</time>
        </Typography.BodySmall>
      )}
      {!personal && account.configuredByUser && (
        <Typography.BodySmall as="p" className={styles.reference}>
          Connected by: {account.configuredByUser}
        </Typography.BodySmall>
      )}
      {account.state !== 'disconnected' && account.automaticRefresh === false && (
        <Typography.BodySmall as="p">
          Access doesn't renew automatically. Reconnect when it expires.
        </Typography.BodySmall>
      )}
      {account.grantedScope && (
        <Typography.BodySmall as="p">
          Granted permissions: {account.grantedScope}
        </Typography.BodySmall>
      )}
    </>
  )
}

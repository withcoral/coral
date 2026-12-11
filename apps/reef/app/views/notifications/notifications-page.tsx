import { CatalogToolbar } from '@/components/catalog'
import { Banner, Button, Card } from '@/wax/components'
import { Switch } from '@/wax/components/inputs'
import { PageLayout } from '@/wax/components/page-layout'

export interface NotificationsPageProps {
  /** Whether Coral offers Web Push in this deployment. */
  deploymentAvailable: boolean
  /** Whether this browser and context support Web Push. */
  browserSupported: boolean
  /** Browser Notification permission state. */
  permission: NotificationPermission
  /** Whether notifications are turned on in this browser. */
  enabled: boolean
  /** Disables controls while an enable, disable, or test request is running. */
  busy?: boolean
  /** Shows progress on the test button while sending. */
  sendingTest?: boolean
  /** Feedback shown after a test notification is sent. */
  testSent?: boolean
  /** Error message to show when an operation fails. */
  error?: string
  onToggle: (next: boolean) => void
  onSendTest: () => void
}

/**
 * Settings > Notifications. Every signed-in user has this page; the switch
 * controls notifications for this browser only.
 */
export function NotificationsPage({
  deploymentAvailable,
  browserSupported,
  permission,
  enabled,
  busy = false,
  sendingTest = false,
  testSent = false,
  error,
  onToggle,
  onSendTest,
}: NotificationsPageProps) {
  const blocked = permission === 'denied'
  const switchOn = enabled && !blocked

  return (
    <PageLayout
      breadcrumbs={[{ id: 'current', type: 'text', text: 'Notifications' }]}
      titled
      compact
    >
      <CatalogToolbar title="Notifications" />
      {!deploymentAvailable ? (
        <Card.Card
          title="Notifications in this browser"
          description="Browser notifications are not available in this deployment."
        />
      ) : !browserSupported ? (
        <Card.Card
          title="Notifications in this browser"
          description="This browser cannot show Coral notifications."
        />
      ) : (
        <>
          {blocked && (
            <Banner variant="warning" title="This browser blocks notifications.">
              Allow notifications for this site in your browser settings.
            </Banner>
          )}
          {error && <Banner variant="error" title={error} />}
          {testSent && !error && <Banner variant="success" title="Test notification sent." />}
          <Card.Card
            title="Notifications in this browser"
            description="Get a notification when a request needs you. This applies to this browser only."
            action={
              <Switch
                aria-label="Notifications in this browser"
                checked={switchOn}
                disabled={blocked || busy}
                onCheckedChange={onToggle}
              />
            }
          />
          <Card.Card
            title="Test notification"
            description={
              switchOn
                ? 'Send a test notification to this browser.'
                : blocked
                  ? 'Allow notifications in your browser settings to send a test.'
                  : 'Turn on notifications to send a test.'
            }
            action={
              <Button.TextButton
                variant="secondary"
                disabled={!switchOn || busy}
                busy={sendingTest}
                onClick={onSendTest}
              >
                Send a test
              </Button.TextButton>
            }
          />
        </>
      )}
    </PageLayout>
  )
}

import { CatalogToolbar } from '@/components/catalog'
import { Banner, Button, Card, Typography } from '@/wax/components'
import { Switch } from '@/wax/components/inputs/switch'
import { PageLayout } from '@/wax/components/page-layout'

const label = 'Notifications in this browser'

export function NotificationsPage({
  enabled,
  blocked,
  unavailable,
  status,
  error,
  onChoose,
  onTest,
}: {
  enabled: boolean
  blocked: boolean
  unavailable?: string
  status?: 'change' | 'test' | 'accepted'
  error?: string
  onTest: () => void
  onChoose: (enabled: boolean) => void
}) {
  const busy = status === 'change' || status === 'test'
  return (
    <PageLayout
      breadcrumbs={[{ id: 'current', type: 'text', text: 'Notifications' }]}
      titled
      compact
    >
      <CatalogToolbar title="Notifications" />
      {unavailable ? (
        <Typography.Body as="p">{unavailable}</Typography.Body>
      ) : (
        <>
          {blocked && (
            <Banner variant="warning">
              Your browser blocks notifications. Allow notifications in your browser settings.
            </Banner>
          )}
          {error && <Banner variant="error">{error}</Banner>}
          <Card.Card
            title={label}
            description="Get a notification when a request needs you."
            action={
              <Switch
                aria-label={label}
                checked={enabled}
                disabled={blocked || busy}
                onCheckedChange={onChoose}
              />
            }
          >
            {enabled && !blocked && (
              <Button.TextButton
                type="button"
                variant="secondary"
                disabled={busy}
                busy={status === 'test'}
                onClick={onTest}
              >
                Send a test
              </Button.TextButton>
            )}
          </Card.Card>
          {enabled && !blocked && status === 'accepted' && (
            <Banner variant="success">Test notification accepted by the push service.</Banner>
          )}
        </>
      )}
    </PageLayout>
  )
}

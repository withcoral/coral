import { CatalogToolbar } from '@/components/catalog'
import { Banner, Card, Typography } from '@/wax/components'
import { Switch } from '@/wax/components/inputs/switch'
import { PageLayout } from '@/wax/components/page-layout'

const label = 'Notifications in this browser'

export function NotificationsPage({
  enabled,
  blocked,
  unavailable,
  busy,
  error,
  onChoose,
}: {
  enabled: boolean
  blocked: boolean
  unavailable?: string
  busy: boolean
  error?: string
  onChoose: (enabled: boolean) => void
}) {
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
          />
        </>
      )}
    </PageLayout>
  )
}

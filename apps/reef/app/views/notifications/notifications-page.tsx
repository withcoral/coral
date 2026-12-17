import { CatalogToolbar } from '@/components/catalog'
import { Banner, Button, Card, Typography } from '@/wax/components'
import { Icon } from '@/wax/components/icon'
import { Switch } from '@/wax/components/inputs/switch'
import { PageLayout } from '@/wax/components/page-layout'

import * as styles from './notifications-page.css'

const label = 'Notifications in this browser'

export function NotificationsPage({
  enabled,
  blocked,
  unavailable,
  homeScreenGuide,
  status,
  error,
  onChoose,
  onTest,
}: {
  enabled: boolean
  blocked: boolean
  unavailable?: string
  /** Show the steps that put Coral on an iPhone or iPad Home Screen. */
  homeScreenGuide?: boolean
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
        <>
          <Typography.Body as="p">{unavailable}</Typography.Body>
          {homeScreenGuide && (
            <ol className={styles.guide} aria-label="Add Coral to your Home Screen">
              <Typography.Body as="li">Tap Share.</Typography.Body>
              <Typography.Body as="li">Tap Add to Home Screen.</Typography.Body>
              <Typography.Body as="li">Open Coral from the Home Screen.</Typography.Body>
              <Typography.Body as="li">Turn on notifications there.</Typography.Body>
            </ol>
          )}
        </>
      ) : (
        <>
          {blocked && (
            <Banner variant="warning">
              Your browser blocks notifications. Allow notifications in your browser settings.
            </Banner>
          )}
          {error && <Banner variant="error">{error}</Banner>}
          {enabled && !blocked && status === 'accepted' && (
            <Banner variant="success">
              The push service accepted your test notification. If you see no notification, allow
              notifications for your browser in your system settings.
            </Banner>
          )}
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
              <div className={styles.test}>
                <div className={styles.controls}>
                  <Typography.BodyLargeStrong>Test notification</Typography.BodyLargeStrong>
                  <Typography.Body variant="tertiary">
                    Check that notifications reach this browser.
                  </Typography.Body>
                  <Button.TextButton
                    type="button"
                    size="22"
                    variant="secondary"
                    disabled={busy}
                    busy={status === 'test'}
                    onClick={onTest}
                  >
                    Send a test
                  </Button.TextButton>
                </div>
                <div className={styles.preview}>
                  <Typography.BodyStrong>Preview</Typography.BodyStrong>
                  <Card.Container compact>
                    <div className={styles.message}>
                      <Icon name="Coral" size="24" color="orange" />
                      <div className={styles.copy}>
                        <Typography.BodyStrong variant="primary">
                          Coral test notification
                        </Typography.BodyStrong>
                        <Typography.Body>Notifications are on in this browser.</Typography.Body>
                      </div>
                      <Typography.BodySmall variant="tertiary" className={styles.time}>
                        now
                      </Typography.BodySmall>
                    </div>
                  </Card.Container>
                </div>
              </div>
            )}
          </Card.Card>
        </>
      )}
    </PageLayout>
  )
}

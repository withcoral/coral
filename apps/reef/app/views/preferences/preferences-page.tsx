import { Banner, Button, Card, Typography } from '@/wax/components'
import { Icon } from '@/wax/components/icon'
import { Switch } from '@/wax/components/inputs/switch'
import { PageLayout } from '@/wax/components/page-layout'

import { Appearance } from './appearance'
import * as styles from './preferences-page.css'

const label = 'Notifications in this browser'

interface NotificationProps {
  enabled: boolean
  blocked: boolean
  unavailable?: string
  /** Show the steps that put Coral on an iPhone or iPad Home Screen. */
  homeScreenGuide?: boolean
  status?: 'change' | 'test' | 'accepted'
  error?: string
  onTest: () => void
  onChoose: (enabled: boolean) => void
}

export function PreferencesPage(props: NotificationProps) {
  return (
    <PageLayout breadcrumbs={[{ id: 'current', type: 'text', text: 'Preferences' }]} titled>
      <div className={styles.column}>
        <Typography.HeadingXLarge as="h1">Preferences</Typography.HeadingXLarge>
        <Appearance />
        <section id="notifications" className={styles.section}>
          <Typography.HeadingMedium as="h2">Notifications</Typography.HeadingMedium>
          <NotificationSettings {...props} />
        </section>
      </div>
    </PageLayout>
  )
}

function NotificationSettings({
  enabled,
  blocked,
  unavailable,
  homeScreenGuide,
  status,
  error,
  onChoose,
  onTest,
}: NotificationProps) {
  const busy = status === 'change' || status === 'test'
  if (unavailable) {
    return (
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
    )
  }
  return (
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
        className={styles.card}
        title={label}
        titleLines={2}
        description="Get notified when you need to approve a request or connect an account."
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
            <div className={styles.message}>
              <Icon name="Coral" size="24" color="orange" />
              <div className={styles.copy}>
                <Typography.BodyStrong variant="primary">
                  Coral test notification
                </Typography.BodyStrong>
                <Typography.BodySmall>Notifications are on in this browser.</Typography.BodySmall>
              </div>
              <Typography.BodySmall variant="tertiary" className={styles.time}>
                now
              </Typography.BodySmall>
            </div>
            <Button.TextButton
              type="button"
              size="32"
              variant="secondary"
              disabled={busy}
              busy={status === 'test'}
              onClick={onTest}
            >
              Send a test
            </Button.TextButton>
          </div>
        )}
      </Card.Card>
    </>
  )
}

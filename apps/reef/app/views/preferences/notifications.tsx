import type { ReactNode } from 'react'
import { SettingsGroup } from '@/components/settings/settings-page'
import { Section } from '@/views/management/layout'
import { Button, Typography } from '@/wax/components'
import { Icon } from '@/wax/components/icon'
import { Switch } from '@/wax/components/inputs/switch'

import * as styles from './preferences.css'

const label = 'Notifications in this browser'

export interface NotificationProps {
  enabled: boolean
  blocked: boolean
  unavailable?: string
  /** Show the steps that put Coral on an iPhone or iPad Home Screen. */
  homeScreenGuide?: boolean
  status?: 'change' | 'test'
  error?: string
  onTest: () => void
  onChoose: (enabled: boolean) => void
}

export function Notifications(props: NotificationProps) {
  return (
    <SettingsGroup
      // Test notifications and older bookmarks open the page here.
      id="notifications"
      title="Notifications"
      description="Get notified when you need to approve a request or connect an account."
      docsUrl="https://withcoral.com/docs/guides/notifications"
    >
      <NotificationSettings {...props} />
    </SettingsGroup>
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
      <Section title={label} level={3}>
        <Typography.Body as="p">{unavailable}</Typography.Body>
        {homeScreenGuide && (
          <ol className={styles.guide} aria-label="Add Coral to your Home Screen">
            <Typography.Body as="li">Tap Share.</Typography.Body>
            <Typography.Body as="li">Tap Add to Home Screen.</Typography.Body>
            <Typography.Body as="li">Open Coral from the Home Screen.</Typography.Body>
            <Typography.Body as="li">Turn on notifications there.</Typography.Body>
          </ol>
        )}
      </Section>
    )
  }
  return (
    <Section
      title={label}
      level={3}
      description={
        // In the place of the description, beside the switch, so nothing below it moves.
        blocked ? (
          <Note role="status" icon="TriangleAlert" color="warning">
            This browser blocks notifications. To turn them on, allow notifications in your browser
            settings.
          </Note>
        ) : error ? (
          <Note role="alert" icon="CircleAlert" color="error">
            {error}
          </Note>
        ) : (
          'Turn on notifications in each browser you use.'
        )
      }
      actions={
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
            <Icon name="Coral" size="24" />
            <div className={styles.copy}>
              <Typography.BodyStrong variant="primary">
                Notifications are working
              </Typography.BodyStrong>
              <Typography.Body>You'll get Coral alerts in this browser.</Typography.Body>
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
    </Section>
  )
}

/** A message, with an icon that tells its kind without its colour. */
function Note({
  role,
  icon,
  color,
  children,
}: {
  role: 'status' | 'alert'
  icon: 'TriangleAlert' | 'CircleAlert'
  color: 'warning' | 'error'
  children: ReactNode
}) {
  return (
    <div role={role} className={styles.note}>
      <Icon name={icon} size="16" color={color} className={styles.noteIcon} />
      <Typography.Body as="p" variant={color === 'error' ? 'error' : 'secondary'}>
        {children}
      </Typography.Body>
    </div>
  )
}

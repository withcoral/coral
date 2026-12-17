import { Banner, Button } from '@/wax/components'

import * as styles from './notifications-page.css'

/** The bar that asks once, at the top of every page, to turn notifications on. */
export function NotificationOfferBar({
  onTurnOn,
  onDismiss,
}: {
  onTurnOn: () => void
  onDismiss: () => void
}) {
  return (
    <div className={styles.offer}>
      <Banner
        title="Get a notification when a request needs you."
        action={
          <span className={styles.offerActions}>
            <Button.TextButton type="button" size="22" variant="secondary" onClick={onTurnOn}>
              Turn on
            </Button.TextButton>
            <Button.TextButton type="button" size="22" variant="bare" onClick={onDismiss}>
              Not now
            </Button.TextButton>
          </span>
        }
      />
    </div>
  )
}

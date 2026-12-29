import { SettingsPage, SettingsSections } from '@/components/settings/settings-page'
import { Section } from '@/views/management/layout'
import { Banner, Typography } from '@/wax/components'
import { CodeBlock } from '@/wax/components/code-block'
import { Switch } from '@/wax/components/inputs/switch'
import { Tooltip } from '@/wax/components/tooltip'
import { visuallyHidden } from '@/wax/components/visually-hidden.css'
import { SavedAt } from '@/views/management/saved-at'
import { blockReason, contents, docsUrl, place } from './copy'
import type { UsageDataView } from './types'
import * as styles from './usage-data.css'

/** Each report scrolls inside its card, so both fit on one screen. */
const REPORT_LINES = 20

/** The deployment's usage data setting and the exact reports. Only an organization owner opens it. */
export function UsageDataPage({
  view: v,
  error,
  onChoose,
}: {
  view: UsageDataView
  /** Why Coral did not apply the owner's last change. */
  error?: string
  onChoose: (share: boolean) => void
}) {
  // A change would not take effect while a block holds, so the switch shows off and takes none.
  const blocked = v.block && blockReason(v.block, v.kind)
  const toggle = (
    <Switch
      aria-label="Share anonymous usage data"
      checked={v.choice === 'on' && !blocked}
      disabled={Boolean(blocked)}
      onCheckedChange={onChoose}
    />
  )
  return (
    <SettingsPage
      title="Usage data"
      description="Control whether anonymous usage data is shared."
      docsUrl={docsUrl}
    >
      {error && <Banner variant="error">{error}</Banner>}
      <SettingsSections>
        <Section
          title="Share anonymous usage data"
          description={`${contents} Applies to the whole organization.`}
          actions={
            blocked ? (
              // The disabled switch takes no focus, so its wrapper takes it and shows the reason,
              // on a tap too.
              <Tooltip content={blocked} openOnTap>
                <span className={styles.blockedSwitch} tabIndex={0}>
                  {toggle}
                  <span className={visuallyHidden}>{blocked}</span>
                </span>
              </Tooltip>
            ) : (
              toggle
            )
          }
        />
        <Section
          title="Today so far"
          description={
            v.choice !== 'on'
              ? 'No usage data is sent while sharing is off.'
              : v.block
                ? `Preview only. Not sent from ${place(v.kind)}.`
                : 'Updates throughout the day (UTC), then sends once at midnight.'
          }
        >
          {v.choice === 'on' && (
            <CodeBlock value={v.next} format="json" framed maxLines={REPORT_LINES} />
          )}
        </Section>
        <Section
          title="Last report sent"
          description={v.lastSent ? undefined : 'No report sent yet.'}
        >
          {v.lastSent && (
            <div className={styles.report}>
              <Typography.Body as="p" variant="tertiary">
                Sent <SavedAt at={v.lastSent.at} />.
              </Typography.Body>
              <CodeBlock value={v.lastSent.json} format="json" framed maxLines={REPORT_LINES} />
            </div>
          )}
        </Section>
      </SettingsSections>
    </SettingsPage>
  )
}

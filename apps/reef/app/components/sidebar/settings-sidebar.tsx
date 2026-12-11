import classNames from 'classnames'
import { Link, useLocation } from 'react-router'
import {
  currentSettingsItem,
  personalSettingsNav,
  settingsNav,
  type SettingsNavItem,
  type SettingsReader,
} from '@/components/settings/settings-nav'
import { Typography } from '@/wax/components'
import { SidebarButton } from '@/wax/components/sidebar-button/sidebar-button'
import * as styles from './sidebar.css'

function SettingsNavGroup({
  label,
  items,
  currentId,
  isMinimized,
}: {
  label: string
  items: SettingsNavItem[]
  currentId: SettingsNavItem['id'] | undefined
  isMinimized: boolean
}) {
  return (
    <div role="group" aria-label={label} className={styles.settingsGroup}>
      <Typography.BodySmall
        aria-hidden={isMinimized || undefined}
        className={classNames(
          styles.settingsGroupLabel,
          isMinimized && styles.settingsGroupLabelMinimized,
        )}
      >
        {label}
      </Typography.BodySmall>
      {items.map((item) => (
        <SidebarButton
          key={item.id}
          as={Link}
          to={item.to}
          icon={item.icon}
          aria-label={item.label}
          title={item.label}
          isMinimized={isMinimized}
          isActive={item.id === currentId}
          aria-current={item.id === currentId ? 'page' : undefined}
        >
          {item.label}
        </SidebarButton>
      ))}
    </div>
  )
}

/**
 * The sidebar while you are in settings. It takes the place of the workspace's
 * switcher and pages: the way back to the app, personal sections, then the
 * organization's sections for organization owners.
 */
export function SettingsSidebar({
  reader,
  back,
  isMinimized,
}: {
  reader: SettingsReader
  /** The page you opened the settings from. */
  back: string
  isMinimized: boolean
}) {
  const location = useLocation()
  const personal = personalSettingsNav()
  const nav = settingsNav(reader)
  const current = currentSettingsItem([...personal, ...nav], location.pathname)
  return (
    <div className={classNames(styles.settingsNav, isMinimized && styles.settingsNavMinimized)}>
      <SidebarButton
        as={Link}
        to={back}
        icon="ChevronLeft"
        variant="muted"
        isMinimized={isMinimized}
        aria-label="Back to workspace"
        title="Back to workspace"
      >
        Back to workspace
      </SidebarButton>
      <SettingsNavGroup
        label="Your account"
        items={personal}
        currentId={current?.id}
        isMinimized={isMinimized}
      />
      {/* Someone who is not an organization owner has no organization section. */}
      {nav.length > 0 && (
        <SettingsNavGroup
          label="Organization"
          items={nav}
          currentId={current?.id}
          isMinimized={isMinimized}
        />
      )}
    </div>
  )
}

import type { IconName } from '@/wax/components/icon'

export interface SettingsNavItem {
  id: string
  label: string
  to: string
  icon: IconName
}

/** Where each section of the settings lives. */
export const settingsPath = {
  appearance: '/settings/appearance',
  notifications: '/settings/notifications',
  workspaces: '/settings/workspaces',
  organizationGeneral: '/organization/general',
  organizationMembers: '/organization/members',
  organizationWorkspaces: '/organization/workspaces',
  secretStores: '/organization/secret-stores',
  organizationBilling: '/organization/billing',
  usageData: '/usage-data',
}

export const personalSettings: SettingsNavItem[] = [
  { id: 'appearance', label: 'Appearance', to: settingsPath.appearance, icon: 'SunMoon' },
  { id: 'notifications', label: 'Notifications', to: settingsPath.notifications, icon: 'Bell' },
  { id: 'your-workspaces', label: 'Your workspaces', to: settingsPath.workspaces, icon: 'Folders' },
]

export interface SettingsReader {
  organizationOwner: boolean
  /** A local deployment has no other people to manage. */
  people: boolean
  /** False when the deployment turned secret stores off, as Desktop does. */
  secretStoresEnabled: boolean
  /** True only when Coral runs as a managed Cloud organization (`[cloud]`). */
  cloudManaged?: boolean
}

/**
 * The organization's sections for this reader, in the order they show. Only an
 * organization owner has any: Coral refuses these pages to everyone else.
 */
export function settingsNav({
  organizationOwner,
  people,
  secretStoresEnabled,
  cloudManaged = false,
}: SettingsReader): SettingsNavItem[] {
  if (!organizationOwner) return []
  const sections: (SettingsNavItem | false)[] = [
    cloudManaged && {
      id: 'general',
      label: 'General',
      to: settingsPath.organizationGeneral,
      icon: 'Building2',
    },
    people && {
      id: 'members',
      label: 'Members',
      to: settingsPath.organizationMembers,
      icon: 'Users',
    },
    {
      id: 'workspaces',
      label: 'Workspaces',
      to: settingsPath.organizationWorkspaces,
      icon: 'Folders',
    },
    secretStoresEnabled && {
      id: 'secret-stores',
      label: 'Secret stores',
      to: settingsPath.secretStores,
      icon: 'KeyRound',
    },
    cloudManaged && {
      id: 'billing',
      label: 'Billing & Usage',
      to: settingsPath.organizationBilling,
      icon: 'CreditCard',
    },
    {
      id: 'usage-data',
      label: 'Usage data',
      to: settingsPath.usageData,
      icon: 'ChartNoAxesColumn',
    },
  ]
  return sections.filter((section) => section !== false)
}

/** The section a settings address belongs to. */
export function currentSettingsItem(
  nav: SettingsNavItem[],
  pathname: string,
): SettingsNavItem | undefined {
  return nav.find((item) => pathname === item.to || pathname.startsWith(`${item.to}/`))
}

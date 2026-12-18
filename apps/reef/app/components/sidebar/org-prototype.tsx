// PROTOTYPE: options for showing the organization in the sidebar, as Storybook
// stories (Components/Sidebar/Org prototype). Throwaway; do not merge.
//
//   current  #4037: the organization's name, plain, in place of Coral's brand
//   lockup   A: Coral's mark, then the organization's name
//   menu     B: the masthead is the organization's menu (settings, switch)
//   stacked  C: Coral's brand; the switcher names the organization over the workspace
//   account  D: Coral's brand; the account row names the organization under you
import classNames from 'classnames'
import { Link } from 'react-router'
import { Menu } from '@/wax/components'
import { CoralMark } from '@/wax/components/brand/brand-art'
import { Icon } from '@/wax/components/icon'
import { SidebarButton } from '@/wax/components/sidebar-button/sidebar-button'
import { settingsPath } from '@/components/settings/settings-nav'
import * as styles from './org-prototype.css'

export type OrgPrototype = 'current' | 'lockup' | 'menu' | 'stacked' | 'account'

/** A: Coral's mark stays put in both states; the name sits on the label column. */
export function OrgLockup({
  name,
  home,
  isMinimized,
  className,
}: {
  name: string
  home: string
  isMinimized: boolean
  className: string
}) {
  return (
    <Link to={home} className={className} aria-label={name} title={name}>
      <span className={styles.lockup}>
        <CoralMark className={styles.lockupMark} />
        <span
          aria-hidden={isMinimized || undefined}
          className={classNames(styles.lockupName, isMinimized && styles.hidden)}
        >
          {name}
        </span>
      </span>
    </Link>
  )
}

/** The organization's monochrome square: never one of the workspaces' colours. */
export function OrgMark({ name, large }: { name: string; large?: boolean }) {
  return (
    <span aria-hidden className={classNames(styles.orgMark, large && styles.orgMarkLarge)}>
      {Array.from(name.trim())[0] ?? ''}
    </span>
  )
}

/** The organization's own menu: who it is, its settings, and the way to another. */
export function OrgMenuItems({
  name,
  owner,
  switchUrl,
  header = true,
}: {
  name: string
  owner: boolean
  switchUrl?: string
  header?: boolean
}) {
  return (
    <>
      {header && (
        <>
          <div className={styles.menuHeader}>
            <OrgMark name={name} large />
            <span className={styles.menuHeaderText}>
              <span className={styles.menuHeaderName}>{name}</span>
              <span className={styles.menuHeaderMeta}>
                {owner ? 'Owner' : 'Member'} · Coral Cloud
              </span>
            </span>
          </div>
          <Menu.Separator />
        </>
      )}
      {owner && (
        <>
          <Menu.Item to={settingsPath.organizationGeneral} icon="Settings">
            Organization settings
          </Menu.Item>
          <Menu.Item to={settingsPath.organizationMembers} icon="Users">
            Members
          </Menu.Item>
          <Menu.Item to={settingsPath.organizationBilling} icon="CreditCard">
            Billing & usage
          </Menu.Item>
        </>
      )}
      {switchUrl && (
        <>
          {owner && <Menu.Separator />}
          <Menu.Item href={switchUrl} icon="ChevronsUpDown">
            Switch organization
          </Menu.Item>
        </>
      )}
    </>
  )
}

/** B: the masthead opens the organization's menu. */
export function OrgMenu({
  name,
  owner,
  switchUrl,
  isMinimized,
}: {
  name: string
  owner: boolean
  switchUrl?: string
  isMinimized: boolean
}) {
  return (
    <Menu.Container>
      <Menu.Trigger
        render={
          <SidebarButton
            icon={<OrgMark name={name} />}
            variant="prominent"
            isMinimized={isMinimized}
            aria-label={`Organization: ${name}`}
            title={name}
            className={classNames(styles.orgTrigger, isMinimized && styles.orgTriggerMinimized)}
          />
        }
      >
        <span className={styles.orgName}>
          {name}
          <Icon name="ChevronDown" size="16" color="tertiary" />
        </span>
      </Menu.Trigger>
      <Menu.Content align="start" side={isMinimized ? 'right' : 'bottom'} className={styles.menu}>
        <OrgMenuItems name={name} owner={owner} switchUrl={switchUrl} />
      </Menu.Content>
    </Menu.Container>
  )
}

/** C and D: two lines in one row, the organization over the thing it holds. */
export function TwoLine({ top, main }: { top: string; main: string }) {
  return (
    <span className={styles.twoLine}>
      <span className={styles.twoLineTop}>{top}</span>
      <span className={styles.twoLineMain}>{main}</span>
    </span>
  )
}

export { styles as orgPrototypeStyles }

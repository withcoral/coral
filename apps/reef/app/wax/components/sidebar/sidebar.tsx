import classNames from 'classnames'
import { useState, type ReactNode } from 'react'
import { Link, useLocation, type To } from 'react-router'

import { Avatar } from '@/wax/components/avatar'
import { Brand } from '@/wax/components/brand'
import { CoralMark } from '@/wax/components/brand/brand-art'
import * as brandStyles from '@/wax/components/brand/brand.css'
import * as Button from '@/wax/components/button'
import { KeyboardShortcut } from '@/wax/components/keyboard-shortcut'
import * as Menu from '@/wax/components/menu'
import {
  NavigationClose,
  NavigationFrame,
} from '@/wax/components/navigation-frame/navigation-frame'
import { SidebarButton } from '@/wax/components/sidebar-button/sidebar-button'

import * as styles from './sidebar.css'

interface SidebarProps {
  /** Names the app beside the brand, such as "console". The landmark and the brand's link take the name too. */
  brandLabel?: string
  /**
   * Shows in place of the brand when the app knows the organization's name. It
   * replaces `brandLabel` in the masthead, while the landmark keeps
   * `brandLabel`. Without `organizationMenu`, it is plain text with no square
   * that names the brand's link, and the collapsed rail shows Coral's mark.
   */
  organizationName?: string
  /**
   * The items of the organization's menu, such as its settings and the way to
   * another organization. With them, the organization's square and name open
   * the menu, and the collapsed rail keeps the square.
   */
  organizationMenu?: ReactNode
  /** A line under the name at the top of the organization's menu, such as your role. */
  organizationDetail?: string
  /** Where the brand goes. */
  home: To
  /** The person's choice. The app keeps it, so the next load shows the same sidebar. */
  isMinimized: boolean
  /** The person collapsed or expanded the sidebar, with the toggle or its shortcut. */
  onToggle: () => void
  /**
   * The pages and the menus under the masthead. `isMinimized` says if the
   * sidebar shows as a rail of icons now. The drawer on a phone never does,
   * also for a person who collapsed the sidebar.
   */
  children: (isMinimized: boolean) => ReactNode
}

/**
 * The navigation of an app, for the `navigation` of an `AppFrame`: a masthead
 * with the brand and collapse toggle (stationary beside macOS window controls,
 * and gliding beneath the mark when collapsed on the web), above the app's own
 * pages and menus. On a desktop it stays beside the page and collapses to a
 * narrow icon strip that blends into the main canvas. On a phone it is a drawer
 * that the page's top bar opens.
 */
export function Sidebar({
  brandLabel,
  organizationName,
  organizationMenu,
  organizationDetail,
  home,
  isMinimized,
  onToggle,
  children,
}: SidebarProps) {
  const location = useLocation()
  // Only a toggle animates the width, so a page load shows the saved state at once.
  const [hasToggled, setHasToggled] = useState(false)
  const toggle = () => {
    setHasToggled(true)
    onToggle()
  }
  return (
    <NavigationFrame navigationKey={location.key}>
      {(mobile) => (
        <Navigation
          brandLabel={brandLabel}
          organizationName={organizationName}
          organizationMenu={organizationMenu}
          organizationDetail={organizationDetail}
          home={home}
          isMinimized={!mobile && isMinimized}
          mobile={mobile}
          resized={!mobile && hasToggled}
          toggle={toggle}
        >
          {children}
        </Navigation>
      )}
    </NavigationFrame>
  )
}

function Navigation({
  brandLabel,
  organizationName,
  organizationMenu,
  organizationDetail,
  home,
  isMinimized,
  mobile,
  resized,
  toggle,
  children,
}: Pick<
  SidebarProps,
  | 'brandLabel'
  | 'organizationName'
  | 'organizationMenu'
  | 'organizationDetail'
  | 'home'
  | 'isMinimized'
  | 'children'
> & {
  /** The sidebar is the drawer on a phone. */
  mobile: boolean
  resized: boolean
  toggle: () => void
}) {
  const label = brandLabel ? `Coral ${brandLabel}` : 'Coral'
  const toggleLabel = isMinimized ? 'Expand sidebar' : 'Collapse sidebar'
  return (
    <nav
      aria-label={label}
      className={classNames(
        styles.sidebar,
        isMinimized && styles.minimized,
        resized && styles.resized,
        mobile && styles.drawer,
      )}
      data-sidebar-minimized={isMinimized}
    >
      {!mobile && <div aria-hidden="true" className={styles.titlebarDrag} />}
      <div className={classNames(styles.masthead, isMinimized && styles.mastheadMinimized)}>
        {organizationName && organizationMenu ? (
          <div
            className={classNames(
              styles.identity,
              isMinimized && styles.identityMinimized,
              styles.identityMenu,
            )}
          >
            <OrganizationMenu
              name={organizationName}
              detail={organizationDetail}
              isMinimized={isMinimized}
            >
              {organizationMenu}
            </OrganizationMenu>
          </div>
        ) : (
          <Link
            to={home}
            className={classNames(styles.identity, isMinimized && styles.identityMinimized)}
            aria-label={organizationName || label}
            // A long name is cut off, and the rail shows only the mark.
            title={organizationName || undefined}
          >
            {organizationName ? (
              <Organization name={organizationName} compact={isMinimized} />
            ) : (
              <Brand compact={isMinimized} label={brandLabel} />
            )}
          </Link>
        )}
        {mobile && <NavigationClose />}
      </div>
      {!mobile && (
        <div className={classNames(styles.toggleFloating, isMinimized && styles.toggleMinimized)}>
          <KeyboardShortcut
            handler={(event) => {
              event.preventDefault()
              toggle()
            }}
            shortcut="$mod+Backslash"
            tooltipContent={toggleLabel}
            tooltipSide={isMinimized ? 'right' : 'bottom'}
          >
            <Button.IconButton
              ariaLabel={toggleLabel}
              name="PanelLeft"
              onClick={toggle}
              size="32"
              variant="bare"
            />
          </KeyboardShortcut>
        </div>
      )}
      {children(isMinimized)}
    </nav>
  )
}

/**
 * The organization's name, as plain text with no square, so it does not look
 * like a switcher. Compact, Coral's mark takes its place.
 */
function Organization({ name, compact }: { name: string; compact: boolean }) {
  return (
    <span className={styles.organization}>
      <CoralMark
        className={classNames(brandStyles.mark, styles.organizationMark, compact && styles.shown)}
      />
      <span
        aria-hidden={compact || undefined}
        className={classNames(styles.organizationName, !compact && styles.shown)}
      >
        {name}
      </span>
    </span>
  )
}

/**
 * The organization's square and name. They open the organization's menu, which
 * names the organization again above its items. Collapsed, the square stays and
 * the name moves to the tooltip.
 */
function OrganizationMenu({
  name,
  detail,
  isMinimized,
  children,
}: {
  name: string
  detail?: string
  isMinimized: boolean
  children: ReactNode
}) {
  return (
    <Menu.Container>
      <Menu.Trigger
        render={
          <SidebarButton
            icon={<Avatar name={name} shape="square" />}
            trailingIcon="ChevronDown"
            variant="prominent"
            isMinimized={isMinimized}
            aria-label={`Organization: ${name}`}
            title={name}
          />
        }
      >
        {name}
      </Menu.Trigger>
      <Menu.Content
        align="start"
        side={isMinimized ? 'right' : 'bottom'}
        className={styles.organizationMenu}
      >
        <Menu.Group>
          <Menu.GroupLabel className={styles.organizationHeader}>
            <Avatar name={name} shape="square" size="28" />
            <span className={styles.organizationHeaderText}>
              <span className={styles.organizationHeaderName}>{name}</span>
              {detail && <span className={styles.organizationHeaderDetail}>{detail}</span>}
            </span>
          </Menu.GroupLabel>
          <Menu.Separator />
          {children}
        </Menu.Group>
      </Menu.Content>
    </Menu.Container>
  )
}

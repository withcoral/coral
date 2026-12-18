import classNames from 'classnames'
import { useState, type ReactNode } from 'react'
import { Link, useLocation, type To } from 'react-router'

import { Brand } from '@/wax/components/brand'
import { CoralMark } from '@/wax/components/brand/brand-art'
import * as brandStyles from '@/wax/components/brand/brand.css'
import * as Button from '@/wax/components/button'
import { KeyboardShortcut } from '@/wax/components/keyboard-shortcut'
import {
  NavigationClose,
  NavigationFrame,
} from '@/wax/components/navigation-frame/navigation-frame'

import * as styles from './sidebar.css'

interface SidebarProps {
  /** Names the app beside the brand, such as "console". The landmark and the brand's link take the name too. */
  brandLabel?: string
  /**
   * Shows in place of the brand, as plain text with no square, when the app
   * knows the organization's name. It replaces `brandLabel` in the masthead
   * and names the brand's link, while the landmark keeps `brandLabel`. The
   * collapsed rail has no room for it and shows Coral's mark.
   */
  organizationName?: string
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
  /** PROTOTYPE (org-in-sidebar options): replaces the masthead's brand link. Throwaway. */
  prototypeIdentity?: (isMinimized: boolean, identityClassName: string) => ReactNode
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
  home,
  isMinimized,
  onToggle,
  children,
  prototypeIdentity,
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
          home={home}
          isMinimized={!mobile && isMinimized}
          mobile={mobile}
          resized={!mobile && hasToggled}
          toggle={toggle}
          prototypeIdentity={prototypeIdentity}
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
  home,
  isMinimized,
  mobile,
  resized,
  toggle,
  children,
  prototypeIdentity,
}: Pick<
  SidebarProps,
  'brandLabel' | 'organizationName' | 'home' | 'isMinimized' | 'children' | 'prototypeIdentity'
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
        {prototypeIdentity ? (
          prototypeIdentity(
            isMinimized,
            classNames(styles.identity, isMinimized && styles.identityMinimized),
          )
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

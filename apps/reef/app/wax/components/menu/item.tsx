import { Menu as BaseMenu } from '@base-ui/react/menu'
import classNames from 'classnames'
import { useId } from 'react'
import { Link, To } from 'react-router'

import { Icon } from '@/wax/components/icon'
import type { IconName } from '@/wax/components/icon'
import { Tooltip } from '@/wax/components/tooltip'

import * as styles from './menu.css'

export interface ItemProps {
  /** Names an item that shows only its icon, such as a row's one action. */
  ariaLabel?: string
  /** The label. Without one, the item shows only its icon and needs `ariaLabel`. */
  children?: React.ReactNode
  className?: string
  closeOnClick?: boolean
  /** Visible explanation under the label, linked via `aria-describedby`. Requires `children`. */
  description?: string
  disabled?: boolean
  icon?: IconName
  /** A URL to navigate to; pass `newTab` to open it in a new tab. */
  href?: string
  /** Opens `href` in a new tab. */
  newTab?: boolean
  onClick?: () => void
  to?: To
  /** Says what the item does when you point at it or reach it. An icon-only item needs one. */
  tooltip?: string
}

export function Item({
  ariaLabel,
  children,
  className,
  closeOnClick = true,
  description,
  disabled = false,
  href,
  icon,
  newTab = false,
  onClick,
  to,
  tooltip,
}: ItemProps) {
  const labelId = useId()
  const descriptionId = useId()
  const hasDescription = Boolean(description) && children !== undefined
  const label = (
    <Tooltip content={children} showOnlyWhenTruncated>
      <span
        id={hasDescription && !ariaLabel ? labelId : undefined}
        className={classNames(styles.itemLabel, {
          [styles.itemLabelStacked]: hasDescription,
        })}
      >
        {children}
      </span>
    </Tooltip>
  )

  const content = (
    <>
      {icon && <Icon color="tertiary" name={icon} size="18" />}
      {children !== undefined && (
        <div
          className={classNames(styles.itemContent, {
            [styles.itemContentWithDescription]: hasDescription,
          })}
        >
          {label}
          {hasDescription && (
            <span id={descriptionId} className={styles.itemDescription}>
              {description}
            </span>
          )}
        </div>
      )}
    </>
  )
  const itemClass = classNames(styles.item, className, {
    [styles.itemIconOnly]: children === undefined,
    [styles.itemWithDescription]: hasDescription,
  })

  // A URL opens directly, or in a new tab when `newTab`; a path opens in the app; anything else is a command.
  const render = href ? (
    <a href={href} {...(newTab && { target: '_blank', rel: 'noreferrer' })} />
  ) : to ? (
    <Link to={to} />
  ) : undefined
  const item = (
    <BaseMenu.Item
      aria-describedby={hasDescription ? descriptionId : undefined}
      aria-label={ariaLabel}
      aria-labelledby={hasDescription && !ariaLabel ? labelId : undefined}
      className={itemClass}
      closeOnClick={closeOnClick}
      disabled={disabled}
      label={hasDescription && typeof children === 'string' ? children : undefined}
      onClick={onClick}
      render={render}
    >
      {content}
    </BaseMenu.Item>
  )
  return tooltip ? <Tooltip content={tooltip}>{item}</Tooltip> : item
}

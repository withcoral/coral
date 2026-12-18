import type { ReactNode } from 'react'

import { Icon } from '@/wax/components/icon'
import { TextLink } from '@/wax/components/text-link'
import { Typography } from '@/wax/components/typography'

import * as styles from './page-header.css'

export interface PageHeaderProps {
  /**
   * The page's h1. Tell `PageLayout` the page is `titled`, so its breadcrumb
   * is not a second h1.
   */
  title: string
  /** One or two sentences on what the reader does on the page. */
  description?: ReactNode
  /** A link after the description, such as to the page's docs. It opens in a new tab. */
  link?: { href: string; label: string }
  /** Controls at the end of the title's line, such as the page's main action. */
  actions?: ReactNode
}

/** The top of a page: its title, what it is for, and where to read more. */
export function PageHeader({ title, description, link, actions }: PageHeaderProps) {
  return (
    <div className={styles.header}>
      <div className={styles.text}>
        <Typography.HeadingLarge as="h1">{title}</Typography.HeadingLarge>
        {(description || link) && (
          <Typography.Body as="p">
            {description}
            {description && link && ' '}
            {link && (
              <TextLink href={link.href} external className={styles.link}>
                {link.label}
                <Icon name="ArrowUpRight" size="14" color="inherit" className={styles.icon} />
              </TextLink>
            )}
          </Typography.Body>
        )}
      </div>
      {actions && <div className={styles.actions}>{actions}</div>}
    </div>
  )
}

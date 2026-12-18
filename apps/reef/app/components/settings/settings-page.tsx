import type { ReactNode } from 'react'

import { PageHeader } from '@/wax/components/page-header'
import { PageLayout } from '@/wax/components/page-layout'

import * as styles from './settings-page.css'

/**
 * The frame of every page in the settings: the title, what the page is for and
 * a link to its docs, then the page's content. Each page has the same
 * narrow column, so the title does not move between them.
 */
export function SettingsPage({
  title,
  description,
  docsUrl,
  actions,
  children,
}: {
  /** The page's h1. It also names the browser tab; the top bar does not repeat it. */
  title: string
  /** One or two sentences on what the reader does on the page. */
  description: string
  /** Absent when the docs have no page on this subject yet. */
  docsUrl?: string
  /** The page's main action, at the end of the title's line. */
  actions?: ReactNode
  children: ReactNode
}) {
  return (
    <PageLayout tabTitle={title} titled variant="narrow">
      <div className={styles.header}>
        <PageHeader
          title={title}
          description={description}
          link={docsUrl ? { href: docsUrl, label: 'Learn more' } : undefined}
          actions={actions}
        />
      </div>
      <div className={styles.content}>{children}</div>
    </PageLayout>
  )
}

/** Sections of settings, such as Appearance and Notifications, apart from each other. */
export function SettingsSections({ children }: { children: ReactNode }) {
  return <div className={styles.sections}>{children}</div>
}

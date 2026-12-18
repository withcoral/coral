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
  /**
   * One or two sentences on what the reader does on the page. Absent when the
   * page is made of `SettingsGroup`s, which each say what they are for.
   */
  description?: string
  /** Absent when the docs have no page on this subject yet. */
  docsUrl?: string
  /** The page's main action, at the end of the title's line. */
  actions?: ReactNode
  children: ReactNode
}) {
  return (
    <PageLayout tabTitle={title} variant="narrow">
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

/** Sections of settings, such as those of Usage data, apart from each other. */
export function SettingsSections({ children }: { children: ReactNode }) {
  return <div className={styles.sections}>{children}</div>
}

/**
 * A part of a settings page that could be a page of its own, such as
 * Notifications on Preferences: its title, what it is for and a link to its
 * docs, then its sections. Give each of those sections `level={3}`. A rule
 * sets a group apart from the group before it.
 */
export function SettingsGroup({
  id,
  title,
  description,
  docsUrl,
  children,
}: {
  /** Lets an address such as `/settings/preferences#notifications` open the group. */
  id?: string
  title: string
  description: string
  docsUrl?: string
  children: ReactNode
}) {
  return (
    <section id={id} aria-label={title} className={styles.group}>
      <PageHeader
        level={2}
        title={title}
        description={description}
        link={docsUrl ? { href: docsUrl, label: 'Learn more' } : undefined}
      />
      {children}
    </section>
  )
}

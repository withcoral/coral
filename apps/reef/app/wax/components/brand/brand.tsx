import classNames from 'classnames'

import { CoralMark, CoralWordmark } from './brand-art'
import * as styles from './brand.css'

interface BrandProps {
  compact?: boolean
  /** Names the product beside the wordmark, such as "console". It sits on the wordmark's baseline. */
  label?: string
}

/** Coral's shared lockup; compact navigation fades out the wordmark while keeping the mark in place. */
export function Brand({ compact = false, label }: BrandProps) {
  return (
    <span
      className={classNames(styles.brand, compact && styles.brandCompact)}
      role="img"
      aria-label={label ? `Coral ${label}` : 'Coral'}
    >
      <CoralMark className={styles.mark} />
      {/* The wordmark has no text baseline, so a row aligns on its bottom
          edge, which is where its letters sit. The label's baseline meets it. */}
      <span
        aria-hidden={compact || undefined}
        className={classNames(styles.wordmarkRow, compact && styles.wordmarkCompact)}
      >
        <CoralWordmark className={styles.wordmark} />
        {label && <span className={styles.label}>{label}</span>}
      </span>
    </span>
  )
}

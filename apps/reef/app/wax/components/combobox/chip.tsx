import { Combobox as BaseCombobox } from '@base-ui/react/combobox'
import classNames from 'classnames'

import { Icon } from '@/wax/components/icon'

import * as styles from './combobox.css'

export interface ChipProps {
  children: React.ReactNode
  className?: string
  /**
   * Marks a value that needs your attention with the warning colors and icon.
   * The text names the warning for assistive technology, such as why a form refused it.
   */
  warning?: string
}

export function Chip({ children, className, warning }: ChipProps) {
  return (
    <BaseCombobox.Chip
      className={classNames(styles.chip, warning && styles.chipWarning, className)}
    >
      {warning && (
        <span role="img" aria-label={warning} className={styles.chipIcon}>
          <Icon name="TriangleAlert" size="14" color="inherit" />
        </span>
      )}
      {children}
    </BaseCombobox.Chip>
  )
}

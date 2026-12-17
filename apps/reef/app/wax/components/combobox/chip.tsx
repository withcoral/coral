import { Combobox as BaseCombobox } from '@base-ui/react/combobox'
import classNames from 'classnames'

import * as styles from './combobox.css'

export interface ChipProps {
  children: React.ReactNode
  className?: string
  /** Marks a value that needs your attention. Put an icon or text in the chip that says so too. */
  warning?: boolean
}

export function Chip({ children, className, warning }: ChipProps) {
  return (
    <BaseCombobox.Chip
      className={classNames(styles.chip, warning && styles.chipWarning, className)}
    >
      {children}
    </BaseCombobox.Chip>
  )
}

import classNames from 'classnames'
import type { ElementType } from 'react'

import type { PolymorphicProps } from '@/wax/utils/polymorphic'

import * as styles from './card-list.css'

export type ItemProps<T extends ElementType = 'li'> = PolymorphicProps<T>

export function Item<T extends ElementType = 'li'>({
  as,
  children,
  className,
  ref,
  style,
  ...props
}: ItemProps<T>) {
  const Component = (as ?? 'li') as ElementType
  return (
    <Component className={classNames(styles.item, className)} ref={ref} style={style} {...props}>
      {children}
    </Component>
  )
}

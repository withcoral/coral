import classNames from 'classnames'
import type { ElementType } from 'react'

import type { PolymorphicProps } from '@/wax/utils/polymorphic'

import * as styles from './list.css'

type ItemProps<T extends ElementType = 'div'> = PolymorphicProps<T> & {
  interactive?: boolean
}

export function Item<T extends ElementType = 'div'>({
  as,
  children,
  className,
  interactive,
  ref,
  style,
  ...props
}: ItemProps<T>) {
  const Component = (as ?? 'div') as ElementType
  return (
    <Component
      className={classNames(styles.item, className, { [styles.interactive]: !!interactive })}
      ref={ref}
      style={style}
      {...props}
    >
      {children}
    </Component>
  )
}

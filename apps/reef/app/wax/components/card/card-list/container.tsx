import classNames from 'classnames'
import type { ElementType } from 'react'

import type { PolymorphicProps } from '@/wax/utils/polymorphic'

import * as styles from './card-list.css'

export type ContainerProps<T extends ElementType = 'ul'> = PolymorphicProps<T>

export function Container<T extends ElementType = 'ul'>({
  as,
  children,
  className,
  ref,
  style,
  ...props
}: ContainerProps<T>) {
  const Component = (as ?? 'ul') as ElementType
  return (
    <Component
      className={classNames(styles.container, className)}
      ref={ref}
      style={style}
      {...props}
    >
      {children}
    </Component>
  )
}

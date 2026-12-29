import classNames from 'classnames'
import type { ElementType } from 'react'

import type { PolymorphicProps } from '@/wax/utils/polymorphic'

import * as styles from './list.css'

/** Pass `as="ol"` or `as="ul"` for items that are a list, such as ranked results. */
type ContainerProps<T extends ElementType = 'div'> = PolymorphicProps<T>

export function Container<T extends ElementType = 'div'>({
  as,
  children,
  className,
  ref,
  style,
  ...props
}: ContainerProps<T>) {
  const Component = (as ?? 'div') as ElementType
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

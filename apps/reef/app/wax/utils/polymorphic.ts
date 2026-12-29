import type {
  ComponentPropsWithoutRef,
  CSSProperties,
  ElementType,
  PropsWithChildren,
  Ref,
} from 'react'

export type PolymorphicProps<T extends ElementType> = Omit<ComponentPropsWithoutRef<T>, 'ref'> &
  PropsWithChildren<{
    as?: T
    className?: string
    ref?: Ref<HTMLElement>
    style?: CSSProperties
  }>

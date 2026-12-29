import type { KeyboardEvent, Ref } from 'react'

export interface TextFieldProps<E extends HTMLElement> {
  ariaLabel?: string
  ariaDescribedBy?: string
  autoFocus?: boolean
  className?: string
  disabled?: boolean
  id?: string
  invalid?: boolean
  name?: string
  onBlur?: () => void
  onChange?: (value: string) => void
  onFocus?: () => void
  onKeyDown?: (event: KeyboardEvent<E>) => void
  placeholder?: string
  ref?: Ref<E>
  required?: boolean
  value?: string
}

import { Field } from '@base-ui/react/field'
import classNames from 'classnames'

import { Container as ScrollArea } from '@/wax/components/scroll-area'

import * as styles from './text-area.css'
import type { TextFieldProps } from './text-field-props'

export interface TextAreaProps extends TextFieldProps<HTMLTextAreaElement> {
  monospace?: boolean
  rows?: number
}

export function TextArea({
  ariaLabel,
  ariaDescribedBy,
  monospace = false,
  required,
  autoFocus,
  className,
  disabled,
  id,
  invalid,
  name,
  onBlur,
  onChange,
  onFocus,
  onKeyDown,
  placeholder,
  ref,
  rows = 3,
  value,
}: TextAreaProps) {
  return (
    <Field.Root disabled={disabled} invalid={invalid}>
      <ScrollArea
        className={styles.textAreaContainer}
        height="auto"
        scrollDirection="vertical"
        renderViewport={
          <Field.Control
            aria-label={ariaLabel}
            aria-describedby={ariaDescribedBy}
            required={required}
            autoFocus={autoFocus}
            id={id}
            name={name}
            onBlur={onBlur}
            onFocus={onFocus}
            onValueChange={onChange}
            placeholder={placeholder}
            render={
              <textarea
                className={classNames(styles.textArea, monospace && styles.monospace, className)}
                onKeyDown={onKeyDown}
                ref={ref}
                role="textbox"
                rows={rows}
                tabIndex={0}
              />
            }
            value={value}
          />
        }
      />
    </Field.Root>
  )
}

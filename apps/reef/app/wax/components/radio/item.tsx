import { Radio as BaseRadio } from '@base-ui/react/radio'
import classNames from 'classnames'
import { useId, useRef, type MouseEvent, type ReactNode } from 'react'
import { Typography } from '@/wax/components/typography'

import * as styles from './radio.css'

export type ItemProps<Value> = Omit<React.ComponentPropsWithoutRef<'label'>, 'value'> & {
  disabled?: boolean
  variant?: 'plain' | 'card'
  description?: ReactNode
  /** A control that belongs to this choice, on the right of the card, level with its copy. */
  action?: ReactNode
  /** Fields that belong to this choice, inside the card below its copy. */
  fields?: ReactNode
  /**
   * A click anywhere on the card chooses it, not only a click on its label.
   * For a card whose `action` and `fields` show content and hold no control,
   * such as a price and a list of features. The action then stays level with
   * the label, and the label gives way to it.
   */
  clickableCard?: boolean
  value: Value
}

// A click on one of these inside a card does its own thing, so it does not choose the card.
const OWN_CLICK = 'label, a, button, input, select, textarea, [role="button"], [role="radio"]'

export function Item<Value>({
  children,
  className,
  disabled,
  value,
  variant = 'plain',
  description,
  action,
  fields,
  clickableCard = false,
  ...props
}: ItemProps<Value>) {
  const id = useId()
  const radio = useRef<HTMLSpanElement>(null)
  if (variant === 'card' && (action || fields)) {
    const chooseCard = (event: MouseEvent<HTMLDivElement>) => {
      if (disabled || event.defaultPrevented) return
      const own = (event.target as Element).closest(OWN_CLICK)
      if (own && event.currentTarget.contains(own)) return
      radio.current?.click()
    }
    return (
      <div
        className={classNames(styles.item, styles.card, styles.cardStack, className)}
        onClick={clickableCard ? chooseCard : undefined}
      >
        <div className={styles.cardRow}>
          <label
            className={classNames(styles.cardLabel, clickableCard && styles.cardLabelGivesWay)}
            {...props}
          >
            <BaseRadio.Root
              ref={radio}
              className={styles.control}
              disabled={disabled}
              value={value}
              aria-labelledby={`${id}-label`}
              aria-describedby={description ? `${id}-description` : undefined}
            >
              <BaseRadio.Indicator className={styles.indicator} />
            </BaseRadio.Root>
            <span className={classNames(styles.label, styles.copy)}>
              <span id={`${id}-label`}>{children}</span>
              {description && (
                <Typography.BodySmall as="span" id={`${id}-description`} variant="tertiary">
                  {description}
                </Typography.BodySmall>
              )}
            </span>
          </label>
          {action && <div className={styles.cardAside}>{action}</div>}
        </div>
        {fields && <div className={styles.cardAction}>{fields}</div>}
      </div>
    )
  }
  return (
    <label
      className={classNames(styles.item, variant === 'card' && styles.card, className)}
      {...props}
    >
      <BaseRadio.Root
        className={styles.control}
        disabled={disabled}
        value={value}
        aria-labelledby={`${id}-label`}
        aria-describedby={description ? `${id}-description` : undefined}
      >
        <BaseRadio.Indicator className={styles.indicator} />
      </BaseRadio.Root>
      <span className={classNames(styles.label, styles.copy)}>
        <span id={`${id}-label`}>{children}</span>
        {description && (
          <Typography.BodySmall as="span" id={`${id}-description`} variant="tertiary">
            {description}
          </Typography.BodySmall>
        )}
      </span>
    </label>
  )
}

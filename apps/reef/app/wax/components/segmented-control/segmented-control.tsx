import { useRef, type KeyboardEvent, type ReactNode } from 'react'

import { Icon, type IconName } from '@/wax/components/icon'
import { Tooltip } from '@/wax/components/tooltip'

import * as styles from './segmented-control.css'

export interface SegmentedOption<Value extends string> {
  value: Value
  /** The segment's text, or its accessible name and tooltip when it has an icon. */
  label: string
  /** Non-interactive detail after a visible label, included in the accessible name. */
  suffix?: ReactNode
  /** Shows the icon in place of the label, or before it with `withLabel`. */
  icon?: IconName
  /** Shows the label beside the icon, for a segment the icon alone cannot name. */
  withLabel?: boolean
  /** A count after the label, such as how many items the choice shows. */
  count?: number
  /** Says what choosing an icon segment does, under its label in the tooltip. */
  description?: string
  disabled?: boolean
}

/** The group's name: its own text, or the ID of a visible element that names it. */
export type SegmentedControlName =
  | { label: string; labelledBy?: never }
  | { labelledBy: string; label?: never }

export type SegmentedControlProps<Value extends string> = SegmentedControlName & {
  options: readonly SegmentedOption<Value>[]
  value: Value
  onChange: (value: Value) => void
  /** Submits the value as a hidden form field. */
  name?: string
  disabled?: boolean
  /** `small` fits a compact table row. */
  size?: 'default' | 'small'
  /** Divide the available width equally between choices. */
  fullWidth?: boolean
}

/**
 * One choice among a few, all visible. It behaves as a radio group: arrow
 * keys move and select, Tab leaves the group.
 */
export function SegmentedControl<Value extends string>({
  label,
  labelledBy,
  options,
  value,
  onChange,
  name,
  disabled,
  size = 'default',
  fullWidth = false,
}: SegmentedControlProps<Value>) {
  const buttons = useRef(new Map<Value, HTMLButtonElement>())
  const onKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    const enabled = options.filter((option) => !option.disabled && !disabled)
    const index = enabled.findIndex((option) => option.value === value)
    if (index < 0) return
    let next: SegmentedOption<Value> | undefined
    switch (event.key) {
      case 'ArrowRight':
      case 'ArrowDown':
        next = enabled[(index + 1) % enabled.length]
        break
      case 'ArrowLeft':
      case 'ArrowUp':
        next = enabled[(index - 1 + enabled.length) % enabled.length]
        break
      case 'Home':
        next = enabled[0]
        break
      case 'End':
        next = enabled.at(-1)
        break
      default:
        return
    }
    event.preventDefault()
    if (next) {
      select(next.value)
      buttons.current.get(next.value)?.focus()
    }
  }
  // A radio that is already checked does not change.
  const select = (next: Value) => {
    if (next !== value) onChange(next)
  }
  return (
    <div
      role="radiogroup"
      aria-label={label}
      aria-labelledby={labelledBy}
      className={fullWidth ? styles.fullWidth : styles.group}
      onKeyDown={onKeyDown}
    >
      {name && <input type="hidden" name={name} value={value} />}
      {options.map((option) => {
        const checked = option.value === value
        // An icon alone names its segment through `aria-label` and a tooltip.
        const iconOnly = Boolean(option.icon) && !option.withLabel
        const segment = (
          <button
            key={option.value}
            type="button"
            role="radio"
            aria-checked={checked}
            aria-label={
              iconOnly
                ? option.count === undefined
                  ? option.label
                  : `${option.label} ${option.count.toLocaleString('en-US')}`
                : undefined
            }
            aria-description={option.description}
            tabIndex={checked ? 0 : -1}
            disabled={disabled || option.disabled}
            className={styles.segment({ checked, icon: iconOnly, size })}
            onClick={() => select(option.value)}
            ref={(element) => {
              if (element) buttons.current.set(option.value, element)
              else buttons.current.delete(option.value)
            }}
          >
            {option.icon && (
              <Icon
                name={option.icon}
                className={iconOnly ? styles.icon : `${styles.icon} ${styles.labelIcon}`}
                color="inherit"
                size={size === 'small' ? '16' : '18'}
              />
            )}
            {!iconOnly && option.label}
            {!iconOnly && option.suffix != null && (
              <>
                {' '}
                <span className={styles.suffix}>{option.suffix}</span>
              </>
            )}
            {/* A space outside the count's span, so its name reads "Allow 26". */}
            {option.count !== undefined && ' '}
            {option.count !== undefined && (
              <span className={styles.count}>{option.count.toLocaleString('en-US')}</span>
            )}
          </button>
        )
        // A labelled segment needs a tooltip only to say what it does.
        return iconOnly || option.description ? (
          <Tooltip
            key={option.value}
            maxWidth={260}
            content={
              option.description ? (
                <>
                  <span className={styles.tooltipLabel}>{option.label}</span>
                  <span className={styles.tooltipDescription}>{option.description}</span>
                </>
              ) : (
                option.label
              )
            }
          >
            {segment}
          </Tooltip>
        ) : (
          segment
        )
      })}
    </div>
  )
}

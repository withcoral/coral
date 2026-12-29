import classNames from 'classnames'
import { Button, Menu, Typography } from '@/wax/components'
import { Icon } from '@/wax/components/icon'
import type { IconColor, IconName } from '@/wax/components/icon'

import * as styles from './picker.css'

export interface PickerOption<T extends string = string> {
  /** Consecutive options with the same group sit under one heading. */
  group?: string
  icon?: IconName | { color?: IconColor; name: IconName }
  label: string
  value: T
}

export interface PickerProps<T extends string = string> {
  /** Names the control for assistive technology when no visible label does. */
  ariaLabel?: string
  /** Appends the displayed option or placeholder to `ariaLabel` (e.g. "Role: Member"), satisfying WCAG 2.5.3. */
  announceValue?: boolean
  /** The id of the text that explains the value, such as its error. */
  ariaDescribedBy?: string
  disabled?: boolean
  /** The form id the hidden field posts with, when the picker sits outside the form. */
  form?: string
  /** The trigger's id, for a page that moves focus to it. */
  id?: string
  /**
   * Takes its container's width, its label at the start and the chevron at the end.
   * It is never narrower than its longest option, so a column of them keeps one
   * width whatever each one picks.
   */
  fill?: boolean
  /** Draws the error border and marks the value invalid. */
  invalid?: boolean
  label?: string
  /** Posts the chosen value in a hidden field of this name. */
  name?: string
  onChange?: (value: T) => void
  options: readonly PickerOption<T>[]
  /** Shown on the trigger while no option matches the value. */
  placeholder?: string
  value: T | ''
}

export function Picker<T extends string = string>({
  ariaLabel,
  announceValue = false,
  ariaDescribedBy,
  disabled = false,
  form,
  id,
  invalid = false,
  fill = false,
  label,
  name,
  onChange,
  options,
  placeholder,
  value,
}: PickerProps<T>) {
  const selectedOption = options.find((opt) => opt.value === value)
  const displayLabel = selectedOption?.label ?? placeholder ?? value
  const selectedIcon = selectedOption ? resolveIcon(selectedOption.icon) : undefined
  const announcedLabel = selectedOption?.label || placeholder
  const triggerAriaLabel =
    ariaLabel && announceValue && announcedLabel ? `${ariaLabel}: ${announcedLabel}` : ariaLabel

  return (
    <>
      {name !== undefined && <input type="hidden" name={name} value={value} form={form} />}
      <Menu.Container>
        <Menu.Trigger
          disabled={disabled}
          id={id}
          render={
            // Menu.Trigger forwards only its own props, so ARIA state goes on the button.
            <Button.Container
              variant="secondary"
              ariaLabel={triggerAriaLabel}
              aria-invalid={invalid || undefined}
              aria-describedby={ariaDescribedBy}
              className={classNames(invalid && styles.invalid, fill && styles.fill)}
            />
          }
        >
          {selectedIcon &&
            (selectedIcon.color ? (
              <Icon color={selectedIcon.color} name={selectedIcon.name} size="16" />
            ) : (
              <Button.Icon name={selectedIcon.name} />
            ))}
          <Button.Text>
            {displayLabel}
            {fill &&
              // Each option's label takes its width in no height, so the trigger keeps its
              // longest option's width and a new choice does not move what sits beside it.
              options.map((option) => (
                <span
                  key={option.value}
                  aria-hidden
                  className={styles.widthOf}
                  data-label={option.label}
                />
              ))}
          </Button.Text>
          <Button.Icon name="ChevronDown" />
        </Menu.Trigger>
        <Menu.Content className={styles.popup}>
          {label && (
            <div className={styles.label}>
              <Typography.BodySmallStrong variant="tertiary">{label}</Typography.BodySmallStrong>
            </div>
          )}
          <Menu.RadioGroup
            onValueChange={onChange ? (next) => onChange(next as T) : undefined}
            value={value}
          >
            {groupsOf(options).map(({ group, members }) =>
              group === undefined ? (
                members.map(radioItem)
              ) : (
                <Menu.Group key={group}>
                  <Menu.GroupLabel>{group}</Menu.GroupLabel>
                  {members.map(radioItem)}
                </Menu.Group>
              ),
            )}
          </Menu.RadioGroup>
        </Menu.Content>
      </Menu.Container>
    </>
  )
}

function radioItem(option: PickerOption) {
  const icon = resolveIcon(option.icon)
  return (
    <Menu.RadioItem
      key={option.value}
      value={option.value}
      {...(icon && {
        iconName: icon.name,
        ...(icon.color && { iconColor: icon.color }),
      })}
    >
      {option.label}
    </Menu.RadioItem>
  )
}

function groupsOf<T extends string>(options: readonly PickerOption<T>[]) {
  const groups: { group?: string; members: PickerOption<T>[] }[] = []
  for (const option of options) {
    const last = groups.at(-1)
    if (last && last.group === option.group) last.members.push(option)
    else groups.push({ group: option.group, members: [option] })
  }
  return groups
}

function resolveIcon(
  icon: PickerOption['icon'],
): { color?: IconColor; name: IconName } | undefined {
  if (!icon) return undefined
  return typeof icon === 'string' ? { name: icon } : icon
}

import type { Ref } from 'react'

import type { IconName } from '@/wax/components/icon'
import { Tooltip, type TooltipProps } from '@/wax/components/tooltip'

import { Container, type ButtonBaseProps } from './container'
import { Icon } from './icon'
import { useCopy, type UseCopyOptions } from './use-copy'

interface CopyButtonProps
  extends
    Pick<ButtonBaseProps, 'ariaLabel' | 'children' | 'className' | 'disabled' | 'size' | 'variant'>,
    UseCopyOptions {
  iconName?: IconName
  ref?: Ref<HTMLButtonElement>
  textToCopy: string
  /** Wraps the button in a tooltip with this text. */
  tooltipText?: string
  tooltipSide?: TooltipProps['side']
}

/**
 * A button that copies text to the clipboard and shows feedback.
 */
export function CopyButton({
  ariaLabel = 'Copy to clipboard',
  children,
  className,
  disabled = false,
  failureDescription = 'Select and copy the text manually.',
  iconName = 'Copy',
  onCopy,
  ref,
  size = '32',
  textToCopy,
  tooltipText,
  tooltipSide,
  variant = 'secondary',
}: CopyButtonProps) {
  const [copied, copy] = useCopy({ failureDescription, onCopy })

  const button = (
    <Container
      ref={ref}
      type="button"
      ariaLabel={copied ? `${ariaLabel}: copied` : ariaLabel}
      className={className}
      disabled={disabled}
      onClick={() => void copy(textToCopy)}
      size={size}
      variant={variant}
    >
      {/* Keep the label stable so feedback does not resize the button. */}
      <Icon name={copied ? 'Check' : iconName} />
      {children}
    </Container>
  )
  if (!tooltipText) return button
  return (
    <Tooltip content={tooltipText} side={tooltipSide}>
      {button}
    </Tooltip>
  )
}

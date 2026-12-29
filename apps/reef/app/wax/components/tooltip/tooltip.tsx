import { Popover } from '@base-ui/react/popover'
import { Tooltip as BaseTooltip } from '@base-ui/react/tooltip'
import classNames from 'classnames'
import { useState } from 'react'

import { useComposedRefs } from '@/wax/utils/compose-refs'
import type { PositioningProps } from '@/wax/utils/positioning'
import { useTruncationDetection } from '@/wax/utils/use-truncation-detection'

import * as styles from './tooltip.css'

const DEFAULT_MAX_WIDTH = 300

interface TooltipBaseProps extends Omit<PositioningProps, 'alignOffset'> {
  children: React.ReactElement<Record<string, unknown>>
  /** Positions against this element while the child remains the hover/focus trigger. */
  anchor?: BaseTooltip.Positioner.Props['anchor']
  className?: string
  content: React.ReactNode
  delay?: number
  maxWidth?: number
  /**
   * Hears when the tip opens and closes. Base UI links no tip to its trigger, so a trigger
   * that the tip describes refers to the tip's content only while this says it is open.
   */
  onOpenChange?: (open: boolean) => void
}

export type TooltipProps = TooltipBaseProps &
  (
    | {
        openOnTap?: false
        showOnlyWhenTruncated?: boolean
        /**
         * When false, the tip closes as the pointer leaves the trigger, so what the tip
         * covers takes the pointer, such as rows that are picked next. True by default.
         */
        hoverable?: boolean
      }
    | {
        /**
         * Also opens on a tap, a click, Enter or keyboard focus, as a popover. Base UI
         * opens no tooltip on touch, so use it for a tip that a touch user needs too,
         * such as why a control is disabled. The trigger must not be a button. A tip
         * that a touch user needs is never only for truncated text.
         */
        openOnTap: true
        showOnlyWhenTruncated?: never
        hoverable?: never
      }
  )

export function Tooltip({
  children,
  anchor,
  align = 'center',
  className,
  content,
  delay = 400,
  hoverable = true,
  maxWidth = DEFAULT_MAX_WIDTH,
  openOnTap = false,
  showOnlyWhenTruncated = false,
  side = 'top',
  sideOffset = 8,
  onOpenChange,
}: TooltipProps) {
  if (openOnTap)
    return (
      <TapTooltip
        anchor={anchor}
        align={align}
        className={className}
        content={content}
        delay={delay}
        maxWidth={maxWidth}
        side={side}
        sideOffset={sideOffset}
        onOpenChange={onOpenChange}
      >
        {children}
      </TapTooltip>
    )
  return (
    <HoverTooltip
      anchor={anchor}
      align={align}
      className={className}
      content={content}
      delay={delay}
      hoverable={hoverable}
      maxWidth={maxWidth}
      showOnlyWhenTruncated={showOnlyWhenTruncated}
      side={side}
      sideOffset={sideOffset}
      onOpenChange={onOpenChange}
    >
      {children}
    </HoverTooltip>
  )
}

/**
 * The tooltip that is also a popover, so a tap opens it. Keyboard focus opens it too,
 * as it opens a tooltip, and focus stays on the trigger: the popover holds only text.
 */
function TapTooltip({
  children,
  anchor,
  align,
  className,
  content,
  delay,
  maxWidth,
  side,
  sideOffset,
  onOpenChange,
}: Required<Omit<TooltipBaseProps, 'className' | 'anchor' | 'onOpenChange'>> &
  Pick<TooltipBaseProps, 'className' | 'anchor' | 'onOpenChange'>) {
  const [open, setOpenState] = useState(false)
  const setOpen = (next: boolean) => {
    setOpenState(next)
    onOpenChange?.(next)
  }
  return (
    <Popover.Root open={open} onOpenChange={setOpen}>
      <Popover.Trigger
        openOnHover
        delay={delay}
        nativeButton={false}
        onFocus={(event) => {
          if (event.currentTarget.matches(':focus-visible')) setOpen(true)
        }}
        onBlur={() => setOpen(false)}
        render={children}
      />
      <Popover.Portal>
        <Popover.Positioner
          anchor={anchor}
          align={align}
          className={styles.positioner}
          side={side}
          sideOffset={sideOffset}
        >
          <Popover.Popup
            className={classNames(styles.popup, className)}
            initialFocus={false}
            finalFocus={false}
            style={{ maxWidth: maxWidth }}
          >
            <Popover.Arrow className={styles.arrow} />
            {content}
          </Popover.Popup>
        </Popover.Positioner>
      </Popover.Portal>
    </Popover.Root>
  )
}

/** The tooltip that opens on hover and focus only. */
function HoverTooltip({
  children,
  anchor,
  align,
  className,
  content,
  delay,
  hoverable,
  maxWidth,
  showOnlyWhenTruncated,
  side,
  sideOffset,
  onOpenChange,
}: Required<
  Omit<TooltipBaseProps, 'className' | 'anchor' | 'onOpenChange'> & {
    hoverable: boolean
    showOnlyWhenTruncated: boolean
  }
> &
  Pick<TooltipBaseProps, 'className' | 'anchor' | 'onOpenChange'>) {
  const [trigger, setTrigger] = useState<HTMLElement | null>(null)
  const isTruncated = useTruncationDetection(trigger, showOnlyWhenTruncated)
  const disabled = showOnlyWhenTruncated && !isTruncated

  const composedRef = useComposedRefs(
    showOnlyWhenTruncated ? setTrigger : undefined,
    (children as React.ReactElement<{ ref?: React.Ref<HTMLElement> }>).props?.ref,
  )

  return (
    <BaseTooltip.Provider delay={delay}>
      <BaseTooltip.Root
        disabled={disabled}
        disableHoverablePopup={!hoverable}
        onOpenChange={(open) => onOpenChange?.(open)}
      >
        <BaseTooltip.Trigger
          ref={composedRef}
          render={children as React.ReactElement<Record<string, unknown>>}
        />
        <BaseTooltip.Portal>
          <BaseTooltip.Positioner
            anchor={anchor}
            align={align}
            className={styles.positioner}
            side={side}
            sideOffset={sideOffset}
          >
            <BaseTooltip.Popup
              className={classNames(styles.popup, className)}
              style={{ maxWidth: maxWidth }}
            >
              <BaseTooltip.Arrow className={styles.arrow} />
              {content}
            </BaseTooltip.Popup>
          </BaseTooltip.Positioner>
        </BaseTooltip.Portal>
      </BaseTooltip.Root>
    </BaseTooltip.Provider>
  )
}

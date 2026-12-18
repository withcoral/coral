/**
 * Base UI marks a scroll area's viewport with this attribute while it scrolls sideways,
 * one render after the viewport's size changes. A scroll table's lane, and the scroll
 * padding that marks it, comes and goes with the mark, so the height a port shows can
 * change without the port resizing.
 */
export const SIDEWAYS_ATTRIBUTE = 'data-has-overflow-x'

/**
 * How tall the part of a scroll port is that shows its content: the port less what its
 * `scroll-padding` marks as covered at its foot, such as by a scrollbar's lane. A script
 * that reveals content stops above it, as the browser's own `scrollIntoView` does.
 */
export function shownHeight(port: HTMLElement) {
  // `auto`, the initial value, reads as no padding.
  return port.clientHeight - (Number.parseFloat(getComputedStyle(port).scrollPaddingBottom) || 0)
}

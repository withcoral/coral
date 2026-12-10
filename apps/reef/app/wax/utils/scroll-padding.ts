/**
 * How much of a scroll port's foot its `scroll-padding` marks as covered, in
 * pixels, such as by a scrollbar's lane. A script that reveals content stops
 * above it, as the browser's own `scrollIntoView` does.
 */
export function scrollPaddingBottom(port: Element) {
  // `auto`, the initial value, reads as no padding.
  return Number.parseFloat(getComputedStyle(port).scrollPaddingBottom) || 0
}

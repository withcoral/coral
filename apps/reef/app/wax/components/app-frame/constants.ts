import { TOP_BAR_HEIGHT_PX } from '@/wax/components/page-layout/constants'

/** The divider line between navigation and the page's flush canvas. */
export const FRAME_LINE_PX = 1

/** Expanded and collapsed sidebar widths shared by the shell and top bar. */
export const EXPANDED_SIDEBAR_WIDTH_PX = 220
export const COLLAPSED_SIDEBAR_WIDTH_PX = 58
/** Rendered box size of `Button.IconButton` (`size="32"` = 6px + 18px + 6px). */
export const TOGGLE_BUTTON_SIZE_PX = 30

/** Selectors announcing sidebar presence and collapsed state across the shell. */
export const SIDEBAR_MOUNTED_SELECTOR = '[data-sidebar-minimized]'
export const SIDEBAR_MINIMIZED_SELECTOR = '[data-sidebar-minimized="true"]'

/**
 * From the window's top edge to the centre line of the page's top bar. The
 * navigation puts its masthead controls on this line, so they share it with
 * the breadcrumbs.
 */
export const TOP_BAR_CENTRE_PX = TOP_BAR_HEIGHT_PX / 2

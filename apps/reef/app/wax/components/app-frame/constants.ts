import { TOP_BAR_HEIGHT_PX } from '@/wax/components/page-layout/constants'

/** The divider line between navigation and the page's flush canvas. */
export const FRAME_INSET_PX = 0
export const FRAME_LINE_PX = 1

/**
 * From the window's top edge to the centre line of the page's top bar. The
 * navigation puts its masthead controls on this line, so they share it with
 * the breadcrumbs.
 */
export const TOP_BAR_CENTRE_PX = FRAME_INSET_PX + TOP_BAR_HEIGHT_PX / 2

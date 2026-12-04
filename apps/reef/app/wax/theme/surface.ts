/**
 * Main canvas surface hex values (`theme.surface.mainContent`), kept in a
 * framework-free module so both Wax themes and Desktop's main process consume
 * one source of truth without pulling Vanilla Extract into Node bundles.
 */
export const SURFACE = {
  dark: '#131314',
  light: '#FFFFFF',
} as const
